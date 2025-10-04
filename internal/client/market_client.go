package client

import (
	"context"
	"fmt"
	"io"
	"math"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"market-data-simulator/internal/logger"
	"market-data-simulator/proto"
)

// MarketDataClient handles gRPC connection and market data processing
type MarketDataClient struct {
	serverAddress     string
	conn             *grpc.ClientConn
	client           proto.MarketDataServiceClient
	stream           proto.MarketDataService_SubscribeToMarketDataClient
	localOrderBooks  map[string]*LocalOrderBook
	subscriptions    map[string]bool
	reconnectDelay   time.Duration
	maxReconnectDelay time.Duration
	logger           *logger.Logger
	mu               sync.RWMutex
	ctx              context.Context
	cancel           context.CancelFunc
	stopChan         chan struct{}
	wg               sync.WaitGroup
}

// LocalOrderBook represents a local copy of the order book
type LocalOrderBook struct {
	InstrumentID     string
	Bids            []*proto.OrderBookLevel
	Asks            []*proto.OrderBookLevel
	SequenceNumber  int64
	LastUpdate      time.Time
	mu              sync.RWMutex
}

// NewMarketDataClient creates a new market data client
func NewMarketDataClient(serverAddress string) *MarketDataClient {
	ctx, cancel := context.WithCancel(context.Background())
	
	return &MarketDataClient{
		serverAddress:     serverAddress,
		localOrderBooks:   make(map[string]*LocalOrderBook),
		subscriptions:     make(map[string]bool),
		reconnectDelay:    time.Second,
		maxReconnectDelay: 30 * time.Second,
		logger:            logger.NewLogger(),
		ctx:               ctx,
		cancel:            cancel,
		stopChan:          make(chan struct{}),
	}
}

// Connect establishes connection to the gRPC server
func (c *MarketDataClient) Connect() error {
	c.logger.Info("Connecting to market data server at %s", c.serverAddress)
	
	var err error
	c.conn, err = grpc.Dial(c.serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to server: %w", err)
	}

	c.client = proto.NewMarketDataServiceClient(c.conn)
	
	// Establish streaming connection
	if err := c.establishStream(); err != nil {
		c.conn.Close()
		return fmt.Errorf("failed to establish stream: %w", err)
	}

	// Start processing market data
	c.wg.Add(1)
	go c.processMarketData()

	c.logger.Info("Connected to market data server")
	return nil
}

// establishStream creates a new streaming connection
func (c *MarketDataClient) establishStream() error {
	var err error
	c.stream, err = c.client.SubscribeToMarketData(c.ctx)
	if err != nil {
		return fmt.Errorf("failed to create stream: %w", err)
	}
	return nil
}

// Subscribe subscribes to market data for a specific instrument
func (c *MarketDataClient) Subscribe(instrumentID string) error {
	c.mu.Lock()
	if c.subscriptions[instrumentID] {
		c.mu.Unlock()
		return fmt.Errorf("already subscribed to %s", instrumentID)
	}
	c.subscriptions[instrumentID] = true
	c.mu.Unlock()

	req := &proto.SubscriptionRequest{
		Action:       proto.SubscriptionRequest_SUBSCRIBE,
		InstrumentId: instrumentID,
	}

	if err := c.stream.Send(req); err != nil {
		c.mu.Lock()
		delete(c.subscriptions, instrumentID)
		c.mu.Unlock()
		return fmt.Errorf("failed to send subscription request: %w", err)
	}

	c.logger.Info("Subscription request sent for %s", instrumentID)
	return nil
}

// Unsubscribe unsubscribes from market data for a specific instrument
func (c *MarketDataClient) Unsubscribe(instrumentID string) error {
	c.mu.Lock()
	if !c.subscriptions[instrumentID] {
		c.mu.Unlock()
		return fmt.Errorf("not subscribed to %s", instrumentID)
	}
	delete(c.subscriptions, instrumentID)
	delete(c.localOrderBooks, instrumentID)
	c.mu.Unlock()

	req := &proto.SubscriptionRequest{
		Action:       proto.SubscriptionRequest_UNSUBSCRIBE,
		InstrumentId: instrumentID,
	}

	if err := c.stream.Send(req); err != nil {
		return fmt.Errorf("failed to send unsubscription request: %w", err)
	}

	c.logger.Info("Unsubscription request sent for %s", instrumentID)
	return nil
}

// processMarketData handles incoming market data messages
func (c *MarketDataClient) processMarketData() {
	defer c.wg.Done()
	
	for {
		select {
		case <-c.stopChan:
			c.logger.Info("Stopping market data processing")
			return
		case <-c.ctx.Done():
			c.logger.Info("Context canceled, stopping market data processing")
			return
		default:
			msg, err := c.stream.Recv()
			if err == io.EOF {
				c.logger.Warn("Server closed the stream")
				c.handleReconnect()
				continue
			}
			if err != nil {
				c.logger.Error("Error receiving market data: %v", err)
				c.handleReconnect()
				continue
			}

			c.handleMarketDataMessage(msg)
		}
	}
}

// handleMarketDataMessage processes different types of market data messages
func (c *MarketDataClient) handleMarketDataMessage(msg *proto.MarketDataMessage) {
	switch data := msg.Data.(type) {
	case *proto.MarketDataMessage_Snapshot:
		c.applySnapshot(data.Snapshot)
	case *proto.MarketDataMessage_Update:
		c.applyUpdate(data.Update)
	case *proto.MarketDataMessage_Response:
		c.handleSubscriptionResponse(data.Response)
	default:
		c.logger.Warn("Unknown message type received")
	}
}

// applySnapshot applies a complete order book snapshot
func (c *MarketDataClient) applySnapshot(snapshot *proto.OrderBookSnapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Create or update local order book
	localOB, exists := c.localOrderBooks[snapshot.InstrumentId]
	if !exists {
		localOB = &LocalOrderBook{
			InstrumentID: snapshot.InstrumentId,
		}
		c.localOrderBooks[snapshot.InstrumentId] = localOB
	}

	localOB.mu.Lock()
	defer localOB.mu.Unlock()

	// Apply snapshot
	localOB.Bids = make([]*proto.OrderBookLevel, len(snapshot.Bids))
	copy(localOB.Bids, snapshot.Bids)
	
	localOB.Asks = make([]*proto.OrderBookLevel, len(snapshot.Asks))
	copy(localOB.Asks, snapshot.Asks)
	
	localOB.SequenceNumber = snapshot.SequenceNumber
	localOB.LastUpdate = time.Now()

	c.logger.Info("Applied snapshot for %s (seq: %d, bids: %d, asks: %d)", 
		snapshot.InstrumentId, snapshot.SequenceNumber, len(snapshot.Bids), len(snapshot.Asks))

	// Display the order book
	c.displayOrderBookUnsafe(snapshot.InstrumentId, localOB)
}

// applyUpdate applies an incremental update to the local order book
func (c *MarketDataClient) applyUpdate(update *proto.IncrementalUpdate) {
	c.mu.Lock()
	localOB, exists := c.localOrderBooks[update.InstrumentId]
	if !exists {
		c.mu.Unlock()
		c.logger.Warn("Received update for unknown instrument: %s", update.InstrumentId)
		return
	}
	c.mu.Unlock()

	localOB.mu.Lock()
	defer localOB.mu.Unlock()

	// Check sequence number
	if update.SequenceNumber <= localOB.SequenceNumber {
		c.logger.Warn("Received out-of-order update for %s (current: %d, received: %d)", 
			update.InstrumentId, localOB.SequenceNumber, update.SequenceNumber)
		return
	}

	// Apply the update
	var targetSide *[]*proto.OrderBookLevel
	sideName := "BID"
	if update.Side == proto.IncrementalUpdate_BID {
		targetSide = &localOB.Bids
	} else {
		targetSide = &localOB.Asks
		sideName = "ASK"
	}

	switch update.UpdateType {
	case proto.IncrementalUpdate_ADD:
		c.addOrUpdateLevel(targetSide, update.Level)
		c.logger.Info("ADD %s %s @ %.2f qty=%.0f", update.InstrumentId, sideName, update.Level.Price, update.Level.Quantity)
	case proto.IncrementalUpdate_MODIFY:
		c.addOrUpdateLevel(targetSide, update.Level)
		c.logger.Info("MODIFY %s %s @ %.2f qty=%.0f", update.InstrumentId, sideName, update.Level.Price, update.Level.Quantity)
	case proto.IncrementalUpdate_DELETE:
		c.removeLevel(targetSide, update.Level.Price)
		c.logger.Info("DELETE %s %s @ %.2f", update.InstrumentId, sideName, update.Level.Price)
	}

	// Sort the levels
	c.sortLevels(localOB)

	localOB.SequenceNumber = update.SequenceNumber
	localOB.LastUpdate = time.Now()

	// Display updated order book
	c.displayOrderBookUnsafe(update.InstrumentId, localOB)
}

// handleSubscriptionResponse handles subscription/unsubscription responses
func (c *MarketDataClient) handleSubscriptionResponse(response *proto.SubscriptionResponse) {
	if response.Status == proto.SubscriptionResponse_SUCCESS {
		c.logger.Info("Subscription response: %s", response.Message)
	} else {
		c.logger.Error("Subscription error: %s", response.Message)
	}
}

// addOrUpdateLevel adds or updates a price level
func (c *MarketDataClient) addOrUpdateLevel(levels *[]*proto.OrderBookLevel, newLevel *proto.OrderBookLevel) {
	for i, level := range *levels {
		if math.Abs(level.Price-newLevel.Price) < 0.001 { // Price match
			(*levels)[i] = newLevel
			return
		}
	}
	// Add new level
	*levels = append(*levels, newLevel)
}

// removeLevel removes a price level
func (c *MarketDataClient) removeLevel(levels *[]*proto.OrderBookLevel, price float64) {
	for i, level := range *levels {
		if math.Abs(level.Price-price) < 0.001 { // Price match
			*levels = append((*levels)[:i], (*levels)[i+1:]...)
			return
		}
	}
}

// sortLevels sorts bid and ask levels appropriately
func (c *MarketDataClient) sortLevels(localOB *LocalOrderBook) {
	// Sort bids in descending order (highest first)
	sort.Slice(localOB.Bids, func(i, j int) bool {
		return localOB.Bids[i].Price > localOB.Bids[j].Price
	})
	
	// Sort asks in ascending order (lowest first)
	sort.Slice(localOB.Asks, func(i, j int) bool {
		return localOB.Asks[i].Price < localOB.Asks[j].Price
	})
}

// displayOrderBook displays the current state of an order book
func (c *MarketDataClient) DisplayOrderBook(instrumentID string) {
	c.mu.RLock()
	localOB, exists := c.localOrderBooks[instrumentID]
	if !exists {
		c.mu.RUnlock()
		fmt.Printf("No order book data for %s\n", instrumentID)
		return
	}
	c.mu.RUnlock()

	localOB.mu.RLock()
	defer localOB.mu.RUnlock()
	
	c.displayOrderBookUnsafe(instrumentID, localOB)
}

// displayOrderBookUnsafe displays order book without additional locking
func (c *MarketDataClient) displayOrderBookUnsafe(instrumentID string, localOB *LocalOrderBook) {
	fmt.Printf("\n======== Order Book: %s ========\n", instrumentID)
	fmt.Printf("Sequence: %d | Last Update: %s\n", 
		localOB.SequenceNumber, localOB.LastUpdate.Format("15:04:05.000"))
	fmt.Printf("%-12s %-12s | %-12s %-12s\n", "Price", "Quantity", "Price", "Quantity")
	fmt.Printf("%-12s %-12s | %-12s %-12s\n", "-----", "--------", "-----", "--------")

	// Determine the maximum number of levels to display
	maxLevels := len(localOB.Bids)
	if len(localOB.Asks) > maxLevels {
		maxLevels = len(localOB.Asks)
	}

	for i := 0; i < maxLevels; i++ {
		bidStr := ""
		bidQtyStr := ""
		if i < len(localOB.Bids) {
			bidStr = fmt.Sprintf("%.2f", localOB.Bids[i].Price)
			bidQtyStr = fmt.Sprintf("%.0f", localOB.Bids[i].Quantity)
		}

		askStr := ""
		askQtyStr := ""
		if i < len(localOB.Asks) {
			askStr = fmt.Sprintf("%.2f", localOB.Asks[i].Price)
			askQtyStr = fmt.Sprintf("%.0f", localOB.Asks[i].Quantity)
		}

		fmt.Printf("%-12s %-12s | %-12s %-12s\n", bidStr, bidQtyStr, askStr, askQtyStr)
	}
	
	// Display spread if we have both bid and ask
	if len(localOB.Bids) > 0 && len(localOB.Asks) > 0 {
		spread := localOB.Asks[0].Price - localOB.Bids[0].Price
		fmt.Printf("Spread: %.2f\n", spread)
	}
	fmt.Printf("=======================================\n\n")
}

// handleReconnect handles reconnection logic with exponential backoff
func (c *MarketDataClient) handleReconnect() {
	c.logger.Warn("Connection lost, attempting to reconnect...")
	
	delay := c.reconnectDelay
	for {
		select {
		case <-c.stopChan:
			return
		case <-time.After(delay):
			if c.reconnect() {
				c.logger.Info("Successfully reconnected")
				return
			}
			
			// Exponential backoff
			delay *= 2
			if delay > c.maxReconnectDelay {
				delay = c.maxReconnectDelay
			}
			c.logger.Warn("Reconnection failed, retrying in %v", delay)
		}
	}
}

// reconnect attempts to reconnect to the server
func (c *MarketDataClient) reconnect() bool {
	// Close existing connection
	if c.conn != nil {
		c.conn.Close()
	}

	// Establish new connection
	var err error
	c.conn, err = grpc.Dial(c.serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.logger.Error("Failed to reconnect: %v", err)
		return false
	}

	c.client = proto.NewMarketDataServiceClient(c.conn)

	// Establish new stream
	if err := c.establishStream(); err != nil {
		c.logger.Error("Failed to establish stream on reconnect: %v", err)
		return false
	}

	// Re-subscribe to all instruments
	c.mu.RLock()
	subscriptions := make([]string, 0, len(c.subscriptions))
	for instrumentID := range c.subscriptions {
		subscriptions = append(subscriptions, instrumentID)
	}
	c.mu.RUnlock()

	for _, instrumentID := range subscriptions {
		req := &proto.SubscriptionRequest{
			Action:       proto.SubscriptionRequest_SUBSCRIBE,
			InstrumentId: instrumentID,
		}
		if err := c.stream.Send(req); err != nil {
			c.logger.Error("Failed to re-subscribe to %s: %v", instrumentID, err)
			return false
		}
	}

	return true
}

// GetSubscriptions returns the list of currently subscribed instruments
func (c *MarketDataClient) GetSubscriptions() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	subscriptions := make([]string, 0, len(c.subscriptions))
	for instrumentID := range c.subscriptions {
		subscriptions = append(subscriptions, instrumentID)
	}
	return subscriptions
}

// Close closes the client connection and stops all processing
func (c *MarketDataClient) Close() {
	c.logger.Info("Closing market data client")
	
	// Stop processing
	close(c.stopChan)
	c.cancel()
	
	// Close stream
	if c.stream != nil {
		c.stream.CloseSend()
	}
	
	// Close connection
	if c.conn != nil {
		c.conn.Close()
	}
	
	// Wait for goroutines to finish
	c.wg.Wait()
	
	c.logger.Info("Market data client closed")
}
