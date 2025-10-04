package server

import (
	"fmt"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"market-data-simulator/internal/logger"
	"market-data-simulator/internal/simulator"
	"market-data-simulator/pkg/types"
	"market-data-simulator/proto"
)

// MarketDataServer implements the gRPC MarketDataService
type MarketDataServer struct {
	proto.UnimplementedMarketDataServiceServer
	config      *types.Config
	generator   *simulator.MarketDataGenerator
	clients     map[string]map[string]chan *proto.MarketDataMessage // clientID -> instrumentID -> channel
	clientMutex sync.RWMutex
	logger      *logger.Logger
	stopChan    chan struct{}
	wg          sync.WaitGroup
}

// NewMarketDataServer creates a new market data server
func NewMarketDataServer(config *types.Config) *MarketDataServer {
	server := &MarketDataServer{
		config:   config,
		clients:  make(map[string]map[string]chan *proto.MarketDataMessage),
		logger:   logger.NewLogger(),
		stopChan: make(chan struct{}),
	}

	// Initialize market data generator
	server.generator = simulator.NewMarketDataGenerator(config.Instruments, config.Server.EventRate)
	
	// Start listening to order book updates
	server.startUpdateBroadcaster()
	
	return server
}

// SubscribeToMarketData handles bidirectional streaming for market data subscriptions
func (s *MarketDataServer) SubscribeToMarketData(stream proto.MarketDataService_SubscribeToMarketDataServer) error {
	clientID := s.generateClientID()
	s.logger.Info("New client connected: %s", clientID)

	// Initialize client channels map
	s.clientMutex.Lock()
	s.clients[clientID] = make(map[string]chan *proto.MarketDataMessage)
	s.clientMutex.Unlock()

	// Channel for receiving subscription requests
	requestChan := make(chan *proto.SubscriptionRequest, 100)

	// Goroutine to handle incoming requests
	go func() {
		defer close(requestChan)
		for {
			req, err := stream.Recv()
			if err == io.EOF {
				s.logger.Info("Client %s disconnected (EOF)", clientID)
				return
			}
			if err != nil {
				s.logger.Error("Error receiving from client %s: %v", clientID, err)
				return
			}
			
			select {
			case requestChan <- req:
			case <-stream.Context().Done():
				s.logger.Info("Client %s stream context done", clientID)
				return
			}
		}
	}()

	// Handle requests and send responses
	for {
		select {
		case req, ok := <-requestChan:
			if !ok {
				s.logger.Info("Request channel closed for client %s", clientID)
				s.cleanupClient(clientID)
				return nil
			}
			
			if err := s.handleSubscriptionRequest(clientID, req, stream); err != nil {
				s.logger.Error("Error handling subscription request from client %s: %v", clientID, err)
				s.cleanupClient(clientID)
				return err
			}
		case <-stream.Context().Done():
			s.logger.Info("Client %s stream context canceled", clientID)
			s.cleanupClient(clientID)
			return stream.Context().Err()
		case <-s.stopChan:
			s.logger.Info("Server shutting down, disconnecting client %s", clientID)
			s.cleanupClient(clientID)
			return nil
		}
	}
}

// handleSubscriptionRequest processes subscription/unsubscription requests
func (s *MarketDataServer) handleSubscriptionRequest(clientID string, req *proto.SubscriptionRequest, stream proto.MarketDataService_SubscribeToMarketDataServer) error {
	switch req.Action {
	case proto.SubscriptionRequest_SUBSCRIBE:
		return s.handleSubscription(clientID, req.InstrumentId, stream)
	case proto.SubscriptionRequest_UNSUBSCRIBE:
		return s.handleUnsubscription(clientID, req.InstrumentId, stream)
	default:
		return status.Errorf(codes.InvalidArgument, "unknown action: %v", req.Action)
	}
}

// handleSubscription processes a subscription request
func (s *MarketDataServer) handleSubscription(clientID, instrumentID string, stream proto.MarketDataService_SubscribeToMarketDataServer) error {
	// Validate instrument
	if !s.isValidInstrument(instrumentID) {
		response := &proto.MarketDataMessage{
			Data: &proto.MarketDataMessage_Response{
				Response: &proto.SubscriptionResponse{
					InstrumentId: instrumentID,
					Status:       proto.SubscriptionResponse_ERROR,
					Message:      fmt.Sprintf("Invalid instrument: %s", instrumentID),
				},
			},
		}
		return stream.Send(response)
	}

	s.clientMutex.Lock()
	// Check if already subscribed
	if _, exists := s.clients[clientID][instrumentID]; exists {
		s.clientMutex.Unlock()
		response := &proto.MarketDataMessage{
			Data: &proto.MarketDataMessage_Response{
				Response: &proto.SubscriptionResponse{
					InstrumentId: instrumentID,
					Status:       proto.SubscriptionResponse_ERROR,
					Message:      fmt.Sprintf("Already subscribed to %s", instrumentID),
				},
			},
		}
		return stream.Send(response)
	}

	// Create channel for this subscription
	msgChan := make(chan *proto.MarketDataMessage, 1000)
	s.clients[clientID][instrumentID] = msgChan
	s.clientMutex.Unlock()

	s.logger.Info("Client %s subscribed to %s", clientID, instrumentID)

	// Send subscription confirmation
	response := &proto.MarketDataMessage{
		Data: &proto.MarketDataMessage_Response{
			Response: &proto.SubscriptionResponse{
				InstrumentId: instrumentID,
				Status:       proto.SubscriptionResponse_SUCCESS,
				Message:      fmt.Sprintf("Subscribed to %s", instrumentID),
			},
		},
	}
	if err := stream.Send(response); err != nil {
		return err
	}

	// Send initial snapshot
	orderBook := s.generator.GetOrderBook(instrumentID)
	if orderBook != nil {
		snapshot := orderBook.GetSnapshot()
		snapshotMsg := &proto.MarketDataMessage{
			Data: &proto.MarketDataMessage_Snapshot{
				Snapshot: snapshot,
			},
		}
		if err := stream.Send(snapshotMsg); err != nil {
			return err
		}
		s.logger.Info("Sent initial snapshot for %s to client %s", instrumentID, clientID)
	}

	// Start goroutine to handle updates for this subscription
	s.wg.Add(1)
	go s.handleClientUpdates(clientID, instrumentID, msgChan, stream)

	return nil
}

// handleUnsubscription processes an unsubscription request
func (s *MarketDataServer) handleUnsubscription(clientID, instrumentID string, stream proto.MarketDataService_SubscribeToMarketDataServer) error {
	s.clientMutex.Lock()
	if msgChan, exists := s.clients[clientID][instrumentID]; exists {
		close(msgChan)
		delete(s.clients[clientID], instrumentID)
		s.logger.Info("Client %s unsubscribed from %s", clientID, instrumentID)
	}
	s.clientMutex.Unlock()

	// Send clearing snapshot
	orderBook := s.generator.GetOrderBook(instrumentID)
	if orderBook != nil {
		clearingSnapshot := orderBook.GenerateClearingSnapshot()
		snapshotMsg := &proto.MarketDataMessage{
			Data: &proto.MarketDataMessage_Snapshot{
				Snapshot: clearingSnapshot,
			},
		}
		if err := stream.Send(snapshotMsg); err != nil {
			return err
		}
		s.logger.Info("Sent clearing snapshot for %s to client %s", instrumentID, clientID)
	}

	// Send unsubscription confirmation
	response := &proto.MarketDataMessage{
		Data: &proto.MarketDataMessage_Response{
			Response: &proto.SubscriptionResponse{
				InstrumentId: instrumentID,
				Status:       proto.SubscriptionResponse_SUCCESS,
				Message:      fmt.Sprintf("Unsubscribed from %s", instrumentID),
			},
		},
	}
	return stream.Send(response)
}

// handleClientUpdates sends incremental updates to a specific client
func (s *MarketDataServer) handleClientUpdates(clientID, instrumentID string, msgChan <-chan *proto.MarketDataMessage, stream proto.MarketDataService_SubscribeToMarketDataServer) {
	defer s.wg.Done()
	
	for {
		select {
		case msg, ok := <-msgChan:
			if !ok {
				s.logger.Info("Message channel closed for client %s, instrument %s", clientID, instrumentID)
				return
			}
			
			if err := stream.Send(msg); err != nil {
				s.logger.Error("Error sending update to client %s for %s: %v", clientID, instrumentID, err)
				return
			}
		case <-stream.Context().Done():
			s.logger.Info("Stream context done for client %s, instrument %s", clientID, instrumentID)
			return
		case <-s.stopChan:
			s.logger.Info("Server stopping, closing client %s updates for instrument %s", clientID, instrumentID)
			return
		}
	}
}

// startUpdateBroadcaster starts the goroutine that listens for order book updates
func (s *MarketDataServer) startUpdateBroadcaster() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		
		// Get update channels from all order books
		orderBooks := s.generator.GetAllOrderBooks()
		
		// Create a merged channel using select
		for instrumentID, orderBook := range orderBooks {
			go s.listenToOrderBookUpdates(instrumentID, orderBook.SubscribeToUpdates())
		}
	}()
}

// listenToOrderBookUpdates listens for updates from a specific order book
func (s *MarketDataServer) listenToOrderBookUpdates(instrumentID string, updateChan <-chan *proto.IncrementalUpdate) {
	for {
		select {
		case update, ok := <-updateChan:
			if !ok {
				s.logger.Warn("Update channel closed for instrument %s", instrumentID)
				return
			}
			s.broadcastUpdate(update)
		case <-s.stopChan:
			s.logger.Info("Stopping update listener for instrument %s", instrumentID)
			return
		}
	}
}

// broadcastUpdate sends an incremental update to all subscribed clients
func (s *MarketDataServer) broadcastUpdate(update *proto.IncrementalUpdate) {
	s.clientMutex.RLock()
	defer s.clientMutex.RUnlock()

	updateMsg := &proto.MarketDataMessage{
		Data: &proto.MarketDataMessage_Update{
			Update: update,
		},
	}

	for clientID, instruments := range s.clients {
		if msgChan, subscribed := instruments[update.InstrumentId]; subscribed {
			select {
			case msgChan <- updateMsg:
				// Successfully sent
			default:
				// Channel is full, skip this update
				s.logger.Warn("Dropped update for client %s, instrument %s (channel full)", clientID, update.InstrumentId)
			}
		}
	}
}

// Start starts the market data generator
func (s *MarketDataServer) Start() {
	s.logger.Info("Starting market data generator")
	s.generator.Start()
}

// Stop stops the server and cleans up resources
func (s *MarketDataServer) Stop() {
	s.logger.Info("Stopping market data server")
	
	// Stop accepting new connections
	close(s.stopChan)
	
	// Stop the generator
	s.generator.Stop()
	
	// Clean up all clients
	s.clientMutex.Lock()
	for clientID := range s.clients {
		s.cleanupClientUnsafe(clientID)
	}
	s.clientMutex.Unlock()
	
	// Wait for all goroutines to finish
	s.wg.Wait()
	
	s.logger.Info("Market data server stopped")
}

// Helper methods
func (s *MarketDataServer) generateClientID() string {
	return fmt.Sprintf("client-%d", time.Now().UnixNano())
}

func (s *MarketDataServer) isValidInstrument(instrumentID string) bool {
	for _, instrument := range s.config.Instruments {
		if instrument.ID == instrumentID {
			return true
		}
	}
	return false
}

func (s *MarketDataServer) cleanupClient(clientID string) {
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	s.cleanupClientUnsafe(clientID)
}

func (s *MarketDataServer) cleanupClientUnsafe(clientID string) {
	if instruments, exists := s.clients[clientID]; exists {
		// Close all channels for this client
		for instrumentID, msgChan := range instruments {
			close(msgChan)
			s.logger.Info("Cleaned up subscription for client %s, instrument %s", clientID, instrumentID)
		}
		delete(s.clients, clientID)
		s.logger.Info("Client %s disconnected and cleaned up", clientID)
	}
}
