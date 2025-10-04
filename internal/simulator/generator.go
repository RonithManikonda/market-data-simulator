package simulator

import (
	"math"
	"math/rand"
	"sync"
	"time"

	"market-data-simulator/internal/logger"
	"market-data-simulator/internal/orderbook"
	"market-data-simulator/pkg/types"
)

// MarketDataGenerator generates realistic market events for simulation
type MarketDataGenerator struct {
	orderBooks  map[string]*orderbook.OrderBook
	instruments []types.InstrumentConfig
	eventRate   time.Duration // delay between events
	running     bool
	stopChan    chan bool
	wg          sync.WaitGroup
	mu          sync.RWMutex
	logger      *logger.Logger
	rand        *rand.Rand
}

// EventProbability defines the probabilities for different event types
type EventProbability struct {
	Add    float64 // 60%
	Modify float64 // 25%
	Delete float64 // 15%
}

// NewMarketDataGenerator creates a new market data generator
func NewMarketDataGenerator(instruments []types.InstrumentConfig, eventRate int) *MarketDataGenerator {
	generator := &MarketDataGenerator{
		orderBooks:  make(map[string]*orderbook.OrderBook),
		instruments: instruments,
		eventRate:   time.Second / time.Duration(eventRate), // Convert events/second to duration
		running:     false,
		stopChan:    make(chan bool),
		logger:      logger.NewLogger(),
		rand:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}

	// Initialize order books for each instrument
	for _, instrument := range instruments {
		ob := orderbook.NewOrderBook(instrument.ID, instrument.OrderBookDepth)
		generator.orderBooks[instrument.ID] = ob
		
		// Initialize with some starting orders around the initial price
		generator.initializeOrderBook(ob, &instrument)
	}

	return generator
}

// initializeOrderBook creates initial orders around the initial price
func (g *MarketDataGenerator) initializeOrderBook(ob *orderbook.OrderBook, instrument *types.InstrumentConfig) {
	basePrice := instrument.InitialPrice
	tickSize := instrument.TickSize
	minQty := instrument.MinQuantity

	// Create initial bid/ask spread
	spread := tickSize * 2 // 2 tick spread
	
	// Add initial bids (below mid price)
	for i := 1; i <= instrument.OrderBookDepth/2; i++ {
		price := basePrice - spread/2 - float64(i-1)*tickSize
		price = math.Round(price/tickSize) * tickSize // Round to tick size
		
		if price > 0 {
			quantity := minQty + int64(g.rand.Intn(int(minQty*5)))
			order := &orderbook.Order{
				ID:       g.generateOrderID(),
				Price:    price,
				Quantity: quantity,
				Side:     "BID",
			}
			ob.AddOrder(order)
		}
	}

	// Add initial asks (above mid price)
	for i := 1; i <= instrument.OrderBookDepth/2; i++ {
		price := basePrice + spread/2 + float64(i-1)*tickSize
		price = math.Round(price/tickSize) * tickSize // Round to tick size
		
		quantity := minQty + int64(g.rand.Intn(int(minQty*5)))
		order := &orderbook.Order{
			ID:       g.generateOrderID(),
			Price:    price,
			Quantity: quantity,
			Side:     "ASK",
		}
		ob.AddOrder(order)
	}
}

// Start begins the market data generation
func (g *MarketDataGenerator) Start() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.running {
		g.logger.Warn("Market data generator is already running")
		return
	}

	g.running = true
	g.logger.Info("Starting market data generator with event rate: %v", g.eventRate)

	// Start a goroutine for each instrument
	for _, instrument := range g.instruments {
		g.wg.Add(1)
		go g.generateEventsForInstrument(instrument.ID)
	}
}

// Stop halts the market data generation
func (g *MarketDataGenerator) Stop() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if !g.running {
		g.logger.Warn("Market data generator is not running")
		return
	}

	g.logger.Info("Stopping market data generator")
	g.running = false
	close(g.stopChan)
	g.wg.Wait()
	g.logger.Info("Market data generator stopped")
}

// generateEventsForInstrument generates events for a specific instrument
func (g *MarketDataGenerator) generateEventsForInstrument(instrumentID string) {
	defer g.wg.Done()

	ticker := time.NewTicker(g.eventRate)
	defer ticker.Stop()

	eventCount := 0
	startTime := time.Now()

	for {
		select {
		case <-g.stopChan:
			duration := time.Since(startTime)
			rate := float64(eventCount) / duration.Seconds()
			g.logger.Info("Instrument %s generated %d events in %v (%.2f events/sec)", 
				instrumentID, eventCount, duration, rate)
			return
		case <-ticker.C:
			g.generateMarketEvent(instrumentID)
			eventCount++
		}
	}
}

// generateMarketEvent generates a single market event for an instrument
func (g *MarketDataGenerator) generateMarketEvent(instrumentID string) {
	g.mu.RLock()
	ob, exists := g.orderBooks[instrumentID]
	if !exists {
		g.mu.RUnlock()
		g.logger.Error("Order book not found for instrument: %s", instrumentID)
		return
	}
	
	instrument := g.getInstrument(instrumentID)
	if instrument == nil {
		g.mu.RUnlock()
		g.logger.Error("Instrument config not found: %s", instrumentID)
		return
	}
	g.mu.RUnlock()

	// Determine event type based on probabilities
	eventType := g.selectEventType()
	
	switch eventType {
	case "ADD":
		g.generateAddEvent(ob, instrument)
	case "MODIFY":
		g.generateModifyEvent(ob, instrument)
	case "DELETE":
		g.generateDeleteEvent(ob, instrument)
	}
}

// selectEventType selects an event type based on weighted probabilities
func (g *MarketDataGenerator) selectEventType() string {
	prob := g.rand.Float64()
	
	if prob < 0.60 { // 60% ADD
		return "ADD"
	} else if prob < 0.85 { // 25% MODIFY (60% + 25%)
		return "MODIFY"
	} else { // 15% DELETE
		return "DELETE"
	}
}

// generateAddEvent creates a new ADD order event
func (g *MarketDataGenerator) generateAddEvent(ob *orderbook.OrderBook, instrument *types.InstrumentConfig) {
	bestBid, bestAsk := ob.GetBestBidAsk()
	if bestBid == 0 || bestAsk == 0 {
		return // No market to work with
	}

	midPrice := (bestBid + bestAsk) / 2
	
	// Generate price within ±2% of mid price
	priceVariation := midPrice * 0.02 * (g.rand.Float64()*2 - 1) // -2% to +2%
	targetPrice := midPrice + priceVariation
	
	// Round to tick size
	targetPrice = math.Round(targetPrice/instrument.TickSize) * instrument.TickSize
	
	// Determine side based on price relative to mid
	side := "BID"
	if targetPrice > midPrice {
		side = "ASK"
	}
	
	// Generate realistic quantity
	baseQty := instrument.MinQuantity
	quantity := baseQty + int64(g.rand.Intn(int(baseQty*10)))
	
	order := &orderbook.Order{
		ID:       g.generateOrderID(),
		Price:    targetPrice,
		Quantity: quantity,
		Side:     side,
	}
	
	if err := ob.AddOrder(order); err != nil {
		g.logger.Error("Failed to add order for %s: %v", instrument.ID, err)
	}
}

// generateModifyEvent modifies an existing order
func (g *MarketDataGenerator) generateModifyEvent(ob *orderbook.OrderBook, instrument *types.InstrumentConfig) {
	// Get existing orders from the order book
	orders := ob.GetAllOrders()
	if len(orders) == 0 {
		return
	}
	
	// Select a random order to modify
	orderToModify := orders[g.rand.Intn(len(orders))]
	
	// Generate new quantity (can increase or decrease)
	baseQty := instrument.MinQuantity
	newQuantity := baseQty + int64(g.rand.Intn(int(baseQty*10)))
	
	// Modify the order
	if err := ob.ModifyOrder(orderToModify.ID, newQuantity); err != nil {
		g.logger.Error("Failed to modify order %s for %s: %v", orderToModify.ID, instrument.ID, err)
	}
}

// generateDeleteEvent removes an existing order
func (g *MarketDataGenerator) generateDeleteEvent(ob *orderbook.OrderBook, instrument *types.InstrumentConfig) {
	// Get existing orders from the order book
	orders := ob.GetAllOrders()
	if len(orders) == 0 {
		return
	}
	
	// Select a random order to delete
	orderToDelete := orders[g.rand.Intn(len(orders))]
	
	// Delete the order
	if err := ob.DeleteOrder(orderToDelete.ID); err != nil {
		g.logger.Error("Failed to delete order %s for %s: %v", orderToDelete.ID, instrument.ID, err)
	}
}

// getInstrument finds an instrument by ID
func (g *MarketDataGenerator) getInstrument(instrumentID string) *types.InstrumentConfig {
	for _, instrument := range g.instruments {
		if instrument.ID == instrumentID {
			return &instrument
		}
	}
	return nil
}

// generateOrderID generates a unique order ID
func (g *MarketDataGenerator) generateOrderID() string {
	return time.Now().Format("20060102150405") + "-" + 
		   string(rune(g.rand.Intn(26)+65)) + 
		   string(rune(g.rand.Intn(26)+65)) + 
		   string(rune(g.rand.Intn(10)+48))
}

// GetOrderBook returns the order book for a specific instrument
func (g *MarketDataGenerator) GetOrderBook(instrumentID string) *orderbook.OrderBook {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.orderBooks[instrumentID]
}

// GetAllOrderBooks returns all order books
func (g *MarketDataGenerator) GetAllOrderBooks() map[string]*orderbook.OrderBook {
	g.mu.RLock()
	defer g.mu.RUnlock()
	
	result := make(map[string]*orderbook.OrderBook)
	for k, v := range g.orderBooks {
		result[k] = v
	}
	return result
}

// IsRunning returns whether the generator is currently running
func (g *MarketDataGenerator) IsRunning() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.running
}
