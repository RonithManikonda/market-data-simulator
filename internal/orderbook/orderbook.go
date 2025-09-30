package orderbook

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"market-data-simulator/proto"
)

// OrderBook represents a complete order book for an instrument
type OrderBook struct {
	instrumentID   string
	bids          map[float64]*PriceLevel  // Price -> PriceLevel
	asks          map[float64]*PriceLevel  // Price -> PriceLevel
	sequenceNum   int64
	maxDepth      int
	mu            sync.RWMutex
	updateChannel chan *proto.IncrementalUpdate
}

// NewOrderBook creates a new order book
func NewOrderBook(instrumentID string, maxDepth int) *OrderBook {
	return &OrderBook{
		instrumentID:  instrumentID,
		bids:         make(map[float64]*PriceLevel),
		asks:         make(map[float64]*PriceLevel),
		sequenceNum:  0,
		maxDepth:     maxDepth,
		updateChannel: make(chan *proto.IncrementalUpdate, 1000),
	}
}

// GetUpdateChannel returns the channel for incremental updates
func (ob *OrderBook) GetUpdateChannel() <-chan *proto.IncrementalUpdate {
	return ob.updateChannel
}

// AddOrder adds an order to the order book
func (ob *OrderBook) AddOrder(order *Order) error {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	var targetMap map[float64]*PriceLevel
	var side proto.IncrementalUpdate_Side

	if order.Side == "BID" {
		targetMap = ob.bids
		side = proto.IncrementalUpdate_BID
	} else if order.Side == "ASK" {
		targetMap = ob.asks
		side = proto.IncrementalUpdate_ASK
	} else {
		return fmt.Errorf("invalid side: %s", order.Side)
	}

	// Get or create price level
	level, exists := targetMap[order.Price]
	if !exists {
		level = NewPriceLevel(order.Price)
		targetMap[order.Price] = level
	}

	level.AddOrder(order)
	ob.sequenceNum++

	// Create incremental update
	price, quantity, orderCount := level.GetSnapshot()
	update := &proto.IncrementalUpdate{
		InstrumentId:   ob.instrumentID,
		UpdateType:     proto.IncrementalUpdate_ADD,
		Side:          side,
		Level: &proto.OrderBookLevel{
			Price:      price,
			Quantity:   quantity,
			OrderCount: orderCount,
		},
		SequenceNumber: ob.sequenceNum,
		Timestamp:      time.Now().UnixNano(),
	}

	// Send update (non-blocking)
	select {
	case ob.updateChannel <- update:
	default:
		// Channel is full, skip this update
	}

	return nil
}

// RemoveOrder removes an order from the order book
func (ob *OrderBook) RemoveOrder(orderID string, price float64, side string) error {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	var targetMap map[float64]*PriceLevel
	var updateSide proto.IncrementalUpdate_Side

	if side == "BID" {
		targetMap = ob.bids
		updateSide = proto.IncrementalUpdate_BID
	} else if side == "ASK" {
		targetMap = ob.asks
		updateSide = proto.IncrementalUpdate_ASK
	} else {
		return fmt.Errorf("invalid side: %s", side)
	}

	level, exists := targetMap[price]
	if !exists {
		return fmt.Errorf("price level %f does not exist", price)
	}

	if !level.RemoveOrder(orderID) {
		return fmt.Errorf("order %s not found at price %f", orderID, price)
	}

	ob.sequenceNum++
	var updateType proto.IncrementalUpdate_UpdateType

	if level.IsEmpty() {
		delete(targetMap, price)
		updateType = proto.IncrementalUpdate_DELETE
	} else {
		updateType = proto.IncrementalUpdate_MODIFY
	}

	// Create incremental update
	levelPrice, quantity, orderCount := level.GetSnapshot()
	update := &proto.IncrementalUpdate{
		InstrumentId:   ob.instrumentID,
		UpdateType:     updateType,
		Side:          updateSide,
		Level: &proto.OrderBookLevel{
			Price:      levelPrice,
			Quantity:   quantity,
			OrderCount: orderCount,
		},
		SequenceNumber: ob.sequenceNum,
		Timestamp:      time.Now().UnixNano(),
	}

	// Send update (non-blocking)
	select {
	case ob.updateChannel <- update:
	default:
		// Channel is full, skip this update
	}

	return nil
}

// GetSnapshot returns a complete snapshot of the order book
func (ob *OrderBook) GetSnapshot() *proto.OrderBookSnapshot {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	snapshot := &proto.OrderBookSnapshot{
		InstrumentId:   ob.instrumentID,
		SequenceNumber: ob.sequenceNum,
		Timestamp:      time.Now().UnixNano(),
		Bids:          ob.getSortedLevels(ob.bids, true),  // Descending for bids
		Asks:          ob.getSortedLevels(ob.asks, false), // Ascending for asks
	}

	return snapshot
}

// getSortedLevels returns sorted price levels (limited by maxDepth)
func (ob *OrderBook) getSortedLevels(levels map[float64]*PriceLevel, descending bool) []*proto.OrderBookLevel {
	// Get all prices
	prices := make([]float64, 0, len(levels))
	for price := range levels {
		prices = append(prices, price)
	}

	// Sort prices
	if descending {
		sort.Sort(sort.Reverse(sort.Float64Slice(prices)))
	} else {
		sort.Float64s(prices)
	}

	// Limit to maxDepth
	if len(prices) > ob.maxDepth {
		prices = prices[:ob.maxDepth]
	}

	// Convert to OrderBookLevel
	result := make([]*proto.OrderBookLevel, len(prices))
	for i, price := range prices {
		level := levels[price]
		levelPrice, quantity, orderCount := level.GetSnapshot()
		result[i] = &proto.OrderBookLevel{
			Price:      levelPrice,
			Quantity:   quantity,
			OrderCount: orderCount,
		}
	}

	return result
}

// GetInstrumentID returns the instrument ID
func (ob *OrderBook) GetInstrumentID() string {
	return ob.instrumentID
}

// GetSequenceNumber returns current sequence number
func (ob *OrderBook) GetSequenceNumber() int64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.sequenceNum
}
