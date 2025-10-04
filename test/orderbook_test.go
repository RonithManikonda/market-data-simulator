package test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"market-data-simulator/internal/orderbook"
	"market-data-simulator/pkg/types"
)

func TestOrderBookCreation(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	if ob.GetInstrumentID() != "AAPL" {
		t.Errorf("Expected instrument ID 'AAPL', got %s", ob.GetInstrumentID())
	}
	
	if ob.GetSequenceNumber() != 0 {
		t.Errorf("Expected initial sequence number 0, got %d", ob.GetSequenceNumber())
	}
}

func TestOrderBookAddOrder(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	order := &orderbook.Order{
		ID:       "order1",
		Price:    100.50,
		Quantity: 1000,
		Side:     "BID",
	}
	
	err := ob.AddOrder(order)
	if err != nil {
		t.Errorf("Failed to add order: %v", err)
	}
	
	snapshot := ob.GetSnapshot()
	if len(snapshot.Bids) != 1 {
		t.Errorf("Expected 1 bid level, got %d", len(snapshot.Bids))
	}
}

func TestOrderBookBestBidAsk(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	// Add bid orders
	bidOrder := &orderbook.Order{
		ID:       "bid1",
		Price:    100.00,
		Quantity: 1000,
		Side:     "BID",
	}
	ob.AddOrder(bidOrder)
	
	// Add ask orders
	askOrder := &orderbook.Order{
		ID:       "ask1",
		Price:    101.00,
		Quantity: 1000,
		Side:     "ASK",
	}
	ob.AddOrder(askOrder)
	
	bestBid, bestAsk := ob.GetBestBidAsk()
	
	if bestBid != 100.00 {
		t.Errorf("Expected best bid 100.00, got %f", bestBid)
	}
	
	if bestAsk != 101.00 {
		t.Errorf("Expected best ask 101.00, got %f", bestAsk)
	}
}

func TestOrderBookModifyOrder(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	order := &orderbook.Order{
		ID:       "order1",
		Price:    100.50,
		Quantity: 1000,
		Side:     "BID",
	}
	
	ob.AddOrder(order)
	
	// Modify the order quantity
	err := ob.ModifyOrder("order1", 2000)
	if err != nil {
		t.Errorf("Failed to modify order: %v", err)
	}
	
	snapshot := ob.GetSnapshot()
	if snapshot.Bids[0].Quantity != 2000 {
		t.Errorf("Expected modified quantity 2000, got %d", int(snapshot.Bids[0].Quantity))
	}
}

func TestOrderBookDeleteOrder(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	order := &orderbook.Order{
		ID:       "order1",
		Price:    100.50,
		Quantity: 1000,
		Side:     "BID",
	}
	
	ob.AddOrder(order)
	
	// Delete the order
	err := ob.DeleteOrder("order1")
	if err != nil {
		t.Errorf("Failed to delete order: %v", err)
	}
	
	snapshot := ob.GetSnapshot()
	if len(snapshot.Bids) != 0 {
		t.Errorf("Expected 0 bid levels after deletion, got %d", len(snapshot.Bids))
	}
}

func TestOrderBookIncrementalUpdates(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	// Subscribe to updates
	updateChan := ob.SubscribeToUpdates()
	
	// Add an order and check for update
	order := &orderbook.Order{
		ID:       "order1",
		Price:    100.50,
		Quantity: 1000,
		Side:     "BID",
	}
	
	ob.AddOrder(order)
	
	// Check if update was sent
	select {
	case update := <-updateChan:
		if update.InstrumentId != "AAPL" {
			t.Errorf("Expected instrument ID 'AAPL', got %s", update.InstrumentId)
		}
		if update.Level.Price != 100.50 {
			t.Errorf("Expected price 100.50, got %f", update.Level.Price)
		}
	case <-time.After(time.Second):
		t.Error("Did not receive incremental update within timeout")
	}
}

func TestOrderBookMarketEventProcessing(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	// Test ADD event
	addEvent := &types.MarketEvent{
		InstrumentID: "AAPL",
		EventType:    "ADD",
		Side:         "BID",
		Price:        100.00,
		Quantity:     1000,
		Timestamp:    time.Now(),
	}
	
	err := ob.ProcessMarketEvent(addEvent)
	if err != nil {
		t.Errorf("Failed to process ADD event: %v", err)
	}
	
	bestBid, _ := ob.GetBestBidAsk()
	if bestBid != 100.00 {
		t.Errorf("Expected best bid 100.00 after ADD event, got %f", bestBid)
	}
}

func TestOrderBookThreadSafety(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	var wg sync.WaitGroup
	numGoroutines := 10
	ordersPerGoroutine := 100
	
	// Launch multiple goroutines to add orders concurrently
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			for j := 0; j < ordersPerGoroutine; j++ {
				order := &orderbook.Order{
					ID:       fmt.Sprintf("order-%d-%d", goroutineID, j),
					Price:    100.00 + float64(j),
					Quantity: 1000,
					Side:     "BID",
				}
				ob.AddOrder(order)
			}
		}(i)
	}
	
	wg.Wait()
	
	// Check that all orders were added correctly
	allOrders := ob.GetAllOrders()
	expectedOrders := numGoroutines * ordersPerGoroutine
	
	if len(allOrders) != expectedOrders {
		t.Errorf("Expected %d orders, got %d", expectedOrders, len(allOrders))
	}
}

func TestOrderBookClearingSnapshot(t *testing.T) {
	ob := orderbook.NewOrderBook("AAPL", 10)
	
	// Add some orders
	bidOrder := &orderbook.Order{
		ID:       "bid1",
		Price:    100.00,
		Quantity: 1000,
		Side:     "BID",
	}
	ob.AddOrder(bidOrder)
	
	askOrder := &orderbook.Order{
		ID:       "ask1",
		Price:    101.00,
		Quantity: 1000,
		Side:     "ASK",
	}
	ob.AddOrder(askOrder)
	
	// Generate clearing snapshot
	clearingSnapshot := ob.GenerateClearingSnapshot()
	
	if len(clearingSnapshot.Bids) != 0 {
		t.Errorf("Expected empty bids in clearing snapshot, got %d", len(clearingSnapshot.Bids))
	}
	
	if len(clearingSnapshot.Asks) != 0 {
		t.Errorf("Expected empty asks in clearing snapshot, got %d", len(clearingSnapshot.Asks))
	}
	
	if clearingSnapshot.InstrumentId != "AAPL" {
		t.Errorf("Expected instrument ID 'AAPL', got %s", clearingSnapshot.InstrumentId)
	}
}
