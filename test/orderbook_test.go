package test

import (
	"testing"

	"market-data-simulator/internal/orderbook"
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
