package orderbook

import (
	"container/list"
	"sync"
)

// PriceLevel represents a single price level in the order book
type PriceLevel struct {
	Price      float64
	TotalSize  int64
	OrderCount int32
	Orders     *list.List // List of individual orders at this price
	mu         sync.RWMutex
}

// Order represents an individual order
type Order struct {
	ID       string
	Price    float64
	Quantity int64
	Side     string // "BID" or "ASK"
}

// NewPriceLevel creates a new price level
func NewPriceLevel(price float64) *PriceLevel {
	return &PriceLevel{
		Price:      price,
		TotalSize:  0,
		OrderCount: 0,
		Orders:     list.New(),
	}
}

// AddOrder adds an order to this price level
func (pl *PriceLevel) AddOrder(order *Order) {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	
	pl.Orders.PushBack(order)
	pl.TotalSize += order.Quantity
	pl.OrderCount++
}

// RemoveOrder removes an order from this price level
func (pl *PriceLevel) RemoveOrder(orderID string) bool {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	
	for e := pl.Orders.Front(); e != nil; e = e.Next() {
		order := e.Value.(*Order)
		if order.ID == orderID {
			pl.Orders.Remove(e)
			pl.TotalSize -= order.Quantity
			pl.OrderCount--
			return true
		}
	}
	return false
}

// ModifyOrder modifies an order quantity at this price level
func (pl *PriceLevel) ModifyOrder(orderID string, newQuantity int64) bool {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	
	for e := pl.Orders.Front(); e != nil; e = e.Next() {
		order := e.Value.(*Order)
		if order.ID == orderID {
			pl.TotalSize = pl.TotalSize - order.Quantity + newQuantity
			order.Quantity = newQuantity
			return true
		}
	}
	return false
}

// IsEmpty returns true if this price level has no orders
func (pl *PriceLevel) IsEmpty() bool {
	pl.mu.RLock()
	defer pl.mu.RUnlock()
	return pl.OrderCount == 0
}

// GetSnapshot returns a snapshot of this price level
func (pl *PriceLevel) GetSnapshot() (float64, int64, int32) {
	pl.mu.RLock()
	defer pl.mu.RUnlock()
	return pl.Price, pl.TotalSize, pl.OrderCount
}

// GetAllOrders returns all orders at this price level
func (pl *PriceLevel) GetAllOrders() []*Order {
	pl.mu.RLock()
	defer pl.mu.RUnlock()
	
	orders := make([]*Order, 0, pl.OrderCount)
	for e := pl.Orders.Front(); e != nil; e = e.Next() {
		orders = append(orders, e.Value.(*Order))
	}
	return orders
}
