package types

import "time"

// InstrumentConfig represents the configuration for a financial instrument
type InstrumentConfig struct {
	ID             string  `yaml:"id" json:"id"`
	Symbol         string  `yaml:"symbol" json:"symbol"`
	OrderBookDepth int     `yaml:"order_book_depth" json:"order_book_depth"`
	TickSize       float64 `yaml:"tick_size" json:"tick_size"`
	MinQuantity    int64   `yaml:"min_quantity" json:"min_quantity"`
}

// ServerConfig holds server configuration
type ServerConfig struct {
	Port        string               `yaml:"port" json:"port"`
	Instruments []InstrumentConfig   `yaml:"instruments" json:"instruments"`
}

// MarketEvent represents different types of market events
type MarketEvent struct {
	InstrumentID string
	EventType    string // ADD, MODIFY, DELETE
	Side         string // BID, ASK
	Price        float64
	Quantity     int64
	Timestamp    time.Time
}
