package types

import "time"

// InstrumentConfig represents the configuration for a financial instrument
type InstrumentConfig struct {
	ID             string  `yaml:"id" json:"id"`
	Symbol         string  `yaml:"symbol" json:"symbol"`
	OrderBookDepth int     `yaml:"order_book_depth" json:"order_book_depth"`
	TickSize       float64 `yaml:"tick_size" json:"tick_size"`
	MinQuantity    int64   `yaml:"min_quantity" json:"min_quantity"`
	InitialPrice   float64 `yaml:"initial_price" json:"initial_price"`
}

// ServerConfig holds server configuration
type ServerConfig struct {
	Port       string `yaml:"port" json:"port"`
	EventRate  int    `yaml:"event_rate" json:"event_rate"`
	MaxClients int    `yaml:"max_clients" json:"max_clients"`
}

// Config holds the entire configuration
type Config struct {
	Server      ServerConfig       `yaml:"server" json:"server"`
	Instruments []InstrumentConfig `yaml:"instruments" json:"instruments"`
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
