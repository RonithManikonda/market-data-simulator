package config

import (
	"fmt"
	"os"
	"path/filepath"

	"market-data-simulator/pkg/types"
	"gopkg.in/yaml.v3"
)

// LoadConfig loads configuration from YAML file
func LoadConfig(configPath string) (*types.Config, error) {
	// Check if file exists
	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		return nil, fmt.Errorf("config file does not exist: %s", configPath)
	}

	// Read file
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	// Parse YAML
	var config types.Config
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	// Validate configuration
	if err := validateConfig(&config); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return &config, nil
}

// validateConfig validates the loaded configuration
func validateConfig(config *types.Config) error {
	if config.Server.Port == "" {
		return fmt.Errorf("server port is required")
	}

	if config.Server.EventRate <= 0 {
		return fmt.Errorf("server event_rate must be positive")
	}

	if config.Server.MaxClients <= 0 {
		return fmt.Errorf("server max_clients must be positive")
	}

	if len(config.Instruments) == 0 {
		return fmt.Errorf("at least one instrument must be configured")
	}

	// Validate each instrument
	for i, instrument := range config.Instruments {
		if instrument.ID == "" {
			return fmt.Errorf("instrument[%d]: ID is required", i)
		}
		if instrument.Symbol == "" {
			return fmt.Errorf("instrument[%d]: Symbol is required", i)
		}
		if instrument.OrderBookDepth <= 0 {
			return fmt.Errorf("instrument[%d]: OrderBookDepth must be positive", i)
		}
		if instrument.TickSize <= 0 {
			return fmt.Errorf("instrument[%d]: TickSize must be positive", i)
		}
		if instrument.MinQuantity <= 0 {
			return fmt.Errorf("instrument[%d]: MinQuantity must be positive", i)
		}
		if instrument.InitialPrice <= 0 {
			return fmt.Errorf("instrument[%d]: InitialPrice must be positive", i)
		}
	}

	return nil
}

// GetDefaultConfigPath returns the default configuration file path
func GetDefaultConfigPath() string {
	return filepath.Join("configs", "instruments.yaml")
}
