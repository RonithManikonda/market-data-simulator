package main

import (
	"flag"
	"fmt"
	"log"

	"market-data-simulator/internal/config"
)

func main() {
	var configPath = flag.String("config", "configs/instruments.yaml", "Path to configuration file")
	flag.Parse()

	// Load configuration
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	fmt.Printf("Loaded configuration with %d instruments\n", len(cfg.Instruments))
	for _, instrument := range cfg.Instruments {
		fmt.Printf("- %s (%s): depth=%d, tick_size=%.4f\n", 
			instrument.Symbol, instrument.ID, instrument.OrderBookDepth, instrument.TickSize)
	}

	fmt.Printf("Server will listen on port %s\n", cfg.Port)
	fmt.Println("Phase 1 complete! Ready for Phase 2 implementation.")
}
