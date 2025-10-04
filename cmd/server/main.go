package main

import (
	"flag"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"market-data-simulator/internal/config"
	"market-data-simulator/internal/logger"
	"market-data-simulator/internal/server"
	"market-data-simulator/proto"
)

func main() {
	var configPath = flag.String("config", "configs/instruments.yaml", "Path to configuration file")
	flag.Parse()

	// Initialize logger
	log := logger.NewLogger()

	// Load configuration
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Error("Failed to load configuration: %v", err)
		os.Exit(1)
	}

	log.Info("Loaded configuration with %d instruments", len(cfg.Instruments))
	for _, instrument := range cfg.Instruments {
		log.Info("- %s (%s): depth=%d, tick_size=%.4f, initial_price=%.2f", 
			instrument.Symbol, instrument.ID, instrument.OrderBookDepth, 
			instrument.TickSize, instrument.InitialPrice)
	}

	log.Info("Server will listen on port %s", cfg.Server.Port)
	log.Info("Event rate: %d events/second per instrument", cfg.Server.EventRate)
	log.Info("Max clients: %d", cfg.Server.MaxClients)

	// Create gRPC server
	grpcServer := grpc.NewServer()
	
	// Create market data server
	marketDataServer := server.NewMarketDataServer(cfg)
	
	// Register the service
	proto.RegisterMarketDataServiceServer(grpcServer, marketDataServer)
	
	// Start the market data generator
	marketDataServer.Start()
	
	// Create TCP listener
	listener, err := net.Listen("tcp", ":"+cfg.Server.Port)
	if err != nil {
		log.Error("Failed to listen on port %s: %v", cfg.Server.Port, err)
		os.Exit(1)
	}

	log.Info("Market data server starting on port %s", cfg.Server.Port)

	// Channel to handle graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	// Start serving in a goroutine
	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			log.Error("Failed to serve gRPC server: %v", err)
			os.Exit(1)
		}
	}()

	log.Info("Market data server is running. Press Ctrl+C to stop.")

	// Wait for shutdown signal
	<-stop
	log.Info("Shutdown signal received")

	// Graceful shutdown
	log.Info("Shutting down market data server...")
	marketDataServer.Stop()
	
	log.Info("Shutting down gRPC server...")
	grpcServer.GracefulStop()
	
	log.Info("Server shutdown complete")
}
