package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"market-data-simulator/internal/client"
	"market-data-simulator/internal/logger"
)

func main() {
	var serverAddress = flag.String("server", "localhost:8080", "Market data server address")
	var instruments = flag.String("instruments", "", "Comma-separated list of instruments to subscribe to (e.g., AAPL,MSFT)")
	flag.Parse()

	// Initialize logger
	log := logger.NewLogger()

	log.Info("Market Data Client starting...")
	log.Info("Server address: %s", *serverAddress)

	// Create market data client
	marketClient := client.NewMarketDataClient(*serverAddress)

	// Connect to server
	if err := marketClient.Connect(); err != nil {
		log.Error("Failed to connect to server: %v", err)
		os.Exit(1)
	}
	defer marketClient.Close()

	// Subscribe to initial instruments if provided
	if *instruments != "" {
		instrumentList := strings.Split(*instruments, ",")
		for _, instrument := range instrumentList {
			instrument = strings.TrimSpace(instrument)
			if instrument != "" {
				log.Info("Subscribing to %s", instrument)
				if err := marketClient.Subscribe(instrument); err != nil {
					log.Error("Failed to subscribe to %s: %v", instrument, err)
				}
			}
		}
	}

	// Set up graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	// Start interactive console
	go runInteractiveConsole(marketClient, log)

	log.Info("Market data client is running. Type 'help' for commands or Ctrl+C to exit.")

	// Wait for shutdown signal
	<-stop
	log.Info("Shutdown signal received, exiting...")
}

// runInteractiveConsole provides an interactive command-line interface
func runInteractiveConsole(marketClient *client.MarketDataClient, log *logger.Logger) {
	scanner := bufio.NewScanner(os.Stdin)
	
	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}
		
		input := strings.TrimSpace(scanner.Text())
		if input == "" {
			continue
		}

		parts := strings.Fields(input)
		if len(parts) == 0 {
			continue
		}

		command := strings.ToLower(parts[0])
		
		switch command {
		case "help", "h":
			printHelp()
		case "subscribe", "sub":
			if len(parts) < 2 {
				fmt.Println("Usage: subscribe <instrument_id>")
				continue
			}
			instrumentID := strings.ToUpper(parts[1])
			if err := marketClient.Subscribe(instrumentID); err != nil {
				fmt.Printf("Error subscribing to %s: %v\n", instrumentID, err)
			} else {
				fmt.Printf("Subscription request sent for %s\n", instrumentID)
			}
		case "unsubscribe", "unsub":
			if len(parts) < 2 {
				fmt.Println("Usage: unsubscribe <instrument_id>")
				continue
			}
			instrumentID := strings.ToUpper(parts[1])
			if err := marketClient.Unsubscribe(instrumentID); err != nil {
				fmt.Printf("Error unsubscribing from %s: %v\n", instrumentID, err)
			} else {
				fmt.Printf("Unsubscription request sent for %s\n", instrumentID)
			}
		case "list", "ls":
			subscriptions := marketClient.GetSubscriptions()
			if len(subscriptions) == 0 {
				fmt.Println("No active subscriptions")
			} else {
				fmt.Println("Active subscriptions:")
				for _, inst := range subscriptions {
					fmt.Printf("  - %s\n", inst)
				}
			}
		case "show", "display":
			if len(parts) < 2 {
				fmt.Println("Usage: show <instrument_id>")
				continue
			}
			instrumentID := strings.ToUpper(parts[1])
			marketClient.DisplayOrderBook(instrumentID)
		case "quit", "exit", "q":
			fmt.Println("Exiting...")
			os.Exit(0)
		case "clear", "cls":
			fmt.Print("\033[2J\033[H") // Clear screen
		default:
			fmt.Printf("Unknown command: %s. Type 'help' for available commands.\n", command)
		}
	}
}

// printHelp displays available commands
func printHelp() {
	fmt.Println("Available commands:")
	fmt.Println("  help, h                    - Show this help message")
	fmt.Println("  subscribe <instrument>     - Subscribe to market data for an instrument")
	fmt.Println("  sub <instrument>           - Alias for subscribe")
	fmt.Println("  unsubscribe <instrument>   - Unsubscribe from market data for an instrument")
	fmt.Println("  unsub <instrument>         - Alias for unsubscribe")
	fmt.Println("  list                       - List active subscriptions")
	fmt.Println("  ls                         - Alias for list")
	fmt.Println("  show <instrument>          - Display current order book for an instrument")
	fmt.Println("  display <instrument>       - Alias for show")
	fmt.Println("  clear                      - Clear the screen")
	fmt.Println("  cls                        - Alias for clear")
	fmt.Println("  quit, exit, q              - Exit the client")
	fmt.Println()
	fmt.Println("Examples:")
	fmt.Println("  subscribe AAPL")
	fmt.Println("  show AAPL")
	fmt.Println("  unsubscribe AAPL")
}
