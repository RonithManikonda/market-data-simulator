package test

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"market-data-simulator/internal/server"
	"market-data-simulator/pkg/types"
	"market-data-simulator/proto"
)

const bufSize = 1024 * 1024

var testConfig = &types.Config{
	Server: types.ServerConfig{
		Port:       "8080",
		EventRate:  100, // Lower rate for tests
		MaxClients: 10,
	},
	Instruments: []types.InstrumentConfig{
		{
			ID:             "AAPL",
			Symbol:         "AAPL",
			OrderBookDepth: 5,
			TickSize:       0.01,
			MinQuantity:    100,
			InitialPrice:   150.00,
		},
		{
			ID:             "MSFT",
			Symbol:         "MSFT",
			OrderBookDepth: 5,
			TickSize:       0.01,
			MinQuantity:    100,
			InitialPrice:   300.00,
		},
	},
}

func setupTestServer(t *testing.T) (*server.MarketDataServer, *grpc.ClientConn) {
	// Create in-memory listener
	lis := bufconn.Listen(bufSize)
	
	// Create gRPC server
	grpcServer := grpc.NewServer()
	
	// Create market data server
	marketDataServer := server.NewMarketDataServer(testConfig)
	
	// Register service
	proto.RegisterMarketDataServiceServer(grpcServer, marketDataServer)
	
	// Start server in background
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			t.Logf("Server exited with error: %v", err)
		}
	}()
	
	// Create client connection
	conn, err := grpc.DialContext(context.Background(), "bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial bufnet: %v", err)
	}
	
	// Start the market data generator
	marketDataServer.Start()
	
	// Cleanup function
	t.Cleanup(func() {
		marketDataServer.Stop()
		conn.Close()
		grpcServer.Stop()
	})
	
	return marketDataServer, conn
}

func TestGRPCSubscriptionFlow(t *testing.T) {
	_, conn := setupTestServer(t)
	
	client := proto.NewMarketDataServiceClient(conn)
	
	// Create streaming connection
	stream, err := client.SubscribeToMarketData(context.Background())
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.CloseSend()
	
	// Subscribe to AAPL
	subscribeReq := &proto.SubscriptionRequest{
		Action:       proto.SubscriptionRequest_SUBSCRIBE,
		InstrumentId: "AAPL",
	}
	
	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("Failed to send subscription request: %v", err)
	}
	
	// Expect subscription response
	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive subscription response: %v", err)
	}
	
	response := msg.GetResponse()
	if response == nil {
		t.Fatal("Expected subscription response, got nil")
	}
	
	if response.Status != proto.SubscriptionResponse_SUCCESS {
		t.Fatalf("Expected successful subscription, got status: %v, message: %s", 
			response.Status, response.Message)
	}
	
	// Expect initial snapshot
	msg, err = stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive initial snapshot: %v", err)
	}
	
	snapshot := msg.GetSnapshot()
	if snapshot == nil {
		t.Fatal("Expected initial snapshot, got nil")
	}
	
	if snapshot.InstrumentId != "AAPL" {
		t.Fatalf("Expected instrument ID 'AAPL', got %s", snapshot.InstrumentId)
	}
	
	t.Logf("Successfully received subscription confirmation and initial snapshot for AAPL")
}

func TestGRPCIncrementalUpdates(t *testing.T) {
	_, conn := setupTestServer(t)
	
	client := proto.NewMarketDataServiceClient(conn)
	
	// Create streaming connection
	stream, err := client.SubscribeToMarketData(context.Background())
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.CloseSend()
	
	// Subscribe to AAPL
	subscribeReq := &proto.SubscriptionRequest{
		Action:       proto.SubscriptionRequest_SUBSCRIBE,
		InstrumentId: "AAPL",
	}
	
	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("Failed to send subscription request: %v", err)
	}
	
	// Skip subscription response and initial snapshot
	stream.Recv() // subscription response
	stream.Recv() // initial snapshot
	
	// Listen for incremental updates
	updateReceived := false
	timeout := time.After(5 * time.Second)
	
	for !updateReceived {
		select {
		case <-timeout:
			t.Fatal("Timeout waiting for incremental updates")
		default:
			msg, err := stream.Recv()
			if err == io.EOF {
				t.Fatal("Stream closed unexpectedly")
			}
			if err != nil {
				t.Fatalf("Error receiving message: %v", err)
			}
			
			if update := msg.GetUpdate(); update != nil {
				if update.InstrumentId == "AAPL" {
					t.Logf("Received incremental update for AAPL: type=%v, side=%v, price=%.2f, qty=%d",
						update.UpdateType, update.Side, update.Level.Price, int(update.Level.Quantity))
					updateReceived = true
				}
			}
		}
	}
}

func TestGRPCUnsubscription(t *testing.T) {
	_, conn := setupTestServer(t)
	
	client := proto.NewMarketDataServiceClient(conn)
	
	// Create streaming connection
	stream, err := client.SubscribeToMarketData(context.Background())
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.CloseSend()
	
	// Subscribe to AAPL
	subscribeReq := &proto.SubscriptionRequest{
		Action:       proto.SubscriptionRequest_SUBSCRIBE,
		InstrumentId: "AAPL",
	}
	
	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("Failed to send subscription request: %v", err)
	}
	
	// Skip subscription response and initial snapshot
	stream.Recv() // subscription response
	stream.Recv() // initial snapshot
	
	// Unsubscribe from AAPL
	unsubscribeReq := &proto.SubscriptionRequest{
		Action:       proto.SubscriptionRequest_UNSUBSCRIBE,
		InstrumentId: "AAPL",
	}
	
	if err := stream.Send(unsubscribeReq); err != nil {
		t.Fatalf("Failed to send unsubscription request: %v", err)
	}
	
	// Expect clearing snapshot
	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive clearing snapshot: %v", err)
	}
	
	snapshot := msg.GetSnapshot()
	if snapshot == nil {
		t.Fatal("Expected clearing snapshot, got nil")
	}
	
	if len(snapshot.Bids) != 0 || len(snapshot.Asks) != 0 {
		t.Fatal("Expected empty clearing snapshot")
	}
	
	// Expect unsubscription response
	msg, err = stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive unsubscription response: %v", err)
	}
	
	response := msg.GetResponse()
	if response == nil {
		t.Fatal("Expected unsubscription response, got nil")
	}
	
	if response.Status != proto.SubscriptionResponse_SUCCESS {
		t.Fatalf("Expected successful unsubscription, got status: %v", response.Status)
	}
	
	t.Logf("Successfully unsubscribed from AAPL")
}

func TestGRPCMultipleInstruments(t *testing.T) {
	_, conn := setupTestServer(t)
	
	client := proto.NewMarketDataServiceClient(conn)
	
	// Create streaming connection
	stream, err := client.SubscribeToMarketData(context.Background())
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.CloseSend()
	
	instruments := []string{"AAPL", "MSFT"}
	
	// Subscribe to multiple instruments
	for _, instrument := range instruments {
		subscribeReq := &proto.SubscriptionRequest{
			Action:       proto.SubscriptionRequest_SUBSCRIBE,
			InstrumentId: instrument,
		}
		
		if err := stream.Send(subscribeReq); err != nil {
			t.Fatalf("Failed to send subscription request for %s: %v", instrument, err)
		}
		
		// Receive subscription response
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("Failed to receive subscription response for %s: %v", instrument, err)
		}
		
		response := msg.GetResponse()
		if response == nil || response.Status != proto.SubscriptionResponse_SUCCESS {
			t.Fatalf("Failed to subscribe to %s", instrument)
		}
		
		// Receive initial snapshot
		msg, err = stream.Recv()
		if err != nil {
			t.Fatalf("Failed to receive initial snapshot for %s: %v", instrument, err)
		}
		
		snapshot := msg.GetSnapshot()
		if snapshot == nil || snapshot.InstrumentId != instrument {
			t.Fatalf("Invalid snapshot received for %s", instrument)
		}
		
		t.Logf("Successfully subscribed to %s", instrument)
	}
	
	// Listen for updates from both instruments
	updatesReceived := make(map[string]bool)
	timeout := time.After(10 * time.Second)
	
	for len(updatesReceived) < len(instruments) {
		select {
		case <-timeout:
			t.Fatalf("Timeout waiting for updates from all instruments. Received: %v", updatesReceived)
		default:
			msg, err := stream.Recv()
			if err == io.EOF {
				t.Fatal("Stream closed unexpectedly")
			}
			if err != nil {
				t.Fatalf("Error receiving message: %v", err)
			}
			
			if update := msg.GetUpdate(); update != nil {
				if !updatesReceived[update.InstrumentId] {
					t.Logf("Received first update for %s", update.InstrumentId)
					updatesReceived[update.InstrumentId] = true
				}
			}
		}
	}
	
	t.Logf("Successfully received updates from all subscribed instruments")
}

func TestGRPCInvalidInstrument(t *testing.T) {
	_, conn := setupTestServer(t)
	
	client := proto.NewMarketDataServiceClient(conn)
	
	// Create streaming connection
	stream, err := client.SubscribeToMarketData(context.Background())
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.CloseSend()
	
	// Try to subscribe to invalid instrument
	subscribeReq := &proto.SubscriptionRequest{
		Action:       proto.SubscriptionRequest_SUBSCRIBE,
		InstrumentId: "INVALID",
	}
	
	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("Failed to send subscription request: %v", err)
	}
	
	// Expect error response
	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive response: %v", err)
	}
	
	response := msg.GetResponse()
	if response == nil {
		t.Fatal("Expected error response, got nil")
	}
	
	if response.Status != proto.SubscriptionResponse_ERROR {
		t.Fatalf("Expected error status, got: %v", response.Status)
	}
	
	t.Logf("Successfully received error response for invalid instrument: %s", response.Message)
}

func TestGRPCClientDisconnection(t *testing.T) {
	_, conn := setupTestServer(t)
	
	client := proto.NewMarketDataServiceClient(conn)
	
	// Create streaming connection
	stream, err := client.SubscribeToMarketData(context.Background())
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	
	// Subscribe to AAPL
	subscribeReq := &proto.SubscriptionRequest{
		Action:       proto.SubscriptionRequest_SUBSCRIBE,
		InstrumentId: "AAPL",
	}
	
	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("Failed to send subscription request: %v", err)
	}
	
	// Receive subscription response and snapshot
	stream.Recv() // subscription response
	stream.Recv() // initial snapshot
	
	// Close the stream to simulate client disconnection
	stream.CloseSend()
	
	// The server should handle the disconnection gracefully
	// This test primarily ensures no panics or hanging occurs
	time.Sleep(1 * time.Second)
	
	t.Logf("Client disconnection handled successfully")
}
