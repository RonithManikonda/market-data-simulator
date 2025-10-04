# Market Data Dissemination Simulator

[![Go Version](https://img.shields.io/badge/Go-1.20+-00ADD8?style=flat&logo=go)](https://golang.org/)
[![gRPC](https://img.shields.io/badge/gRPC-Protocol%20Buffers-4285F4?style=flat&logo=grpc)](https://grpc.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Build Status](https://img.shields.io/badge/Build-Passing-brightgreen.svg)](https://github.com/RonithManikonda/market-data-simulator)

A high-performance gRPC-based market data simulator built in Go, designed to demonstrate distributed systems architecture and real-time data streaming capabilities for quantitative finance applications.

## 🎯 Project Overview

This project implements a realistic market data dissemination system that showcases:

- 🚀 **gRPC bidirectional streaming** for real-time market data distribution
- 📊 **Efficient order book data structures** with price-time priority
- ⚡ **Protocol Buffer serialization** for high-performance communication
- 🏗️ **Microservices architecture patterns** used in financial technology

**Perfect for:** Software engineering portfolios, quantitative developer positions, and fintech interviews.

## 🏛️ Architecture

```
┌─────────────────┐    gRPC Stream    ┌─────────────────┐
│     Clients     │◄─────────────────►│     Server      │
│                 │                   │                 │
├─────────────────┤                   ├─────────────────┤
│ • Subscribe     │                   │ • OrderBook     │
│ • Display       │                   │ • Market        │
│ • Reconnect     │                   │   Generator     │
└─────────────────┘                   └─────────────────┘
```

## ✨ Features

### 🚀 Phase 1 (Completed)
- [x] **Project Foundation**: Professional Go project structure
- [x] **Protocol Buffers**: Complete gRPC service definitions
- [x] **Order Book Engine**: Efficient data structures with maps and linked lists
- [x] **Configuration System**: YAML-based instrument configuration
- [x] **Testing Framework**: Comprehensive unit tests

### ✅ Phase 2 (Completed)
- [x] **gRPC Server**: Bidirectional streaming implementation with client management
- [x] **Market Data Generator**: Realistic market event simulation (60% ADD, 25% MODIFY, 15% DELETE)
- [x] **Client Application**: Interactive console client with real-time order book display
- [x] **Error Handling**: Connection management, reconnection logic, and graceful shutdown
- [x] **Real-time Updates**: Incremental order book updates with sequence numbers
- [x] **Multi-instrument Support**: Subscribe/unsubscribe to multiple instruments
- [x] **Structured Logging**: Comprehensive logging with different levels

### 🔄 Phase 3 (Next)
- [ ] **Web Dashboard**: Real-time order book visualization
- [ ] **Historical Replay**: Market data backtesting capabilities
- [ ] **Multi-Asset Support**: Equities, futures, and options
- [ ] **Performance Metrics**: Latency monitoring and optimization

## 🛠️ Technology Stack

| Component | Technology |
|-----------|-----------|
| **Language** | Go 1.20+ |
| **Communication** | gRPC with Protocol Buffers |
| **Configuration** | YAML with validation |
| **Testing** | Go standard testing framework |
| **Architecture** | Clean architecture with dependency injection |

## 📁 Project Structure

```
market-data-simulator/
├── cmd/                    # Application entry points
│   ├── server/            # gRPC server main
│   └── client/            # Client application main
├── internal/              # Private application code
│   ├── orderbook/         # Order book data structures
│   ├── config/            # Configuration management
│   ├── simulator/         # Market data generation
│   ├── server/            # gRPC server implementation
│   ├── client/            # Market data client
│   └── logger/            # Structured logging
├── proto/                 # Protocol Buffer definitions
├── configs/               # Configuration files
├── pkg/                   # Public library code
└── test/                  # Test files
```

## 🚀 Quick Start

### Prerequisites

- Go 1.20 or later
- Protocol Buffers compiler (`protoc`)
- gRPC Go plugins

### Installation

```bash
# Clone the repository
git clone https://github.com/RonithManikonda/market-data-simulator.git
cd market-data-simulator

# Install dependencies
go mod tidy

# Generate Protocol Buffer code
./scripts/generate_proto.sh

# Run tests
go test ./test/... -v

# Start server
go run cmd/server/main.go

# Start client (in another terminal)
go run cmd/client/main.go --server=localhost:8080 --instruments=AAPL,MSFT
```

## ⚡ Performance Targets

| Metric | Target | Description |
|--------|--------|-------------|
| **Latency** | Sub-millisecond | Market data distribution |
| **Throughput** | 10,000+ updates/sec | Per instrument capacity |
| **Concurrency** | 1,000+ connections | Simultaneous client support |
| **Memory** | O(log n) operations | Efficient order book |

## ⚙️ Configuration

The system supports flexible configuration via YAML files. Example configuration:

```yaml
server:
  port: "8080"
  event_rate: 500  # events per second per instrument
  max_clients: 1000

instruments:
  - id: "AAPL"
    symbol: "AAPL"
    order_book_depth: 10
    tick_size: 0.01
    min_quantity: 100
    initial_price: 150.00
  - id: "MSFT"
    symbol: "MSFT"
    order_book_depth: 10
    tick_size: 0.01
    min_quantity: 100
    initial_price: 300.00
```

## 🧪 Testing

Run the complete test suite:

```bash
# Run all tests
go test ./test/... -v

# Run tests with coverage
go test ./test/... -cover

# Run benchmarks
go test ./test/... -bench=.
```

## 🤝 Contributing

This is a portfolio project, but suggestions and feedback are welcome! Please open an issue to discuss proposed changes.

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 💼 Career Context

This project demonstrates skills essential for:

- 📈 **Quantitative Developer** positions
- 🏦 **Financial Technology** engineering roles  
- ⚡ **High-Frequency Trading** system development
- 🔄 **Real-time Systems** architecture

## 🗺️ Development Roadmap

## 🎮 Usage

### Starting the Server
```bash
go run cmd/server/main.go
```

The server will:
- Load configuration from `configs/instruments.yaml`
- Initialize order books for all instruments
- Start generating realistic market events
- Listen for client connections on port 8080

### Running the Client
```bash
# Basic client
go run cmd/client/main.go --server=localhost:8080

# Client with initial subscriptions
go run cmd/client/main.go --server=localhost:8080 --instruments=AAPL,MSFT
```

### Interactive Client Commands
- `subscribe AAPL` - Subscribe to AAPL market data
- `show AAPL` - Display current order book
- `unsubscribe AAPL` - Unsubscribe from AAPL
- `list` - Show active subscriptions
- `help` - Show all available commands
- `quit` - Exit the client

## 🗺️ Development Roadmap

### 🌟 Phase 3: Advanced Features (Next)
- Web-based real-time dashboard with order book visualization
- Historical market data replay capabilities
- Support for multiple asset classes (equities, futures, options)
- Performance monitoring and latency optimization

### 🚀 Phase 4: Production Features (Future)
- Docker containerization and orchestration
- Horizontal scaling with load balancing
- Database persistence for historical data
- Integration with real market data feeds

---

<div align="center">

**A demonstration of distributed systems architecture for financial markets**

[Repository](https://github.com/RonithManikonda/market-data-simulator) • [Issues](https://github.com/RonithManikonda/market-data-simulator/issues) • [Documentation](https://github.com/RonithManikonda/market-data-simulator/wiki)

</div>