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

### 🚀 Phase 1 (Current)
- [x] **Project Foundation**: Professional Go project structure
- [x] **Protocol Buffers**: Complete gRPC service definitions
- [x] **Order Book Engine**: Efficient data structures with maps and linked lists
- [x] **Configuration System**: YAML-based instrument configuration
- [x] **Testing Framework**: Comprehensive unit tests

### 🔄 Phase 2 (Next)
- [ ] **gRPC Server**: Bidirectional streaming implementation
- [ ] **Market Data Generator**: Realistic market event simulation
- [ ] **Client Application**: Real-time data consumption
- [ ] **Error Handling**: Connection management and recovery

### 🌟 Phase 3 (Future)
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
│   └── simulator/         # Market data generation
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

# Start server (Phase 1 demo)
go run cmd/server/main.go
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
port: "8080"
instruments:
  - id: "AAPL"
    symbol: "AAPL"
    order_book_depth: 10
    tick_size: 0.01
    min_quantity: 100
  - id: "MSFT"
    symbol: "MSFT"
    order_book_depth: 10
    tick_size: 0.01
    min_quantity: 100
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

### 🔄 Phase 2: Core Implementation
- Implement gRPC bidirectional streaming server
- Build market data generation engine with realistic price movements
- Create client application with subscription management
- Add comprehensive error handling and reconnection logic

### 🌟 Phase 3: Advanced Features
- Web-based real-time dashboard with order book visualization
- Historical market data replay capabilities
- Support for multiple asset classes (equities, futures, options)
- Performance monitoring and latency optimization

### 🚀 Phase 4: Production Features
- Docker containerization and orchestration
- Horizontal scaling with load balancing
- Comprehensive logging and monitoring
- Integration with real market data feeds

---

<div align="center">

**Built with ❤️ for the quantitative finance community**

[⭐ Star this repo](https://github.com/RonithManikonda/market-data-simulator) • [🐛 Report Issues](https://github.com/RonithManikonda/market-data-simulator/issues) • [💡 Request Feature](https://github.com/RonithManikonda/market-data-simulator/issues/new)

</div>