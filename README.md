# Market Data Dissemination Simulator

A high-performance **gRPC-based market data simulator** built in Go for demonstrating distributed systems architecture in financial technology.

---

## Phase 1: Foundation 

- [x] Project structure setup  
- [x] Protocol Buffer definitions  
- [x] Configuration system  
- [x] Order book data structures  
- [x] Basic testing framework  

---

## Quick Start

### Prerequisites
- Go **1.20+**
- Protocol Buffers compiler
- gRPC Go plugins

### Setup

Clone and set up the repository:
```bash
git clone <your-repo>
cd market-data-simulator
```

Generate Protocol Buffer code:
```bash
./scripts/generate_proto.sh
```

Run tests:
```bash
go test ./test/...
```

Run the server:
```bash
go run cmd/server/main.go
```

---

## Architecture

- `cmd/` – Application entry points  
- `internal/` – Private application code  
- `proto/` – Protocol Buffer definitions  
- `configs/` – Configuration files  
- `pkg/` – Public library code  

---

## Next Steps

**Phase 2** will implement the gRPC server and client with bidirectional streaming.
