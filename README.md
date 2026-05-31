# ⚡ High-Throughput Event-Driven Message Broker

A lightweight, zero-dependency Pub/Sub message broker built natively in Node.js. This application handles decoupled microservice data synchronization by acting as an event-driven distribution layer with error-isolation logging.

## 🛠 Advanced Architectures
- **Asynchronous Pub/Sub Engine**: Uses native ES6 `Map` and `Set` collections to handle dynamic topic bindings with $O(1)$ look-up speeds.
- **Dead Letter Queue (DLQ)**: Implements automated isolation layers to capture, store, and audit failed message deliveries without crashing downstream operations.
- **Concurrent Fan-Out**: Leverages `Promise.allSettled` arrays to broadcast messages to all channel subscribers simultaneously, minimizing event loop delays.
- **REST Protocol Optimization**: Adheres to HTTP `202 Accepted` patterns, decoupling event-ingestion paths from the actual downstream broadcast loops.

## 🚀 Execution & Quick Start
1. **Initialize Project Environment**:
   ```bash
   npm install express axios
   ```
2. **Launch the Broker Node**:
   ```bash
   node server.js
   ```
3. **Register a Microservice Channel Subscriber**:
   ```bash
   curl -X POST http://localhost:3000/api/subscribe \
     -H "Content-Type: application/json" \
     -d '{"topic": "user_signup", "url": "https://httpbin.org"}'
   ```
4. **Publish an Event Message**:
   ```bash
   curl -X POST http://localhost:3000/api/publish \
     -H "Content-Type: application/json" \
     -d '{"topic": "user_signup", "payload": {"userId": 1024, "email": "dev@test.com"}}'
   ```
5. **Inspect Dead Letter Backlogs**:
   Check cluster metrics and network delivery failures dynamically: `http://localhost:3000/admin/broker-stats`

## ⚙️ Technical Reasoning
In multi-tiered architectures, direct service-to-service communication introduces a dangerous point of failure—if one system is offline or slowing down, the entire app cascades into a crash. Centralizing metrics distribution inside an asynchronous broker tier isolates software errors cleanly, keeping your application fast and fault-tolerant.

## License
MIT
