# ws_client

A high-performance WebSocket client library for Dart, optimized for **High-Frequency Trading (HFT)** and **scalper terminals**. Features automatic reconnection, pub/sub messaging, RPC support, and advanced HFT optimizations including message sequencing, batching, and synchronous hot paths.

[![Tests](https://img.shields.io/badge/tests-passing-brightgreen)](test/)
[![Platform](https://img.shields.io/badge/platform-Flutter%20%7C%20Dart-blue)](https://dart.dev)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

## Key Features

### HFT Optimizations
- **Message Sequencing**: Ordered delivery with out-of-order buffer and gap detection
- **Synchronous Hot Path**: Sync message processing for lower overhead handlers
- **Message Batching**: Length-prefixed batching with configurable size/timeout
- **Binary Protocol**: Length-prefixed UTF-8 JSON frames (not MessagePack/Protobuf)
- **Sequence Gap Tracking**: Exposed via `sequenceInfo`

### Core Functionality
- **Automatic Reconnection**: Exponential backoff with configurable retry logic
- **Pub/Sub Messaging**: Topic-based routing; optional server resubscribe via `resubscribePayload`
- **RPC Support**: Request/response with correlation IDs and timeouts
- **Connection Health Monitoring**: Latency (ping/pong RTT), throughput, and error metrics
- **Cross-Platform**: Import transports separately (`io_adapter` / `html_adapter`) so web builds stay free of `dart:io`

### 📊 Production Features
- **Real-Time Metrics**: Messages/sec, bytes/sec, latency tracking, reconnection counts
- **Queue Management**: 1000-message send queue with backpressure protection
- **Error Handling**: Comprehensive error propagation and recovery
- **Resource Management**: Automatic cleanup and memory leak prevention

## 📦 Installation

Add `ws_client` to your `pubspec.yaml`:

```yaml
dependencies:
  ws_client: ^1.0.0
```

Then run:

```bash
dart pub get
# or
flutter pub get
```

## 🚀 Quick Start

### Basic Connection

```dart
import 'package:ws_client/ws_client.dart';

// For native platforms (Flutter/Dart VM)
import 'package:ws_client/io_adapter.dart';

// For web platforms
import 'package:ws_client/html_adapter.dart';

// Create and connect client
final client = WebSocketClient(
  url: Uri.parse('wss://api.example.com/ws'),
  transport: IOTransport(), // or HTMLTransport() for web
);

await client.connect();

// Listen to connection status
client.onStatusChanged.listen((status) {
  print('Connection: $status');
});
```

### HFT-Optimized Setup

```dart
final hftClient = WebSocketClient(
  url: Uri.parse('wss://hft-exchange.com/ws'),
  transport: IOTransport(),
  options: const WebSocketOptions.hft(),
);

await hftClient.connect();

// Monitor HFT metrics
print('Sequence info: ${hftClient.sequenceInfo}');
```

## 📖 Usage Guide

### Sending Messages

```dart
// Send individual message (queued if offline)
await client.send({
  'type': 'subscribe',
  'symbol': 'AAPL'
});

// Send with sequence number (HFT)
await client.send({
  'type': 'placeOrder',
  'symbol': 'TSLA',
  'quantity': 100,
  'price': 250.00
});
```

### Pub/Sub Pattern

Subscribe to topics for real-time data:

```dart
// Subscribe to market data
final subscription = client.subscribe<Map<String, dynamic>>('market.BTC-USD')
    .listen((data) {
  print('Price: ${data['price']}, Volume: ${data['volume']}');
});

// Server sends: {"topic": "market.BTC-USD", "payload": {"price": 45000, "volume": 1.5}}
// Your listener receives: {"price": 45000, "volume": 1.5}

// Cleanup when done
await subscription.cancel();
```

### RPC Pattern

Make synchronous request/response calls:

```dart
try {
  final userData = await client.request<Map<String, dynamic>>(
    {'type': 'getUser', 'userId': '123'},
    timeout: const Duration(seconds: 5),
  );
  print('User: ${userData['name']}');
} on TimeoutException {
  print('Request timed out');
}
```

### Connection Monitoring

Track connection health and metrics:

```dart
// Connection status
client.onStatusChanged.listen((status) {
  switch (status) {
    case ConnectionStatus.connected:
      print('✅ Connected');
      break;
    case ConnectionStatus.reconnecting:
      print('🔄 Reconnecting...');
      break;
    case ConnectionStatus.disconnected:
      print('❌ Disconnected');
      break;
  }
});

// Real-time metrics
client.onMetrics.listen((metrics) {
  print('''
📊 Connection Metrics:
   Latency: ${metrics.latencyMs ?? 'N/A'}ms
   Messages/sec: ${metrics.messagesPerSecond.toStringAsFixed(1)}
   Bytes/sec: ${metrics.bytesPerSecond.toStringAsFixed(0)}
   Total messages: ${metrics.totalMessagesReceived}
   Reconnections: ${metrics.reconnectionCount}
  ''');
});
```

### HFT Sequence Monitoring

Track message ordering in HFT scenarios:

```dart
// Monitor sequence gaps (critical for HFT)
final sequenceInfo = client.sequenceInfo;
if (sequenceInfo.hasGap) {
  print('⚠️  Sequence gap detected! Expected: ${sequenceInfo.expected}, '
        'Last received: ${sequenceInfo.lastReceived}');
}
```

## ⚙️ Configuration

### Standard Configuration

```dart
final client = WebSocketClient(
  url: Uri.parse('wss://api.example.com/ws'),
  transport: IOTransport(),
  options: const WebSocketOptions(
    pingInterval: Duration(seconds: 15),     // Heartbeat interval
    initialBackoff: Duration(seconds: 1),     // Initial reconnect delay
    maxBackoff: Duration(seconds: 30),        // Max reconnect delay
    protocol: MessageProtocol.json,           // json or binary
  ),
);
```

### HFT Configuration

```dart
final hftClient = WebSocketClient(
  url: Uri.parse('wss://hft-exchange.com/ws'),
  transport: IOTransport(),
  options: const WebSocketOptions.hft(),
);

// Equivalent to:
WebSocketOptions(
  pingInterval: Duration(seconds: 30),        // Reduced heartbeat
  initialBackoff: Duration(milliseconds: 100), // Fast reconnection
  maxBackoff: Duration(seconds: 5),           // Quick recovery
  protocol: MessageProtocol.binary,           // Binary protocol
  enableSequenceNumbers: true,                // Message ordering
  enableBatching: true,                       // High throughput
  batchSize: 20,                              // Batch size
  batchTimeout: Duration(microseconds: 100),  // Low latency
  useSyncHotPath: true,                       // Synchronous processing
);
```

### Connection with Authentication

```dart
// Native (dart:io) transports support headers.
await client.connect(headers: {
  'Authorization': 'Bearer ${yourAuthToken}',
  'X-API-Key': yourApiKey,
  'User-Agent': 'TradingTerminal/1.0.0',
});

// Browser HTMLTransport ignores headers (WebSocket API limitation).
// Prefer token query params or cookies for web auth.
```

### Server resubscribe after reconnect

Local topic listeners survive reconnect. If your server needs an explicit subscribe message, set:

```dart
WebSocketOptions(
  resubscribePayload: (topic) => {
    'type': 'subscribe',
    'topic': topic,
  },
)
```

## 📋 Message Protocol

The library supports two message protocols:

### JSON Protocol (Default)

**Pub/Sub Message:**
```json
{
  "topic": "market.AAPL",
  "payload": {
    "price": 150.25,
    "change": 2.5,
    "volume": 1000000
  }
}
```

**RPC Request** (auto-generated):
```json
{
  "cid": "auto-generated-id-123",
  "payload": {
    "type": "placeOrder",
    "symbol": "AAPL",
    "quantity": 100
  }
}
```

**RPC Response:**
```json
{
  "cid": "auto-generated-id-123",
  "payload": {
    "orderId": "order-456",
    "status": "filled"
  }
}
```

### Binary Protocol

Uses length-prefixed UTF-8 JSON frames:

`[type:1=0][length:4 BE][utf8 json payload]`

This is for lower framing overhead versus text WebSocket messages, not a compact binary schema. For MessagePack/Protobuf, serialize yourself and send `Uint8List` payloads.

## 🏗️ Architecture

```
WebSocketClient
├── ConnectionManager     # Connection lifecycle & reconnection
├── MessageRouter         # Pub/Sub & RPC routing
├── MessageQueue          # Batching & queuing
├── MetricsTracker        # Performance monitoring
├── HFTOptimizations      # HFT-specific features
└── Transport (Abstract)
    ├── IOTransport      # Native platforms
    └── HTMLTransport    # Web platforms
```

### Component Responsibilities

- **ConnectionManager**: Handles connection lifecycle, status tracking, and reconnection logic
- **MessageRouter**: Manages topic subscriptions and RPC request/response correlation
- **MessageQueue**: Implements message batching, queuing, and backpressure protection
- **MetricsTracker**: Real-time performance monitoring and health metrics
- **HFTOptimizations**: Message sequencing, synchronous processing, and HFT-specific features
- **Transport Layer**: Platform-specific WebSocket implementations

## 🚨 Error Handling

### Connection Errors

Automatic reconnection with exponential backoff:

```dart
client.onError.listen((error) {
  print('Connection error: $error');
  // Client will automatically attempt reconnection
});
```

### Send Errors

Messages are queued during disconnections:

```dart
try {
  await client.send(criticalMessage);
} catch (e) {
  // Message was queued for retry
  print('Queued for retry: $e');
}
```

### RPC Timeouts

Requests automatically timeout:

```dart
try {
  final result = await client.request(
    {'type': 'slowOperation'},
    timeout: Duration(seconds: 2),
  );
} catch (e) {
  if (e is TimeoutException) {
    print('Operation timed out');
  }
}
```

## 🧪 Testing

Create mock transports for testing:

```dart
class MockTransport implements Transport {
  final _onMessageCtrl = StreamController<dynamic>.broadcast();
  final _onDoneCtrl = StreamController<void>.broadcast();

  @override
  bool get isOpen => true;

  @override
  Stream<dynamic> get onMessage => _onMessageCtrl.stream;

  @override
  Stream<void> get onDone => _onDoneCtrl.stream;

  @override
  Future<void> connect(Uri url, {Map<String, String>? headers}) async {}

  @override
  Future<void> send(dynamic data) async {
    // Simulate server response
    _onMessageCtrl.add({'type': 'ack', 'data': data});
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    _onDoneCtrl.add(null);
  }
}
```

## Performance Notes

Internal micro-benchmarks are not checked into this repo. Measure in your environment before relying on throughput or latency claims. The sync hot path avoids `async` scheduling in the receive handler; it does not remove JSON parse cost or isolate hop latency.

## Limitations & Considerations

- **Queue Size**: Maximum 1000 messages in the offline send queue
- **Memory Usage**: RPC requests are held until response or timeout
- **Binary Protocol**: Length-prefixed UTF-8 JSON, not MessagePack/Protobuf
- **Platform Differences**: Web transport cannot set custom HTTP headers
- **Socket.IO adapter**: Vendor-oriented (`socketio_adapter.dart`); not a general Socket.IO client

## Examples

Use the Quick Start snippets above. Dedicated `example/` apps are not included in this package yet.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Ensure all tests pass (`dart test`)
5. Submit a pull request

## License

MIT License - see [LICENSE](LICENSE) file for details.

## Links

- [Dart WebSocket Guide](https://dart.dev/guides/libraries/web-sockets)
- [WebSocket RFC 6455](https://tools.ietf.org/html/rfc6455)
- [Package Documentation](https://pub.dev/packages/ws_client)
