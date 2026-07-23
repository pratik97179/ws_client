/// Protocol type for message serialization.
enum MessageProtocol {
  /// JSON text protocol (default, compatible)
  json,

  /// Binary protocol optimized for HFT (lower latency, higher throughput)
  binary,
}

/// Options for WebSocket connection configuration.
class WebSocketOptions {
  /// Ping interval to keep connection alive. Set to Duration.zero to disable.
  final Duration pingInterval;

  /// Reconnect strategy initial backoff duration.
  final Duration initialBackoff;
  /// Reconnect strategy maximum backoff duration.
  final Duration maxBackoff;

  /// Message protocol to use
  final MessageProtocol protocol;

  /// Enable message sequence numbers for ordering guarantees (HFT)
  final bool enableSequenceNumbers;

  /// Enable message batching for higher throughput (HFT)
  final bool enableBatching;

  /// Batch size for message batching (HFT)
  final int batchSize;

  /// Batch timeout - send batch even if not full (HFT)
  final Duration batchTimeout;

  /// Use synchronous hot path for message processing (HFT)
  /// WARNING: Only use if you don't need async operations in message handlers
  final bool useSyncHotPath;

  /// Optional builder for server-side resubscribe messages after reconnect.
  ///
  /// Local topic streams already survive reconnect. When this is set, the client
  /// sends `resubscribePayload(topic)` for each subscribed topic after the
  /// transport is connected again. Leave null if the server does not require
  /// explicit resubscribe messages.
  final dynamic Function(String topic)? resubscribePayload;

  const WebSocketOptions({
    this.pingInterval = const Duration(seconds: 15),
    this.initialBackoff = const Duration(seconds: 1),
    this.maxBackoff = const Duration(seconds: 30),
    this.protocol = MessageProtocol.json,
    this.enableSequenceNumbers = false,
    this.enableBatching = false,
    this.batchSize = 10,
    this.batchTimeout = const Duration(milliseconds: 1),
    this.useSyncHotPath = false,
    this.resubscribePayload,
  });

  /// Creates HFT-optimized options for high-frequency trading scenarios.
  ///
  /// Binary protocol uses length-prefixed UTF-8 JSON frames (not MessagePack).
  const WebSocketOptions.hft({
    this.pingInterval = const Duration(seconds: 30),
    this.initialBackoff = const Duration(milliseconds: 100),
    this.maxBackoff = const Duration(seconds: 5),
    this.protocol = MessageProtocol.binary,
    this.enableSequenceNumbers = true,
    this.enableBatching = true,
    this.batchSize = 20,
    this.batchTimeout = const Duration(microseconds: 100),
    this.useSyncHotPath = true,
    this.resubscribePayload,
  });
}

/// Connection quality metrics for monitoring.
class ConnectionMetrics {
  /// Round-trip time in milliseconds (from last ping/pong)
  final int? latencyMs;

  /// Messages received per second
  final double messagesPerSecond;

  /// Bytes received per second
  final double bytesPerSecond;

  /// Total messages received
  final int totalMessagesReceived;

  /// Total messages sent
  final int totalMessagesSent;

  /// Total reconnection count
  final int reconnectionCount;

  /// Time connected (null if disconnected)
  final DateTime? connectedSince;

  /// Last error message (if any)
  final String? lastError;

  const ConnectionMetrics({
    this.latencyMs,
    this.messagesPerSecond = 0.0,
    this.bytesPerSecond = 0.0,
    this.totalMessagesReceived = 0,
    this.totalMessagesSent = 0,
    this.reconnectionCount = 0,
    this.connectedSince,
    this.lastError,
  });
}

/// Message envelope structure for WebSocket messages.
///
/// This class represents the standard message format:
/// - `topic`: For pub/sub messages
/// - `payload`: The actual message data
/// - `cid`: Correlation ID for RPC requests/responses
/// - `seq`: Sequence number for ordering guarantees (HFT)
///
/// While the WebSocketClient handles message parsing internally,
/// this class can be used for type-safe message construction when needed.
class WsMessage {
  final String? topic;
  final dynamic payload;
  final String? cid;
  /// Sequence number for ordering guarantees (HFT).
  final int? seq;

  WsMessage({this.topic, this.payload, this.cid, this.seq});

  factory WsMessage.fromJson(Map<String, dynamic> json) {
    return WsMessage(
      topic: json['topic'],
      payload: json['payload'],
      cid: json['cid'],
      seq: json['seq'] as int?,
    );
  }

  Map<String, dynamic> toJson() => {
    if (topic != null) 'topic': topic,
    'payload': payload,
    if (cid != null) 'cid': cid,
    if (seq != null) 'seq': seq,
  };
}
