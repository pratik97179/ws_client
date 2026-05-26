import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'ws_transport.dart';
import 'ws_types.dart';

/// Handles message queuing, batching, and sending with backpressure protection.
/// Supports both individual message sending and high-throughput batching for HFT use cases.
class MessageQueue {
  final Transport transport;
  final WebSocketOptions options;

  /// Send queue for messages when connection is not available
  final List<dynamic> _sendQueue = [];

  /// Maximum queue size before backpressure (default 1000)
  static const int _maxQueueSize = 1000;

  /// Lock to serialize queue flushing
  bool _isFlushing = false;

  /// Batch buffer for message batching (HFT)
  final List<Uint8List> _batchBuffer = [];

  /// Batch timer for timeout-based batching (HFT)
  Timer? _batchTimer;

  MessageQueue({required this.transport, required this.options});

  /// Send a message, either immediately or queue it if connection is unavailable.
  ///
  /// [data] The message data to send
  /// Returns a Future that completes when the message is sent or queued
  Future<void> send(dynamic data) async {
    if (!transport.isOpen) {
      // Enforce queue size limit
      if (_sendQueue.length >= _maxQueueSize) {
        throw Exception(
          'Send queue full ($_maxQueueSize messages). Connection not available.',
        );
      }
      // preserve original semantics: queue *raw* data
      _sendQueue.add(data);
      return Future.value();
    }

    // HFT: If batching enabled, add to batch buffer
    if (options.enableBatching) {
      _addToBatch(data);
      return Future.value();
    }

    // Send immediately
    await _sendMessage(data);
  }

  /// Flush the send queue atomically, with batching support (HFT).
  Future<void> flushQueue() async {
    // Prevent concurrent flushes
    if (_isFlushing) return;
    _isFlushing = true;

    try {
      final messagesToSend = <dynamic>[];

      // Atomically copy all messages from queue
      while (_sendQueue.isNotEmpty) {
        messagesToSend.add(_sendQueue.removeAt(0));
      }

      if (messagesToSend.isEmpty) return;

      // HFT: Batch messages if enabled
      if (options.enableBatching && messagesToSend.length > 1) {
        await _sendBatch(messagesToSend);
      } else {
        // Send messages individually
        for (final msg in messagesToSend) {
          if (!transport.isOpen) {
            // Re-queue remaining messages if connection closed
            _sendQueue.insertAll(
              0,
              messagesToSend.skip(messagesToSend.indexOf(msg)),
            );
            break;
          }

          await _sendMessage(msg);
        }
      }
    } finally {
      _isFlushing = false;
    }
  }

  /// Add message to batch buffer (HFT).
  void _addToBatch(dynamic data) {
    final serialized = _serialize(data);
    if (serialized is Uint8List) {
      _batchBuffer.add(serialized);
    } else if (serialized is String) {
      _batchBuffer.add(Uint8List.fromList(serialized.codeUnits));
    }

    // Send batch if full
    if (_batchBuffer.length >= options.batchSize) {
      _flushBatch();
    } else {
      // Start batch timer if not already started
      _batchTimer ??= Timer(options.batchTimeout, () {
        _flushBatch();
      });
    }
  }

  /// Flush batch buffer (HFT).
  Future<void> _flushBatch() async {
    _batchTimer?.cancel();
    _batchTimer = null;

    if (_batchBuffer.isEmpty) return;

    final batch = List<Uint8List>.from(_batchBuffer);
    _batchBuffer.clear();

    await _sendBatchFromBuffer(batch);
  }

  /// Send a batch of messages.
  Future<void> _sendBatch(List<dynamic> messages) async {
    if (!transport.isOpen) {
      // Re-queue all messages
      _sendQueue.insertAll(0, messages);
      return;
    }

    final serializedBatch = <Uint8List>[];
    for (final msg in messages) {
      final out = _serialize(msg);
      if (out is Uint8List) {
        serializedBatch.add(out);
      } else if (out is String) {
        serializedBatch.add(Uint8List.fromList(out.codeUnits));
      }
    }

    await _sendBatchFromBuffer(serializedBatch);
  }

  /// Send a batch of serialized messages.
  Future<void> _sendBatchFromBuffer(List<Uint8List> batch) async {
    try {
      // Combine into single batch
      final batchSize = batch.fold<int>(0, (sum, msg) => sum + msg.length + 4);
      final combined = Uint8List(batchSize);
      int offset = 0;

      for (final msg in batch) {
        // Write length (4 bytes)
        combined[offset++] = (msg.length >> 24) & 0xFF;
        combined[offset++] = (msg.length >> 16) & 0xFF;
        combined[offset++] = (msg.length >> 8) & 0xFF;
        combined[offset++] = msg.length & 0xFF;
        // Write message
        combined.setRange(offset, offset + msg.length, msg);
        offset += msg.length;
      }

      await transport.send(combined);
    } catch (e) {
      // Re-queue messages on failure
      for (final msg in batch.reversed) {
        if (_sendQueue.length < _maxQueueSize) {
          _sendQueue.insert(0, msg);
        }
      }
      rethrow;
    }
  }

  /// Send a single message.
  Future<void> _sendMessage(dynamic data) async {
    final out = _serialize(data);
    await transport.send(out);
  }

  /// Serialize message based on protocol (HFT-optimized).
  dynamic _serialize(dynamic message) {
    // If already binary, return as-is (zero-copy)
    if (message is Uint8List) return message;

    // If string and binary protocol, convert to bytes
    if (message is String && options.protocol == MessageProtocol.binary) {
      return Uint8List.fromList(message.codeUnits);
    }

    // JSON protocol
    if (options.protocol == MessageProtocol.json) {
      if (message is String) return message;
      try {
        return jsonEncode(message);
      } catch (_) {
        return message.toString();
      }
    }

    // Binary protocol - simple binary format
    return _serializeBinary(message);
  }

  /// Serialize to binary format (HFT-optimized).
  Uint8List _serializeBinary(dynamic message) {
    // Simple binary format: [type][length][data]
    // Type: 0=Map, 1=String, 2=Uint8List
    // This is a simplified binary format - for production HFT, use MessagePack/Protobuf

    if (message is Map) {
      // For now, fall back to JSON encoding for Maps in binary mode
      // In production, implement proper binary serialization
      final jsonStr = jsonEncode(message);
      return Uint8List.fromList(jsonStr.codeUnits);
    }

    if (message is String) {
      return Uint8List.fromList(message.codeUnits);
    }

    if (message is Uint8List) {
      return message; // Zero-copy
    }

    // Fallback
    return Uint8List.fromList(message.toString().codeUnits);
  }

  /// Get the current queue size.
  int get queueSize => _sendQueue.length;

  /// Get the current batch buffer size.
  int get batchBufferSize => _batchBuffer.length;

  /// Check if the queue is full.
  bool get isQueueFull => _sendQueue.length >= _maxQueueSize;

  /// Clear all queued messages (useful for cleanup).
  void clear() {
    _sendQueue.clear();
    _batchBuffer.clear();
    _batchTimer?.cancel();
    _batchTimer = null;
  }

  /// Dispose of the message queue and clean up resources.
  Future<void> dispose() async {
    clear();
  }
}
