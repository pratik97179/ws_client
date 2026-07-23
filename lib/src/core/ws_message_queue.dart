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
  Future<void> send(dynamic data) async {
    if (!transport.isOpen) {
      if (_sendQueue.length >= _maxQueueSize) {
        throw Exception(
          'Send queue full ($_maxQueueSize messages). Connection not available.',
        );
      }
      _sendQueue.add(data);
      return;
    }

    if (options.enableBatching) {
      _addToBatch(data);
      return;
    }

    await _sendMessage(data);
  }

  /// Flush the send queue atomically, with batching support (HFT).
  Future<void> flushQueue() async {
    if (_isFlushing) return;
    _isFlushing = true;

    try {
      final messagesToSend = <dynamic>[];

      while (_sendQueue.isNotEmpty) {
        messagesToSend.add(_sendQueue.removeAt(0));
      }

      if (messagesToSend.isEmpty) return;

      if (options.enableBatching && messagesToSend.length > 1) {
        await _sendBatch(messagesToSend);
      } else {
        for (var i = 0; i < messagesToSend.length; i++) {
          if (!transport.isOpen) {
            _sendQueue.insertAll(0, messagesToSend.sublist(i));
            break;
          }
          await _sendMessage(messagesToSend[i]);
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
      _batchBuffer.add(Uint8List.fromList(utf8.encode(serialized)));
    }

    if (_batchBuffer.length >= options.batchSize) {
      _flushBatch();
    } else {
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
      _sendQueue.insertAll(0, messages);
      return;
    }

    final serializedBatch = <Uint8List>[];
    for (final msg in messages) {
      final out = _serialize(msg);
      if (out is Uint8List) {
        serializedBatch.add(out);
      } else if (out is String) {
        serializedBatch.add(Uint8List.fromList(utf8.encode(out)));
      }
    }

    await _sendBatchFromBuffer(serializedBatch);
  }

  /// Send a batch of serialized messages as length-prefixed frames.
  Future<void> _sendBatchFromBuffer(List<Uint8List> batch) async {
    try {
      final batchSize = batch.fold<int>(0, (sum, msg) => sum + msg.length + 4);
      final combined = Uint8List(batchSize);
      int offset = 0;

      for (final msg in batch) {
        combined[offset++] = (msg.length >> 24) & 0xFF;
        combined[offset++] = (msg.length >> 16) & 0xFF;
        combined[offset++] = (msg.length >> 8) & 0xFF;
        combined[offset++] = msg.length & 0xFF;
        combined.setRange(offset, offset + msg.length, msg);
        offset += msg.length;
      }

      await transport.send(combined);
    } catch (e) {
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

  /// Serialize message based on protocol.
  dynamic _serialize(dynamic message) {
    if (message is Uint8List) return message;

    if (message is String && options.protocol == MessageProtocol.binary) {
      return _frameBinaryJson(message);
    }

    if (options.protocol == MessageProtocol.json) {
      if (message is String) return message;
      try {
        return jsonEncode(message);
      } catch (_) {
        return message.toString();
      }
    }

    return _serializeBinary(message);
  }

  /// Serialize to length-prefixed UTF-8 JSON binary frames.
  ///
  /// Frame: `[type:1=JSON][length:4 BE][utf8 payload]`.
  Uint8List _serializeBinary(dynamic message) {
    late final String jsonStr;
    if (message is String) {
      jsonStr = message;
    } else {
      try {
        jsonStr = jsonEncode(message);
      } catch (_) {
        jsonStr = message.toString();
      }
    }
    return _frameBinaryJson(jsonStr);
  }

  Uint8List _frameBinaryJson(String jsonStr) {
    final bytes = utf8.encode(jsonStr);
    final out = Uint8List(5 + bytes.length);
    out[0] = 0; // JSON type
    out[1] = (bytes.length >> 24) & 0xFF;
    out[2] = (bytes.length >> 16) & 0xFF;
    out[3] = (bytes.length >> 8) & 0xFF;
    out[4] = bytes.length & 0xFF;
    out.setRange(5, 5 + bytes.length, bytes);
    return out;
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
