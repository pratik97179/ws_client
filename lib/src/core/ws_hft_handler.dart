import 'dart:convert';
import 'dart:typed_data';

import 'ws_types.dart';

/// Handles High-Frequency Trading (HFT) optimizations including message sequencing,
/// out-of-order message handling, and synchronous hot paths for low-latency scenarios.
class HFTOptimizations {
  final WebSocketOptions options;

  int _sequenceNumber = 0;
  int _expectedSequenceNumber = 1;
  final Map<int, dynamic> _outOfOrderBuffer = <int, dynamic>{};
  static const int _maxOutOfOrderBufferSize = 1000;
  int? _lastReceivedSequence;

  HFTOptimizations(this.options);

  /// Get sequence gap information.
  ///
  /// Returns a record containing expected sequence number, last received sequence,
  /// and whether there's a gap in the sequence.
  ({int expected, int? lastReceived, bool hasGap}) get sequenceInfo {
    if (!options.enableSequenceNumbers) {
      return (expected: 0, lastReceived: null, hasGap: false);
    }
    final gap =
        _outOfOrderBuffer.isNotEmpty ||
        (_lastReceivedSequence != null &&
            _expectedSequenceNumber > (_lastReceivedSequence! + 1));
    return (
      expected: _expectedSequenceNumber,
      lastReceived: _lastReceivedSequence,
      hasGap: gap,
    );
  }

  /// Add sequence number to outgoing message (HFT).
  Map<String, dynamic> addSequenceNumber(Map<String, dynamic> message) {
    if (options.enableSequenceNumbers) {
      message['seq'] = ++_sequenceNumber;
    }
    return message;
  }

  /// Processes incoming message with sequence checking for HFT.
  ///
  /// [process] is invoked for each message in order (including previously
  /// buffered out-of-order messages once the gap is filled).
  void processWithSequence(
    dynamic rawMessage,
    void Function(dynamic message) process,
  ) {
    if (!options.enableSequenceNumbers) {
      process(rawMessage);
      return;
    }

    dynamic msg = rawMessage;
    if (rawMessage is String) {
      try {
        msg = jsonDecode(rawMessage);
      } catch (_) {
        msg = rawMessage;
      }
    }

    final seq = msg is Map ? msg['seq'] as int? : null;
    if (seq == null) {
      process(msg);
      return;
    }

    if (seq == _expectedSequenceNumber) {
      process(msg);
      _expectedSequenceNumber++;
      _lastReceivedSequence = seq;
      _drainOutOfOrderBuffer(process);
    } else if (seq > _expectedSequenceNumber) {
      if (_outOfOrderBuffer.length < _maxOutOfOrderBufferSize) {
        _outOfOrderBuffer[seq] = msg;
      }
    }
    // seq < expected: duplicate or late; drop
  }

  /// Delivers buffered messages that are now contiguous with the expected seq.
  void _drainOutOfOrderBuffer(void Function(dynamic message) process) {
    while (_outOfOrderBuffer.containsKey(_expectedSequenceNumber)) {
      final buffered = _outOfOrderBuffer.remove(_expectedSequenceNumber)!;
      process(buffered);
      _lastReceivedSequence = _expectedSequenceNumber;
      _expectedSequenceNumber++;
    }
  }

  /// Deserializes message synchronously for HFT hot path.
  dynamic deserializeSync(dynamic raw) {
    if (options.protocol == MessageProtocol.binary) {
      if (raw is Uint8List) {
        return _deserializeBinary(raw);
      }
      if (raw is List<int>) {
        return _deserializeBinary(Uint8List.fromList(raw));
      }
      if (raw is String) {
        try {
          return jsonDecode(raw);
        } catch (_) {
          return raw;
        }
      }
      return raw;
    }

    if (raw is String) {
      try {
        return jsonDecode(raw);
      } catch (_) {
        return raw;
      }
    }

    return raw;
  }

  /// Deserializes length-prefixed UTF-8 JSON binary frames.
  ///
  /// Frame: `[type:1][length:4 BE][payload]`. Type `0` = JSON.
  /// Falls back to treating the whole buffer as UTF-8 JSON for compatibility.
  dynamic _deserializeBinary(Uint8List data) {
    if (data.length >= 5 && data[0] == 0) {
      final len =
          (data[1] << 24) | (data[2] << 16) | (data[3] << 8) | data[4];
      if (len >= 0 && 5 + len <= data.length) {
        try {
          final str = utf8.decode(data.sublist(5, 5 + len));
          return jsonDecode(str);
        } catch (_) {
          // fall through
        }
      }
    }

    try {
      return jsonDecode(utf8.decode(data));
    } catch (_) {
      return data;
    }
  }

  /// Checks if HFT optimizations are enabled.
  bool get isHFTEnabled =>
      options.enableSequenceNumbers ||
      options.enableBatching ||
      options.useSyncHotPath;

  /// Get current HFT statistics.
  Map<String, dynamic> getHFTStats() {
    return {
      'sequenceEnabled': options.enableSequenceNumbers,
      'batchingEnabled': options.enableBatching,
      'syncHotPathEnabled': options.useSyncHotPath,
      'currentSequenceNumber': _sequenceNumber,
      'expectedSequenceNumber': _expectedSequenceNumber,
      'lastReceivedSequence': _lastReceivedSequence,
      'outOfOrderBufferSize': _outOfOrderBuffer.length,
      'sequenceGap': sequenceInfo.hasGap,
    };
  }

  /// Reset HFT state (useful for testing or reconnection).
  void reset() {
    _sequenceNumber = 0;
    _expectedSequenceNumber = 1;
    _outOfOrderBuffer.clear();
    _lastReceivedSequence = null;
  }

  /// Clean up resources.
  void dispose() {
    _outOfOrderBuffer.clear();
  }
}
