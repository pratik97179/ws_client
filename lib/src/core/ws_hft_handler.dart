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
  ///
  /// [message] The message to add sequencing to
  /// Returns the message with sequence number added if sequencing is enabled
  Map<String, dynamic> addSequenceNumber(Map<String, dynamic> message) {
    if (options.enableSequenceNumbers) {
      message['seq'] = ++_sequenceNumber;
    }
    return message;
  }

  /// Processes incoming message with sequence checking for HFT.
  ///
  /// [rawMessage] The raw incoming message.
  /// [process] Function to call when the message should be processed.
  void processWithSequence(dynamic rawMessage, Function() process) {
    if (!options.enableSequenceNumbers) {
      process();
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

    final seq = msg is Map<String, dynamic> ? msg['seq'] as int? : null;
    if (seq == null) {
      process();
      return;
    }

    if (seq == _expectedSequenceNumber) {
      process();
      _expectedSequenceNumber++;
      _lastReceivedSequence = seq;

      _processOutOfOrderBuffer();
    } else if (seq > _expectedSequenceNumber) {
      if (_outOfOrderBuffer.length < _maxOutOfOrderBufferSize) {
        _outOfOrderBuffer[seq] = msg;
      }
    } else {}
  }

  /// Processes buffered out-of-order messages for HFT.
  void _processOutOfOrderBuffer() {
    while (_outOfOrderBuffer.containsKey(_expectedSequenceNumber)) {
      _outOfOrderBuffer.remove(_expectedSequenceNumber);
      _expectedSequenceNumber++;
      _lastReceivedSequence = _expectedSequenceNumber - 1;
    }
  }

  /// Deserializes message synchronously for HFT hot path.
  ///
  /// [raw] The raw message data.
  /// Returns the deserialized message.
  dynamic deserializeSync(dynamic raw) {
    if (options.protocol == MessageProtocol.binary) {
      if (raw is Uint8List) {
        return _deserializeBinary(raw);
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

  /// Deserializes from binary format for HFT.
  dynamic _deserializeBinary(Uint8List data) {
    try {
      final str = String.fromCharCodes(data);
      return jsonDecode(str);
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
    _expectedSequenceNumber = 0;
    _outOfOrderBuffer.clear();
    _lastReceivedSequence = null;
  }

  /// Clean up resources.
  void dispose() {
    _outOfOrderBuffer.clear();
  }
}
