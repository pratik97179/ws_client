import 'dart:async';

import 'ws_types.dart';

/// Tracks connection quality metrics for monitoring and observability.
/// Provides real-time metrics about connection health, throughput, and latency.
class MetricsTracker {
  /// Current metrics
  ConnectionMetrics _currentMetrics = const ConnectionMetrics();

  /// Message count for throughput calculation
  int _messagesReceived = 0;
  int _messagesSent = 0;
  DateTime? _connectedSince;
  int _reconnectionCount = 0;

  /// Throughput calculation window
  DateTime? _metricsWindowStart;
  int _messagesInWindow = 0;
  int _bytesInWindow = 0;

  /// Ping timestamps for latency calculation
  final Map<String, DateTime> _pingTimestamps = {};

  /// Metrics update timer
  Timer? _metricsTimer;

  /// Stream controller for metrics updates
  final _metricsCtrl = StreamController<ConnectionMetrics>.broadcast();

  /// Stream of metrics updates
  Stream<ConnectionMetrics> get onMetrics => _metricsCtrl.stream;

  /// Current connection metrics
  ConnectionMetrics get currentMetrics => _currentMetrics;

  /// Start tracking metrics when connection is established.
  void startTracking() {
    _connectedSince = DateTime.now();
    _metricsWindowStart = DateTime.now();
    _messagesInWindow = 0;
    _bytesInWindow = 0;

    // Update metrics every second
    _metricsTimer?.cancel();
    _metricsTimer = Timer.periodic(const Duration(seconds: 1), (_) {
      _updateMetrics();
    });
  }

  /// Stop tracking metrics when connection is lost.
  void stopTracking() {
    _metricsTimer?.cancel();
    _metricsTimer = null;
    _connectedSince = null;
    _updateMetrics(); // Final update
  }

  /// Record a message being sent.
  ///
  /// [messageSize] The size of the message in bytes (optional)
  void recordMessageSent([int? messageSize]) {
    _messagesSent++;
    if (messageSize != null) {
      _messagesInWindow++;
      _bytesInWindow += messageSize;
    }
  }

  /// Record a message being received.
  ///
  /// [messageSize] The size of the message in bytes (optional)
  void recordMessageReceived([int? messageSize]) {
    _messagesReceived++;
    if (messageSize != null) {
      _messagesInWindow++;
      _bytesInWindow += messageSize;
    }
  }

  /// Record a ping being sent for latency tracking.
  ///
  /// [pingId] Unique identifier for the ping
  void recordPingSent(String pingId) {
    _pingTimestamps[pingId] = DateTime.now();
  }

  /// Record a pong being received and calculate latency.
  ///
  /// [pingId] The ping ID that this pong corresponds to
  void recordPongReceived(String pingId) {
    final pingTime = _pingTimestamps.remove(pingId);
    if (pingTime != null) {
      // Latency will be calculated in the next metrics update
    }
  }

  /// Record a reconnection attempt.
  void recordReconnection() {
    _reconnectionCount++;
  }

  /// Record an error for metrics tracking.
  ///
  /// [error] The error that occurred
  void recordError(dynamic error) {
    final errorMsg = error.toString();
    _currentMetrics = ConnectionMetrics(
      latencyMs: _currentMetrics.latencyMs,
      messagesPerSecond: _currentMetrics.messagesPerSecond,
      bytesPerSecond: _currentMetrics.bytesPerSecond,
      totalMessagesReceived: _currentMetrics.totalMessagesReceived,
      totalMessagesSent: _currentMetrics.totalMessagesSent,
      reconnectionCount: _currentMetrics.reconnectionCount,
      connectedSince: _currentMetrics.connectedSince,
      lastError: errorMsg,
    );
  }

  /// Update metrics calculation (called periodically).
  void _updateMetrics() {
    final now = DateTime.now();
    double messagesPerSecond = 0.0;
    double bytesPerSecond = 0.0;

    if (_metricsWindowStart != null) {
      final windowDuration = now
          .difference(_metricsWindowStart!)
          .inMilliseconds;
      if (windowDuration > 0) {
        messagesPerSecond = (_messagesInWindow / windowDuration) * 1000.0;
        bytesPerSecond = (_bytesInWindow / windowDuration) * 1000.0;
      }
    }

    // Reset window
    _metricsWindowStart = now;
    _messagesInWindow = 0;
    _bytesInWindow = 0;

    // Calculate latency from ping/pong
    int? latencyMs;
    if (_pingTimestamps.isNotEmpty) {
      // Get average of recent pings (simple approach)
      final recentPings = _pingTimestamps.values.toList()
        ..sort((a, b) => b.compareTo(a));
      if (recentPings.isNotEmpty) {
        final oldestPing = recentPings.last;
        latencyMs = now.difference(oldestPing).inMilliseconds;
      }
    }

    _currentMetrics = ConnectionMetrics(
      latencyMs: latencyMs,
      messagesPerSecond: messagesPerSecond,
      bytesPerSecond: bytesPerSecond,
      totalMessagesReceived: _messagesReceived,
      totalMessagesSent: _messagesSent,
      reconnectionCount: _reconnectionCount,
      connectedSince: _connectedSince,
      lastError: _currentMetrics.lastError,
    );

    if (!_metricsCtrl.isClosed) {
      _metricsCtrl.add(_currentMetrics);
    }
  }

  /// Reset metrics (useful for testing or when starting fresh).
  void reset() {
    _currentMetrics = const ConnectionMetrics();
    _messagesReceived = 0;
    _messagesSent = 0;
    _connectedSince = null;
    _reconnectionCount = 0;
    _metricsWindowStart = null;
    _messagesInWindow = 0;
    _bytesInWindow = 0;
    _pingTimestamps.clear();
  }

  /// Dispose of the metrics tracker and clean up resources.
  Future<void> dispose() async {
    _metricsTimer?.cancel();
    _metricsTimer = null;
    if (!_metricsCtrl.isClosed) {
      await _metricsCtrl.close();
    }
  }

  /// Get metrics summary as a map (useful for logging/debugging).
  Map<String, dynamic> getMetricsSummary() {
    return {
      'latencyMs': _currentMetrics.latencyMs,
      'messagesPerSecond': _currentMetrics.messagesPerSecond,
      'bytesPerSecond': _currentMetrics.bytesPerSecond,
      'totalMessagesReceived': _currentMetrics.totalMessagesReceived,
      'totalMessagesSent': _currentMetrics.totalMessagesSent,
      'reconnectionCount': _currentMetrics.reconnectionCount,
      'connectedSince': _currentMetrics.connectedSince?.toIso8601String(),
      'lastError': _currentMetrics.lastError,
      'pendingPings': _pingTimestamps.length,
    };
  }
}
