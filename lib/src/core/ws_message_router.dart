import 'dart:async';
import 'dart:convert';

/// Handles message routing for pub/sub and RPC patterns.
/// This class manages topic subscriptions and RPC request/response correlation.
class MessageRouter {
  /// topic → controllers
  final Map<String, StreamController<dynamic>> _topics = {};

  /// Track subscribed topics for persistence across reconnections
  final Set<String> _subscribedTopics = {};

  /// pending RPC requests
  final Map<String, Completer<dynamic>> _rpc = {};

  /// Get all currently subscribed topics
  Set<String> get subscribedTopics => Set.unmodifiable(_subscribedTopics);

  /// Subscribe to a topic and return a stream of messages for that topic.
  ///
  /// [topic] The topic name to subscribe to
  /// Returns a broadcast stream that emits messages published to this topic
  Stream<T> subscribe<T>(String topic) {
    // Track subscription for persistence
    _subscribedTopics.add(topic);

    if (!_topics.containsKey(topic)) {
      _topics[topic] = StreamController<T>.broadcast();
    }
    return _topics[topic]!.stream.cast<T>();
  }

  /// Unsubscribe from a topic and clean up resources.
  ///
  /// [topic] The topic name to unsubscribe from
  Future<void> unsubscribe(String topic) async {
    _subscribedTopics.remove(topic);
    final ctrl = _topics[topic];
    if (ctrl != null) {
      await ctrl.close();
      _topics.remove(topic);
    }
  }

  /// Register an RPC request with a correlation ID.
  ///
  /// [correlationId] Unique identifier for the RPC request
  /// [timeout] How long to wait for the response before timing out
  /// Returns a Future that completes when the response arrives
  Future<T> registerRpcRequest<T>(String correlationId, Duration timeout) {
    final completer = Completer<T>();
    _rpc[correlationId] = completer;

    final Future<T> guarded = Future.microtask(
      () => completer.future,
    ).then((f) => f);

    return guarded.timeout(
      timeout,
      onTimeout: () {
        // Atomically remove and check if already completed
        final removed = _rpc.remove(correlationId);
        if (removed != null && !removed.isCompleted) {
          return Future.error(TimeoutException('RPC timeout'));
        }
        // If already completed, return the existing future
        return completer.future;
      },
    );
  }

  /// Route an incoming message to the appropriate handler.
  ///
  /// [rawMessage] The raw incoming message data
  /// [isReconnecting] Whether the client is currently reconnecting
  /// Returns true if the message was handled as an RPC response
  bool routeMessage(dynamic rawMessage, bool isReconnecting) {
    dynamic msg = rawMessage;

    // Parse JSON asynchronously to avoid blocking event loop
    if (rawMessage is String) {
      try {
        msg = jsonDecode(rawMessage);
      } catch (_) {
        // leave as string if parsing fails
        msg = rawMessage;
      }
    }

    // Handle pong responses for latency tracking (return false, not an RPC)
    if (msg is Map && msg['type'] == 'pong') {
      // Pong handling is done by the connection manager
      return false;
    }

    // RPC response by cid - always process immediately even during reconnect
    if (msg is Map && msg.containsKey('cid')) {
      final cid = msg['cid'] as String;
      final completer = _rpc.remove(cid);
      if (completer != null && !completer.isCompleted) {
        completer.complete(msg['payload']);
        return true; // This was an RPC response
      }
      return false;
    }

    // topic event - buffer during reconnect, process when connected
    if (msg is Map && msg.containsKey('topic')) {
      if (isReconnecting) {
        // Already buffered by connection manager, don't process yet
        return false;
      }

      final topic = msg['topic'] as String;
      final payload = msg['payload'];
      final ctrl = _topics[topic];
      if (ctrl != null && !ctrl.isClosed) {
        ctrl.add(payload);
        return false;
      }
    }

    return false; // Message not handled
  }

  /// Clean up all resources and complete pending RPCs with errors.
  ///
  /// [error] The error to complete pending RPCs with
  Future<void> dispose([dynamic error]) async {
    // Clean up topic subscriptions
    for (var ctrl in _topics.values) {
      try {
        await ctrl.close();
      } catch (_) {}
    }
    _topics.clear();
    _subscribedTopics.clear();

    // Complete any orphaned RPC completers
    for (var completer in _rpc.values) {
      if (!completer.isCompleted) {
        completer.completeError(error ?? Exception('MessageRouter disposed'));
      }
    }
    _rpc.clear();
  }

  /// Get the number of active subscriptions
  int get subscriptionCount => _topics.length;

  /// Get the number of pending RPC requests
  int get pendingRpcCount => _rpc.length;
}
