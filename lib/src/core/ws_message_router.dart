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
  Stream<T> subscribe<T>(String topic) {
    _subscribedTopics.add(topic);

    if (!_topics.containsKey(topic)) {
      _topics[topic] = StreamController<T>.broadcast();
    }
    return _topics[topic]!.stream.cast<T>();
  }

  /// Unsubscribe from a topic and clean up resources.
  Future<void> unsubscribe(String topic) async {
    _subscribedTopics.remove(topic);
    final ctrl = _topics[topic];
    if (ctrl != null) {
      await ctrl.close();
      _topics.remove(topic);
    }
  }

  /// Register an RPC request with a correlation ID.
  Future<T> registerRpcRequest<T>(String correlationId, Duration timeout) {
    final completer = Completer<T>();
    _rpc[correlationId] = completer;

    return completer.future.timeout(
      timeout,
      onTimeout: () {
        final removed = _rpc.remove(correlationId);
        if (removed != null && !removed.isCompleted) {
          removed.completeError(TimeoutException('RPC timeout'));
        }
        throw TimeoutException('RPC timeout');
      },
    );
  }

  /// Route an incoming message to the appropriate handler.
  ///
  /// Returns true if the message was handled as an RPC response.
  bool routeMessage(dynamic rawMessage) {
    dynamic msg = rawMessage;

    if (rawMessage is String) {
      try {
        msg = jsonDecode(rawMessage);
      } catch (_) {
        msg = rawMessage;
      }
    }

    if (msg is Map && msg['type'] == 'pong') {
      return false;
    }

    // RPC response by cid
    if (msg is Map && msg.containsKey('cid')) {
      final cid = msg['cid'] as String;
      final completer = _rpc.remove(cid);
      if (completer != null && !completer.isCompleted) {
        completer.complete(msg['payload']);
        return true;
      }
      return false;
    }

    // topic event
    if (msg is Map && msg.containsKey('topic')) {
      final topic = msg['topic'] as String;
      final payload = msg['payload'];
      final ctrl = _topics[topic];
      if (ctrl != null && !ctrl.isClosed) {
        ctrl.add(payload);
      }
      return false;
    }

    return false;
  }

  /// Clean up all resources and complete pending RPCs with errors.
  Future<void> dispose([dynamic error]) async {
    for (var ctrl in _topics.values) {
      try {
        await ctrl.close();
      } catch (_) {}
    }
    _topics.clear();
    _subscribedTopics.clear();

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
