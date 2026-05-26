import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'ws_hft_handler.dart';
import 'ws_message_queue.dart';
import 'ws_message_router.dart';
import 'ws_metrics_tracker.dart';
import 'ws_status.dart';
import 'ws_transport.dart';
import 'ws_types.dart';

/// A robust WebSocket client with automatic reconnection, pub/sub messaging,
/// and RPC support. Optimized for both general use and high-frequency trading scenarios.
class WebSocketClient {
  final Uri url;
  final Transport transport;
  final WebSocketOptions options;

  StreamSubscription? _msgSub;
  StreamSubscription? _doneSub;

  ConnectionStatus _status = ConnectionStatus.disconnected;
  final _statusCtrl = StreamController<ConnectionStatus>.broadcast();

  /// Stream of connection status changes.
  Stream<ConnectionStatus> get onStatusChanged => _statusCtrl.stream;

  /// Current connection status.
  ConnectionStatus get status => _status;

  final _errorCtrl = StreamController<dynamic>.broadcast();

  /// Stream of connection errors.
  Stream<dynamic> get onError => _errorCtrl.stream;

  Timer? _pingTimer;
  bool _manualClose = false;

  Completer<void>? _connectionLock;
  final List<dynamic> _reconnectBuffer = [];
  Completer<void>? _reconnectCompleter;
  Map<String, String>? _connectionHeaders;
  bool _isReconnecting = false;

  final Random _random = Random();

  late final MessageRouter _messageRouter;
  late final MetricsTracker _metricsTracker;
  late final MessageQueue _messageQueue;
  late final HFTOptimizations _hftOptimizations;

  /// Stream of connection metrics updates.
  Stream<ConnectionMetrics> get onMetrics => _metricsTracker.onMetrics;

  /// Current connection metrics.
  ConnectionMetrics get metrics => _metricsTracker.currentMetrics;

  /// Sequence gap information for HFT.
  /// Returns the expected sequence number and last received sequence.
  ({int expected, int? lastReceived, bool hasGap}) get sequenceInfo =>
      _hftOptimizations.sequenceInfo;

  WebSocketClient({
    required this.url,
    required this.transport,
    this.options = const WebSocketOptions(),
  }) {
    _messageRouter = MessageRouter();
    _metricsTracker = MetricsTracker();
    _messageQueue = MessageQueue(transport: transport, options: options);
    _hftOptimizations = HFTOptimizations(options);
  }

  void _setStatus(ConnectionStatus s) {
    _status = s;
    if (!_statusCtrl.isClosed) _statusCtrl.add(s);
  }

  Future<void> connect({Map<String, String>? headers}) async {
    while (_connectionLock != null) {
      await _connectionLock!.future;
    }

    if (_status == ConnectionStatus.connected) {
      return;
    }

    if (_status == ConnectionStatus.connecting) {
      await _connectionLock?.future;
      return;
    }

    _connectionLock = Completer<void>();
    _manualClose = false;
    _connectionHeaders = headers;

    try {
      _setStatus(ConnectionStatus.connecting);

      await transport.connect(url, headers: headers);
      await _bindTransport();

      if (!transport.isOpen) {
        throw Exception('Transport connected but not open');
      }

      _setStatus(ConnectionStatus.connected);
      _isReconnecting = false;
      await _messageQueue.flushQueue();
      _startPing();
      _metricsTracker.startTracking();
      _reconnectSubscriptions();

      _reconnectBuffer.clear();
    } catch (e) {
      _setStatus(ConnectionStatus.disconnected);
      rethrow;
    } finally {
      final lock = _connectionLock;
      _connectionLock = null;
      lock?.complete();
    }
  }

  Future<void> _bindTransport() async {
    await _msgSub?.cancel();
    await _doneSub?.cancel();

    _msgSub = transport.onMessage.listen(
      (m) {
        int? messageSize;
        if (m is String) {
          messageSize = m.length;
        } else if (m is List<int>) {
          messageSize = m.length;
        } else if (m is Uint8List) {
          messageSize = m.length;
        }
        _metricsTracker.recordMessageReceived(messageSize);

        if (options.useSyncHotPath) {
          _handleIncomingSync(m);
        } else {
          _handleIncomingAsync(m);
        }
      },
      onError: (e) {
        _reportError(e);
      },
    );

    _doneSub = transport.onDone.listen((_) {
      if (_manualClose) {
        _setStatus(ConnectionStatus.closed);
      } else {
        _handleDisconnect();
      }
    }, onError: (_) {});

    await _processReconnectBuffer();
  }

  /// Processes incoming messages asynchronously to avoid blocking event loop.
  Future<void> _handleIncomingAsync(dynamic raw) async {
    try {
      await _handleIncoming(raw);
    } catch (e) {
      // Ignore parsing errors to prevent connection crashes
    }
  }

  /// Processes buffered messages from reconnection.
  Future<void> _processReconnectBuffer() async {
    if (_reconnectBuffer.isEmpty) return;

    final buffer = List<dynamic>.from(_reconnectBuffer);
    _reconnectBuffer.clear();

    for (final raw in buffer) {
      try {
        dynamic msg = raw;
        if (raw is String) {
          try {
            await Future.microtask(() {
              msg = jsonDecode(raw);
            });
          } catch (_) {
            msg = raw;
          }
        }

        if (msg is Map && msg.containsKey('topic')) {
          _messageRouter.routeMessage(msg, false);
        }
      } catch (_) {}
    }
  }

  Future<void> _handleDisconnect() async {
    if (_manualClose) {
      _setStatus(ConnectionStatus.closed);
      return;
    }

    if (_reconnectCompleter != null) {
      return;
    }

    _reconnectCompleter = Completer<void>();
    _setStatus(ConnectionStatus.reconnecting);
    _isReconnecting = true;
    _metricsTracker.recordReconnection();
    _metricsTracker.stopTracking();

    try {
      await _retryLoop();
    } finally {
      final completer = _reconnectCompleter;
      _reconnectCompleter = null;
      completer?.complete();
    }
  }

  Future<void> _retryLoop() async {
    var backoff = options.initialBackoff;
    while (!_manualClose && !transport.isOpen) {
      await Future.delayed(backoff);

      if (transport.isOpen) {
        return;
      }

      try {
        await transport.connect(url, headers: _connectionHeaders);
        await _bindTransport();

        if (!transport.isOpen) {
          continue;
        }

        _setStatus(ConnectionStatus.connected);
        _isReconnecting = false;
        await _messageQueue.flushQueue();
        _startPing();
        _metricsTracker.startTracking();
        _reconnectSubscriptions();
        return;
      } catch (_) {
        // Ignore connection errors and retry with backoff
      }

      final next = backoff * 2;
      backoff = next <= options.maxBackoff ? next : options.maxBackoff;
    }

    _isReconnecting = false;
  }

  void _startPing() {
    _pingTimer?.cancel();
    if (options.pingInterval == Duration.zero) return;

    _pingTimer = Timer.periodic(options.pingInterval, (_) {
      if (!transport.isOpen) return;

      final pingId = _generateCid();
      final pingTime = DateTime.now();
      _metricsTracker.recordPingSent(pingId);

      final pingMessage = {
        'type': 'ping',
        'ts': pingTime.toIso8601String(),
        'id': pingId,
      };

      _messageQueue.send(pingMessage).catchError((e) {
        _reportError(e);
      });
    });
  }

  /// Handles incoming message with synchronous hot path for HFT.
  void _handleIncomingSync(dynamic raw) {
    final msg = _hftOptimizations.deserializeSync(raw);
    _processIncomingMessage(msg, raw);
  }

  /// Handles incoming message with async path for compatibility.
  Future<void> _handleIncoming(dynamic raw) async {
    if (raw is String) {
      try {
        final parsed = jsonDecode(raw);
        if (parsed is Map && parsed['type'] == 'pong') {
          _handlePong(Map<String, dynamic>.from(parsed));
          return;
        }
      } catch (_) {}
    }

    if (options.useSyncHotPath) {
      _handleIncomingSync(raw);
      return;
    }

    dynamic msg;
    if (raw is String) {
      try {
        msg = jsonDecode(raw);
      } catch (_) {
        msg = raw;
      }
    } else {
      msg = _hftOptimizations.deserializeSync(raw);
    }

    await _processIncomingMessageAsync(msg, raw);
  }

  /// Processes incoming message synchronously for HFT.
  void _processIncomingMessage(dynamic msg, dynamic raw) {
    _hftOptimizations.processWithSequence(msg, () {
      _messageRouter.routeMessage(msg, _isReconnecting);
    });
  }

  /// Processes incoming message asynchronously for compatibility.
  Future<void> _processIncomingMessageAsync(dynamic msg, dynamic raw) async {
    _processIncomingMessage(msg, raw);
  }

  /// Handles pong responses for latency tracking.
  void _handlePong(Map<String, dynamic> msg) {
    if (msg.containsKey('id')) {
      final pingId = msg['id'] as String;
      _metricsTracker.recordPongReceived(pingId);
    }
  }

  Future<void> send(dynamic data) async {
    if (options.enableSequenceNumbers && data is Map) {
      data = _hftOptimizations.addSequenceNumber(
        Map<String, dynamic>.from(data),
      );
    }

    _metricsTracker.recordMessageSent();

    try {
      await _messageQueue.send(data);
    } catch (e) {
      _reportError(e);
      rethrow;
    }
  }

  Stream<T> subscribe<T>(String topic) {
    return _messageRouter.subscribe<T>(topic);
  }

  /// Unsubscribes from a topic.
  Future<void> unsubscribe(String topic) async {
    await _messageRouter.unsubscribe(topic);
  }

  Future<T> request<T>(
    dynamic payload, {
    Duration timeout = const Duration(seconds: 10),
  }) {
    final id = _generateCid();

    final future = _messageRouter.registerRpcRequest<T>(id, timeout);

    send({'cid': id, 'payload': payload}).catchError((error) {
      return Future.error(error);
    });

    return future;
  }

  Future<void> close() async {
    _manualClose = true;
    _pingTimer?.cancel();
    await transport.close();
    _setStatus(ConnectionStatus.closed);
  }

  void _reportError(dynamic error) {
    _metricsTracker.recordError(error);

    if (!_errorCtrl.isClosed) {
      _errorCtrl.add(error);
    }
  }

  void _reconnectSubscriptions() {}

  Future<void> dispose() async {
    await close();
    await _msgSub?.cancel();
    await _doneSub?.cancel();
    _msgSub = null;
    _doneSub = null;

    await _messageRouter.dispose();
    await _metricsTracker.dispose();
    await _messageQueue.dispose();
    _hftOptimizations.dispose();

    if (!_statusCtrl.isClosed) _statusCtrl.close();
    if (!_errorCtrl.isClosed) _errorCtrl.close();
  }

  String _generateCid() {
    final ts = DateTime.now().microsecondsSinceEpoch.toString();
    final r = _random.nextInt(1 << 32).toRadixString(16);
    return '$ts-$r';
  }
}
