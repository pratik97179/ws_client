import 'dart:async';
import 'dart:convert';
import 'dart:io';

import '../core/ws_transport.dart';

/// Socket.IO transport adapter for Symphony Fintech market data API.
/// Bridges the gap between pure WebSocket and Socket.IO protocol (EIO4).
class SocketIOTransport implements Transport {
  WebSocket? _socket;
  final _msgCtrl = StreamController<dynamic>.broadcast();
  final _doneCtrl = StreamController<void>.broadcast();
  final _eventCtrl = StreamController<SocketIOEvent>.broadcast();

  Timer? _pingTimer;
  bool _connected = false;

  @override
  bool get isOpen => _connected && _socket != null;

  @override
  Stream get onMessage => _msgCtrl.stream;

  @override
  Stream get onDone => _doneCtrl.stream;

  /// Stream of Socket.IO specific events.
  Stream<SocketIOEvent> get onEvent => _eventCtrl.stream;

  @override
  Future<void> connect(Uri url, {Map<String, String>? headers}) async {
    try {
      final previous = _socket;
      _socket = null;
      _connected = false;
      if (previous != null) {
        try {
          await previous.close();
        } catch (_) {}
      }

      final connectionUrl = _buildSocketIOUrl(url);

      final socket = await WebSocket.connect(
        connectionUrl.toString(),
        headers: headers,
      );
      _socket = socket;

      socket.listen(
        _handleRawMessage,
        onDone: () {
          if (_socket == socket) {
            _connected = false;
            _socket = null;
            _pingTimer?.cancel();
            if (!_eventCtrl.isClosed) {
              _eventCtrl.add(SocketIOEvent('disconnect', null));
            }
            if (!_doneCtrl.isClosed) _doneCtrl.add(null);
          }
        },
        onError: (_) {
          if (_socket == socket) {
            _connected = false;
            _socket = null;
            if (!_doneCtrl.isClosed) _doneCtrl.add(null);
          }
        },
        cancelOnError: true,
      );

      _sendHandshake();
    } catch (e) {
      _connected = false;
      if (!_eventCtrl.isClosed) {
        _eventCtrl.add(SocketIOEvent('error', {'error': e.toString()}));
      }
      rethrow;
    }
  }

  Uri _buildSocketIOUrl(Uri baseUrl) {
    final queryParams = Map<String, String>.from(baseUrl.queryParameters);
    queryParams['EIO'] = '4';
    queryParams['transport'] = 'websocket';

    return baseUrl.replace(
      path: '${baseUrl.path}/socket.io/',
      queryParameters: queryParams,
    );
  }

  void _sendHandshake() {
    // Engine.IO MESSAGE (4) + Socket.IO CONNECT (0)
    _socket?.add('40');
  }

  void _handleRawMessage(dynamic message) {
    if (message is String) {
      _processSocketIOPacket(message);
    } else {
      if (!_msgCtrl.isClosed) _msgCtrl.add(message);
    }
  }

  /// Parses Engine.IO packets, then nested Socket.IO payloads.
  void _processSocketIOPacket(String packet) {
    if (packet.isEmpty) return;

    final engineType = packet[0];
    final engineData = packet.length > 1 ? packet.substring(1) : '';

    switch (engineType) {
      case '0': // open
        _handleEngineOpen(engineData);
        break;
      case '2': // ping → pong
        _socket?.add('3');
        break;
      case '3': // pong
        break;
      case '4': // message (Socket.IO payload)
        _handleSocketIOPayload(engineData);
        break;
    }
  }

  void _handleEngineOpen(String data) {
    try {
      if (data.isNotEmpty) jsonDecode(data);
      _startPingTimer();
    } catch (_) {
      // Ignore handshake parsing errors for resilience
    }
  }

  void _handleSocketIOPayload(String data) {
    if (data.isEmpty) return;

    final socketType = data[0];
    final rest = data.length > 1 ? data.substring(1) : '';

    switch (socketType) {
      case '0': // CONNECT
        _connected = true;
        if (!_eventCtrl.isClosed) {
          _eventCtrl.add(SocketIOEvent('connect', null));
        }
        // Default namespace connect; join market-data namespace next.
        if (rest.isEmpty || rest.startsWith(',') || rest.startsWith('/')) {
          if (!rest.startsWith('/apibinarymarketdata')) {
            _sendJoinPacket();
          }
        }
        break;
      case '1': // DISCONNECT
        _connected = false;
        if (!_eventCtrl.isClosed) {
          _eventCtrl.add(SocketIOEvent('disconnect', null));
        }
        break;
      case '2': // EVENT
        _handleSocketIOEventData(rest);
        break;
    }
  }

  void _handleSocketIOEventData(String data) {
    // Optional namespace prefix: "/namespace,[{...}]"
    var payload = data;
    final comma = data.indexOf(',');
    if (data.startsWith('/') && comma != -1) {
      payload = data.substring(comma + 1);
    }

    if (payload.startsWith('[') && payload.endsWith(']')) {
      try {
        final eventData = jsonDecode(payload) as List;
        if (eventData.length >= 2) {
          final eventName = eventData[0] as String;
          final eventPayload = eventData[1];

          switch (eventName) {
            case 'joined':
              if (!_eventCtrl.isClosed) {
                _eventCtrl.add(SocketIOEvent('joined', eventPayload));
              }
              break;
            case 'error':
              if (!_eventCtrl.isClosed) {
                _eventCtrl.add(SocketIOEvent('error', eventPayload));
              }
              break;
            default:
              if (!_msgCtrl.isClosed) _msgCtrl.add(eventPayload);
          }
          return;
        }
      } catch (_) {
        // fall through
      }
    }

    if (!_msgCtrl.isClosed) _msgCtrl.add(payload);
  }

  void _sendJoinPacket() {
    // CONNECT to namespace /apibinarymarketdata
    _socket?.add('40/apibinarymarketdata,');
  }

  void _startPingTimer() {
    _pingTimer?.cancel();
    // Engine.IO client ping (type 2); server may also ping us.
    _pingTimer = Timer.periodic(const Duration(seconds: 25), (_) {
      if (_socket != null && _connected) {
        _socket!.add('2');
      }
    });
  }

  @override
  Future<void> send(dynamic data) async {
    if (!_connected || _socket == null) {
      throw Exception('Socket.IO connection not established');
    }

    final eventData = jsonEncode(['market_data', data]);
    final packet = '42/apibinarymarketdata,$eventData';
    _socket!.add(packet);
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    _connected = false;
    _pingTimer?.cancel();
    final socket = _socket;
    _socket = null;
    await socket?.close(code ?? 1000, reason);
    if (!_eventCtrl.isClosed) await _eventCtrl.close();
  }
}

/// Socket.IO event representation.
class SocketIOEvent {
  /// The event name.
  final String event;

  /// The event payload data.
  final dynamic data;

  /// Creates a new Socket.IO event.
  const SocketIOEvent(this.event, this.data);
}
