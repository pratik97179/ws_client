import 'dart:async';
import 'dart:convert';
import 'dart:io';

import '../core/ws_transport.dart';

/// Socket.IO transport adapter for Symphony Fintech market data API.
/// Bridges the gap between pure WebSocket and Socket.IO protocol.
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
      final connectionUrl = _buildSocketIOUrl(url);

      _socket = await WebSocket.connect(
        connectionUrl.toString(),
        headers: headers,
      );

      _socket!.listen(
        _handleRawMessage,
        onDone: () {
          _connected = false;
          _eventCtrl.add(SocketIOEvent('disconnect', null));
          _doneCtrl.add(null);
        },
      );

      _sendHandshake();
    } catch (e) {
      _connected = false;
      _eventCtrl.add(SocketIOEvent('error', {'error': e.toString()}));
      rethrow;
    }
  }

  Uri _buildSocketIOUrl(Uri baseUrl) {
    final queryParams = Map<String, String>.from(baseUrl.queryParameters);
    queryParams['EIO'] = '4';
    queryParams['transport'] = 'websocket';

    return baseUrl.replace(
      path: '${baseUrl.path}/socket.io',
      queryParameters: queryParams,
    );
  }

  void _sendHandshake() {
    const handshake = '40';
    _socket?.add(handshake);
  }

  void _handleRawMessage(dynamic message) {
    if (message is String) {
      _processSocketIOPacket(message);
    } else {
      _msgCtrl.add(message);
    }
  }

  void _processSocketIOPacket(String packet) {
    if (packet.isEmpty) return;

    final packetType = packet[0];
    final data = packet.length > 1 ? packet.substring(1) : '';

    switch (packetType) {
      case '0':
        _handleEngineOpen(data);
        break;
      case '4':
        _handleSocketIOMessage(data);
        break;
      case '40':
        _connected = true;
        _eventCtrl.add(SocketIOEvent('connect', null));
        _sendJoinPacket();
        break;
      case '41':
        _connected = false;
        _eventCtrl.add(SocketIOEvent('disconnect', null));
        break;
      case '42':
        _handleSocketIOEvent(data);
        break;
    }
  }

  void _handleEngineOpen(String data) {
    try {
      jsonDecode(data);
      _startPingTimer();
    } catch (e) {
      // Ignore handshake parsing errors for resilience
    }
  }

  void _handleSocketIOMessage(String data) {
    if (data.startsWith('[') && data.endsWith(']')) {
      try {
        final eventData = jsonDecode(data) as List;
        if (eventData.length >= 2) {
          final eventName = eventData[0] as String;
          final eventPayload = eventData[1];

          switch (eventName) {
            case 'joined':
              _eventCtrl.add(SocketIOEvent('joined', eventPayload));
              break;
            case 'error':
              _eventCtrl.add(SocketIOEvent('error', eventPayload));
              break;
            default:
              _msgCtrl.add(eventPayload);
          }
        }
      } catch (e) {
        _msgCtrl.add(data);
      }
    }
  }

  void _handleSocketIOEvent(String data) {
    final parts = data.split('[');
    if (parts.length >= 2) {
      final eventData = '[${parts.sublist(1).join('[')}';
      _handleSocketIOMessage(eventData);
    }
  }

  void _sendJoinPacket() {
    final joinPacket = '40/apibinarymarketdata,';
    _socket?.add(joinPacket);
  }

  void _startPingTimer() {
    _pingTimer?.cancel();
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
    await _socket?.close(code ?? 1000, reason);
    _socket = null;
    await _eventCtrl.close();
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
