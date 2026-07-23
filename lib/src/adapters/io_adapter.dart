import 'dart:async';
import 'dart:io';

import '../core/ws_transport.dart';

/// WebSocket transport for native Dart / Flutter (VM, mobile, desktop).
class IOTransport implements Transport {
  WebSocket? _socket;
  final _msgCtrl = StreamController<dynamic>.broadcast();
  final _doneCtrl = StreamController<void>.broadcast();

  @override
  bool get isOpen => _socket != null && _socket!.readyState == WebSocket.open;

  @override
  Stream get onMessage => _msgCtrl.stream;

  @override
  Stream get onDone => _doneCtrl.stream;

  @override
  Future<void> connect(Uri url, {Map<String, String>? headers}) async {
    // Close any previous socket before opening a new one (reconnect safety).
    final previous = _socket;
    _socket = null;
    if (previous != null) {
      try {
        await previous.close();
      } catch (_) {}
    }

    final socket = await WebSocket.connect(url.toString(), headers: headers);
    _socket = socket;

    socket.listen(
      (msg) {
        if (!_msgCtrl.isClosed) _msgCtrl.add(msg);
      },
      onDone: () {
        if (_socket == socket) {
          _socket = null;
          if (!_doneCtrl.isClosed) _doneCtrl.add(null);
        }
      },
      onError: (_) {
        if (_socket == socket) {
          _socket = null;
          if (!_doneCtrl.isClosed) _doneCtrl.add(null);
        }
      },
      cancelOnError: true,
    );
  }

  @override
  Future<void> send(data) async {
    final socket = _socket;
    if (socket == null || socket.readyState != WebSocket.open) {
      throw StateError('WebSocket is not open');
    }
    socket.add(data);
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    final socket = _socket;
    _socket = null;
    await socket?.close(code, reason);
  }
}
