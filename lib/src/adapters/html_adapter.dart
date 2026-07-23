import 'dart:async';
import 'dart:js_interop';

import 'package:web/web.dart' as web;

import '../core/ws_transport.dart';

/// WebSocket transport for web platforms using `package:web`.
///
/// Note: The browser WebSocket API does not support custom HTTP headers.
/// The [headers] argument is accepted for API compatibility and ignored.
class HTMLTransport implements Transport {
  web.WebSocket? _socket;
  final _msgCtrl = StreamController<dynamic>.broadcast();
  final _doneCtrl = StreamController<void>.broadcast();

  @override
  bool get isOpen => _socket?.readyState == 1;

  @override
  Stream<dynamic> get onMessage => _msgCtrl.stream;

  @override
  Stream<void> get onDone => _doneCtrl.stream;

  @override
  Future<void> connect(Uri url, {Map<String, String>? headers}) async {
    // headers are not supported by browser WebSocket; ignored intentionally.
    final previous = _socket;
    _socket = null;
    if (previous != null) {
      try {
        previous.close(1000, 'reconnect');
      } catch (_) {}
    }

    final completer = Completer<void>();
    final socket = web.WebSocket(url.toString());
    _socket = socket;

    socket.onopen = ((web.Event _) {
      if (!completer.isCompleted) completer.complete();
    }).toJS;

    socket.onmessage = ((web.MessageEvent event) {
      if (!_msgCtrl.isClosed) _msgCtrl.add(event.data);
    }).toJS;

    socket.onclose = ((web.CloseEvent _) {
      if (_socket == socket) {
        _socket = null;
        if (!_doneCtrl.isClosed) _doneCtrl.add(null);
      }
      if (!completer.isCompleted) {
        completer.completeError(Exception('WebSocket closed before open'));
      }
    }).toJS;

    socket.onerror = ((web.Event _) {
      if (!completer.isCompleted) {
        completer.completeError(Exception('WebSocket connection failed'));
      }
      if (_socket == socket) {
        _socket = null;
        if (!_doneCtrl.isClosed) _doneCtrl.add(null);
      }
    }).toJS;

    await completer.future;
  }

  @override
  Future<void> send(dynamic data) async {
    final socket = _socket;
    if (socket == null || socket.readyState != 1) {
      throw StateError('WebSocket is not open');
    }
    // package:web accepts JSAny; callers typically pass String or typed data.
    socket.send(data as JSAny);
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    final socket = _socket;
    _socket = null;
    socket?.close(code ?? 1000, reason ?? '');
  }
}
