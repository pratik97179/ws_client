import 'dart:async';
import 'dart:js_interop';

import 'package:web/web.dart' as web;

import '../core/ws_transport.dart';

/// WebSocket transport implementation for web platforms using package:web.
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
    _socket = web.WebSocket(url.toString());
    _socket!.onmessage = ((web.MessageEvent event) {
      _msgCtrl.add(event.data);
    }).toJS;
    _socket!.onclose = ((web.CloseEvent _) {
      _doneCtrl.add(null);
    }).toJS;
    _socket!.onerror = ((web.Event _) {
      _doneCtrl.add(null);
    }).toJS;
  }

  @override
  Future<void> send(dynamic data) async {
    _socket?.send(data);
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    _socket?.close(code ?? 1000, reason ?? '');
    _socket = null;
  }
}
