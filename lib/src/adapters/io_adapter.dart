import 'dart:async';
import 'dart:io';

import '../core/ws_transport.dart';

class IOTransport implements Transport {
  WebSocket? _socket;
  final _msgCtrl = StreamController<dynamic>.broadcast();
  final _doneCtrl = StreamController<void>.broadcast();

  @override
  bool get isOpen => _socket != null && _socket?.readyState == WebSocket.open;

  @override
  Stream get onMessage => _msgCtrl.stream;

  @override
  Stream get onDone => _doneCtrl.stream;

  @override
  Future<void> connect(Uri url, {Map<String, String>? headers}) async {
    _socket = await WebSocket.connect(url.toString(), headers: headers);
    _socket!.listen(
      (msg) => _msgCtrl.add(msg),
      onDone: () => _doneCtrl.add(null),
    );
  }

  @override
  Future<void> send(data) async => _socket?.add(data);

  @override
  Future<void> close([int? code, String? reason]) async {
    await _socket?.close();
    _socket = null;
  }
}
