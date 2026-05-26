import 'dart:async';
import 'dart:convert';

import 'package:test/test.dart';

import 'package:ws_client/src/core/ws_core_connection_manager.dart';
import 'package:ws_client/src/core/ws_transport.dart';
import 'package:ws_client/src/core/ws_status.dart';
import 'package:ws_client/src/core/ws_types.dart';

/// A controllable mock transport used to simulate socket behavior.
class MockTransport implements Transport {
  bool _open = false;

  final _onMessageCtrl = StreamController<dynamic>.broadcast();
  final _onDoneCtrl = StreamController<void>.broadcast();

  final List<dynamic> sent = [];

  @override
  bool get isOpen => _open;

  @override
  Stream<dynamic> get onMessage => _onMessageCtrl.stream;

  @override
  Stream<void> get onDone => _onDoneCtrl.stream;

  @override
  Future<void> connect(Uri uri, {Map<String, String>? headers}) async {
    _open = true;
    // small simulated async
    await Future.delayed(const Duration(milliseconds: 1));
  }

  @override
  Future<void> send(data) async {
    sent.add(data);
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    _open = false;
    _onDoneCtrl.add(null);
  }

  /// fake server -> client message
  void pushIncoming(dynamic data) => _onMessageCtrl.add(data);

  /// fake server closing the connection
  void simulateServerClose() {
    _open = false;
    _onDoneCtrl.add(null);
  }

  void dispose() {
    _onMessageCtrl.close();
    _onDoneCtrl.close();
  }
}

void main() {
  group('WebSocketClient (mock)', () {
    late MockTransport transport;
    late WebSocketClient client;

    setUp(() {
      transport = MockTransport();
      client = WebSocketClient(
        url: Uri.parse('wss://mock'),
        transport: transport,
        options: const WebSocketOptions(
          pingInterval: Duration.zero,
          initialBackoff: Duration(milliseconds: 10),
          maxBackoff: Duration(milliseconds: 50),
        ),
      );
    });

    tearDown(() async {
      await client.dispose();
      transport.dispose();
    });

    test('connect + subscribe → receives topic payload', () async {
      await client.connect();

      final events = <dynamic>[];
      final sub = client
          .subscribe<Map<String, dynamic>>('orders')
          .listen(events.add);

      transport.pushIncoming(
        jsonEncode({
          'topic': 'orders',
          'payload': {'id': 1},
        }),
      );

      await Future.delayed(const Duration(milliseconds: 10));

      expect(events, hasLength(1));
      expect(events.first, {'id': 1});

      await sub.cancel();
    });

    test('send before connected is queued and flushed', () async {
      expect(transport.isOpen, isFalse);

      await client.send({'hello': 'world'});

      // connect
      await client.connect();
      await Future.delayed(const Duration(milliseconds: 10));

      expect(transport.sent, isNotEmpty);
      final sent = jsonDecode(transport.sent.first);
      expect(sent['hello'], 'world');
    });

    test('RPC resolves response matching cid', () async {
      await client.connect();

      final future = client.request<Map<String, dynamic>>({'type': 'get-user'});

      await Future.delayed(const Duration(milliseconds: 5));

      expect(transport.sent.length, greaterThan(0));
      final raw = transport.sent.last;
      final parsed = jsonDecode(raw);
      final cid = parsed['cid'];

      transport.pushIncoming(
        jsonEncode({
          'cid': cid,
          'payload': {'name': 'neo'},
        }),
      );

      final result = await future;
      expect(result, {'name': 'neo'});
    });

    test('RPC timeout triggers TimeoutException', () async {
      await client.connect();

      await expectLater(
        client.request('slow', timeout: const Duration(milliseconds: 30)),
        throwsA(isA<TimeoutException>()),
      );
    });

    test('status transitions to reconnecting on transport close', () async {
      await client.connect();

      final statuses = <ConnectionStatus>[];
      final sub = client.onStatusChanged.listen(statuses.add);

      transport.simulateServerClose();

      await Future.delayed(const Duration(milliseconds: 30));

      expect(statuses, contains(ConnectionStatus.reconnecting));

      await sub.cancel();
    });
  });
}
