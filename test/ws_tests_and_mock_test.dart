import 'dart:async';
import 'dart:convert';

import 'package:test/test.dart';
import 'package:ws_client/src/core/ws_core_connection_manager.dart';
import 'package:ws_client/src/core/ws_transport.dart';
import 'package:ws_client/src/core/ws_types.dart';
import 'package:ws_client/src/core/ws_status.dart';

/// MockTransport implements the Transport interface in your codebase.
class MockTransport implements Transport {
  final _msgCtrl = StreamController<dynamic>.broadcast();
  final _doneCtrl = StreamController<void>.broadcast();

  // captured outbound sends (what client sends to transport)
  final List<dynamic> sent = [];

  bool _open = false;

  @override
  bool get isOpen => _open;

  @override
  Stream<dynamic> get onMessage => _msgCtrl.stream;

  @override
  Stream<void> get onDone => _doneCtrl.stream;

  @override
  Future<void> connect(Uri url, {Map<String, String>? headers}) async {
    // simulate async connect
    await Future.delayed(const Duration(milliseconds: 1));
    _open = true;
  }

  @override
  Future<void> send(dynamic data) async {
    // record what was sent
    sent.add(data);
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    _open = false;
    // produce a done event for listeners
    _doneCtrl.add(null);
  }

  /// Helper: simulate an incoming server message (client should receive it)
  void addIncoming(dynamic data) {
    _msgCtrl.add(data);
  }

  /// Helper: simulate server closing the connection
  void simulateServerClose() {
    _open = false;
    _doneCtrl.add(null);
  }

  void dispose() {
    _msgCtrl.close();
    _doneCtrl.close();
  }
}

void main() {
  group('WebSocketClient (mock transport)', () {
    late MockTransport transport;
    late WebSocketClient client;

    setUp(() {
      transport = MockTransport();
      client = WebSocketClient(
        url: Uri.parse('wss://example.mock/ws'),
        transport: transport,
        options: WebSocketOptions(
          // disable heartbeat in tests to avoid extra timing complexity
          pingInterval: Duration.zero,
          initialBackoff: const Duration(milliseconds: 10),
          maxBackoff: const Duration(milliseconds: 50),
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

      transport.addIncoming(
        jsonEncode({
          'topic': 'orders',
          'payload': {'id': 1},
        }),
      );

      // allow event loop to process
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
      // allow flush
      await Future.delayed(const Duration(milliseconds: 10));

      expect(transport.sent, isNotEmpty);
      final sentRaw = transport.sent.first;
      final sentDecoded = sentRaw is String ? jsonDecode(sentRaw) : sentRaw;
      expect(sentDecoded['hello'], 'world');
    });

    test('RPC resolves response matching cid', () async {
      await client.connect();

      final future = client.request<Map<String, dynamic>>({'type': 'get-user'});

      // give the client a tick to send
      await Future.delayed(const Duration(milliseconds: 10));

      expect(transport.sent.length, greaterThan(0));
      final raw = transport.sent.last;
      final parsed = raw is String
          ? jsonDecode(raw) as Map<String, dynamic>
          : raw as Map<String, dynamic>;
      final cid = parsed['cid'];

      transport.addIncoming(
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

      // Correct usage: attach the throws matcher directly to the future and await it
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

      // allow status change
      await Future.delayed(const Duration(milliseconds: 30));

      expect(statuses, contains(ConnectionStatus.reconnecting));

      await sub.cancel();
    });
  });
}
