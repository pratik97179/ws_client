import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:test/test.dart';
import 'package:ws_client/src/core/ws_core_connection_manager.dart';
import 'package:ws_client/src/core/ws_hft_handler.dart';
import 'package:ws_client/src/core/ws_metrics_tracker.dart';
import 'package:ws_client/src/core/ws_status.dart';
import 'package:ws_client/src/core/ws_transport.dart';
import 'package:ws_client/src/core/ws_types.dart';

class MockTransport implements Transport {
  bool _open = false;
  bool failConnect = false;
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
  Future<void> connect(Uri url, {Map<String, String>? headers}) async {
    await Future.delayed(const Duration(milliseconds: 1));
    if (failConnect) {
      throw Exception('connect blocked');
    }
    _open = true;
  }

  @override
  Future<void> send(dynamic data) async {
    sent.add(data);
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    _open = false;
    _onDoneCtrl.add(null);
  }

  void pushIncoming(dynamic data) => _onMessageCtrl.add(data);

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
  group('HFT out-of-order delivery', () {
    test('delivers buffered messages once gap is filled', () {
      final hft = HFTOptimizations(
        const WebSocketOptions(enableSequenceNumbers: true),
      );
      final delivered = <int>[];

      void onMsg(dynamic msg) {
        delivered.add((msg as Map)['seq'] as int);
      }

      hft.processWithSequence({'seq': 1, 'payload': 'a'}, onMsg);
      hft.processWithSequence({'seq': 3, 'payload': 'c'}, onMsg);
      expect(delivered, [1]);
      expect(hft.sequenceInfo.hasGap, isTrue);

      hft.processWithSequence({'seq': 2, 'payload': 'b'}, onMsg);
      expect(delivered, [1, 2, 3]);
      expect(hft.sequenceInfo.hasGap, isFalse);
      expect(hft.sequenceInfo.expected, 4);
    });

    test('reset restores expected sequence to 1', () {
      final hft = HFTOptimizations(
        const WebSocketOptions(enableSequenceNumbers: true),
      );
      hft.processWithSequence({'seq': 1}, (_) {});
      hft.reset();
      expect(hft.sequenceInfo.expected, 1);
      expect(hft.sequenceInfo.lastReceived, isNull);
    });
  });

  group('Metrics latency', () {
    test('records RTT from ping/pong pair', () async {
      final metrics = MetricsTracker();
      metrics.startTracking();
      metrics.recordPingSent('p1');
      await Future.delayed(const Duration(milliseconds: 20));
      metrics.recordPongReceived('p1');

      expect(metrics.currentMetrics.latencyMs, isNotNull);
      expect(metrics.currentMetrics.latencyMs! >= 15, isTrue);

      await metrics.dispose();
    });
  });

  group('Binary framing', () {
    test('round-trips map through binary serialize/deserialize', () {
      final options = const WebSocketOptions(protocol: MessageProtocol.binary);
      final hft = HFTOptimizations(options);

      final jsonStr = jsonEncode({'topic': 't', 'payload': 1});
      final bytes = utf8.encode(jsonStr);
      final frame = Uint8List(5 + bytes.length);
      frame[0] = 0;
      frame[1] = (bytes.length >> 24) & 0xFF;
      frame[2] = (bytes.length >> 16) & 0xFF;
      frame[3] = (bytes.length >> 8) & 0xFF;
      frame[4] = bytes.length & 0xFF;
      frame.setRange(5, 5 + bytes.length, bytes);

      final decoded = hft.deserializeSync(frame);
      expect(decoded, {'topic': 't', 'payload': 1});
    });
  });

  group('Reconnect inbound buffer + resubscribe', () {
    late MockTransport transport;
    late WebSocketClient client;

    tearDown(() async {
      await client.dispose();
      transport.dispose();
    });

    test('buffers topic messages during reconnect and delivers after', () async {
      transport = MockTransport();
      client = WebSocketClient(
        url: Uri.parse('wss://mock'),
        transport: transport,
        options: const WebSocketOptions(
          pingInterval: Duration.zero,
          initialBackoff: Duration(milliseconds: 5),
          maxBackoff: Duration(milliseconds: 20),
        ),
      );

      await client.connect();

      final events = <dynamic>[];
      final sub = client.subscribe('orders').listen(events.add);

      // Block reconnect so we can inject inbound messages while reconnecting.
      transport.failConnect = true;
      transport.simulateServerClose();
      await Future.delayed(const Duration(milliseconds: 15));
      expect(client.status, ConnectionStatus.reconnecting);

      transport.pushIncoming(
        jsonEncode({
          'topic': 'orders',
          'payload': {'id': 99},
        }),
      );
      await Future.delayed(const Duration(milliseconds: 5));
      expect(events, isEmpty);

      transport.failConnect = false;
      await Future.delayed(const Duration(milliseconds: 80));
      expect(client.status, ConnectionStatus.connected);
      expect(events, [
        {'id': 99},
      ]);

      await sub.cancel();
    });

    test('sends resubscribe payloads after reconnect', () async {
      transport = MockTransport();
      client = WebSocketClient(
        url: Uri.parse('wss://mock'),
        transport: transport,
        options: WebSocketOptions(
          pingInterval: Duration.zero,
          initialBackoff: const Duration(milliseconds: 5),
          maxBackoff: const Duration(milliseconds: 20),
          resubscribePayload: (topic) => {
            'type': 'subscribe',
            'topic': topic,
          },
        ),
      );

      await client.connect();
      client.subscribe('market.BTC').listen((_) {});
      transport.sent.clear();

      transport.failConnect = true;
      transport.simulateServerClose();
      await Future.delayed(const Duration(milliseconds: 20));
      transport.failConnect = false;
      await Future.delayed(const Duration(milliseconds: 80));

      expect(client.status, ConnectionStatus.connected);
      final decoded = transport.sent
          .whereType<String>()
          .map((s) => jsonDecode(s) as Map<String, dynamic>)
          .where((m) => m['type'] == 'subscribe')
          .toList();
      expect(decoded, isNotEmpty);
      expect(decoded.any((m) => m['topic'] == 'market.BTC'), isTrue);
    });
  });

  group('Client HFT sequence delivery', () {
    test('subscriber receives out-of-order messages in order', () async {
      final transport = MockTransport();
      final client = WebSocketClient(
        url: Uri.parse('wss://mock'),
        transport: transport,
        options: const WebSocketOptions(
          pingInterval: Duration.zero,
          enableSequenceNumbers: true,
        ),
      );

      await client.connect();
      final payloads = <dynamic>[];
      final sub = client.subscribe('ticks').listen(payloads.add);

      transport.pushIncoming(
        jsonEncode({
          'seq': 1,
          'topic': 'ticks',
          'payload': 'a',
        }),
      );
      transport.pushIncoming(
        jsonEncode({
          'seq': 3,
          'topic': 'ticks',
          'payload': 'c',
        }),
      );
      await Future.delayed(const Duration(milliseconds: 10));
      expect(payloads, ['a']);

      transport.pushIncoming(
        jsonEncode({
          'seq': 2,
          'topic': 'ticks',
          'payload': 'b',
        }),
      );
      await Future.delayed(const Duration(milliseconds: 10));
      expect(payloads, ['a', 'b', 'c']);

      await sub.cancel();
      await client.dispose();
      transport.dispose();
    });
  });
}
