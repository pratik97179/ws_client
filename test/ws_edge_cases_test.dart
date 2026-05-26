import 'dart:async';
import 'dart:convert';

import 'package:test/test.dart';
import 'package:ws_client/src/core/ws_core_connection_manager.dart';
import 'package:ws_client/src/core/ws_status.dart';
import 'package:ws_client/src/core/ws_transport.dart';
import 'package:ws_client/src/core/ws_types.dart';

/// Enhanced mock transport for testing edge cases and failures
class EnhancedMockTransport implements Transport {
  bool _open = false;
  bool _shouldFailConnect = false;
  bool _shouldFailSend = false;
  bool _shouldDropMessages = false;
  int _failAfterNSends = -1;
  int _sendCount = 0;

  final _onMessageCtrl = StreamController<dynamic>.broadcast();
  final _onDoneCtrl = StreamController<void>.broadcast();

  final List<dynamic> sent = [];
  final List<dynamic> dropped = [];

  @override
  bool get isOpen => _open;

  @override
  Stream<dynamic> get onMessage => _onMessageCtrl.stream;

  @override
  Stream<void> get onDone => _onDoneCtrl.stream;

  @override
  Future<void> connect(Uri url, {Map<String, String>? headers}) async {
    if (_shouldFailConnect) {
      throw Exception('Connection failed');
    }
    await Future.delayed(const Duration(milliseconds: 1));
    _open = true;
  }

  @override
  Future<void> send(dynamic data) async {
    if (_shouldFailSend ||
        (_failAfterNSends > 0 && _sendCount >= _failAfterNSends)) {
      throw Exception('Send failed');
    }

    if (_shouldDropMessages) {
      dropped.add(data);
      return;
    }

    sent.add(data);
    _sendCount++;
  }

  @override
  Future<void> close([int? code, String? reason]) async {
    _open = false;
    _onDoneCtrl.add(null);
  }

  /// Configure the transport to fail connections
  void setShouldFailConnect(bool fail) {
    _shouldFailConnect = fail;
  }

  /// Configure the transport to fail sends
  void setShouldFailSend(bool fail) {
    _shouldFailSend = fail;
  }

  /// Configure the transport to fail after N sends
  void setFailAfterNSends(int n) {
    _failAfterNSends = n;
    _sendCount = 0;
  }

  /// Configure the transport to drop messages silently
  void setShouldDropMessages(bool drop) {
    _shouldDropMessages = drop;
  }

  /// Simulate receiving a malformed message
  void pushMalformedMessage() {
    _onMessageCtrl.add('invalid json {{{');
  }

  /// Simulate receiving a message that causes JSON decode to fail
  void pushInvalidJson() {
    _onMessageCtrl.add('{invalid: json}');
  }

  /// Simulate receiving binary data when expecting JSON
  void pushBinaryData() {
    _onMessageCtrl.add([1, 2, 3, 4, 5]);
  }

  /// Simulate network disconnection
  void simulateNetworkFailure() {
    _open = false;
    _onDoneCtrl.add(null);
  }

  /// Reset the transport state
  void reset() {
    _open = false;
    _shouldFailConnect = false;
    _shouldFailSend = false;
    _shouldDropMessages = false;
    _failAfterNSends = -1;
    _sendCount = 0;
    sent.clear();
    dropped.clear();
  }

  void dispose() {
    _onMessageCtrl.close();
    _onDoneCtrl.close();
  }
}

void main() {
  group('WebSocketClient Edge Cases', () {
    late EnhancedMockTransport transport;
    late WebSocketClient client;

    setUp(() {
      transport = EnhancedMockTransport();
      client = WebSocketClient(
        url: Uri.parse('wss://test.example.com'),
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

    test('handles connection failures gracefully', () async {
      transport.setShouldFailConnect(true);

      await expectLater(client.connect(), throwsA(isA<Exception>()));

      expect(client.status, ConnectionStatus.disconnected);
    });

    test('handles send failures with queue full', () async {
      // Disconnect first to force queuing
      transport.simulateNetworkFailure();

      // Fill the queue
      for (int i = 0; i < 1000; i++) {
        await client.send({'test': i}); // Should queue successfully
      }

      // Next send should fail due to queue full
      await expectLater(
        client.send({'should': 'fail'}),
        throwsA(predicate((e) => e.toString().contains('queue full'))),
      );
    });

    test('handles malformed JSON messages without crashing', () async {
      await client.connect();

      // Subscribe to a topic to ensure message processing happens
      final subscription = client.subscribe('test').listen((_) {});

      // Push malformed message
      transport.pushMalformedMessage();

      // Should not crash, should continue processing
      await Future.delayed(const Duration(milliseconds: 10));
      expect(client.status, ConnectionStatus.connected);

      await subscription.cancel();
    });

    test('handles invalid JSON messages gracefully', () async {
      await client.connect();

      final subscription = client.subscribe('test').listen((_) {});
      transport.pushInvalidJson();

      await Future.delayed(const Duration(milliseconds: 10));
      expect(client.status, ConnectionStatus.connected);

      await subscription.cancel();
    });

    test('handles binary data when expecting JSON', () async {
      await client.connect();

      final subscription = client.subscribe('test').listen((_) {});
      transport.pushBinaryData();

      await Future.delayed(const Duration(milliseconds: 10));
      expect(client.status, ConnectionStatus.connected);

      await subscription.cancel();
    });

    test('handles network disconnections during operation', () async {
      await client.connect();

      final statuses = <ConnectionStatus>[];
      final subscription = client.onStatusChanged.listen(statuses.add);

      // Send some messages
      await client.send({'test': 'message1'});
      await client.send({'test': 'message2'});

      // Simulate network failure
      transport.simulateNetworkFailure();

      // Should transition to reconnecting
      await Future.delayed(const Duration(milliseconds: 30));
      expect(statuses, contains(ConnectionStatus.reconnecting));

      await subscription.cancel();
    });

    test('handles RPC timeouts correctly', () async {
      await client.connect();

      // Make RPC request with very short timeout
      await expectLater(
        client.request({
          'type': 'test',
        }, timeout: const Duration(milliseconds: 1)),
        throwsA(isA<TimeoutException>()),
      );
    });

    test('handles rapid connect/disconnect cycles', () async {
      for (int i = 0; i < 5; i++) {
        await client.connect();
        expect(client.status, ConnectionStatus.connected);

        await client.close();
        expect(client.status, ConnectionStatus.closed);
      }
    });

    test('handles concurrent operations safely', () async {
      await client.connect();

      // Start multiple concurrent operations
      final futures = <Future>[];

      for (int i = 0; i < 10; i++) {
        futures.add(client.send({'concurrent': i}));
        // RPC requests may timeout (expected since no server responses)
        futures.add(client.request({'rpc': i}).catchError((e) => null));
      }

      // Subscribe to topics concurrently
      for (int i = 0; i < 5; i++) {
        final sub = client.subscribe('topic$i').listen((_) {});
        futures.add(sub.cancel());
      }

      // All operations should complete (RPCs may timeout but shouldn't crash)
      await Future.wait(futures);
    });

    test('handles message buffering during reconnection', () async {
      await client.connect();

      final subscription = client.subscribe('buffered').listen((_) {});

      // Simulate disconnection
      transport.simulateNetworkFailure();

      // Send messages while reconnecting (should be buffered)
      await client.send({'buffered': 'message1'});
      await client.send({'buffered': 'message2'});

      await Future.delayed(const Duration(milliseconds: 20));

      // Simulate reconnection
      transport._open = true;

      // Buffered messages should be processed
      await Future.delayed(const Duration(milliseconds: 10));
      expect(transport.sent.length, greaterThan(0));

      await subscription.cancel();
    });

    test('handles send failures during batching', () async {
      final hftClient = WebSocketClient(
        url: Uri.parse('wss://test.example.com'),
        transport: transport,
        options: const WebSocketOptions(
          enableBatching: true,
          batchSize: 3,
          pingInterval: Duration.zero,
        ),
      );

      await hftClient.connect();

      // Configure to fail after 2 sends
      transport.setFailAfterNSends(2);

      // Send multiple messages (batching enabled)
      for (int i = 0; i < 5; i++) {
        try {
          await hftClient.send({'batch': i});
        } catch (e) {
          // Expected to fail after 2 sends
          break;
        }
      }

      await hftClient.dispose();
    });

    test('handles HFT sequence number gaps', () async {
      final hftClient = WebSocketClient(
        url: Uri.parse('wss://test.example.com'),
        transport: transport,
        options: const WebSocketOptions(
          enableSequenceNumbers: true,
          pingInterval: Duration.zero,
        ),
      );

      await hftClient.connect();

      // Simulate message reception with gaps
      // First message with seq 1
      transport._onMessageCtrl.add(
        jsonEncode({'seq': 1, 'topic': 'test', 'payload': 'first'}),
      );
      await Future.delayed(const Duration(milliseconds: 5));

      // Skip seq 2, receive seq 4 (creates gap)
      transport._onMessageCtrl.add(
        jsonEncode({'seq': 4, 'topic': 'test', 'payload': 'out-of-order'}),
      );
      await Future.delayed(const Duration(milliseconds: 5));

      // Should detect sequence gap
      final seqInfo = hftClient.sequenceInfo;
      expect(seqInfo.expected, 2); // Expecting seq 2 next
      expect(seqInfo.lastReceived, 1); // Last received was seq 1
      expect(seqInfo.hasGap, isTrue);

      await hftClient.dispose();
    });

    test('handles metrics tracking during failures', () async {
      await client.connect();

      final errors = <dynamic>[];
      final subscription = client.onError.listen(errors.add);

      // Cause some errors
      transport.setShouldFailSend(true);
      try {
        await client.send({'test': 'fail'});
      } catch (_) {}

      await Future.delayed(const Duration(milliseconds: 5));

      // Should have recorded an error
      expect(errors.length, greaterThan(0));

      await subscription.cancel();
    });

    test('handles dispose during active operations', () async {
      await client.connect();

      // Start operations that will be ongoing
      final sendFuture = client.send({'test': 'send'});

      // Dispose immediately
      await client.dispose();

      // Operations should be cancelled gracefully
      expect(client.status, ConnectionStatus.closed);

      // Send future should complete (either success or error)
      await sendFuture;
    });

    test('handles empty and null payloads', () async {
      await client.connect();

      // Send various edge case payloads
      await client.send(null);
      await client.send('');
      await client.send({});
      await client.send([]);

      expect(transport.sent.length, 4);
    });

    test('handles very large messages', () async {
      await client.connect();

      // Create a very large message
      final largeMessage = {'data': 'x' * 10000};
      await client.send(largeMessage);

      expect(transport.sent.length, 1);
      final sent = jsonDecode(transport.sent.first);
      expect(sent['data'].length, 10000);
    });
  });
}
