library;

/// Core WebSocket client functionality (platform-agnostic).
///
/// Platform transports are separate libraries so Flutter web builds are not
/// pulled into `dart:io`:
/// - `package:ws_client/io_adapter.dart` — native
/// - `package:ws_client/html_adapter.dart` — web
/// - `package:ws_client/socketio_adapter.dart` — Socket.IO (native)
export 'src/core/ws_core_connection_manager.dart';
export 'src/core/ws_transport.dart';
export 'src/core/ws_status.dart';
export 'src/core/ws_types.dart';

/// Component classes for advanced usage
export 'src/core/ws_message_router.dart';
export 'src/core/ws_metrics_tracker.dart';
export 'src/core/ws_message_queue.dart';
export 'src/core/ws_hft_handler.dart';
