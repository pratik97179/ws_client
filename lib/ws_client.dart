library;

/// Core WebSocket client functionality
export 'src/core/ws_core_connection_manager.dart';
export 'src/core/ws_transport.dart';
export 'src/core/ws_status.dart';
export 'src/core/ws_types.dart';

/// Component classes for advanced usage
export 'src/core/ws_message_router.dart';
export 'src/core/ws_metrics_tracker.dart';
export 'src/core/ws_message_queue.dart';
export 'src/core/ws_hft_handler.dart';

/// Platform-specific transport adapters
export 'src/adapters/html_adapter.dart';
export 'src/adapters/io_adapter.dart';
export 'src/adapters/socketio_adapter.dart';
