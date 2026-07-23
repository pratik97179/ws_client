## 1.0.1

- Fix out-of-order HFT delivery so buffered sequence numbers are routed, not dropped
- Buffer inbound topic messages during reconnect and flush after connect
- Add optional `WebSocketOptions.resubscribePayload` for server resubscribe
- Fix ping/pong latency to record actual RTT
- Use length-prefixed UTF-8 JSON binary frames end-to-end
- Await WebSocket open in `HTMLTransport`; document ignored headers
- Harden `IOTransport` reconnect (close previous socket, surface errors via onDone)
- Fix Socket.IO Engine.IO packet parsing (single-char engine type)
- Split platform adapters into `io_adapter`, `html_adapter`, `socketio_adapter` libraries

## 1.0.0

- Initial version.
