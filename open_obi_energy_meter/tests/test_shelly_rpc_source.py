"""Static contract tests for the Shelly RPC sidecar.

These tests guard source-level invariants; they do not replace a live Home Assistant
or Marstek integration test.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "src" / "shellyemu.cpp").read_text(encoding="utf-8")
SETTINGS = (ROOT / "web" / "settings.html").read_text(encoding="utf-8")
README = (ROOT / "README.md").read_text(encoding="utf-8")


def test_marstek_udp_port_remains_fixed_and_separate():
    assert "constexpr uint16_t kRpcPort = 1010;" in SOURCE
    assert "constexpr uint16_t kRpcTcpPort = 81;" in SOURCE
    assert "WiFiUDP g_udp;" in SOURCE
    assert "WiFiServer g_rpcTcpServer(kRpcTcpPort);" in SOURCE


def test_shelly_http_and_websocket_share_the_tcp_sidecar():
    assert 'strcmp(httpMethod, "GET") && !strcmp(path, "/rpc") && isUpgrade' in SOURCE
    assert 'strcmp(httpMethod, "GET") && !strncmp(path, "/rpc/", 5)' in SOURCE
    assert 'strcmp(httpMethod, "GET") && !strcmp(path, "/shelly")' in SOURCE
    assert "buildDeviceInfo(response, sizeof(response))" in SOURCE
    assert 'strcmp(httpMethod, "POST") && !strcmp(path, "/rpc")' in SOURCE
    assert "g_rpcTcpServer.begin();" in SOURCE


def test_websocket_handshake_uses_rfc6455_accept_hash():
    assert "258EAFA5-E914-47DA-95CA-C5AB0DC85B11" in SOURCE
    assert "mbedtls_sha1_ret" in SOURCE
    assert "mbedtls_base64_encode" in SOURCE
    assert "Sec-WebSocket-Accept" in SOURCE


def test_websocket_frames_enforce_client_mask_and_control_frames():
    assert "if ((header[0] & 0x70) != 0 || !masked)" in SOURCE
    assert "websocketSendFrame(0xA" in SOURCE  # ping -> pong
    assert "websocketClose(1002)" in SOURCE
    assert "kWsMessageSize" in SOURCE


def test_websocket_rpc_preserves_request_id_and_source():
    assert "handleWebSocketRpcMessage" in SOURCE
    assert 'readJsonString(json, "method"' in SOURCE
    assert 'readJsonString(json, "src"' in SOURCE
    assert "buildRpcEnvelope(response" in SOURCE


def test_notify_status_is_event_driven_and_has_heartbeat():
    assert "constexpr uint32_t kPushMinIntervalMs = 500" in SOURCE
    assert "constexpr uint32_t kWsHeartbeatIntervalMs = 5000UL" in SOURCE
    assert r'\"method\":\"NotifyStatus\"' in SOURCE
    assert r'\"em:0\"' in SOURCE
    assert r'\"emdata:0\"' in SOURCE


def test_both_shelly_discovery_services_advertise_the_sidecar_port():
    assert 'MDNS.addService("http", "tcp", kRpcTcpPort)' in SOURCE
    assert 'MDNS.addService("shelly", "tcp", kRpcTcpPort)' in SOURCE


def test_one_websocket_client_is_intentionally_bounded():
    assert "g_wsConnected" in SOURCE
    assert "Shelly RPC connection limit reached" in SOURCE


def test_runtime_heap_and_stack_diagnostics_are_exposed():
    for field in (
        "free_heap",
        "min_free_heap",
        "largest_free_block",
        "wifi_rssi",
        "web_stack_high_water",
        "ws_rpc_requests",
        "ws_notifications",
    ):
        assert f'\\"{field}\\"' in SOURCE


def test_settings_and_readme_describe_the_new_rpc_transport():
    assert "remove duplicate push note" not in SETTINGS
    assert "WebSocket-RPC über TCP/81" in SETTINGS
    assert "WebSocket-RPC" in README
    assert "ws://<gateway-ip>:81/rpc" in README
    assert "UDP/1010" in README
