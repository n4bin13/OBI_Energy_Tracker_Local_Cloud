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
    assert 'shellyMeterKey()' in SOURCE
    assert 'shellyMeterDataKey()' in SOURCE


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
        assert f'\\"{field}\\":' in SOURCE


def test_settings_and_readme_describe_the_new_rpc_transport():
    assert "remove duplicate push note" not in SETTINGS
    assert "WebSocket-RPC über TCP/81" in SETTINGS
    assert "WebSocket-RPC" in README
    assert "ws://<gateway-ip>:81/rpc" in README
    assert "UDP/1010" in README



def test_native_shelly_monophase_profile_uses_em1_components():
    assert 'shellyProfileName() { return g_phaseCount == 1 ? "monophase" : "triphase"; }' in SOURCE
    assert 'buildEm1Status' in SOURCE
    assert 'buildEm1DataStatus' in SOURCE
    assert 'buildEm1Config' in SOURCE
    assert 'return g_phaseCount == 1 ? "em1:0" : "em:0";' in SOURCE
    assert 'return g_phaseCount == 1 ? "em1data:0" : "emdata:0";' in SOURCE


def test_legacy_marstek_em_schema_marks_only_selected_phase_active_in_mono_mode():
    assert 'Legacy Pro3EM response retained for Marstek UDP/1010' in SOURCE
    assert 'g_phaseCount == 1 && g_targetPhase != 0' in SOURCE
    assert 'g_phaseCount == 1 && g_targetPhase != 1' in SOURCE
    assert 'g_phaseCount == 1 && g_targetPhase != 2' in SOURCE


def test_rpc_allowlist_protects_tcp_and_dashboard_http_not_udp():
    assert 'bool validRpcAllowlist(const char *text)' in SOURCE
    assert 'bool rpcClientAllowed(const IPAddress &clientIp)' in SOURCE
    assert 'rpcClientAllowed(incoming.remoteIP())' in SOURCE
    assert 'rpcClientAllowed(remoteIp)' in SOURCE
    udp_block = SOURCE.split('void handleUdpPacket(int packetSize) {', 1)[1].split('void sendHttpMethod', 1)[0]
    assert 'rpcClientAllowed' not in udp_block
    assert 'g_prefs.putString("rpc_allow", g_rpcAllowlist)' in SOURCE


def test_transport_diagnostics_and_measurement_provenance_are_exported():
    for field in ('last_request_ip','last_request_port','last_transport','rpc_denied',
                  'rpc_allowlist_enabled','measurement_is_synthetic','measurement_kind'):
        assert f'"{field}"' in SOURCE


def test_settings_expose_profile_and_ipv4_allowlist():
    assert 'id=shrallow' in SETTINGS
    assert "b.set('rpc_allow'" in SETTINGS
    assert 'monophase' in SETTINGS
    assert 'rpc_denied' in SETTINGS


def test_release_has_single_publisher_and_upstream_sync_is_pr_based():
    repo = ROOT.parent
    build = (repo / ".github" / "workflows" / "build.yml").read_text(encoding="utf-8")
    manual = (repo / ".github" / "workflows" / "build-marstek.yml").read_text(encoding="utf-8")
    sync = (repo / ".github" / "workflows" / "upstream-sync.yml").read_text(encoding="utf-8")
    assert "softprops/action-gh-release" in build
    assert "softprops/action-gh-release" not in manual
    assert "workflow_dispatch:" in manual
    assert "schedule:" in sync and "create-pull-request@v7" in sync
