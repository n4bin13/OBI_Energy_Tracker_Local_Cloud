// shellyemu.cpp — Shelly Pro 3EM-compatible meter endpoint for Marstek Jupiter.
// Protocol layout follows the field-tested Energy2Shelly_ESP implementation, while
// the only available OBI measurement (aggregate grid power) is split evenly over 3 phases.
#include "shellyemu.h"
#include "reader.h"
#include <WiFi.h>
#include <WiFiUdp.h>
#include <ESPmDNS.h>
#include <Preferences.h>
#include <WebServer.h>
#include <LittleFS.h>
#include <math.h>
#include <ctype.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <strings.h>
#include <esp_heap_caps.h>
#include <mbedtls/base64.h>
#include <mbedtls/sha1.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>

namespace {
constexpr uint16_t kRpcPort = 1010;  // fixed for Marstek Jupiter discovery
constexpr uint16_t kRpcTcpPort = 81; // Shelly HTTP + WebSocket RPC sidecar; dashboard remains on :80
constexpr uint32_t kWsHeartbeatIntervalMs = 5000UL;
constexpr size_t kWsMessageSize = 1024;
constexpr uint32_t kPersistIntervalMs = 3600000UL;
constexpr uint32_t kPersistDeltaWh = 5000;
constexpr uint32_t kPushMinIntervalMs = 500;  // coalesce rapid reader updates like Energy2Shelly's NotifyStatus
constexpr size_t kPacketSize = 768;
constexpr size_t kResultSize = 1600;
constexpr size_t kResponseSize = 1900;
constexpr char kShellyVersion[] = "1.4.4";
constexpr char kShellyFwId[] = "20241011-114455/1.4.4-g6d2a586";

WiFiUDP g_udp;
WiFiUDP g_pushUdp;                 // separate socket: outbound notifications never disturb Marstek polling
bool g_udpStarted = false;
bool g_pushEnabled = false;       // Shelly RPC NotifyStatus push; disabled unless explicitly configured
char g_pushIp[16] = "";
uint16_t g_pushPort = 10101;
uint16_t g_pushIntervalS = 5;
char g_pushDst[40] = "homeassistant";
uint32_t g_lastPushAttemptMs = 0;
uint32_t g_lastPushSentMs = 0;
uint32_t g_pushCount = 0;
uint32_t g_pushFailureCount = 0;
uint32_t g_pushNoDataCount = 0;
uint32_t g_pushChangeCount = 0;
uint32_t g_pushHeartbeatCount = 0;
char g_lastPushKind[12] = "";
bool g_pushDataUnavailable = false;
bool g_havePushSnapshot = false;
bool g_lastPushedHaveEnergy = false;
char g_lastPushedEm[768] = "";
char g_lastPushedEmData[512] = "";
bool g_prefsLoaded = false;           // energy-counter persistence
bool g_configLoaded = false;
bool g_enabled = true;                // preserve the existing always-on default
uint8_t g_readerHandle[3] = {0, 0, 0}; // zero = automatically select freshest assigned reader
uint8_t g_powerSource = 0;             // 0 auto, 1 reported, 2 calculated
uint8_t g_phaseCount = 3;              // default: balanced three-phase
uint8_t g_targetPhase = 0;              // used when phaseCount == 1: 0=L1, 1=L2, 2=L3
uint16_t g_voltage = 230;
uint8_t g_frequency = 50;
uint8_t g_pfPercent = 100;
int16_t g_powerOffsetW = 0;
uint16_t g_staleSeconds = 300;         // 0 = never reject based on age
char g_deviceIdOverride[40] = "";
uint32_t g_lastBindAttemptMs = 0;
uint32_t g_packetCount = 0;
uint32_t g_invalidPacketCount = 0;
uint32_t g_lastPacketMs = 0;
uint32_t g_requestCount = 0;
uint32_t g_responseCount = 0;
uint32_t g_noDataCount = 0;
uint32_t g_unsupportedCount = 0;
uint32_t g_sendFailureCount = 0;
uint32_t g_lastRequestMs = 0;
char g_lastMethod[64] = "";
char g_lastRequesterIp[16] = "";
uint16_t g_lastRequesterPort = 0;
char g_lastTransport[8] = "";
uint32_t g_rpcRequestCount = 0;
uint32_t g_rpcDeniedCount = 0;
char g_rpcAllowlist[128] = "";
WebServer *g_httpServer = nullptr;

// Shelly Gen2+ RPC uses one HTTP/WebSocket TCP endpoint. The dashboard owns port 80,
// so the Shelly RPC sidecar uses port 81 and both Shelly mDNS services advertise that
// same port. The legacy dashboard HTTP RPC routes on port 80 remain available.
WiFiServer g_rpcTcpServer(kRpcTcpPort);
bool g_rpcTcpStarted = false;
WiFiClient g_wsClient;
bool g_wsConnected = false;
char g_wsClientSource[64] = "";
char g_wsFragment[kWsMessageSize + 1] = "";
size_t g_wsFragmentLength = 0;
bool g_wsFragmentActive = false;
uint32_t g_wsHttpRequests = 0;
uint32_t g_wsFramesReceived = 0;
uint32_t g_wsRpcRequests = 0;
uint32_t g_wsNotifications = 0;
uint32_t g_wsDisconnects = 0;
uint32_t g_wsProtocolErrors = 0;
uint32_t g_wsLastNotifyMs = 0;
uint32_t g_wsMinIntervalMs = 500;
bool g_wsHaveSnapshot = false;
bool g_wsDataUnavailable = false;
char g_wsLastEm[768] = "";
char g_wsLastEmData[512] = "";
char g_wsLastNotifyKind[12] = "";

char g_deviceId[40] = "";
char g_macUpper[13] = "";

Preferences g_prefs;
int64_t g_offsetImportWh = 0;
int64_t g_offsetExportWh = 0;
int64_t g_lastImportWh = 0;
int64_t g_lastExportWh = 0;
int64_t g_lastPersistImportWh = 0;
int64_t g_lastPersistExportWh = 0;
bool g_haveCounters = false;
bool g_haveExportCounter = false;  // separate validity: import may be known while export is still N/A
uint32_t g_lastPersistMs = 0;

bool validDeviceId(const char *id) {
  if (!id || !id[0] || strlen(id) >= sizeof(g_deviceId)) return false;
  for (const char *p = id; *p; ++p) {
    const unsigned char c = (unsigned char)*p;
    if (!(isalnum(c) || c == '-' || c == '_' || c == '.')) return false;
  }
  return true;
}

bool validPushAddress(const char *text, IPAddress *parsed = nullptr) {
  if (!text || !text[0]) return false;
  IPAddress ip;
  if (!ip.fromString(text)) return false;
  // Accept ordinary unicast IPv4 destinations only. Broadcast and multicast are deliberately
  // excluded to prevent accidental LAN-wide packet floods from a mistyped destination.
  if (ip[0] == 0 || ip[0] == 127 || ip[0] >= 224) return false;
  // Also reject the network and directed-broadcast address for the gateway's current subnet.
  const IPAddress mask = WiFi.subnetMask();
  bool allHostBitsZero = true;
  bool allHostBitsOne = true;
  for (uint8_t i = 0; i < 4; ++i) {
    const uint8_t hostMask = (uint8_t)~mask[i];
    const uint8_t hostBits = (uint8_t)(ip[i] & hostMask);
    if (hostBits != 0) allHostBitsZero = false;
    if (hostBits != hostMask) allHostBitsOne = false;
  }
  if (allHostBitsZero || allHostBitsOne) return false;
  if (parsed) *parsed = ip;
  return true;
}

// Optional exact-IPv4 allowlist for Shelly RPC. Empty means unrestricted LAN access.
bool validRpcAllowlist(const char *text) {
  if (!text || !text[0]) return true;
  const char *p = text; uint8_t count = 0;
  while (*p) {
    while (*p == ' ' || *p == '\t') ++p;
    char token[16] = ""; size_t used = 0;
    while (*p && *p != ',') { if (used + 1 >= sizeof(token)) return false; token[used++] = *p++; }
    while (used && (token[used - 1] == ' ' || token[used - 1] == '\t')) --used;
    token[used] = '\0'; IPAddress parsed;
    if (!used || !parsed.fromString(token) || ++count > 8) return false;
    if (*p == ',') { ++p; if (!*p) return false; }
  }
  return count > 0;
}
bool rpcClientAllowed(const IPAddress &clientIp) {
  if (!g_rpcAllowlist[0]) return true;
  const char *p = g_rpcAllowlist;
  while (*p) {
    while (*p == ' ' || *p == '\t') ++p;
    char token[16] = ""; size_t used = 0;
    while (*p && *p != ',' && used + 1 < sizeof(token)) token[used++] = *p++;
    while (used && (token[used - 1] == ' ' || token[used - 1] == '\t')) --used;
    token[used] = '\0'; IPAddress candidate;
    if (candidate.fromString(token) && candidate[0] == clientIp[0] &&
        candidate[1] == clientIp[1] && candidate[2] == clientIp[2] && candidate[3] == clientIp[3]) return true;
    if (*p == ',') ++p;
  }
  return false;
}
void recordRpcRequest(const char *method, const IPAddress &ip, uint16_t port, const char *transport) {
  ++g_rpcRequestCount; g_lastRequestMs = millis();
  if (method) strlcpy(g_lastMethod, method, sizeof(g_lastMethod));
  const String ipText = ip.toString(); ipText.toCharArray(g_lastRequesterIp, sizeof(g_lastRequesterIp));
  g_lastRequesterPort = port; strlcpy(g_lastTransport, transport ? transport : "", sizeof(g_lastTransport));
}
void loadConfig() {
  if (g_configLoaded) return;
  g_prefs.begin("obishelly", true);
  g_enabled = g_prefs.getBool("enabled", true);
  if (g_prefs.getBytes("reader", g_readerHandle, sizeof(g_readerHandle)) != sizeof(g_readerHandle))
    memset(g_readerHandle, 0, sizeof(g_readerHandle));
  g_powerSource = g_prefs.getUChar("src", 0); if (g_powerSource > 2) g_powerSource = 0;
  g_phaseCount = g_prefs.getUChar("phases", 3); if (g_phaseCount != 1 && g_phaseCount != 3) g_phaseCount = 3;
  g_targetPhase = g_prefs.getUChar("target", 0); if (g_targetPhase > 2) g_targetPhase = 0;
  { String allow = g_prefs.getString("rpc_allow", ""); allow.trim();
    if (validRpcAllowlist(allow.c_str())) allow.toCharArray(g_rpcAllowlist, sizeof(g_rpcAllowlist)); }
  g_voltage = g_prefs.getUShort("volt", 230); if (g_voltage < 100 || g_voltage > 260) g_voltage = 230;
  g_frequency = g_prefs.getUChar("freq", 50); if (g_frequency != 50 && g_frequency != 60) g_frequency = 50;
  g_pfPercent = g_prefs.getUChar("pf", 100); if (g_pfPercent < 50 || g_pfPercent > 100) g_pfPercent = 100;
  g_powerOffsetW = g_prefs.getShort("offset", 0);
  if (g_powerOffsetW < -10000 || g_powerOffsetW > 10000) g_powerOffsetW = 0;
  g_staleSeconds = g_prefs.getUShort("stale", 300);
  { String id = g_prefs.getString("devid", ""); if (validDeviceId(id.c_str())) id.toCharArray(g_deviceIdOverride, sizeof(g_deviceIdOverride)); }
  g_pushEnabled = g_prefs.getBool("push_on", false);
  { String ip = g_prefs.getString("push_ip", ""); ip.toCharArray(g_pushIp, sizeof(g_pushIp)); }
  g_pushPort = g_prefs.getUShort("push_port", 10101); if (!g_pushPort) g_pushPort = 10101;
  g_pushIntervalS = g_prefs.getUShort("push_sec", 5); if (g_pushIntervalS < 1 || g_pushIntervalS > 3600) g_pushIntervalS = 5;
  { String dst = g_prefs.getString("push_dst", "homeassistant");
    if (validDeviceId(dst.c_str())) dst.toCharArray(g_pushDst, sizeof(g_pushDst)); }
  IPAddress pushIp;
  if (g_pushEnabled && (!validPushAddress(g_pushIp, &pushIp) || !validDeviceId(g_pushDst))) g_pushEnabled = false;
  g_prefs.end();
  g_configLoaded = true;
}

void initIdentity() {
  loadConfig();
  if (g_deviceId[0]) return;
  uint8_t mac[6] = {0};
  WiFi.macAddress(mac);
  snprintf(g_macUpper, sizeof(g_macUpper), "%02X%02X%02X%02X%02X%02X",
           mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]);
  char macLower[13];
  snprintf(macLower, sizeof(macLower), "%02x%02x%02x%02x%02x%02x",
           mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]);
  if (g_deviceIdOverride[0]) strlcpy(g_deviceId, g_deviceIdOverride, sizeof(g_deviceId));
  else snprintf(g_deviceId, sizeof(g_deviceId), "shellypro3em-%s", macLower);
}

String jsonQuote(const String &value) {
  String out;
  out.reserve(value.length() + 8);
  out += '"';
  for (size_t i = 0; i < value.length(); ++i) {
    const uint8_t c = (uint8_t)value[i];
    if (c == '"' || c == '\\') {
      out += '\\';
      out += (char)c;
    } else if (c < 0x20) {
      char escaped[7];
      snprintf(escaped, sizeof(escaped), "\\u%04x", c);
      out += escaped;
    } else {
      out += (char)c;
    }
  }
  out += '"';
  return out;
}

void loadCounterState() {
  if (g_prefsLoaded) return;
  g_prefs.begin("obishelly", true);
  g_offsetImportWh = g_prefs.getLong64("offimp", 0);
  g_offsetExportWh = g_prefs.getLong64("offexp", 0);
  g_lastImportWh = g_prefs.getLong64("lastimp", 0);
  g_lastExportWh = g_prefs.getLong64("lastexp", 0);
  g_haveCounters = g_prefs.getBool("have", false);
  g_haveExportCounter = g_prefs.getBool("haveexp", false);
  g_lastPersistImportWh = g_lastImportWh;
  g_lastPersistExportWh = g_lastExportWh;
  g_prefs.end();
  g_lastPersistMs = millis();
  g_prefsLoaded = true;
}

void persistCounterState() {
  g_prefs.begin("obishelly", false);
  g_prefs.putLong64("offimp", g_offsetImportWh);
  g_prefs.putLong64("offexp", g_offsetExportWh);
  g_prefs.putLong64("lastimp", g_lastImportWh);
  g_prefs.putLong64("lastexp", g_lastExportWh);
  g_prefs.putBool("have", g_haveCounters);
  g_prefs.putBool("haveexp", g_haveExportCounter);
  g_prefs.end();
  g_lastPersistImportWh = g_lastImportWh;
  g_lastPersistExportWh = g_lastExportWh;
  g_lastPersistMs = millis();
}

bool livePower(const Reader &r, int32_t &powerW) {
  uint32_t raw = r.power;
  if (g_powerSource == 1) raw = r.power;
  else if (g_powerSource == 2) raw = r.calcPower;
  else if (obi_na(raw)) raw = r.calcPower;
  if (obi_na(raw)) return false;

  // Match Energy2Shelly's power-offset option. This affects active power only, never
  // cumulative Wh registers; avoid the reserved OBI "not available" sentinel.
  int64_t adjusted = (int64_t)(int32_t)raw + (int64_t)g_powerOffsetW;
  if (adjusted > 2147483646LL) adjusted = 2147483646LL;
  if (adjusted < -2147483647LL) adjusted = -2147483647LL;
  powerW = (int32_t)adjusted;
  return true;
}

const char *powerSourceName(const Reader &r) {
  if (g_powerSource == 1) return "reported";
  if (g_powerSource == 2) return "calculated";
  return obi_na(r.power) ? "calculated" : "reported";
}

String readerHandleHex(const uint8_t h[3]) {
  char b[7]; snprintf(b, sizeof(b), "%02X%02X%02X", h[0], h[1], h[2]); return String(b);
}

// Select an explicitly configured assigned reader, or the freshest assigned reader in Auto mode.
// A manually selected reader never silently falls back to another meter if it goes offline.
Reader *activeReader() {
  loadConfig();
  if (!g_enabled) return nullptr;
  const bool automatic = !(g_readerHandle[0] || g_readerHandle[1] || g_readerHandle[2]);
  Reader *best = nullptr;
  uint32_t bestAge = UINT32_MAX;
  const uint32_t now = millis();
  for (int i = 0; i < MAX_READERS; ++i) {
    Reader &r = readers[i];
    if (!r.used || !r.assigned || !r.haveData || r.lastEnergyMs == 0) continue;
    if (!automatic && memcmp(r.handle, g_readerHandle, 3) != 0) continue;
    const uint32_t age = now - r.lastEnergyMs;
    if (g_staleSeconds && age > (uint32_t)g_staleSeconds * 1000UL) continue;
    int32_t power = 0;
    if (!livePower(r, power)) continue;
    if (!automatic) return &r;
    if (age >= bestAge) continue;
    best = &r;
    bestAge = age;
  }
  return best;
}

void splitPhases(double total, double &a, double &b, double &c) {
  a = b = c = 0.0;
  if (g_phaseCount == 1) {
    if (g_targetPhase == 0) a = total;
    else if (g_targetPhase == 1) b = total;
    else c = total;
    return;
  }
  a = total / 3.0;
  b = total / 3.0;
  c = total - a - b;  // remainder keeps the aggregate exact
}

// Convert cumulative Wh counters into Shelly's monotonic counters. If the OBI reader's
// counter is re-based after a meter swap, preserve continuity instead of making totals fall.
void updateEnergyCounters(const Reader &r, int64_t &importWh, int64_t &exportWh) {
  loadCounterState();
  const bool firstSnapshot = !g_haveCounters;
  bool offsetChanged = false;

  const int64_t rawImport = (int64_t)r.import_;
  int64_t candidateImport = rawImport + g_offsetImportWh;
  if (g_haveCounters && candidateImport < g_lastImportWh) {
    g_offsetImportWh += g_lastImportWh - candidateImport;
    offsetChanged = true;
    candidateImport = g_lastImportWh;
    Serial.printf("[shelly] import counter regressed; applying +%lld Wh continuity offset\n",
                  (long long)g_offsetImportWh);
  }
  g_lastImportWh = candidateImport;

  // If export energy is not available, retain the last valid value; never manufacture a jump to zero.
  if (!obi_na(r.export_)) {
    const int64_t rawExport = (int64_t)r.export_;
    int64_t candidateExport = rawExport + g_offsetExportWh;
    if (g_haveCounters && candidateExport < g_lastExportWh) {
      g_offsetExportWh += g_lastExportWh - candidateExport;
      offsetChanged = true;
      candidateExport = g_lastExportWh;
      Serial.printf("[shelly] export counter regressed; applying +%lld Wh continuity offset\n",
                    (long long)g_offsetExportWh);
    }
    g_lastExportWh = candidateExport;
    g_haveExportCounter = true;
  }

  g_haveCounters = true;
  importWh = g_lastImportWh;
  exportWh = g_lastExportWh;

  const bool deltaReached =
      llabs(g_lastImportWh - g_lastPersistImportWh) >= (int64_t)kPersistDeltaWh ||
      llabs(g_lastExportWh - g_lastPersistExportWh) >= (int64_t)kPersistDeltaWh;
  if (firstSnapshot || offsetChanged || deltaReached ||
      millis() - g_lastPersistMs >= kPersistIntervalMs) {
    persistCounterState();
  }
}

bool buildEmStatus(char *out, size_t outSize, Reader *reader, int32_t &powerOut) {
  if (!reader || !livePower(*reader, powerOut)) return false;
  // Legacy Pro3EM response retained for Marstek UDP/1010. In mono mode only
  // the selected leg reports voltage/frequency; unused legs are inactive.
  const double total = (double)powerOut;
  double phaseA, phaseB, phaseC; splitPhases(total, phaseA, phaseB, phaseC);
  const double voltage = (double)g_voltage, pf = (double)g_pfPercent / 100.0;
  const double apparentA = fabs(phaseA) / pf, apparentB = fabs(phaseB) / pf, apparentC = fabs(phaseC) / pf;
  const double voltageA = (g_phaseCount == 1 && g_targetPhase != 0) ? 0.0 : voltage;
  const double voltageB = (g_phaseCount == 1 && g_targetPhase != 1) ? 0.0 : voltage;
  const double voltageC = (g_phaseCount == 1 && g_targetPhase != 2) ? 0.0 : voltage;
  const double pfA = voltageA > 0 ? pf : 0.0, pfB = voltageB > 0 ? pf : 0.0, pfC = voltageC > 0 ? pf : 0.0;
  const double freqA = voltageA > 0 ? (double)g_frequency : 0.0;
  const double freqB = voltageB > 0 ? (double)g_frequency : 0.0;
  const double freqC = voltageC > 0 ? (double)g_frequency : 0.0;
  const int written = snprintf(out, outSize,
    "{\"id\":0,"
    "\"a_current\":%.2f,\"a_voltage\":%.1f,\"a_act_power\":%.2f,\"a_aprt_power\":%.2f,\"a_pf\":%.2f,\"a_freq\":%.1f,"
    "\"b_current\":%.2f,\"b_voltage\":%.1f,\"b_act_power\":%.2f,\"b_aprt_power\":%.2f,\"b_pf\":%.2f,\"b_freq\":%.1f,"
    "\"c_current\":%.2f,\"c_voltage\":%.1f,\"c_act_power\":%.2f,\"c_aprt_power\":%.2f,\"c_pf\":%.2f,\"c_freq\":%.1f,"
    "\"n_current\":null,\"total_current\":%.2f,\"total_act_power\":%ld,\"total_aprt_power\":%.2f,\"user_calibrated_phase\":[]}",
    fabs(phaseA) / voltage, voltageA, phaseA, apparentA, pfA, freqA,
    fabs(phaseB) / voltage, voltageB, phaseB, apparentB, pfB, freqB,
    fabs(phaseC) / voltage, voltageC, phaseC, apparentC, pfC, freqC,
    (fabs(total) / pf) / voltage, (long)powerOut, fabs(total) / pf);
  return written > 0 && (size_t)written < outSize;
}
bool buildEmDataStatus(char *out, size_t outSize, Reader *reader) {
  if (!reader || obi_na(reader->import_)) return false;
  loadCounterState();
  // If export has never been observed, omit EMData instead of fabricating a zero return counter.
  if (obi_na(reader->export_) && !g_haveExportCounter) return false;
  int64_t importWh = 0, exportWh = 0;
  updateEnergyCounters(*reader, importWh, exportWh);

  // Keep the Wh counters consistent with the selected phase profile.
  double impA, impB, impC, expA, expB, expC;
  splitPhases((double)importWh, impA, impB, impC);
  splitPhases((double)exportWh, expA, expB, expC);

  const int written = snprintf(out, outSize,
    "{\"id\":0,\"a_total_act_energy\":%.2f,\"a_total_act_ret_energy\":%.2f,"
    "\"b_total_act_energy\":%.2f,\"b_total_act_ret_energy\":%.2f,"
    "\"c_total_act_energy\":%.2f,\"c_total_act_ret_energy\":%.2f,"
    "\"total_act\":%.2f,\"total_act_ret\":%.2f}",
    impA, expA, impB, expB, impC, expC,
    (double)importWh, (double)exportWh);
  return written > 0 && (size_t)written < outSize;
}

bool buildEmConfig(char *out, size_t outSize) {
  const char phase = (g_phaseCount == 1) ? (char)('a' + g_targetPhase) : 'a';
  const int written = snprintf(out, outSize,
    "{\"id\":0,\"name\":null,\"blink_mode_selector\":\"active_energy\","
    "\"phase_selector\":\"%c\",\"monitor_phase_sequence\":%s,\"reverse\":{},\"ct_type\":\"120A\"}",
    phase, g_phaseCount == 1 ? "false" : "true");
  return written > 0 && (size_t)written < outSize;
}

// Shelly's monophase profile uses EM1 / EM1Data components. OBI provides one
// aggregate value, so exactly one meter instance is exposed in mono mode.
bool buildEm1Status(char *out, size_t outSize, Reader *reader, int32_t &powerOut) {
  if (!reader || !livePower(*reader, powerOut)) return false;
  const double pf = (double)g_pfPercent / 100.0;
  const double apparent = fabs((double)powerOut) / pf;
  const double current = apparent / (double)g_voltage;
  const int written = snprintf(out, outSize,
    "{\"id\":0,\"voltage\":%.1f,\"current\":%.3f,\"act_power\":%ld,"
    "\"aprt_power\":%.2f,\"pf\":%.2f,\"freq\":%u.0,\"calibration\":\"factory\"}",
    (double)g_voltage, current, (long)powerOut, apparent, pf, (unsigned)g_frequency);
  return written > 0 && (size_t)written < outSize;
}
bool buildEm1DataStatus(char *out, size_t outSize, Reader *reader) {
  if (!reader || obi_na(reader->import_)) return false;
  loadCounterState();
  if (obi_na(reader->export_) && !g_haveExportCounter) return false;
  int64_t importWh = 0, exportWh = 0;
  updateEnergyCounters(*reader, importWh, exportWh);
  const int written = snprintf(out, outSize,
    "{\"id\":0,\"total_act_energy\":%.2f,\"total_act_ret_energy\":%.2f}",
    (double)importWh, (double)exportWh);
  return written > 0 && (size_t)written < outSize;
}
bool buildEm1Config(char *out, size_t outSize) {
  const char *phase = g_targetPhase == 0 ? "L1" : (g_targetPhase == 1 ? "L2" : "L3");
  const int written = snprintf(out, outSize,
    "{\"id\":0,\"name\":\"OBI net meter %s\",\"reverse\":false,\"ct_type\":\"120A\"}", phase);
  return written > 0 && (size_t)written < outSize;
}
bool buildShellyMeterStatus(char *out, size_t outSize, Reader *reader, int32_t &powerOut) {
  return g_phaseCount == 1 ? buildEm1Status(out, outSize, reader, powerOut) : buildEmStatus(out, outSize, reader, powerOut);
}
bool buildShellyMeterDataStatus(char *out, size_t outSize, Reader *reader) {
  return g_phaseCount == 1 ? buildEm1DataStatus(out, outSize, reader) : buildEmDataStatus(out, outSize, reader);
}
bool buildShellyMeterConfig(char *out, size_t outSize) {
  return g_phaseCount == 1 ? buildEm1Config(out, outSize) : buildEmConfig(out, outSize);
}
const char *shellyMeterKey() { return g_phaseCount == 1 ? "em1:0" : "em:0"; }
const char *shellyMeterDataKey() { return g_phaseCount == 1 ? "em1data:0" : "emdata:0"; }
const char *shellyProfileName() { return g_phaseCount == 1 ? "monophase" : "triphase"; }

bool buildDeviceInfo(char *out, size_t outSize) {
  initIdentity();
  const int written = snprintf(out, outSize,
    "{\"id\":\"%s\",\"mac\":\"%s\",\"slot\":1,\"model\":\"SPEM-003CEBEU\","
    "\"gen\":2,\"fw_id\":\"%s\",\"ver\":\"%s\",\"app\":\"Pro3EM\","
    "\"auth_en\":false,\"auth_domain\":null,\"profile\":\"%s\"}",
    g_deviceId, g_macUpper, kShellyFwId, kShellyVersion, shellyProfileName());
  return written > 0 && (size_t)written < outSize;
}

bool buildSysStatus(char *out, size_t outSize) {
  initIdentity();
  const time_t now = time(nullptr);
  const bool timeValid = now > 1700000000;  // do not advertise the epoch as a plausible wall clock
  char timeText[6] = "";
  if (timeValid) {
    struct tm tmNow;
    localtime_r(&now, &tmNow);
    strftime(timeText, sizeof(timeText), "%H:%M", &tmNow);
  }
  const uint32_t fsSize = (uint32_t)LittleFS.totalBytes();
  const uint32_t fsUsed = (uint32_t)LittleFS.usedBytes();
  const uint32_t fsFree = fsSize > fsUsed ? fsSize - fsUsed : 0;
  int written;
  if (timeValid) {
    written = snprintf(out, outSize,
      "{\"mac\":\"%s\",\"restart_required\":false,\"time\":\"%s\",\"unixtime\":%lld,"
      "\"last_sync_ts\":null,\"uptime\":%lu,\"ram_size\":%lu,\"ram_free\":%lu,"
      "\"fs_size\":%lu,\"fs_free\":%lu,\"cfg_rev\":10,\"kvs_rev\":2725,"
      "\"schedule_rev\":0,\"webhook_rev\":0,\"btrelay_rev\":0,\"available_updates\":{}}",
      g_macUpper, timeText, (long long)now,
      (unsigned long)(millis() / 1000UL),
      (unsigned long)ESP.getHeapSize(), (unsigned long)ESP.getFreeHeap(),
      (unsigned long)fsSize, (unsigned long)fsFree);
  } else {
    written = snprintf(out, outSize,
      "{\"mac\":\"%s\",\"restart_required\":false,\"time\":null,\"unixtime\":null,"
      "\"last_sync_ts\":null,\"uptime\":%lu,\"ram_size\":%lu,\"ram_free\":%lu,"
      "\"fs_size\":%lu,\"fs_free\":%lu,\"cfg_rev\":10,\"kvs_rev\":2725,"
      "\"schedule_rev\":0,\"webhook_rev\":0,\"btrelay_rev\":0,\"available_updates\":{}}",
      g_macUpper, (unsigned long)(millis() / 1000UL),
      (unsigned long)ESP.getHeapSize(), (unsigned long)ESP.getFreeHeap(),
      (unsigned long)fsSize, (unsigned long)fsFree);
  }
  return written > 0 && (size_t)written < outSize;
}

bool buildWifiStatus(char *out, size_t outSize) {
  if (WiFi.status() == WL_CONNECTED) {
    const IPAddress ip = WiFi.localIP();
    const String ssid = jsonQuote(WiFi.SSID());
    const int written = snprintf(out, outSize,
      "{\"sta_ip\":\"%u.%u.%u.%u\",\"status\":\"got ip\",\"ssid\":%s,\"rssi\":%d,\"ap_client_count\":0}",
      (unsigned int)ip[0], (unsigned int)ip[1], (unsigned int)ip[2], (unsigned int)ip[3],
      ssid.c_str(), WiFi.RSSI());
    return written > 0 && (size_t)written < outSize;
  }
  const int written = snprintf(out, outSize,
    "{\"sta_ip\":null,\"status\":\"connecting\",\"ssid\":null,\"bssid\":null,\"rssi\":0,\"ap_client_count\":0}");
  return written > 0 && (size_t)written < outSize;
}

bool buildSysConfig(char *out, size_t outSize) {
  initIdentity();
  char dstJson[64] = "null";
  IPAddress pushIp;
  if (g_pushEnabled && validPushAddress(g_pushIp, &pushIp)) {
    snprintf(dstJson, sizeof(dstJson), "\"%s:%u\"", g_pushIp, (unsigned)g_pushPort);
  }
  const char *listenPort = g_enabled ? "1010" : "null";
  const int written = snprintf(out, outSize,
    "{\"device\":{\"name\":null,\"mac\":\"%s\",\"fw_id\":\"%s\",\"eco_mode\":false,"
    "\"profile\":\"%s\",\"discoverable\":false},"
    "\"location\":{\"tz\":\"Europe/Berlin\",\"lat\":0.0,\"lon\":0.0},"
    "\"debug\":{\"mqtt\":{\"enable\":false},\"websocket\":{\"enable\":false},\"udp\":{\"addr\":null}},"
    "\"ui_data\":{},\"rpc_udp\":{\"dst_addr\":%s,\"listen_port\":%s},"
    "\"sntp\":{\"server\":null},\"cfg_rev\":10}",
    g_macUpper, kShellyFwId, shellyProfileName(), dstJson, listenPort);
  return written > 0 && (size_t)written < outSize;
}

bool buildShellyConfig(char *out, size_t outSize) {
  char meterConfig[256], sysConfig[900];
  if (!buildShellyMeterConfig(meterConfig, sizeof(meterConfig)) || !buildSysConfig(sysConfig, sizeof(sysConfig))) return false;
  const IPAddress ip = WiFi.localIP(), mask = WiFi.subnetMask(), gw = WiFi.gatewayIP(), dns = WiFi.dnsIP();
  const String ssid = jsonQuote(WiFi.SSID());
  const int written = snprintf(out, outSize,
    "{\"ble\":{\"enable\":false},\"cloud\":{\"enable\":false,\"server\":null},"
    "\"%s\":%s,\"sys\":%s,"
    "\"wifi\":{\"sta\":{\"ssid\":%s,\"is_open\":false,\"enable\":true,\"ipv4mode\":\"dhcp\","
    "\"ip\":\"%u.%u.%u.%u\",\"netmask\":\"%u.%u.%u.%u\","
    "\"gw\":\"%u.%u.%u.%u\",\"nameserver\":\"%u.%u.%u.%u\"},"
    "\"ws\":{\"enable\":false,\"server\":null,\"ssl_ca\":\"ca.pem\"}}}",
    shellyMeterKey(), meterConfig, sysConfig, ssid.c_str(),
    (unsigned int)ip[0], (unsigned int)ip[1], (unsigned int)ip[2], (unsigned int)ip[3],
    (unsigned int)mask[0], (unsigned int)mask[1], (unsigned int)mask[2], (unsigned int)mask[3],
    (unsigned int)gw[0], (unsigned int)gw[1], (unsigned int)gw[2], (unsigned int)gw[3],
    (unsigned int)dns[0], (unsigned int)dns[1], (unsigned int)dns[2], (unsigned int)dns[3]);
  return written > 0 && (size_t)written < outSize;
}

bool buildShellyStatus(char *out, size_t outSize, Reader *reader, int32_t power) {
  char meter[768], meterData[512] = "{}", sys[640], wifi[256];
  if (!buildShellyMeterStatus(meter, sizeof(meter), reader, power) ||
      !buildSysStatus(sys, sizeof(sys)) || !buildWifiStatus(wifi, sizeof(wifi))) return false;
  const bool haveEnergy = buildShellyMeterDataStatus(meterData, sizeof(meterData), reader);
  double temperature = 25.0;
#ifdef ESP32
  temperature = temperatureRead();
#endif
  int written;
  if (haveEnergy) {
    written = snprintf(out, outSize,
      "{\"ble\":{},\"bthome\":{},\"cloud\":{\"connected\":false},"
      "\"%s\":%s,\"%s\":%s,\"eth\":{\"ip\":null,\"ip6\":null},\"modbus\":{},"
      "\"mqtt\":{\"connected\":false},\"sys\":%s,"
      "\"temperature:0\":{\"id\":0,\"tC\":%.2f,\"tF\":%.2f},\"wifi\":%s}",
      shellyMeterKey(), meter, shellyMeterDataKey(), meterData, sys, temperature,
      (temperature * 9.0 / 5.0) + 32.0, wifi);
  } else {
    written = snprintf(out, outSize,
      "{\"ble\":{},\"bthome\":{},\"cloud\":{\"connected\":false},"
      "\"%s\":%s,\"eth\":{\"ip\":null,\"ip6\":null},\"modbus\":{},"
      "\"mqtt\":{\"connected\":false},\"sys\":%s,"
      "\"temperature:0\":{\"id\":0,\"tC\":%.2f,\"tF\":%.2f},\"wifi\":%s}",
      shellyMeterKey(), meter, sys, temperature, (temperature * 9.0 / 5.0) + 32.0, wifi);
  }
  return written > 0 && (size_t)written < outSize;
}

bool buildRpcResult(const char *method, char *out, size_t outSize) {
  loadConfig();
  Reader *reader = activeReader();
  int32_t power = 0;
  const bool havePower = reader && livePower(*reader, power);

  if (!strcmp(method, "Shelly.GetDeviceInfo")) return buildDeviceInfo(out, outSize);
  if (!strcmp(method, "Shelly.GetStatus")) {
    if (!havePower) return false;
    return buildShellyStatus(out, outSize, reader, power);
  }
  if (!strcmp(method, "Shelly.GetConfig")) return buildShellyConfig(out, outSize);
  if (!strcmp(method, "Shelly.ListMethods")) {
    const int written = snprintf(out, outSize,
      "{\"methods\":[\"EM.GetStatus\",\"EM.GetConfig\",\"EMData.GetStatus\","
      "\"EM1.GetStatus\",\"EM1.GetConfig\",\"EM1Data.GetStatus\","
      "\"Shelly.GetComponents\",\"Shelly.GetConfig\",\"Shelly.GetDeviceInfo\","
      "\"Shelly.GetStatus\",\"Sys.GetConfig\",\"Sys.GetStatus\",\"WiFi.GetStatus\"]}");
    return written > 0 && (size_t)written < outSize;
  }
  if (!strcmp(method, "EM1.GetStatus")) {
    if (g_phaseCount != 1 || !havePower) return false;
    return buildEm1Status(out, outSize, reader, power);
  }
  if (!strcmp(method, "EM1.GetConfig")) {
    if (g_phaseCount != 1) return false;
    return buildEm1Config(out, outSize);
  }
  if (!strcmp(method, "EM1Data.GetStatus")) {
    if (g_phaseCount != 1) return false;
    return buildEm1DataStatus(out, outSize, reader);
  }
  if (!strcmp(method, "EM.GetStatus")) {
    if (!havePower) return false;
    return buildEmStatus(out, outSize, reader, power);
  }
  if (!strcmp(method, "EMData.GetStatus")) return buildEmDataStatus(out, outSize, reader);
  if (!strcmp(method, "EM.GetConfig")) return buildEmConfig(out, outSize);
  if (!strcmp(method, "Sys.GetConfig")) return buildSysConfig(out, outSize);
  if (!strcmp(method, "Sys.GetStatus")) return buildSysStatus(out, outSize);
  if (!strcmp(method, "WiFi.GetStatus")) return buildWifiStatus(out, outSize);

  if (!strcmp(method, "Shelly.GetComponents")) {
    if (!havePower) return false;
    char meter[768], meterData[512] = "{}", meterConfig[256];
    if (!buildShellyMeterStatus(meter, sizeof(meter), reader, power) ||
        !buildShellyMeterConfig(meterConfig, sizeof(meterConfig))) return false;
    (void)buildShellyMeterDataStatus(meterData, sizeof(meterData), reader);
    const int written = snprintf(out, outSize,
      "{\"components\":[{\"key\":\"%s\",\"status\":%s,\"config\":%s},"
      "{\"key\":\"%s\",\"status\":%s,\"config\":{}}],"
      "\"cfg_rev\":1,\"offset\":0,\"total\":2}",
      shellyMeterKey(), meter, meterConfig, shellyMeterDataKey(), meterData);
    return written > 0 && (size_t)written < outSize;
  }
  if (!strcmp(method, "Script.GetCode")) {
    const int written = snprintf(out, outSize, "{\"data\":\"\",\"left\":\"0\"}");
    return written > 0 && (size_t)written < outSize;
  }
  if (!strcmp(method, "Script.List")) {
    const int written = snprintf(out, outSize, "{\"scripts\":[]}");
    return written > 0 && (size_t)written < outSize;
  }
  return false;
}

// Bounded JSON envelope reader. Only top-level RPC members are considered;
// nested params, arrays and strings are skipped so a nested "method"/"id"/"src"
// cannot shadow the actual request envelope.
const char *skipJsonWhitespace(const char *p) {
  while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') ++p;
  return p;
}

bool parseJsonStringToken(const char *&p, const char **rawStart = nullptr, size_t *rawLength = nullptr) {
  if (*p != '"') return false;
  ++p;
  const char *start = p;
  bool escaped = false;
  while (*p) {
    const unsigned char c = (unsigned char)*p;
    if (escaped) {
      escaped = false;
      ++p;
      continue;
    }
    if (c == '\\') {
      escaped = true;
      ++p;
      continue;
    }
    if (c == '"') {
      if (rawStart) *rawStart = start;
      if (rawLength) *rawLength = (size_t)(p - start);
      ++p;
      return true;
    }
    if (c < 0x20) return false;
    ++p;
  }
  return false;
}

const char *skipJsonValue(const char *p) {
  p = skipJsonWhitespace(p);
  if (*p == '"') {
    if (!parseJsonStringToken(p)) return nullptr;
    return p;
  }
  if (*p == '{' || *p == '[') {
    char closers[24];
    uint8_t depth = 1;
    closers[0] = (*p == '{') ? '}' : ']';
    ++p;
    while (*p) {
      if (*p == '"') {
        if (!parseJsonStringToken(p)) return nullptr;
        continue;
      }
      if (*p == '{' || *p == '[') {
        if (depth >= sizeof(closers)) return nullptr;
        closers[depth++] = (*p == '{') ? '}' : ']';
        ++p;
        continue;
      }
      if (*p == '}' || *p == ']') {
        if (depth == 0 || *p != closers[depth - 1]) return nullptr;
        ++p;
        if (--depth == 0) return p;
        continue;
      }
      ++p;
    }
    return nullptr;
  }

  const char *start = p;
  while (*p && *p != ',' && *p != '}' && *p != ']' &&
         *p != ' ' && *p != '\t' && *p != '\r' && *p != '\n') ++p;
  return (p == start) ? nullptr : p;
}

const char *findJsonValue(const char *json, const char *key) {
  if (!json || !key) return nullptr;
  const size_t keyLen = strlen(key);
  const char *p = skipJsonWhitespace(json);
  if (*p++ != '{') return nullptr;

  while (*p) {
    p = skipJsonWhitespace(p);
    if (*p == '}') return nullptr;
    const char *rawKey = nullptr;
    size_t rawKeyLen = 0;
    if (!parseJsonStringToken(p, &rawKey, &rawKeyLen)) return nullptr;
    p = skipJsonWhitespace(p);
    if (*p++ != ':') return nullptr;
    const char *value = skipJsonWhitespace(p);

    if (rawKeyLen == keyLen && !memcmp(rawKey, key, keyLen)) return value;

    p = skipJsonValue(value);
    if (!p) return nullptr;
    p = skipJsonWhitespace(p);
    if (*p == ',') {
      ++p;
      continue;
    }
    if (*p == '}') return nullptr;
    return nullptr;
  }
  return nullptr;
}

bool readJsonString(const char *json, const char *key, char *out, size_t outSize) {
  const char *p = findJsonValue(json, key);
  if (!p || *p != '"' || !out || outSize < 2) return false;
  ++p;
  size_t used = 0;
  while (*p && *p != '"') {
    unsigned char c = (unsigned char)*p++;
    if (c == '\\') {
      const char esc = *p++;
      if (!esc) return false;
      switch (esc) {
        case '"': c = '"'; break;
        case '\\': c = '\\'; break;
        case '/': c = '/'; break;
        case 'b': c = '\b'; break;
        case 'f': c = '\f'; break;
        case 'n': c = '\n'; break;
        case 'r': c = '\r'; break;
        case 't': c = '\t'; break;
        case 'u': {
          unsigned int code = 0;
          for (uint8_t i = 0; i < 4; ++i) {
            const char h = *p++;
            if (!h) return false;
            code <<= 4;
            if (h >= '0' && h <= '9') code |= (unsigned int)(h - '0');
            else if (h >= 'a' && h <= 'f') code |= (unsigned int)(h - 'a' + 10);
            else if (h >= 'A' && h <= 'F') code |= (unsigned int)(h - 'A' + 10);
            else return false;
          }
          // RPC method and source identifiers are ASCII tokens; reject other escaped code points.
          if (code > 0x7F) return false;
          c = (unsigned char)code;
          break;
        }
        default: return false;
      }
    }
    if (c < 0x20 || used + 1 >= outSize) return false;
    out[used++] = (char)c;
  }
  if (*p != '"') return false;
  out[used] = '\0';
  return true;
}

long readJsonLong(const char *json, const char *key, long fallback) {
  const char *p = findJsonValue(json, key);
  if (!p || (*p != '-' && (*p < '0' || *p > '9'))) return fallback;
  char *end = nullptr;
  const long value = strtol(p, &end, 10);
  if (end == p) return fallback;
  end = (char *)skipJsonWhitespace(end);
  if (*end != ',' && *end != '}') return fallback;
  return value;
}

void copySafeRpcSource(const char *raw, char *safe, size_t safeSize) {
  size_t used = 0;
  if (!raw) { safe[0] = '\0'; return; }
  for (const char *p = raw; *p && used + 1 < safeSize; ++p) {
    const char c = *p;
    if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
        (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.') safe[used++] = c;
  }
  safe[used] = '\0';
}

bool isKnownMethodWithoutLiveData(const char *method) {
  return !strcmp(method, "EM.GetStatus") ||
         !strcmp(method, "EMData.GetStatus") ||
         !strcmp(method, "EM1.GetStatus") ||
         !strcmp(method, "EM1Data.GetStatus") ||
         !strcmp(method, "Shelly.GetStatus") ||
         !strcmp(method, "Shelly.GetComponents");
}

bool buildRpcEnvelope(char *out, size_t outSize, long id, const char *source,
                      const char *result, const char *errorMethod = nullptr) {
  if (!out || outSize == 0) return false;
  initIdentity();
  int written = 0;
  if (errorMethod) {
    written = snprintf(out, outSize,
      "{\"id\":%ld,\"src\":\"%s\",\"error\":{\"code\":-32601,\"message\":\"Method not found: %s\"}}",
      id, g_deviceId, errorMethod);
  } else if (source && source[0]) {
    written = snprintf(out, outSize,
      "{\"id\":%ld,\"src\":\"%s\",\"dst\":\"%s\",\"result\":%s}",
      id, g_deviceId, source, result ? result : "null");
  } else {
    written = snprintf(out, outSize,
      "{\"id\":%ld,\"src\":\"%s\",\"result\":%s}",
      id, g_deviceId, result ? result : "null");
  }
  return written > 0 && (size_t)written < outSize;
}

bool validMethodName(const char *method) {
  if (!method || !method[0]) return false;
  for (size_t i = 0; method[i]; ++i) {
    const char c = method[i];
    if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
          (c >= '0' && c <= '9') || c == '.' || c == '_')) return false;
  }
  return true;
}

void handleUdpPacket(int packetSize) {
  ++g_packetCount;
  g_lastPacketMs = millis();
  uint8_t packet[kPacketSize];
  if (packetSize <= 0 || (size_t)packetSize >= sizeof(packet)) {
    ++g_invalidPacketCount;
    while (g_udp.available()) (void)g_udp.read();
    return;
  }
  const int len = g_udp.read(packet, sizeof(packet) - 1);
  if (len <= 0) {
    ++g_invalidPacketCount;
    return;
  }
  packet[len] = '\0';

  char method[64] = "";
  char requestSource[64] = "";
  char safeSource[64] = "";
  if (!readJsonString((const char *)packet, "method", method, sizeof(method)) ||
      !validMethodName(method)) {
    ++g_invalidPacketCount;
    return;
  }
  const bool hasSource = readJsonString((const char *)packet, "src", requestSource, sizeof(requestSource));
  if (hasSource) copySafeRpcSource(requestSource, safeSource, sizeof(safeSource));

  initIdentity();
  const long id = readJsonLong((const char *)packet, "id", 0);
  const IPAddress remoteIp = g_udp.remoteIP();
  const uint16_t remotePort = g_udp.remotePort();
  ++g_requestCount;
  recordRpcRequest(method, remoteIp, remotePort, "UDP");
  const bool shouldLog = g_requestCount == 1 || g_requestCount % 100 == 0;

  char result[kResultSize] = "";
  char response[kResponseSize] = "";
  const bool ok = buildRpcResult(method, result, sizeof(result));
  if (!ok && isKnownMethodWithoutLiveData(method)) {
    ++g_noDataCount;
    if (shouldLog) {
      Serial.printf("[shelly] UDP RPC #%lu %s from %s:%u ignored: no fresh reader value\n",
        (unsigned long)g_requestCount, method, remoteIp.toString().c_str(), remotePort);
    }
    return;  // don't report a false zero to the battery
  }
  if (!ok && !isKnownMethodWithoutLiveData(method)) ++g_unsupportedCount;
  const bool envelopeOk = ok
      ? buildRpcEnvelope(response, sizeof(response), id, safeSource, result)
      : buildRpcEnvelope(response, sizeof(response), id, safeSource, nullptr, method);
  if (!envelopeOk) {
    ++g_sendFailureCount;
    return;
  }

  const size_t written = strlen(response);
  if (written == 0 || written >= sizeof(response) || written > 1400) {
    ++g_sendFailureCount;
    return;
  }
  g_udp.beginPacket(remoteIp, remotePort);
  g_udp.write((const uint8_t *)response, written);
  const bool sent = g_udp.endPacket() == 1;
  if (sent) ++g_responseCount;
  else ++g_sendFailureCount;
  if (shouldLog) {
    Serial.printf("[shelly] UDP RPC #%lu %s from %s:%u -> %s\n",
      (unsigned long)g_requestCount, method, remoteIp.toString().c_str(),
      remotePort, sent ? "reply sent" : "reply failed");
  }
}

void sendHttpMethod(const char *method) {
  if (!g_httpServer) return;
  const IPAddress remoteIp = g_httpServer->client().remoteIP();
  const uint16_t remotePort = g_httpServer->client().remotePort();
  if (!rpcClientAllowed(remoteIp)) {
    ++g_rpcDeniedCount;
    g_httpServer->send(403, "application/json", "{\"error\":{\"code\":-32003,\"message\":\"Client not allowed\"}}");
    return;
  }
  recordRpcRequest(method, remoteIp, remotePort, "HTTP");
  if (!shellyemu_enabled()) {
    g_httpServer->send(503, "application/json", "{\"error\":{\"code\":-32000,\"message\":\"Shelly emulator disabled\"}}");
    return;
  }
  char result[kResultSize] = "";
  if (buildRpcResult(method, result, sizeof(result))) {
    g_httpServer->send(200, "application/json", result);
    return;
  }
  if (isKnownMethodWithoutLiveData(method)) {
    g_httpServer->send(503, "application/json",
      "{\"error\":{\"code\":-32000,\"message\":\"No fresh OBI reader measurement\"}}");
  } else {
    g_httpServer->send(404, "application/json",
      "{\"error\":{\"code\":-32601,\"message\":\"Method not found\"}}");
  }
}

void handleHttpRpc() {
  if (!g_httpServer) return;
  const IPAddress remoteIp = g_httpServer->client().remoteIP();
  const uint16_t remotePort = g_httpServer->client().remotePort();
  if (!rpcClientAllowed(remoteIp)) {
    ++g_rpcDeniedCount;
    g_httpServer->send(403, "application/json", "{\"error\":{\"code\":-32003,\"message\":\"Client not allowed\"}}");
    return;
  }
  if (!shellyemu_enabled()) {
    g_httpServer->send(503, "application/json", "{\"error\":{\"code\":-32000,\"message\":\"Shelly emulator disabled\"}}");
    return;
  }
  const String body = g_httpServer->arg("plain");
  if (body.length() == 0 || body.length() >= kPacketSize) {
    g_httpServer->send(400, "application/json",
      "{\"error\":{\"code\":-32600,\"message\":\"Invalid request\"}}");
    return;
  }
  char method[64] = "";
  char requestSource[64] = "";
  char safeSource[64] = "";
  if (!readJsonString(body.c_str(), "method", method, sizeof(method)) || !validMethodName(method)) {
    g_httpServer->send(400, "application/json",
      "{\"error\":{\"code\":-32600,\"message\":\"Invalid request\"}}");
    return;
  }
  if (readJsonString(body.c_str(), "src", requestSource, sizeof(requestSource))) {
    copySafeRpcSource(requestSource, safeSource, sizeof(safeSource));
  }
  const long id = readJsonLong(body.c_str(), "id", 0);
  recordRpcRequest(method, remoteIp, remotePort, "HTTP");
  char result[kResultSize] = "";
  char response[kResponseSize] = "";
  const bool ok = buildRpcResult(method, result, sizeof(result));
  if (!ok && isKnownMethodWithoutLiveData(method)) {
    g_httpServer->send(503, "application/json",
      "{\"error\":{\"code\":-32000,\"message\":\"No fresh OBI reader measurement\"}}");
    return;
  }
  const bool envelopeOk = ok
      ? buildRpcEnvelope(response, sizeof(response), id, safeSource, result)
      : buildRpcEnvelope(response, sizeof(response), id, safeSource, nullptr, method);
  if (!envelopeOk) {
    g_httpServer->send(500, "application/json", "{\"error\":{\"code\":-32603,\"message\":\"Response too large\"}}");
    return;
  }
  g_httpServer->send(ok ? 200 : 404, "application/json", response);
}

bool buildRpcErrorEnvelope(char *out, size_t outSize, long id, const char *source,
                           int code, const char *message) {
  if (!out || outSize == 0) return false;
  initIdentity();
  int written;
  if (source && source[0]) {
    written = snprintf(out, outSize,
      "{\"id\":%ld,\"src\":\"%s\",\"dst\":\"%s\",\"error\":{\"code\":%d,\"message\":\"%s\"}}",
      id, g_deviceId, source, code, message ? message : "RPC error");
  } else {
    written = snprintf(out, outSize,
      "{\"id\":%ld,\"src\":\"%s\",\"error\":{\"code\":%d,\"message\":\"%s\"}}",
      id, g_deviceId, code, message ? message : "RPC error");
  }
  return written > 0 && (size_t)written < outSize;
}

bool readTcpLine(WiFiClient &client, char *out, size_t outSize, uint32_t timeoutMs) {
  if (!out || outSize < 2) return false;
  size_t used = 0;
  const uint32_t started = millis();
  while ((uint32_t)(millis() - started) < timeoutMs) {
    while (client.available()) {
      const int value = client.read();
      if (value < 0) break;
      if (value == '\r') continue;
      if (value == '\n') {
        out[used] = '\0';
        return true;
      }
      if (used + 1 >= outSize) return false;
      out[used++] = (char)value;
    }
    if (!client.connected()) break;
    delay(1);
  }
  out[used] = '\0';
  return used > 0;
}

bool readTcpExact(WiFiClient &client, uint8_t *out, size_t length) {
  if (length == 0) return true;
  return client.readBytes(out, length) == length;
}

bool startsWithNoCase(const char *value, const char *prefix) {
  return value && prefix && strncasecmp(value, prefix, strlen(prefix)) == 0;
}

void writeRpcHttpResponse(WiFiClient &client, int status, const char *body) {
  const char *reason = status == 200 ? "OK" :
                       status == 400 ? "Bad Request" :
                       status == 403 ? "Forbidden" :
                       status == 404 ? "Not Found" :
                       status == 426 ? "Upgrade Required" :
                       status == 503 ? "Service Unavailable" : "Internal Server Error";
  const size_t bodyLength = body ? strlen(body) : 0;
  client.printf("HTTP/1.1 %d %s\r\n"
                "Content-Type: application/json\r\n"
                "Content-Length: %u\r\n"
                "Cache-Control: no-store\r\n"
                "Connection: close\r\n\r\n",
                status, reason, (unsigned)bodyLength);
  if (bodyLength) client.write((const uint8_t *)body, bodyLength);
  client.flush();
}

bool websocketSendFrame(uint8_t opcode, const uint8_t *payload, size_t length) {
  if (!g_wsClient.connected() || length > 65535) return false;
  uint8_t header[4];
  size_t headerLength = 2;
  header[0] = (uint8_t)(0x80 | (opcode & 0x0F));
  if (length < 126) {
    header[1] = (uint8_t)length;
  } else {
    header[1] = 126;
    header[2] = (uint8_t)((length >> 8) & 0xFF);
    header[3] = (uint8_t)(length & 0xFF);
    headerLength = 4;
  }
  if (g_wsClient.write(header, headerLength) != headerLength) return false;
  if (length && g_wsClient.write(payload, length) != length) return false;
  return true;
}

bool websocketSendText(const char *text) {
  return text && websocketSendFrame(0x1, (const uint8_t *)text, strlen(text));
}

void websocketReset(bool countDisconnect) {
  if (g_wsClient) g_wsClient.stop();
  g_wsConnected = false;
  g_wsClientSource[0] = '\0';
  g_wsFragmentLength = 0;
  g_wsFragmentActive = false;
  g_wsHaveSnapshot = false;
  g_wsDataUnavailable = false;
  g_wsLastNotifyMs = 0;
  g_wsLastEm[0] = '\0';
  g_wsLastEmData[0] = '\0';
  if (countDisconnect) ++g_wsDisconnects;
}

void websocketClose(uint16_t code) {
  uint8_t payload[2] = {(uint8_t)(code >> 8), (uint8_t)(code & 0xFF)};
  (void)websocketSendFrame(0x8, payload, sizeof(payload));
  websocketReset(true);
}

bool websocketHandshake(WiFiClient &client, const char *key) {
  if (!key || !key[0] || strlen(key) > 80) return false;
  static const char kGuid[] = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
  char source[128];
  const int sourceLength = snprintf(source, sizeof(source), "%s%s", key, kGuid);
  if (sourceLength <= 0 || (size_t)sourceLength >= sizeof(source)) return false;
  unsigned char digest[20];
  if (mbedtls_sha1_ret((const unsigned char *)source, (size_t)sourceLength, digest) != 0) return false;
  unsigned char encoded[48];
  size_t encodedLength = 0;
  if (mbedtls_base64_encode(encoded, sizeof(encoded) - 1, &encodedLength,
                            digest, sizeof(digest)) != 0 || encodedLength >= sizeof(encoded)) return false;
  encoded[encodedLength] = '\0';
  client.printf("HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                "Sec-WebSocket-Accept: %s\r\n"
                "Server: OpenOBI-ShellyRPC\r\n\r\n",
                (const char *)encoded);
  client.flush();
  return client.connected();
}

void handleRpcTcpHttp(WiFiClient &client) {
  client.setTimeout(250);
  char requestLine[256] = "";
  if (!readTcpLine(client, requestLine, sizeof(requestLine), 700)) {
    writeRpcHttpResponse(client, 400, "{\"error\":{\"code\":-32600,\"message\":\"Invalid request\"}}");
    client.stop();
    return;
  }
  char httpMethod[8] = "";
  char path[160] = "";
  char httpVersion[16] = "";
  if (sscanf(requestLine, "%7s %159s %15s", httpMethod, path, httpVersion) != 3) {
    writeRpcHttpResponse(client, 400, "{\"error\":{\"code\":-32600,\"message\":\"Invalid request\"}}");
    client.stop();
    return;
  }
  bool isUpgrade = false;
  char websocketKey[96] = "";
  size_t contentLength = 0;
  char headerLine[256] = "";
  bool headersComplete = false;
  const uint32_t headerStarted = millis();
  while ((uint32_t)(millis() - headerStarted) < 1200UL) {
    if (!readTcpLine(client, headerLine, sizeof(headerLine), 250)) break;
    if (!headerLine[0]) { headersComplete = true; break; }
    if (startsWithNoCase(headerLine, "Upgrade:")) {
      const char *value = strchr(headerLine, ':');
      if (value) {
        while (*++value == ' ' || *value == '\t') {}
        isUpgrade = startsWithNoCase(value, "websocket");
      }
    } else if (startsWithNoCase(headerLine, "Sec-WebSocket-Key:")) {
      const char *value = strchr(headerLine, ':');
      if (value) {
        while (*++value == ' ' || *value == '\t') {}
        strlcpy(websocketKey, value, sizeof(websocketKey));
      }
    } else if (startsWithNoCase(headerLine, "Content-Length:")) {
      const char *value = strchr(headerLine, ':');
      if (value) {
        char *end = nullptr;
        const unsigned long parsed = strtoul(value + 1, &end, 10);
        if (end != value + 1 && parsed <= kPacketSize - 1) contentLength = (size_t)parsed;
        else if (parsed > kPacketSize - 1) contentLength = kPacketSize;
      }
    }
  }
  if (!headersComplete) {
    writeRpcHttpResponse(client, 400, "{\"error\":{\"code\":-32600,\"message\":\"Incomplete HTTP headers\"}}");
    client.stop();
    return;
  }
  char *query = strchr(path, '?');
  if (query) *query = '\0';

  if (!strcmp(httpMethod, "GET") && !strcmp(path, "/rpc") && isUpgrade) {
    if (!websocketHandshake(client, websocketKey)) {
      client.stop();
      ++g_wsProtocolErrors;
      return;
    }
    websocketReset(false);
    g_wsClient = client;
    g_wsClient.setNoDelay(true);
    g_wsClient.setTimeout(150);
    g_wsConnected = true;
    ++g_wsHttpRequests;
    Serial.printf("[shelly] WebSocket RPC connected on :%u\n", kRpcTcpPort);
    return; // the socket remains open; shellyemu_service() owns subsequent frames
  }

  if (!shellyemu_enabled()) {
    writeRpcHttpResponse(client, 503, "{\"error\":{\"code\":-32000,\"message\":\"Shelly emulator disabled\"}}");
    client.stop();
    return;
  }

  char response[kResponseSize] = "";
  int status = 200;
  // Home Assistant first probes GET /shelly on the discovered mDNS port before opening /rpc.
  // Return the same Gen2 device metadata as Shelly.GetDeviceInfo, without an RPC envelope.
  if (!strcmp(httpMethod, "GET") && !strcmp(path, "/shelly")) {
    recordRpcRequest("Shelly.GetDeviceInfo", client.remoteIP(), client.remotePort(), "TCP");
    if (!buildDeviceInfo(response, sizeof(response))) {
      status = 500;
      strlcpy(response, "{\"error\":{\"code\":-32603,\"message\":\"Device info unavailable\"}}", sizeof(response));
    }
  } else if (!strcmp(httpMethod, "GET") && !strncmp(path, "/rpc/", 5)) {
    char method[64] = "";
    if (strlen(path + 5) >= sizeof(method)) {
      status = 400;
      strlcpy(response, "{\"error\":{\"code\":-32600,\"message\":\"Invalid method\"}}", sizeof(response));
    } else {
      strlcpy(method, path + 5, sizeof(method));
      if (!validMethodName(method)) {
        status = 400;
        strlcpy(response, "{\"error\":{\"code\":-32600,\"message\":\"Invalid method\"}}", sizeof(response));
      } else {
        recordRpcRequest(method, client.remoteIP(), client.remotePort(), "TCP");
        char result[kResultSize] = "";
        if (buildRpcResult(method, result, sizeof(result))) strlcpy(response, result, sizeof(response));
        else if (isKnownMethodWithoutLiveData(method)) {
          status = 503;
          strlcpy(response, "{\"error\":{\"code\":-32000,\"message\":\"No fresh OBI reader measurement\"}}", sizeof(response));
        } else {
          status = 404;
          strlcpy(response, "{\"error\":{\"code\":-32601,\"message\":\"Method not found\"}}", sizeof(response));
        }
      }
    }
  } else if (!strcmp(httpMethod, "POST") && !strcmp(path, "/rpc")) {
    if (contentLength == 0 || contentLength >= kPacketSize) {
      status = 400;
      strlcpy(response, "{\"error\":{\"code\":-32600,\"message\":\"Invalid request body\"}}", sizeof(response));
    } else {
      char body[kPacketSize] = "";
      if (!readTcpExact(client, (uint8_t *)body, contentLength)) {
        status = 400;
        strlcpy(response, "{\"error\":{\"code\":-32600,\"message\":\"Incomplete request body\"}}", sizeof(response));
      } else {
        body[contentLength] = '\0';
        char method[64] = "";
        char requestSource[64] = "";
        char safeSource[64] = "";
        const bool validRequest = readJsonString(body, "method", method, sizeof(method)) && validMethodName(method);
        if (!validRequest) {
          status = 400;
          strlcpy(response, "{\"error\":{\"code\":-32600,\"message\":\"Invalid request\"}}", sizeof(response));
        } else {
          recordRpcRequest(method, client.remoteIP(), client.remotePort(), "TCP");
          if (readJsonString(body, "src", requestSource, sizeof(requestSource)))
            copySafeRpcSource(requestSource, safeSource, sizeof(safeSource));
          const long id = readJsonLong(body, "id", 0);
          char result[kResultSize] = "";
          if (buildRpcResult(method, result, sizeof(result))) {
            if (!buildRpcEnvelope(response, sizeof(response), id, safeSource, result)) {
              status = 500;
              strlcpy(response, "{\"error\":{\"code\":-32603,\"message\":\"Response too large\"}}", sizeof(response));
            }
          } else if (isKnownMethodWithoutLiveData(method)) {
            status = 200;
            buildRpcErrorEnvelope(response, sizeof(response), id, safeSource, -32000,
                                  "No fresh OBI reader measurement");
          } else {
            status = 200;
            buildRpcEnvelope(response, sizeof(response), id, safeSource, nullptr, method);
          }
        }
      }
    }
  } else if (!strcmp(httpMethod, "GET") && !strcmp(path, "/rpc")) {
    status = 426;
    strlcpy(response, "{\"error\":{\"code\":-32600,\"message\":\"WebSocket upgrade required\"}}", sizeof(response));
  } else {
    status = 404;
    strlcpy(response, "{\"error\":{\"code\":-32601,\"message\":\"Not found\"}}", sizeof(response));
  }
  writeRpcHttpResponse(client, status, response);
  client.stop();
  ++g_wsHttpRequests;
}

void handleWebSocketRpcMessage(char *json) {
  char method[64] = "";
  char requestSource[64] = "";
  char safeSource[64] = "";
  const long id = readJsonLong(json, "id", 0);
  if (!readJsonString(json, "method", method, sizeof(method)) || !validMethodName(method)) {
    char error[kResponseSize] = "";
    buildRpcErrorEnvelope(error, sizeof(error), id, nullptr, -32600, "Invalid RPC request");
    if (!websocketSendText(error)) websocketReset(true);
    ++g_wsProtocolErrors;
    return;
  }
  if (readJsonString(json, "src", requestSource, sizeof(requestSource))) {
    copySafeRpcSource(requestSource, safeSource, sizeof(safeSource));
    if (safeSource[0]) strlcpy(g_wsClientSource, safeSource, sizeof(g_wsClientSource));
  }
  ++g_wsRpcRequests;
  recordRpcRequest(method, g_wsClient.remoteIP(), g_wsClient.remotePort(), "WS");

  char result[kResultSize] = "";
  char response[kResponseSize] = "";
  if (buildRpcResult(method, result, sizeof(result))) {
    if (!buildRpcEnvelope(response, sizeof(response), id, safeSource, result)) {
      buildRpcErrorEnvelope(response, sizeof(response), id, safeSource, -32603, "Response too large");
    }
  } else if (isKnownMethodWithoutLiveData(method)) {
    buildRpcErrorEnvelope(response, sizeof(response), id, safeSource, -32000,
                          "No fresh OBI reader measurement");
  } else {
    buildRpcEnvelope(response, sizeof(response), id, safeSource, nullptr, method);
  }
  if (!websocketSendText(response)) {
    websocketReset(true);
    return;
  }
}

void serviceWebSocketFrames() {
  if (!g_wsConnected) return;
  if (!g_wsClient.connected()) {
    websocketReset(true);
    return;
  }
  if (g_wsClient.available() < 2) return;

  uint8_t header[2];
  if (!readTcpExact(g_wsClient, header, sizeof(header))) {
    websocketClose(1002);
    ++g_wsProtocolErrors;
    return;
  }
  const bool fin = (header[0] & 0x80) != 0;
  const uint8_t opcode = (uint8_t)(header[0] & 0x0F);
  const bool masked = (header[1] & 0x80) != 0;
  uint64_t payloadLength = (uint64_t)(header[1] & 0x7F);
  if ((header[0] & 0x70) != 0 || !masked) {
    websocketClose(1002);
    ++g_wsProtocolErrors;
    return;
  }
  if (payloadLength == 126) {
    uint8_t extended[2];
    if (!readTcpExact(g_wsClient, extended, sizeof(extended))) {
      websocketClose(1002);
      ++g_wsProtocolErrors;
      return;
    }
    payloadLength = ((uint64_t)extended[0] << 8) | extended[1];
  } else if (payloadLength == 127) {
    websocketClose(1009);
    ++g_wsProtocolErrors;
    return;
  }
  const bool controlFrame = opcode >= 0x8;
  if (payloadLength > kWsMessageSize || (controlFrame && (!fin || payloadLength > 125))) {
    websocketClose(1009);
    ++g_wsProtocolErrors;
    return;
  }
  uint8_t mask[4];
  if (!readTcpExact(g_wsClient, mask, sizeof(mask))) {
    websocketClose(1002);
    ++g_wsProtocolErrors;
    return;
  }
  uint8_t payload[kWsMessageSize];
  if (payloadLength && !readTcpExact(g_wsClient, payload, (size_t)payloadLength)) {
    websocketClose(1002);
    ++g_wsProtocolErrors;
    return;
  }
  for (size_t i = 0; i < (size_t)payloadLength; ++i) payload[i] ^= mask[i & 3];
  ++g_wsFramesReceived;

  if (opcode == 0x8) {
    websocketClose(1000);
  } else if (opcode == 0x9) {
    if (!websocketSendFrame(0xA, payload, (size_t)payloadLength)) websocketReset(true);
  } else if (opcode == 0xA) {
    // Pong received; the TCP connection remains active.
  } else if (opcode == 0x1) {
    if (g_wsFragmentActive) {
      websocketClose(1002);
      ++g_wsProtocolErrors;
    } else if (fin) {
      char message[kWsMessageSize + 1];
      memcpy(message, payload, (size_t)payloadLength);
      message[payloadLength] = '\0';
      handleWebSocketRpcMessage(message);
    } else {
      memcpy(g_wsFragment, payload, (size_t)payloadLength);
      g_wsFragmentLength = (size_t)payloadLength;
      g_wsFragment[g_wsFragmentLength] = '\0';
      g_wsFragmentActive = true;
    }
  } else if (opcode == 0x0 && g_wsFragmentActive) {
    if (g_wsFragmentLength + (size_t)payloadLength > kWsMessageSize) {
      websocketClose(1009);
      ++g_wsProtocolErrors;
    } else {
      memcpy(g_wsFragment + g_wsFragmentLength, payload, (size_t)payloadLength);
      g_wsFragmentLength += (size_t)payloadLength;
      g_wsFragment[g_wsFragmentLength] = '\0';
      if (fin) {
        handleWebSocketRpcMessage(g_wsFragment);
        g_wsFragmentLength = 0;
        g_wsFragmentActive = false;
      }
    }
  } else {
    websocketClose(1003);
    ++g_wsProtocolErrors;
  }
}

void serviceWebSocketNotify() {
  if (!g_wsConnected || !g_wsClient.connected() || !g_wsClientSource[0]) return;

  Reader *reader = activeReader();
  int32_t power = 0;
  char em[768] = "";
  if (!reader || !buildShellyMeterStatus(em, sizeof(em), reader, power)) {
    if (!g_wsDataUnavailable) g_wsDataUnavailable = true;
    g_wsHaveSnapshot = false;
    return;
  }
  const time_t now = time(nullptr);
  if (now <= 1700000000) {
    g_wsDataUnavailable = true;
    g_wsHaveSnapshot = false;
    return;
  }
  g_wsDataUnavailable = false;

  char emdata[512] = "";
  const bool haveEnergy = buildShellyMeterDataStatus(emdata, sizeof(emdata), reader);
  const bool powerChanged = !g_wsHaveSnapshot || strcmp(em, g_wsLastEm) != 0;
  const bool energyChanged = haveEnergy &&
      (!g_wsHaveSnapshot || strcmp(emdata, g_wsLastEmData) != 0);
  const uint32_t nowMs = millis();
  const bool heartbeatDue = !g_wsLastNotifyMs ||
      (uint32_t)(nowMs - g_wsLastNotifyMs) >= kWsHeartbeatIntervalMs;
  if (!powerChanged && !energyChanged && !heartbeatDue) return;
  if (g_wsLastNotifyMs && (uint32_t)(nowMs - g_wsLastNotifyMs) < kPushMinIntervalMs) return;

  char params[1400];
  int written = snprintf(params, sizeof(params), "{\"ts\":%lld", (long long)now);
  if (written <= 0 || (size_t)written >= sizeof(params)) return;
  size_t used = (size_t)written;
  if (heartbeatDue || powerChanged) {
    written = snprintf(params + used, sizeof(params) - used, ",\"%s\":%s", shellyMeterKey(), em);
    if (written <= 0 || (size_t)written >= sizeof(params) - used) return;
    used += (size_t)written;
  }
  if (haveEnergy && (heartbeatDue || energyChanged)) {
    written = snprintf(params + used, sizeof(params) - used, ",\"%s\":%s", shellyMeterDataKey(), emdata);
    if (written <= 0 || (size_t)written >= sizeof(params) - used) return;
    used += (size_t)written;
  }
  if (used + 2 >= sizeof(params)) return;
  params[used++] = '}';
  params[used] = '\0';

  char packet[kResponseSize];
  const int packetLength = snprintf(packet, sizeof(packet),
      "{\"src\":\"%s\",\"method\":\"NotifyStatus\",\"params\":%s}", g_deviceId, params);
  if (packetLength <= 0 || (size_t)packetLength >= sizeof(packet)) return;
  if (!websocketSendText(packet)) {
    websocketReset(true);
    return;
  }
  ++g_wsNotifications;
  g_wsLastNotifyMs = nowMs;
  strlcpy(g_wsLastNotifyKind, heartbeatDue ? "heartbeat" : "change", sizeof(g_wsLastNotifyKind));
  strlcpy(g_wsLastEm, em, sizeof(g_wsLastEm));
  if (haveEnergy) strlcpy(g_wsLastEmData, emdata, sizeof(g_wsLastEmData));
  else g_wsLastEmData[0] = '\0';
  g_wsHaveSnapshot = true;
}

void serviceRpcTcp() {
  if (!g_rpcTcpStarted) return;
  if (g_wsConnected) {
    serviceWebSocketFrames();
    if (g_wsConnected) serviceWebSocketNotify();
    // One persistent WebSocket client is supported on the ESP32-C3.
    WiFiClient extra = g_rpcTcpServer.available();
    if (extra) {
      if (!rpcClientAllowed(extra.remoteIP())) {
        ++g_rpcDeniedCount;
        writeRpcHttpResponse(extra, 403, "{\"error\":{\"code\":-32003,\"message\":\"Client not allowed\"}}");
      } else {
        writeRpcHttpResponse(extra, 503, "{\"error\":{\"code\":-32000,\"message\":\"Shelly RPC connection limit reached\"}}");
      }
      extra.stop();
    }
    return;
  }
  WiFiClient incoming = g_rpcTcpServer.available();
  if (!incoming) return;
  if (!rpcClientAllowed(incoming.remoteIP())) {
    ++g_rpcDeniedCount;
    writeRpcHttpResponse(incoming, 403, "{\"error\":{\"code\":-32003,\"message\":\"Client not allowed\"}}");
    incoming.stop();
    return;
  }
  handleRpcTcpHttp(incoming);
}

} // namespace

void shellyemu_handle_cfg() {
  if (!g_httpServer) return;
  auto bad = [](const char *why) {
    g_httpServer->send(400, "application/json", String("{\"ok\":false,\"err\":") + jsonQuote(why) + "}");
  };
  auto parseNumber = [](const String &raw, long minValue, long maxValue, long &value) -> bool {
    if (!raw.length()) return false;
    char *end = nullptr;
    long parsed = strtol(raw.c_str(), &end, 10);
    if (end == raw.c_str() || *end != '\0' || parsed < minValue || parsed > maxValue) return false;
    value = parsed;
    return true;
  };

  String enabledText = g_httpServer->arg("on");
  if (enabledText != "0" && enabledText != "1" && enabledText != "true" && enabledText != "false") {
    bad("enabled"); return;
  }
  const bool newEnabled = enabledText == "1" || enabledText == "true";
  String readerText = g_httpServer->arg("reader");
  readerText.trim();
  uint8_t newReader[3] = {0, 0, 0};
  if (readerText.length() && readerText != "auto") {
    if (readerText.length() != 6) { bad("reader"); return; }
    for (uint8_t i = 0; i < 3; ++i) {
      const char a = readerText[i * 2], b = readerText[i * 2 + 1];
      if (!isxdigit((unsigned char)a) || !isxdigit((unsigned char)b)) { bad("reader"); return; }
      char pair[3] = {a, b, 0};
      newReader[i] = (uint8_t)strtoul(pair, nullptr, 16);
    }
  }

  long src, phases, target, voltage, frequency, pf, offset, stale;
  if (!parseNumber(g_httpServer->arg("src"), 0, 2, src) ||
      !parseNumber(g_httpServer->arg("phases"), 1, 3, phases) || (phases != 1 && phases != 3) ||
      !parseNumber(g_httpServer->arg("target"), 0, 2, target) ||
      !parseNumber(g_httpServer->arg("volt"), 100, 260, voltage) ||
      !parseNumber(g_httpServer->arg("freq"), 50, 60, frequency) || (frequency != 50 && frequency != 60) ||
      !parseNumber(g_httpServer->arg("pf"), 50, 100, pf) ||
      !parseNumber(g_httpServer->arg("offset"), -10000, 10000, offset) ||
      !parseNumber(g_httpServer->arg("stale"), 0, 65535, stale)) {
    bad("range"); return;
  }

  String deviceId = g_httpServer->arg("devid");
  deviceId.trim();
  if (deviceId.length() && !validDeviceId(deviceId.c_str())) { bad("device_id"); return; }

  String rpcAllowText = g_httpServer->arg("rpc_allow");
  rpcAllowText.trim();
  if (rpcAllowText.length() >= sizeof(g_rpcAllowlist) ||
      !validRpcAllowlist(rpcAllowText.c_str())) { bad("rpc_allowlist"); return; }

  String pushOnText = g_httpServer->arg("push_on");
  if (pushOnText != "0" && pushOnText != "1" && pushOnText != "true" && pushOnText != "false") {
    bad("push_enabled"); return;
  }
  const bool newPushEnabled = pushOnText == "1" || pushOnText == "true";
  String pushIpText = g_httpServer->arg("push_ip"); pushIpText.trim();
  long pushPort, pushInterval;
  if (!parseNumber(g_httpServer->arg("push_port"), 1, 65535, pushPort) ||
      !parseNumber(g_httpServer->arg("push_interval"), 1, 3600, pushInterval)) {
    bad("push_range"); return;
  }
  String pushDstText = g_httpServer->arg("push_dst"); pushDstText.trim();
  if (!pushDstText.length()) pushDstText = "homeassistant";
  IPAddress parsedPushIp;
  if (newPushEnabled && (!validPushAddress(pushIpText.c_str(), &parsedPushIp) ||
                         !validDeviceId(pushDstText.c_str()))) {
    bad("push_destination"); return;
  }
  if (!newPushEnabled && pushDstText.length() && !validDeviceId(pushDstText.c_str())) {
    bad("push_destination"); return;
  }

  const bool deviceIdChanged = deviceId != String(g_deviceIdOverride);
  g_enabled = newEnabled;
  memcpy(g_readerHandle, newReader, sizeof(g_readerHandle));
  g_powerSource = (uint8_t)src;
  g_phaseCount = (uint8_t)phases;
  g_targetPhase = (uint8_t)target;
  g_voltage = (uint16_t)voltage;
  g_frequency = (uint8_t)frequency;
  g_pfPercent = (uint8_t)pf;
  g_powerOffsetW = (int16_t)offset;
  g_staleSeconds = (uint16_t)stale;
  deviceId.toCharArray(g_deviceIdOverride, sizeof(g_deviceIdOverride));
  rpcAllowText.toCharArray(g_rpcAllowlist, sizeof(g_rpcAllowlist));
  g_pushEnabled = newPushEnabled;
  pushIpText.toCharArray(g_pushIp, sizeof(g_pushIp));
  g_pushPort = (uint16_t)pushPort;
  g_pushIntervalS = (uint16_t)pushInterval;
  pushDstText.toCharArray(g_pushDst, sizeof(g_pushDst));
  g_lastPushAttemptMs = 0;
  g_lastPushSentMs = 0;
  g_havePushSnapshot = false;
  g_lastPushedHaveEnergy = false;
  g_pushDataUnavailable = false;
  g_lastPushedEm[0] = '\0';
  g_lastPushedEmData[0] = '\0';
  g_lastPushKind[0] = '\0';
  g_configLoaded = true;

  if (deviceIdChanged) {
    g_deviceId[0] = '\0';
    initIdentity();  // eco_service() refreshes the mDNS service instance on its next pass
  }

  g_prefs.begin("obishelly", false);
  g_prefs.putBool("enabled", g_enabled);
  g_prefs.putBytes("reader", g_readerHandle, sizeof(g_readerHandle));
  g_prefs.putUChar("src", g_powerSource);
  g_prefs.putUChar("phases", g_phaseCount);
  g_prefs.putUChar("target", g_targetPhase);
  g_prefs.putUShort("volt", g_voltage);
  g_prefs.putUChar("freq", g_frequency);
  g_prefs.putUChar("pf", g_pfPercent);
  g_prefs.putShort("offset", g_powerOffsetW);
  g_prefs.putUShort("stale", g_staleSeconds);
  g_prefs.putString("devid", g_deviceIdOverride);
  g_prefs.putString("rpc_allow", g_rpcAllowlist);
  g_prefs.putBool("push_on", g_pushEnabled);
  g_prefs.putString("push_ip", g_pushIp);
  g_prefs.putUShort("push_port", g_pushPort);
  g_prefs.putUShort("push_sec", g_pushIntervalS);
  g_prefs.putString("push_dst", g_pushDst);
  g_prefs.end();

  if (!g_enabled && g_udpStarted) {
    g_udp.stop();
    g_udpStarted = false;
    Serial.println("[shelly] disabled; UDP listener stopped");
  } else if (g_enabled) {
    g_lastBindAttemptMs = 0;
  }
  if (!g_pushEnabled) g_pushUdp.stop();
  Serial.printf("[shelly] config saved: %s, phases=%u, reader=%s, offset=%d W\n",
                g_enabled ? "enabled" : "disabled", g_phaseCount,
                readerText.length() ? readerText.c_str() : "auto", g_powerOffsetW);
  g_httpServer->send(200, "application/json", shellyemu_status_json());
}

void shellyemu_init() {
  loadConfig();
  if (!g_enabled || WiFi.status() != WL_CONNECTED) return;

  initIdentity();
  loadCounterState();

  if (!g_udpStarted) {
    const uint32_t now = millis();
    if (!g_lastBindAttemptMs || (uint32_t)(now - g_lastBindAttemptMs) >= 10000UL) {
      g_lastBindAttemptMs = now;
      if (g_udp.begin(kRpcPort)) {
        g_udpStarted = true;
        Serial.printf("[shelly] Pro 3EM-compatible UDP RPC listening on :%u as %s\n",
                      kRpcPort, g_deviceId);
      } else {
        Serial.printf("[shelly] UDP bind on :%u failed; retrying in 10 s\n", kRpcPort);
      }
    }
  }

  if (!g_rpcTcpStarted) {
    g_rpcTcpServer.begin();
    g_rpcTcpServer.setNoDelay(true);
    g_rpcTcpStarted = true;
    Serial.printf("[shelly] HTTP/WebSocket RPC listening on TCP :%u\n", kRpcTcpPort);
  }
}

void servicePush() {
  if (!g_pushEnabled || !g_enabled || WiFi.status() != WL_CONNECTED) return;

  const uint32_t nowMs = millis();
  IPAddress destination;
  if (!validPushAddress(g_pushIp, &destination) || !g_pushPort || !validDeviceId(g_pushDst)) {
    if (!g_lastPushAttemptMs || nowMs - g_lastPushAttemptMs >= kPushMinIntervalMs) {
      g_lastPushAttemptMs = nowMs;
      ++g_pushFailureCount;
    }
    return;
  }

  Reader *reader = activeReader();
  int32_t power = 0;
  char em[768] = "";
  if (!reader || !buildShellyMeterStatus(em, sizeof(em), reader, power)) {
    // Count one unavailable-data episode, not one drop on every main-loop pass.
    if (!g_pushDataUnavailable) ++g_pushNoDataCount;
    g_pushDataUnavailable = true;
    g_havePushSnapshot = false;  // force a complete initial notification when data returns
    return;
  }

  const time_t now = time(nullptr);
  if (now <= 1700000000) {  // NotifyStatus requires a real UTC Unix timestamp.
    if (!g_pushDataUnavailable) ++g_pushNoDataCount;
    g_pushDataUnavailable = true;
    g_havePushSnapshot = false;
    return;
  }
  g_pushDataUnavailable = false;

  char emdata[512] = "";
  const bool haveEnergy = buildShellyMeterDataStatus(emdata, sizeof(emdata), reader);
  const bool powerChanged = !g_havePushSnapshot || strcmp(em, g_lastPushedEm) != 0;
  const bool energyChanged = haveEnergy &&
      (!g_havePushSnapshot || !g_lastPushedHaveEnergy || strcmp(emdata, g_lastPushedEmData) != 0);

  const uint32_t heartbeatMs = (uint32_t)g_pushIntervalS * 1000UL;
  const bool heartbeatDue = !g_lastPushSentMs || nowMs - g_lastPushSentMs >= heartbeatMs;
  if (!powerChanged && !energyChanged && !heartbeatDue) return;

  // Match Energy2Shelly's 500 ms NotifyStatus coalescing while keeping UDP/1010
  // request/response completely independent on its original socket.
  if (g_lastPushAttemptMs && nowMs - g_lastPushAttemptMs < kPushMinIntervalMs) return;
  g_lastPushAttemptMs = nowMs;

  // A normal update contains only changed components. The heartbeat reasserts the
  // complete available state so receivers can recover after a missed datagram.
  const bool includePower = heartbeatDue || powerChanged;
  const bool includeEnergy = haveEnergy && (heartbeatDue || energyChanged);
  char params[1400];
  // time() only provides whole-second resolution; do not fabricate milliseconds from uptime.
  const long long timestamp = (long long)now;
  int paramsWritten = snprintf(params, sizeof(params), "{\"ts\":%lld", timestamp);
  if (paramsWritten <= 0 || (size_t)paramsWritten >= sizeof(params)) {
    ++g_pushFailureCount;
    return;
  }
  size_t paramsUsed = (size_t)paramsWritten;
  if (includePower) {
    paramsWritten = snprintf(params + paramsUsed, sizeof(params) - paramsUsed,
                             ",\"%s\":%s", shellyMeterKey(), em);
    if (paramsWritten <= 0 || (size_t)paramsWritten >= sizeof(params) - paramsUsed) {
      ++g_pushFailureCount;
      return;
    }
    paramsUsed += (size_t)paramsWritten;
  }
  if (includeEnergy) {
    paramsWritten = snprintf(params + paramsUsed, sizeof(params) - paramsUsed,
                             ",\"%s\":%s", shellyMeterDataKey(), emdata);
    if (paramsWritten <= 0 || (size_t)paramsWritten >= sizeof(params) - paramsUsed) {
      ++g_pushFailureCount;
      return;
    }
    paramsUsed += (size_t)paramsWritten;
  }
  if (paramsUsed + 2 >= sizeof(params)) {
    ++g_pushFailureCount;
    return;
  }
  params[paramsUsed++] = '}';
  params[paramsUsed] = '\0';

  char packet[kResponseSize];
  const int packetLength = snprintf(packet, sizeof(packet),
    "{\"src\":\"%s\",\"dst\":\"%s\",\"method\":\"NotifyStatus\",\"params\":%s}",
    g_deviceId, g_pushDst, params);
  if (packetLength <= 0 || (size_t)packetLength >= sizeof(packet) || packetLength > 1400) {
    ++g_pushFailureCount;
    return;
  }
  if (!g_pushUdp.beginPacket(destination, g_pushPort)) {
    ++g_pushFailureCount;
    return;
  }
  const size_t sentBytes = g_pushUdp.write((const uint8_t *)packet, (size_t)packetLength);
  const int endResult = g_pushUdp.endPacket();
  const bool sent = sentBytes == (size_t)packetLength && endResult == 1;
  if (sent) {
    ++g_pushCount;
    g_lastPushSentMs = nowMs;
    if (heartbeatDue) {
      ++g_pushHeartbeatCount;
      strlcpy(g_lastPushKind, "heartbeat", sizeof(g_lastPushKind));
    } else {
      ++g_pushChangeCount;
      strlcpy(g_lastPushKind, "change", sizeof(g_lastPushKind));
    }
    strlcpy(g_lastPushedEm, em, sizeof(g_lastPushedEm));
    if (haveEnergy) strlcpy(g_lastPushedEmData, emdata, sizeof(g_lastPushedEmData));
    else g_lastPushedEmData[0] = '\0';
    g_lastPushedHaveEnergy = haveEnergy;
    g_havePushSnapshot = true;
    Serial.printf("[shelly] NotifyStatus %s -> %s:%u (power=%s energy=%s)\n",
                  g_lastPushKind, g_pushIp, (unsigned)g_pushPort,
                  includePower ? "yes" : "no", includeEnergy ? "yes" : "no");
  } else {
    ++g_pushFailureCount;
    g_pushUdp.stop();
  }
}

void shellyemu_service() {
  loadConfig();
  if (!g_enabled || WiFi.status() != WL_CONNECTED) {
    if (g_udpStarted) {
      g_udp.stop();
      g_udpStarted = false;
      Serial.println("[shelly] UDP listener stopped (WiFi disconnected or emulator disabled)");
    }
    if (g_rpcTcpStarted) {
      websocketReset(false);
      g_rpcTcpServer.end();
      g_rpcTcpStarted = false;
      Serial.println("[shelly] TCP RPC listener stopped (WiFi disconnected or emulator disabled)");
    }
    return;
  }
  if (!g_udpStarted || !g_rpcTcpStarted) shellyemu_init();

  // Service Marstek's request/response socket first; it remains fixed on UDP/1010.
  if (g_udpStarted) {
    for (uint8_t i = 0; i < 4; ++i) {
      const int packetSize = g_udp.parsePacket();
      if (packetSize <= 0) break;
      handleUdpPacket(packetSize);
    }
  }
  // HTTP/WebSocket Shelly RPC has an isolated TCP listener; all work stays on the existing web task.
  serviceRpcTcp();
  servicePush();
}

void shellyemu_register_http(WebServer *server) {
  if (!server) return;
  g_httpServer = server;
  struct RpcRoute { const char *path; const char *method; };
  static const RpcRoute routes[] = {
    {"/rpc/EM.GetStatus", "EM.GetStatus"},
    {"/rpc/EM.GetConfig", "EM.GetConfig"},
    {"/rpc/EMData.GetStatus", "EMData.GetStatus"},
    {"/rpc/EM1.GetStatus", "EM1.GetStatus"},
    {"/rpc/EM1.GetConfig", "EM1.GetConfig"},
    {"/rpc/EM1Data.GetStatus", "EM1Data.GetStatus"},
    {"/rpc/Shelly.GetComponents", "Shelly.GetComponents"},
    {"/rpc/Shelly.GetConfig", "Shelly.GetConfig"},
    {"/rpc/Shelly.GetDeviceInfo", "Shelly.GetDeviceInfo"},
    {"/rpc/Shelly.GetStatus", "Shelly.GetStatus"},
    {"/rpc/Shelly.ListMethods", "Shelly.ListMethods"},
    {"/rpc/Sys.GetConfig", "Sys.GetConfig"},
    {"/rpc/Sys.GetStatus", "Sys.GetStatus"},
    {"/rpc/WiFi.GetStatus", "WiFi.GetStatus"}
  };
  for (const RpcRoute &route : routes) {
    const char *method = route.method;  // string literals have static lifetime
    server->on(route.path, HTTP_GET, [method]() { sendHttpMethod(method); });
  }
  server->on("/rpc", HTTP_POST, []() { handleHttpRpc(); });
}

bool shellyemu_enabled() {
  loadConfig();
  return g_enabled;
}

const char *shellyemu_mdns_hostname() {
  initIdentity();
  return g_deviceId;
}

void shellyemu_mdns_add_services() {
  if (!shellyemu_enabled()) return;
  initIdentity();
  // Same service types and TXT keys as Energy2Shelly_ESP's Pro 3EM advertisement.
  MDNS.addService("http", "tcp", kRpcTcpPort);
  mdns_service_instance_name_set("_http", "_tcp", g_deviceId);
  MDNS.addServiceTxt("http", "tcp", "arch", "esp8266");
  MDNS.addServiceTxt("http", "tcp", "gen", "2");
  MDNS.addServiceTxt("http", "tcp", "fw_id", kShellyFwId);
  MDNS.addServiceTxt("http", "tcp", "id", (const char *)g_deviceId);
  MDNS.addService("shelly", "tcp", kRpcTcpPort);
  mdns_service_instance_name_set("_shelly", "_tcp", g_deviceId);
  MDNS.addServiceTxt("shelly", "tcp", "arch", "esp8266");
  MDNS.addServiceTxt("shelly", "tcp", "gen", "2");
  MDNS.addServiceTxt("shelly", "tcp", "fw_id", kShellyFwId);
  MDNS.addServiceTxt("shelly", "tcp", "id", (const char *)g_deviceId);
}

String shellyemu_status_json() {
  loadConfig();
  Reader *r = activeReader();
  const bool automatic = !(g_readerHandle[0] || g_readerHandle[1] || g_readerHandle[2]);
  String profile = String(shellyProfileName());
  String phaseMapping = g_phaseCount == 1
      ? String("aggregate_on_L") + String((char)('1' + g_targetPhase))
      : String("balanced_synthetic_split");
  String j = String("{\"enabled\":") + (g_enabled ? "true" : "false");
  j += ",\"listening\":" + String(g_udpStarted ? "true" : "false");
  j += ",\"port\":" + String(kRpcPort); // compatibility: Marstek UDP listener
  j += ",\"rpc_tcp_port\":" + String(kRpcTcpPort);
  j += ",\"tcp_listening\":" + String(g_rpcTcpStarted ? "true" : "false");
  j += ",\"ws_connected\":" + String(g_wsConnected && g_wsClient.connected() ? "true" : "false");
  j += ",\"ws_http_requests\":" + String(g_wsHttpRequests);
  j += ",\"ws_frames_received\":" + String(g_wsFramesReceived);
  j += ",\"ws_rpc_requests\":" + String(g_wsRpcRequests);
  j += ",\"ws_notifications\":" + String(g_wsNotifications);
  j += ",\"ws_disconnects\":" + String(g_wsDisconnects);
  j += ",\"ws_protocol_errors\":" + String(g_wsProtocolErrors);
  j += ",\"ws_last_notify_kind\":" + (g_wsLastNotifyKind[0] ? jsonQuote(String(g_wsLastNotifyKind)) : String("null"));
  j += ",\"free_heap\":" + String(ESP.getFreeHeap());
  j += ",\"min_free_heap\":" + String(ESP.getMinFreeHeap());
  j += ",\"largest_free_block\":" + String(heap_caps_get_largest_free_block(MALLOC_CAP_8BIT));
  j += ",\"wifi_rssi\":" + String(WiFi.status() == WL_CONNECTED ? WiFi.RSSI() : 0);
  j += ",\"web_stack_high_water\":" + String((unsigned long)uxTaskGetStackHighWaterMark(nullptr));
  j += ",\"profile\":" + jsonQuote(profile);
  j += ",\"phase_mapping\":" + jsonQuote(phaseMapping);
  j += ",\"measurement_is_synthetic\":" + String(g_phaseCount == 3 ? "true" : "false");
  j += ",\"measurement_kind\":" + jsonQuote(g_phaseCount == 1 ? "single_aggregate_meter" : "synthetic_balanced_phases");
  j += ",\"rpc_allowlist\":" + jsonQuote(g_rpcAllowlist);
  j += ",\"rpc_allowlist_enabled\":" + String(g_rpcAllowlist[0] ? "true" : "false");
  j += ",\"rpc_denied\":" + String(g_rpcDeniedCount);
  j += ",\"rpc_requests\":" + String(g_rpcRequestCount);
  j += ",\"last_request_ip\":" + (g_lastRequesterIp[0] ? jsonQuote(String(g_lastRequesterIp)) : String("null"));
  j += ",\"last_request_port\":" + String(g_lastRequesterPort);
  j += ",\"last_transport\":" + (g_lastTransport[0] ? jsonQuote(String(g_lastTransport)) : String("null"));
  j += ",\"configured_reader\":" + jsonQuote(automatic ? "000000" : readerHandleHex(g_readerHandle).c_str());
  j += ",\"src\":" + String(g_powerSource);
  j += ",\"phase_count\":" + String(g_phaseCount);
  j += ",\"target_phase\":" + String(g_targetPhase);
  j += ",\"voltage_v\":" + String(g_voltage);
  j += ",\"frequency_hz\":" + String(g_frequency);
  j += ",\"pf_percent\":" + String(g_pfPercent);
  j += ",\"power_offset_w\":" + String(g_powerOffsetW);
  j += ",\"stale_limit_s\":" + String(g_staleSeconds);
  j += ",\"push_enabled\":" + String(g_pushEnabled ? "true" : "false");
  j += ",\"push_ip\":" + jsonQuote(g_pushIp);
  j += ",\"push_port\":" + String(g_pushPort);
  j += ",\"push_interval_s\":" + String(g_pushIntervalS);
  j += ",\"push_dst\":" + jsonQuote(g_pushDst);
  j += ",\"push_sent\":" + String(g_pushCount);
  j += ",\"push_change_sent\":" + String(g_pushChangeCount);
  j += ",\"push_heartbeats\":" + String(g_pushHeartbeatCount);
  j += ",\"last_push_kind\":" + (g_lastPushKind[0] ? jsonQuote(String(g_lastPushKind)) : String("null"));
  j += ",\"push_failures\":" + String(g_pushFailureCount);
  j += ",\"push_no_data_drops\":" + String(g_pushNoDataCount);
  j += ",\"last_push_age_s\":" + String(g_lastPushSentMs ? (long)((millis() - g_lastPushSentMs) / 1000UL) : -1);
  j += ",\"device_id\":" + jsonQuote(shellyemu_mdns_hostname());
  j += ",\"device_id_override\":" + jsonQuote(g_deviceIdOverride);
  j += ",\"packets\":" + String(g_packetCount);
  j += ",\"invalid_packets\":" + String(g_invalidPacketCount);
  j += ",\"last_packet_age_s\":" +
       String(g_lastPacketMs ? (long)((millis() - g_lastPacketMs) / 1000UL) : -1);
  j += ",\"requests\":" + String(g_requestCount);
  j += ",\"replies_sent\":" + String(g_responseCount);
  j += ",\"no_data_drops\":" + String(g_noDataCount);
  j += ",\"unsupported_methods\":" + String(g_unsupportedCount);
  j += ",\"send_failures\":" + String(g_sendFailureCount);
  j += ",\"last_method\":" + (g_lastMethod[0] ? jsonQuote(String(g_lastMethod)) : String("null"));
  j += ",\"last_request_age_s\":" +
       String(g_lastRequestMs ? (long)((millis() - g_lastRequestMs) / 1000UL) : -1);
  if (r) {
    char handle[7];
    snprintf(handle, sizeof(handle), "%02X%02X%02X", r->handle[0], r->handle[1], r->handle[2]);
    int32_t power = 0;
    j += ",\"reader_id\":\"" + String(handle) + "\"";
    j += ",\"reader_age_s\":" + String((millis() - r->lastEnergyMs) / 1000UL);
    j += ",\"reader_interval_s\":" + String(r->setInterval ? r->setInterval : 25);
    if (livePower(*r, power)) {
      double phaseA, phaseB, phaseC;
      splitPhases((double)power, phaseA, phaseB, phaseC);
      j += ",\"power_source\":" + jsonQuote(powerSourceName(*r));
      j += ",\"power_w\":" + String((long)power);
      // Keep the legacy field meaningful: phase-average in three-phase mode,
      // actual active leg in single-phase mode. The explicit fields remove ambiguity.
      j += ",\"synthetic_phase_power_w\":" +
           String(g_phaseCount == 3 ? (double)power / 3.0 : (double)power, 2);
      j += ",\"phase_a_power_w\":" + String(phaseA, 2);
      j += ",\"phase_b_power_w\":" + String(phaseB, 2);
      j += ",\"phase_c_power_w\":" + String(phaseC, 2);
    } else {
      j += ",\"power_w\":null,\"synthetic_phase_power_w\":null";
      j += ",\"phase_a_power_w\":null,\"phase_b_power_w\":null,\"phase_c_power_w\":null";
    }
  } else {
    j += ",\"reader_id\":null,\"reader_age_s\":null,\"reader_interval_s\":null";
    j += ",\"power_source\":null,\"power_w\":null,\"synthetic_phase_power_w\":null";
    j += ",\"phase_a_power_w\":null,\"phase_b_power_w\":null,\"phase_c_power_w\":null";
  }
  j += "}";
  return j;
}
