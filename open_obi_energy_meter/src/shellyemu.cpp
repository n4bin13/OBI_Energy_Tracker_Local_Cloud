// shellyemu.cpp — Shelly Pro 3EM-compatible UDP meter endpoint for Marstek Jupiter.
#include "shellyemu.h"
#include "reader.h"
#include <WiFi.h>
#include <WiFiUdp.h>
#include <Preferences.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>

namespace {
constexpr uint16_t kRpcPort = 1010;
constexpr uint32_t kReaderStaleMs = 300000UL; // match OpenOBI EcoTracker's conservative default
constexpr uint32_t kPersistIntervalMs = 3600000UL; // avoid frequent NVS writes
constexpr uint32_t kPersistDeltaWh = 5000;
constexpr size_t kPacketSize = 768;
constexpr size_t kResultSize = 1250;
constexpr size_t kResponseSize = 1450;

WiFiUDP g_udp;
bool g_udpStarted = false;
bool g_prefsLoaded = false;
uint32_t g_lastBindAttemptMs = 0;
uint32_t g_requestCount = 0;
uint32_t g_lastRequestMs = 0;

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
uint32_t g_lastPersistMs = 0;

void initIdentity() {
  if (g_deviceId[0]) return;
  uint8_t mac[6] = {0};
  WiFi.macAddress(mac);
  snprintf(g_macUpper, sizeof(g_macUpper), "%02X%02X%02X%02X%02X%02X",
           mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]);
  snprintf(g_deviceId, sizeof(g_deviceId), "shellypro3em63-%02x%02x%02x%02x%02x%02x",
           mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]);
}

void loadCounterState() {
  if (g_prefsLoaded) return;
  g_prefs.begin("obishelly", true);
  g_offsetImportWh = g_prefs.getLong64("offimp", 0);
  g_offsetExportWh = g_prefs.getLong64("offexp", 0);
  g_lastImportWh = g_prefs.getLong64("lastimp", 0);
  g_lastExportWh = g_prefs.getLong64("lastexp", 0);
  g_haveCounters = g_prefs.getBool("have", false);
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
  g_prefs.end();
  g_lastPersistImportWh = g_lastImportWh;
  g_lastPersistExportWh = g_lastExportWh;
  g_lastPersistMs = millis();
}

// Pick the freshest assigned reader with a valid cumulative import counter.
// With the intended single-reader setup this is unambiguous; in multi-reader
// setups it avoids selecting an old/stale array entry merely because it is first.
Reader *activeReader() {
  Reader *best = nullptr;
  uint32_t bestAge = UINT32_MAX;
  const uint32_t now = millis();
  for (int i = 0; i < MAX_READERS; ++i) {
    Reader &r = readers[i];
    if (!r.used || !r.assigned || !r.haveData || obi_na(r.import_) || r.lastEnergyMs == 0) continue;
    const uint32_t age = now - r.lastEnergyMs;
    if (age > kReaderStaleMs || age >= bestAge) continue;
    best = &r;
    bestAge = age;
  }
  return best;
}

bool livePower(const Reader &r, int32_t &powerW) {
  uint32_t raw = r.power;
  if (obi_na(raw)) raw = r.calcPower;
  if (obi_na(raw)) return false; // never turn a missing reading into a fictitious zero
  powerW = (int32_t)raw;         // reader stores signed watts in the uint32 wire field
  return true;
}

// Convert the reader's cumulative Wh counters into Shelly's monotonic Wh counters.
// Offsets are ratcheted only when a source counter goes backwards (reader/meter swap).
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

  // Some readers do not expose export energy. Preserve the last known value
  // instead of treating the N/A sentinel as zero and manufacturing a jump.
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

bool buildEmStatus(char *out, size_t outSize, Reader *&readerOut, int32_t &powerOut) {
  readerOut = activeReader();
  if (!readerOut || !livePower(*readerOut, powerOut)) return false;

  // OpenOBI exposes one aggregate grid-power value, not three independent phase
  // measurements. Put the measured total on phase A and leave B/C at zero rather
  // than inventing phase values. Shelly's power sign is +import / -export.
  const double currentA = fabs((double)powerOut) / 230.0;
  const double apparentVA = fabs((double)powerOut);
  const int written = snprintf(out, outSize,
    "{\"id\":0,"
    "\"a_current\":%.3f,\"a_voltage\":230.0,\"a_act_power\":%ld,\"a_aprt_power\":%.2f,\"a_pf\":1.0,\"a_freq\":50.0,"
    "\"a_errors\":[],\"a_flags\":[],"
    "\"b_current\":0.0,\"b_voltage\":0.0,\"b_act_power\":0.0,\"b_aprt_power\":0.0,\"b_pf\":0.0,\"b_freq\":0.0,"
    "\"b_errors\":[],\"b_flags\":[],"
    "\"c_current\":0.0,\"c_voltage\":0.0,\"c_act_power\":0.0,\"c_aprt_power\":0.0,\"c_pf\":0.0,\"c_freq\":0.0,"
    "\"c_errors\":[],\"c_flags\":[],"
    "\"n_current\":null,\"total_current\":%.3f,\"total_act_power\":%ld,\"total_aprt_power\":%.2f,"
    "\"user_calibrated_phase\":[]}",
    currentA, (long)powerOut, apparentVA, currentA, (long)powerOut, apparentVA);
  return written > 0 && (size_t)written < outSize;
}

bool buildEmDataStatus(char *out, size_t outSize, Reader *reader) {
  if (!reader || obi_na(reader->import_)) return false;
  int64_t importWh = 0, exportWh = 0;
  updateEnergyCounters(*reader, importWh, exportWh);
  const int written = snprintf(out, outSize,
    "{\"id\":0,\"a_total_act_energy\":%lld,\"a_total_act_ret_energy\":%lld,"
    "\"b_total_act_energy\":0,\"b_total_act_ret_energy\":0,"
    "\"c_total_act_energy\":0,\"c_total_act_ret_energy\":0,"
    "\"total_act\":%lld,\"total_act_ret\":%lld}",
    (long long)importWh, (long long)exportWh,
    (long long)importWh, (long long)exportWh);
  return written > 0 && (size_t)written < outSize;
}

bool buildDeviceInfo(char *out, size_t outSize) {
  initIdentity();
  const int written = snprintf(out, outSize,
    "{\"name\":null,\"id\":\"%s\",\"mac\":\"%s\",\"slot\":0,"
    "\"model\":\"SPEM-003CEBEU63\",\"gen\":2,"
    "\"fw_id\":\"20261219-000000/1.7.5-openobi\",\"ver\":\"1.7.5\","
    "\"app\":\"Pro3EM\",\"auth_en\":false,\"auth_domain\":null,"
    "\"profile\":\"triphase\",\"provision\":\"complete\"}",
    g_deviceId, g_macUpper);
  return written > 0 && (size_t)written < outSize;
}

bool buildRpcResult(const char *method, char *out, size_t outSize) {
  Reader *reader = activeReader();
  int32_t power = 0;
  char em[700];
  char emdata[320];
  const bool havePower = reader && livePower(*reader, power);

  if (!strcmp(method, "Shelly.GetDeviceInfo")) return buildDeviceInfo(out, outSize);

  if (!strcmp(method, "EM.GetStatus")) {
    if (!havePower) return false;
    Reader *used = nullptr;
    return buildEmStatus(out, outSize, used, power);
  }

  if (!strcmp(method, "EMData.GetStatus")) {
    if (!buildEmDataStatus(out, outSize, reader)) return false;
    return true;
  }

  if (!strcmp(method, "EM.GetConfig")) {
    const int n = snprintf(out, outSize,
      "{\"id\":0,\"name\":null,\"blink_mode_selector\":\"active_energy\","
      "\"phase_selector\":\"all\",\"monitor_phase_sequence\":false,"
      "\"ct_type\":\"3x63A\",\"reverse\":{}}");
    return n > 0 && (size_t)n < outSize;
  }

  if (!strcmp(method, "Shelly.ListMethods")) {
    const int n = snprintf(out, outSize,
      "{\"methods\":[\"Shelly.GetDeviceInfo\",\"Shelly.GetStatus\",\"Shelly.GetConfig\","
      "\"Shelly.GetComponents\",\"Shelly.ListMethods\",\"EM.GetStatus\",\"EM.GetConfig\","
      "\"EMData.GetStatus\",\"Sys.GetStatus\",\"Sys.GetConfig\",\"WiFi.GetStatus\"]}");
    return n > 0 && (size_t)n < outSize;
  }

  if (!strcmp(method, "Shelly.GetComponents")) {
    if (!havePower || !buildEmStatus(em, sizeof(em), reader, power) ||
        !buildEmDataStatus(emdata, sizeof(emdata), reader)) return false;
    const int n = snprintf(out, outSize,
      "{\"components\":[{\"key\":\"em:0\",\"status\":%s,\"config\":{\"id\":0}},"
      "{\"key\":\"emdata:0\",\"status\":%s,\"config\":{}}],"
      "\"cfg_rev\":1,\"offset\":0,\"total\":2}", em, emdata);
    return n > 0 && (size_t)n < outSize;
  }

  if (!strcmp(method, "Shelly.GetStatus")) {
    if (!havePower || !buildEmStatus(em, sizeof(em), reader, power) ||
        !buildEmDataStatus(emdata, sizeof(emdata), reader)) return false;
    initIdentity();
    const int n = snprintf(out, outSize,
      "{\"em:0\":%s,\"emdata:0\":%s,"
      "\"sys\":{\"mac\":\"%s\",\"restart_required\":false,\"time\":null,"
      "\"unixtime\":null,\"uptime\":%lu,\"ram_free\":%u,\"fs_free\":0,"
      "\"cfg_rev\":1,\"available_updates\":{},\"reset_reason\":1},"
      "\"wifi\":{\"sta_ip\":\"%s\",\"status\":\"got ip\",\"ssid\":\"%s\",\"rssi\":%d},"
      "\"cloud\":{\"connected\":false},\"mqtt\":{\"connected\":false},\"ws\":{\"connected\":false}}",
      em, emdata, g_macUpper, (unsigned long)(millis()/1000UL),
      (unsigned int)ESP.getFreeHeap(), WiFi.localIP().toString().c_str(),
      WiFi.SSID().c_str(), WiFi.RSSI());
    return n > 0 && (size_t)n < outSize;
  }

  if (!strcmp(method, "Shelly.GetConfig")) {
    initIdentity();
    const int n = snprintf(out, outSize,
      "{\"em:0\":{\"id\":0,\"name\":null},"
      "\"sys\":{\"device\":{\"mac\":\"%s\",\"profile\":\"triphase\"},"
      "\"rpc_udp\":{\"dst_addr\":null,\"listen_port\":1010}},"
      "\"wifi\":{},\"cloud\":{},\"mqtt\":{},\"ws\":{\"enable\":false,\"server\":null},"
      "\"modbus\":{\"enable\":false},\"ble\":{\"enable\":false}}", g_macUpper);
    return n > 0 && (size_t)n < outSize;
  }

  if (!strcmp(method, "Sys.GetConfig")) {
    initIdentity();
    const int n = snprintf(out, outSize,
      "{\"device\":{\"mac\":\"%s\",\"profile\":\"triphase\"},"
      "\"rpc_udp\":{\"dst_addr\":null,\"listen_port\":1010}}", g_macUpper);
    return n > 0 && (size_t)n < outSize;
  }

  if (!strcmp(method, "Sys.GetStatus")) {
    initIdentity();
    const int n = snprintf(out, outSize,
      "{\"mac\":\"%s\",\"restart_required\":false,\"uptime\":%lu,"
      "\"ram_free\":%u,\"available_updates\":{}}",
      g_macUpper, (unsigned long)(millis()/1000UL), (unsigned int)ESP.getFreeHeap());
    return n > 0 && (size_t)n < outSize;
  }

  if (!strcmp(method, "WiFi.GetStatus")) {
    const int n = snprintf(out, outSize,
      "{\"sta_ip\":\"%s\",\"status\":\"got ip\",\"ssid\":\"%s\",\"rssi\":%d}",
      WiFi.localIP().toString().c_str(), WiFi.SSID().c_str(), WiFi.RSSI());
    return n > 0 && (size_t)n < outSize;
  }

  return false;
}

// Find a top-level-looking JSON member without pulling in another JSON library.
// RPC requests are short, flat JSON envelopes; this parser handles whitespace,
// escaped string characters, and arbitrary member order.
const char *findJsonValue(const char *json, const char *key) {
  if (!json || !key) return nullptr;
  const size_t keyLen = strlen(key);
  const char *p = json;
  while (*p) {
    if (*p != '"') { ++p; continue; }
    const char *start = ++p;
    bool escaped = false;
    while (*p) {
      if (escaped) { escaped = false; ++p; continue; }
      if (*p == '\\') { escaped = true; ++p; continue; }
      if (*p == '"') break;
      ++p;
    }
    if (!*p) return nullptr;
    const char *end = p++;
    while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') ++p;
    if (*p == ':' && (size_t)(end-start) == keyLen && !strncmp(start, key, keyLen)) {
      ++p;
      while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') ++p;
      return p;
    }
  }
  return nullptr;
}

bool readJsonString(const char *json, const char *key, char *out, size_t outSize) {
  const char *p = findJsonValue(json, key);
  if (!p || *p != '"' || outSize < 2) return false;
  ++p;
  size_t used = 0;
  while (*p && *p != '"' && used + 1 < outSize) {
    if (*p == '\\' && p[1]) ++p;
    out[used++] = *p++;
  }
  if (*p != '"') return false;
  out[used] = '\0';
  return true;
}

long readJsonLong(const char *json, const char *key, long fallback) {
  const char *p = findJsonValue(json, key);
  if (!p || (*p != '-' && (*p < '0' || *p > '9'))) return fallback;
  return strtol(p, nullptr, 10);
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
         !strcmp(method, "Shelly.GetStatus") ||
         !strcmp(method, "Shelly.GetComponents");
}

void handleUdpPacket(int packetSize) {
  uint8_t packet[kPacketSize];
  if (packetSize <= 0 || (size_t)packetSize >= sizeof(packet)) {
    while (g_udp.available()) (void)g_udp.read();
    return;
  }
  const int len = g_udp.read(packet, sizeof(packet) - 1);
  if (len <= 0) return;
  packet[len] = '\0';

  char method[64] = "";
  char requestSource[64] = "";
  char safeSource[64] = "";
  if (!readJsonString((const char *)packet, "method", method, sizeof(method))) return;
  const bool hasSource = readJsonString((const char *)packet, "src", requestSource, sizeof(requestSource));
  if (hasSource) copySafeRpcSource(requestSource, safeSource, sizeof(safeSource));

  // Method names are protocol identifiers. Reject unexpected characters before
  // inserting an unknown method name into a JSON error response.
  for (size_t i = 0; method[i]; ++i) {
    const char c = method[i];
    if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
          (c >= '0' && c <= '9') || c == '.' || c == '_')) return;
  }

  initIdentity();
  const long id = readJsonLong((const char *)packet, "id", 0);
  const IPAddress remoteIp = g_udp.remoteIP();
  const uint16_t remotePort = g_udp.remotePort();
  ++g_requestCount;
  g_lastRequestMs = millis();
  const bool shouldLog = g_requestCount == 1 || g_requestCount % 100 == 0;

  char result[kResultSize] = "";
  char response[kResponseSize] = "";

  const bool ok = buildRpcResult(method, result, sizeof(result));
  if (!ok && isKnownMethodWithoutLiveData(method)) {
    // No fresh meter reading is available. Drop the measurement request rather
    // than tell the battery that grid power is zero or that the method is absent.
    if (shouldLog) {
      Serial.printf("[shelly] UDP RPC #%lu %s from %s:%u ignored: no fresh reader value\n",
        (unsigned long)g_requestCount, method, remoteIp.toString().c_str(), remotePort);
    }
    return;
  }
  int written;
  if (ok) {
    if (safeSource[0]) {
      written = snprintf(response, sizeof(response),
        "{\"id\":%ld,\"src\":\"%s\",\"dst\":\"%s\",\"result\":%s}",
        id, g_deviceId, safeSource, result);
    } else {
      written = snprintf(response, sizeof(response),
        "{\"id\":%ld,\"src\":\"%s\",\"result\":%s}", id, g_deviceId, result);
    }
  } else {
    if (safeSource[0]) {
      written = snprintf(response, sizeof(response),
        "{\"id\":%ld,\"src\":\"%s\",\"dst\":\"%s\",\"error\":{\"code\":404,\"message\":\"No handler for %s\"}}",
        id, g_deviceId, safeSource, method);
    } else {
      written = snprintf(response, sizeof(response),
        "{\"id\":%ld,\"src\":\"%s\",\"error\":{\"code\":404,\"message\":\"No handler for %s\"}}",
        id, g_deviceId, method);
    }
  }

  if (written <= 0 || (size_t)written >= sizeof(response)) return;
  // Shelly replies in one UDP datagram. Marstek's requests are small; cap
  // responses conservatively so no IP fragmentation is needed.
  if (written > 1400) return;

  g_udp.beginPacket(remoteIp, remotePort);
  g_udp.write((const uint8_t *)response, (size_t)written);
  const bool sent = g_udp.endPacket() == 1;
  if (shouldLog) {
    Serial.printf("[shelly] UDP RPC #%lu %s from %s:%u -> %s\n",
      (unsigned long)g_requestCount, method, remoteIp.toString().c_str(),
      remotePort, sent ? "reply sent" : "reply failed");
  }
}
} // namespace

void shellyemu_init() {
  if (WiFi.status() != WL_CONNECTED || g_udpStarted) return;
  const uint32_t now = millis();
  if (g_lastBindAttemptMs && now - g_lastBindAttemptMs < 10000UL) return;
  g_lastBindAttemptMs = now;

  initIdentity();
  loadCounterState();
  if (g_udp.begin(kRpcPort)) {
    g_udpStarted = true;
    Serial.printf("[shelly] Pro 3EM-compatible UDP RPC listening on :%u as %s\n",
                  kRpcPort, g_deviceId);
  } else {
    Serial.printf("[shelly] UDP bind on :%u failed; retrying in 10 s\n", kRpcPort);
  }
}

void shellyemu_service() {
  if (WiFi.status() != WL_CONNECTED) {
    if (g_udpStarted) {
      g_udp.stop();
      g_udpStarted = false;
      Serial.println("[shelly] UDP listener stopped (WiFi disconnected)");
    }
    return;
  }

  if (!g_udpStarted) shellyemu_init();
  if (!g_udpStarted) return;

  // Drain a small burst per web-task iteration, but do not starve the
  // existing HTTP, MQTT, history or LoRa services on this ESP32-C3 gateway.
  for (uint8_t i = 0; i < 4; ++i) {
    const int packetSize = g_udp.parsePacket();
    if (packetSize <= 0) break;
    handleUdpPacket(packetSize);
  }
}

String shellyemu_status_json() {
  Reader *r = activeReader();
  String j = "{\"enabled\":true";
  j += ",\"listening\":" + String(g_udpStarted ? "true" : "false");
  j += ",\"port\":" + String(kRpcPort);
  j += ",\"requests\":" + String(g_requestCount);
  j += ",\"last_request_age_s\":" +
       String(g_lastRequestMs ? (long)((millis() - g_lastRequestMs) / 1000UL) : -1);
  if (r) {
    char handle[7];
    snprintf(handle, sizeof(handle), "%02X%02X%02X", r->handle[0], r->handle[1], r->handle[2]);
    int32_t power = 0;
    j += ",\"reader_id\":\"" + String(handle) + "\"";
    j += ",\"reader_age_s\":" + String((millis() - r->lastEnergyMs) / 1000UL);
    if (livePower(*r, power)) j += ",\"power_w\":" + String((long)power);
    else j += ",\"power_w\":null";
  } else {
    j += ",\"reader_id\":null,\"reader_age_s\":null,\"power_w\":null";
  }
  j += "}";
  return j;
}
