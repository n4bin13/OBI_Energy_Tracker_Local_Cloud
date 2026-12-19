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
#include <math.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

namespace {
constexpr uint16_t kRpcPort = 1010;
constexpr uint32_t kReaderStaleMs = 300000UL;
constexpr uint32_t kPersistIntervalMs = 3600000UL;
constexpr uint32_t kPersistDeltaWh = 5000;
constexpr size_t kPacketSize = 768;
constexpr size_t kResultSize = 1600;
constexpr size_t kResponseSize = 1900;
constexpr char kShellyVersion[] = "1.4.4";
constexpr char kShellyFwId[] = "20241011-114455/1.4.4-g6d2a586";

WiFiUDP g_udp;
bool g_udpStarted = false;
bool g_prefsLoaded = false;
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
WebServer *g_httpServer = nullptr;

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
  char macLower[13];
  snprintf(macLower, sizeof(macLower), "%02x%02x%02x%02x%02x%02x",
           mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]);
  snprintf(g_deviceId, sizeof(g_deviceId), "shellypro3em-%s", macLower);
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

bool livePower(const Reader &r, int32_t &powerW) {
  uint32_t raw = r.power;
  if (obi_na(raw)) raw = r.calcPower;
  if (obi_na(raw)) return false;
  powerW = (int32_t)raw;  // Reader stores signed watts in the uint32 telemetry field.
  return true;
}

// Select the freshest assigned reader with usable live power. Energy counters are optional
// for EM.GetStatus; EMData.GetStatus separately checks for a valid import counter.
Reader *activeReader() {
  Reader *best = nullptr;
  uint32_t bestAge = UINT32_MAX;
  const uint32_t now = millis();
  for (int i = 0; i < MAX_READERS; ++i) {
    Reader &r = readers[i];
    if (!r.used || !r.assigned || !r.haveData || r.lastEnergyMs == 0) continue;
    const uint32_t age = now - r.lastEnergyMs;
    int32_t power = 0;
    if (age > kReaderStaleMs || age >= bestAge || !livePower(r, power)) continue;
    best = &r;
    bestAge = age;
  }
  return best;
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

  // Energy2Shelly's tested three-phase mode balances a single aggregate input across A/B/C.
  // These are synthetic balanced phase values, NOT independent phase measurements from the OBI reader.
  const double total = (double)powerOut;
  const double phaseA = total / 3.0;
  const double phaseB = total / 3.0;
  const double phaseC = total - phaseA - phaseB;  // remainder keeps the total exact
  const double currentA = phaseA / 230.0;
  const double currentB = phaseB / 230.0;
  const double currentC = phaseC / 230.0;
  const double totalCurrent = total / 230.0;

  const int written = snprintf(out, outSize,
    "{\"id\":0,"
    "\"a_current\":%.2f,\"a_voltage\":230.0,\"a_act_power\":%.2f,\"a_aprt_power\":%.2f,\"a_pf\":1.0,\"a_freq\":50.0,"
    "\"b_current\":%.2f,\"b_voltage\":230.0,\"b_act_power\":%.2f,\"b_aprt_power\":%.2f,\"b_pf\":1.0,\"b_freq\":50.0,"
    "\"c_current\":%.2f,\"c_voltage\":230.0,\"c_act_power\":%.2f,\"c_aprt_power\":%.2f,\"c_pf\":1.0,\"c_freq\":50.0,"
    "\"n_current\":null,\"total_current\":%.2f,\"total_act_power\":%ld,\"total_aprt_power\":%.2f,"
    "\"user_calibrated_phase\":[]}",
    currentA, phaseA, phaseA,
    currentB, phaseB, phaseB,
    currentC, phaseC, phaseC,
    totalCurrent, (long)powerOut, total);
  return written > 0 && (size_t)written < outSize;
}

bool buildEmDataStatus(char *out, size_t outSize, Reader *reader) {
  if (!reader || obi_na(reader->import_)) return false;
  int64_t importWh = 0, exportWh = 0;
  updateEnergyCounters(*reader, importWh, exportWh);

  // Shelly Pro 3EM exposes cumulative energy per phase. Balance the aggregate Wh
  // counters in the same way as the power values, keeping the total exact.
  const double impA = (double)importWh / 3.0;
  const double impB = (double)importWh / 3.0;
  const double impC = (double)importWh - impA - impB;
  const double expA = (double)exportWh / 3.0;
  const double expB = (double)exportWh / 3.0;
  const double expC = (double)exportWh - expA - expB;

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
  const int written = snprintf(out, outSize,
    "{\"id\":0,\"name\":null,\"blink_mode_selector\":\"active_energy\","
    "\"phase_selector\":\"a\",\"monitor_phase_sequence\":true,\"reverse\":{},\"ct_type\":\"120A\"}");
  return written > 0 && (size_t)written < outSize;
}

bool buildDeviceInfo(char *out, size_t outSize) {
  initIdentity();
  const int written = snprintf(out, outSize,
    "{\"id\":\"%s\",\"mac\":\"%s\",\"slot\":1,\"model\":\"SPEM-003CEBEU\","
    "\"gen\":2,\"fw_id\":\"%s\",\"ver\":\"%s\",\"app\":\"Pro3EM\","
    "\"auth_en\":false,\"auth_domain\":null,\"profile\":\"triphase\"}",
    g_deviceId, g_macUpper, kShellyFwId, kShellyVersion);
  return written > 0 && (size_t)written < outSize;
}

bool buildSysStatus(char *out, size_t outSize) {
  initIdentity();
  const time_t now = time(nullptr);
  char timeText[6] = "00:00";
  if (now > 0) {
    struct tm tmNow;
    localtime_r(&now, &tmNow);
    strftime(timeText, sizeof(timeText), "%H:%M", &tmNow);
  }
  const int written = snprintf(out, outSize,
    "{\"mac\":\"%s\",\"restart_required\":false,\"time\":\"%s\",\"unixtime\":%lld,"
    "\"last_sync_ts\":%lld,\"uptime\":%lu,\"ram_size\":%lu,\"ram_free\":%lu,"
    "\"fs_size\":%lu,\"fs_free\":%lu,\"cfg_rev\":10,\"kvs_rev\":2725,"
    "\"schedule_rev\":0,\"webhook_rev\":0,\"btrelay_rev\":0,\"available_updates\":{}}",
    g_macUpper, timeText, (long long)now, (long long)now,
    (unsigned long)(millis() / 1000UL),
    (unsigned long)ESP.getHeapSize(), (unsigned long)ESP.getFreeHeap(),
    (unsigned long)ESP.getFlashChipSize(), (unsigned long)ESP.getFreeSketchSpace());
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
  const IPAddress ip = WiFi.localIP();
  const int written = snprintf(out, outSize,
    "{\"device\":{\"name\":null,\"mac\":\"%s\",\"fw_id\":\"%s\",\"eco_mode\":false,"
    "\"profile\":\"triphase\",\"discoverable\":false},"
    "\"location\":{\"tz\":\"Europe/Berlin\",\"lat\":0.0,\"lon\":0.0},"
    "\"debug\":{\"mqtt\":{\"enable\":false},\"websocket\":{\"enable\":false},\"udp\":{\"addr\":null}},"
    "\"ui_data\":{},\"rpc_udp\":{\"dst_addr\":\"%u.%u.%u.%u\",\"listen_port\":%u},"
    "\"sntp\":{\"server\":null},\"cfg_rev\":10}",
    g_macUpper, kShellyFwId,
    (unsigned int)ip[0], (unsigned int)ip[1], (unsigned int)ip[2], (unsigned int)ip[3],
    (unsigned int)kRpcPort);
  return written > 0 && (size_t)written < outSize;
}

bool buildShellyConfig(char *out, size_t outSize) {
  char emConfig[256];
  char sysConfig[900];
  if (!buildEmConfig(emConfig, sizeof(emConfig)) ||
      !buildSysConfig(sysConfig, sizeof(sysConfig))) return false;

  const IPAddress ip = WiFi.localIP();
  const IPAddress mask = WiFi.subnetMask();
  const IPAddress gw = WiFi.gatewayIP();
  const IPAddress dns = WiFi.dnsIP();
  const String ssid = jsonQuote(WiFi.SSID());
  const int written = snprintf(out, outSize,
    "{\"ble\":{\"enable\":false},\"cloud\":{\"enable\":false,\"server\":null},"
    "\"em:0\":%s,\"sys\":%s,"
    "\"wifi\":{\"sta\":{\"ssid\":%s,\"is_open\":false,\"enable\":true,\"ipv4mode\":\"dhcp\","
    "\"ip\":\"%u.%u.%u.%u\",\"netmask\":\"%u.%u.%u.%u\","
    "\"gw\":\"%u.%u.%u.%u\",\"nameserver\":\"%u.%u.%u.%u\"},"
    "\"ws\":{\"enable\":false,\"server\":null,\"ssl_ca\":\"ca.pem\"}}}",
    emConfig, sysConfig, ssid.c_str(),
    (unsigned int)ip[0], (unsigned int)ip[1], (unsigned int)ip[2], (unsigned int)ip[3],
    (unsigned int)mask[0], (unsigned int)mask[1], (unsigned int)mask[2], (unsigned int)mask[3],
    (unsigned int)gw[0], (unsigned int)gw[1], (unsigned int)gw[2], (unsigned int)gw[3],
    (unsigned int)dns[0], (unsigned int)dns[1], (unsigned int)dns[2], (unsigned int)dns[3]);
  return written > 0 && (size_t)written < outSize;
}

bool buildShellyStatus(char *out, size_t outSize, Reader *reader, int32_t power) {
  char em[768];
  char emdata[512];
  char sys[640];
  char wifi[256];
  if (!buildEmStatus(em, sizeof(em), reader, power) ||
      !buildEmDataStatus(emdata, sizeof(emdata), reader) ||
      !buildSysStatus(sys, sizeof(sys)) ||
      !buildWifiStatus(wifi, sizeof(wifi))) return false;

  double temperature = 25.0;
#ifdef ESP32
  temperature = temperatureRead();
#endif
  const int written = snprintf(out, outSize,
    "{\"ble\":{},\"bthome\":{},\"cloud\":{\"connected\":false},"
    "\"em:0\":%s,\"emdata:0\":%s,\"eth\":{\"ip\":null,\"ip6\":null},\"modbus\":{},"
    "\"mqtt\":{\"connected\":false},\"sys\":%s,"
    "\"temperature:0\":{\"id\":0,\"tC\":%.2f,\"tF\":%.2f},\"wifi\":%s}",
    em, emdata, sys, temperature, (temperature * 9.0 / 5.0) + 32.0, wifi);
  return written > 0 && (size_t)written < outSize;
}

bool buildRpcResult(const char *method, char *out, size_t outSize) {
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
      "\"Shelly.GetComponents\",\"Shelly.GetConfig\",\"Shelly.GetDeviceInfo\","
      "\"Shelly.GetStatus\",\"Sys.GetConfig\",\"Sys.GetStatus\",\"WiFi.GetStatus\"]}");
    return written > 0 && (size_t)written < outSize;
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
    char em[768];
    char emdata[512];
    char emConfig[256];
    if (!buildEmStatus(em, sizeof(em), reader, power) ||
        !buildEmDataStatus(emdata, sizeof(emdata), reader) ||
        !buildEmConfig(emConfig, sizeof(emConfig))) return false;
    const int written = snprintf(out, outSize,
      "{\"components\":[{\"key\":\"em:0\",\"status\":%s,\"config\":%s},"
      "{\"key\":\"emdata:0\",\"status\":%s,\"config\":{}}],"
      "\"cfg_rev\":1,\"offset\":0,\"total\":2}",
      em, emConfig, emdata);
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
  g_lastRequestMs = millis();
  strlcpy(g_lastMethod, method, sizeof(g_lastMethod));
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

  // Service small bursts without starving HTTP, MQTT, history or LoRa processing.
  for (uint8_t i = 0; i < 4; ++i) {
    const int packetSize = g_udp.parsePacket();
    if (packetSize <= 0) break;
    handleUdpPacket(packetSize);
  }
}

void shellyemu_register_http(WebServer *server) {
  if (!server) return;
  g_httpServer = server;
  struct RpcRoute { const char *path; const char *method; };
  static const RpcRoute routes[] = {
    {"/rpc/EM.GetStatus", "EM.GetStatus"},
    {"/rpc/EM.GetConfig", "EM.GetConfig"},
    {"/rpc/EMData.GetStatus", "EMData.GetStatus"},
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

const char *shellyemu_mdns_hostname() {
  initIdentity();
  return g_deviceId;
}

void shellyemu_mdns_add_services() {
  initIdentity();
  // Same service types and TXT keys as Energy2Shelly_ESP's Pro 3EM advertisement.
  MDNS.addService("http", "tcp", 80);
  mdns_service_instance_name_set("_http", "_tcp", g_deviceId);
  MDNS.addServiceTxt("http", "tcp", "arch", "esp8266");
  MDNS.addServiceTxt("http", "tcp", "gen", "2");
  MDNS.addServiceTxt("http", "tcp", "fw_id", kShellyFwId);
  MDNS.addServiceTxt("http", "tcp", "id", (const char *)g_deviceId);
  MDNS.addService("shelly", "tcp", 80);
  mdns_service_instance_name_set("_shelly", "_tcp", g_deviceId);
  MDNS.addServiceTxt("shelly", "tcp", "arch", "esp8266");
  MDNS.addServiceTxt("shelly", "tcp", "gen", "2");
  MDNS.addServiceTxt("shelly", "tcp", "fw_id", kShellyFwId);
  MDNS.addServiceTxt("shelly", "tcp", "id", (const char *)g_deviceId);
}

String shellyemu_status_json() {
  Reader *r = activeReader();
  String j = "{\"enabled\":true";
  j += ",\"listening\":" + String(g_udpStarted ? "true" : "false");
  j += ",\"port\":" + String(kRpcPort);
  j += ",\"profile\":\"triphase_balanced_total\"";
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
    j += ",\"stale_limit_s\":" + String(kReaderStaleMs / 1000UL);
    if (livePower(*r, power)) {
      j += ",\"power_source\":" + String(obi_na(r->power) ? "\"calculated\"" : "\"reported\"");
      j += ",\"power_w\":" + String((long)power);
      j += ",\"synthetic_phase_power_w\":" + String((double)power / 3.0, 2);
    } else {
      j += ",\"power_w\":null";
      j += ",\"synthetic_phase_power_w\":null";
    }
  } else {
    j += ",\"reader_id\":null,\"reader_age_s\":null,\"reader_interval_s\":null,\"stale_limit_s\":" + String(kReaderStaleMs / 1000UL);
    j += ",\"power_source\":null,\"power_w\":null,\"synthetic_phase_power_w\":null";
  }
  j += "}";
  return j;
}
