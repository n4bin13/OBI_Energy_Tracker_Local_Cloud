// shellyemu.cpp — local Shelly Pro 3EM JSON-RPC/UDP meter emulation for Marstek.
#include "shellyemu.h"
#include "reader.h"
#include <WiFi.h>
#include <WiFiUdp.h>
#include <math.h>

static WiFiUDP g_shellyUdp;
static bool g_shellyStarted = false;
static const uint16_t SHELLY_RPC_PORT = 1010;
static char g_shellyId[32] = "";

static const char *shellyId() {
  if (!g_shellyId[0]) {
    uint8_t mac[6]; WiFi.macAddress(mac);
    snprintf(g_shellyId, sizeof(g_shellyId), "shellypro3em-%02x%02x%02x%02x%02x%02x",
      mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]);
  }
  return g_shellyId;
}

static Reader *shellyReader() {
  for (int i = 0; i < MAX_READERS; ++i) {
    Reader &r = readers[i];
    if (r.used && r.assigned && r.haveData && !obi_na(r.import_) &&
        (millis() - r.lastEnergyMs) < 300000UL) return &r;
  }
  return nullptr;
}

static int32_t shellyPower() {
  Reader *r = shellyReader();
  if (!r) return 0;
  uint32_t p = obi_na(r->power) ? r->calcPower : r->power;
  return obi_na(p) ? 0 : (int32_t)p;
}

static void buildPower(char *out, size_t n) {
  const int32_t p = shellyPower();
  const double current = fabs((double)p) / 230.0;
  // The OBI reader exposes one aggregate value, not three independent phase measurements.
  // Shelly phase A carries the aggregate; B/C are explicitly zero, not fabricated measurements.
  snprintf(out, n,
    "{\"id\":0,\"a_current\":%.3f,\"a_voltage\":230.0,\"a_act_power\":%ld,"
    "\"a_aprt_power\":%.2f,\"a_pf\":1.0,\"a_freq\":50.0,"
    "\"b_current\":0.0,\"b_voltage\":230.0,\"b_act_power\":0.0,\"b_aprt_power\":0.0,\"b_pf\":1.0,\"b_freq\":50.0,"
    "\"c_current\":0.0,\"c_voltage\":230.0,\"c_act_power\":0.0,\"c_aprt_power\":0.0,\"c_pf\":1.0,\"c_freq\":50.0,"
    "\"n_current\":null,\"total_current\":%.3f,\"total_act_power\":%ld,\"total_aprt_power\":%.2f,\"user_calibrated_phase\":[]}",
    current, (long)p, fabs((double)p), current, (long)p, fabs((double)p));
}

static void buildEnergy(char *out, size_t n) {
  Reader *r = shellyReader();
  const double imp = r ? (double)r->import_ / 1000.0 : 0.0; // Shelly API: kWh
  const double exp = r && !obi_na(r->export_) ? (double)r->export_ / 1000.0 : 0.0;
  snprintf(out, n,
    "{\"id\":0,\"a_total_act_energy\":%.3f,\"a_total_act_ret_energy\":%.3f,"
    "\"b_total_act_energy\":0.0,\"b_total_act_ret_energy\":0.0,"
    "\"c_total_act_energy\":0.0,\"c_total_act_ret_energy\":0.0,"
    "\"total_act\":%.3f,\"total_act_ret\":%.3f}", imp, exp, imp, exp);
}

static String rpcResult(const char *method) {
  char power[768], energy[384];
  buildPower(power, sizeof power);
  buildEnergy(energy, sizeof energy);
  if (!strcmp(method, "EM.GetStatus")) return String(power);
  if (!strcmp(method, "EMData.GetStatus")) return String(energy);
  if (!strcmp(method, "EM.GetConfig"))
    return "{\"id\":0,\"name\":null,\"blink_mode_selector\":\"active_energy\",\"phase_selector\":\"a\",\"monitor_phase_sequence\":false,\"reverse\":{},\"ct_type\":\"120A\"}";
  if (!strcmp(method, "Shelly.GetDeviceInfo")) {
    return String("{\"name\":null,\"id\":\"") + shellyId() +
      "\",\"mac\":\"" + WiFi.macAddress() +
      "\",\"model\":\"SPEM-003CEBEU\",\"gen\":2,\"fw_id\":\"20261219-000000/1.0.0\","
      "\"ver\":\"1.0.0\",\"app\":\"Pro3EM\",\"auth_en\":false,\"auth_domain\":null}";
  }
  if (!strcmp(method, "Shelly.ListMethods"))
    return "{\"methods\":[\"EM.GetStatus\",\"EM.GetConfig\",\"EMData.GetStatus\",\"Shelly.GetDeviceInfo\",\"Shelly.GetStatus\",\"Shelly.GetConfig\",\"Shelly.GetComponents\",\"Shelly.ListMethods\",\"Sys.GetStatus\",\"Sys.GetConfig\",\"WiFi.GetStatus\"]}";
  if (!strcmp(method, "Shelly.GetComponents"))
    return String("{\"components\":[{\"key\":\"em:0\",\"status\":") + power +
      ",\"config\":{\"id\":0}},{\"key\":\"emdata:0\",\"status\":" + energy +
      ",\"config\":{}}],\"cfg_rev\":1,\"offset\":0,\"total\":2}";
  if (!strcmp(method, "Shelly.GetConfig"))
    return "{\"ble\":{\"enable\":false},\"cloud\":{\"enable\":false,\"server\":null},\"em:0\":{\"id\":0},\"sys\":{\"device\":{\"name\":null},\"location\":{\"tz\":\"Europe/Berlin\",\"lat\":0,\"lon\":0}}}";
  if (!strcmp(method, "Sys.GetConfig"))
    return "{\"device\":{\"name\":null},\"location\":{\"tz\":\"Europe/Berlin\",\"lat\":0,\"lon\":0}}";
  if (!strcmp(method, "Sys.GetStatus"))
    return String("{\"mac\":\"") + WiFi.macAddress() + "\",\"restart_required\":false,\"time\":null,\"unixtime\":null,\"uptime\":" + String(millis()/1000) + ",\"ram_size\":0,\"ram_free\":0,\"fs_size\":0,\"fs_free\":0,\"cfg_rev\":1,\"kvs_rev\":1,\"schedule_rev\":1,\"webhook_rev\":1,\"available_updates\":{},\"wakeup_reason\":\"poweron\",\"wakeup_time\":0}";
  if (!strcmp(method, "WiFi.GetStatus"))
    return String("{\"sta_ip\":\"") + WiFi.localIP().toString() + "\",\"status\":\"got ip\",\"ssid\":null,\"rssi\":" + String(WiFi.RSSI()) + ",\"ap_client_count\":0}";
  if (!strcmp(method, "Shelly.GetStatus"))
    return String("{\"ble\":{},\"bthome\":{},\"cloud\":{\"connected\":false},\"em:0\":") + power +
      ",\"emdata:0\":" + energy + ",\"eth\":{},\"mqtt\":{\"connected\":false},\"sys\":" +
      rpcResult("Sys.GetStatus") + ",\"wifi\":" + rpcResult("WiFi.GetStatus") + "}";
  return "";
}

void shellyemu_init() {
  if (WiFi.status() != WL_CONNECTED || g_shellyStarted) return;
  if (g_shellyUdp.begin(SHELLY_RPC_PORT)) {
    g_shellyStarted = true;
    Serial.printf("[shelly] Pro 3EM JSON-RPC/UDP listening on %u as %s\n", SHELLY_RPC_PORT, shellyId());
  } else {
    Serial.println("[shelly] UDP port 1010 bind failed");
  }
}

void shellyemu_service() {
  if (WiFi.status() != WL_CONNECTED) { g_shellyStarted = false; return; }
  if (!g_shellyStarted) shellyemu_init();
  if (!g_shellyStarted) return;
  int packetSize = g_shellyUdp.parsePacket();
  if (packetSize <= 0) return;
  char packet[768];
  int len = g_shellyUdp.read(packet, sizeof(packet)-1);
  if (len <= 0) return;
  packet[len] = 0;
  char *m = strstr(packet, "\"method\"");
  if (!m) return;
  m = strchr(m, ':'); if (!m) return; ++m;
  while (*m == ' ' || *m == '\t') ++m;
  if (*m != '"') return; ++m;
  char method[48]; size_t k=0;
  while (*m && *m!='"' && k<sizeof(method)-1) method[k++]=*m++;
  method[k]=0;
  long id = 0;
  char *idp = strstr(packet, "\"id\"");
  if (idp && (idp=strchr(idp, ':'))) id = strtol(idp+1, nullptr, 10);
  String result = rpcResult(method);
  String response;
  if (result.length()) response = String("{\"id\":") + id + ",\"src\":\"" + shellyId() + "\",\"result\":" + result + "}";
  else response = String("{\"id\":") + id + ",\"src\":\"" + shellyId() + "\",\"error\":{\"code\":-32601,\"message\":\"Method not found\"}}";
  g_shellyUdp.beginPacket(g_shellyUdp.remoteIP(), g_shellyUdp.remotePort());
  g_shellyUdp.write((const uint8_t*)response.c_str(), response.length());
  g_shellyUdp.endPacket();
}
