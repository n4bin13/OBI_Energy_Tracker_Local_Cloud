// Shelly Pro 3EM-compatible meter endpoint for Marstek Jupiter.
// Exposes Shelly RPC over UDP/1010 and local HTTP /rpc routes, plus Shelly mDNS discovery.
#pragma once
#include <Arduino.h>
#include <WebServer.h>

void shellyemu_init();
void shellyemu_service();
bool shellyemu_enabled();
void shellyemu_handle_cfg();
void shellyemu_register_http(WebServer *server);
const char *shellyemu_mdns_hostname();
void shellyemu_mdns_add_services();
String shellyemu_status_json();
