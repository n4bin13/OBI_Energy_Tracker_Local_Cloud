// Shelly Pro 3EM-compatible local UDP RPC endpoint for Marstek Jupiter (listens on port 1010).
// The Jupiter discovers the meter by subnet broadcast and expects a unicast JSON-RPC reply.
#pragma once
#include <Arduino.h>
void shellyemu_init();
void shellyemu_service();
String shellyemu_status_json();
