#pragma once

#include <stddef.h>

constexpr const char* WIFI_SSID    = "Ss36";
constexpr const char* WIFI_PASS    = "00000000";

constexpr const char* MQTT_BROKER  = "10.90.234.204";
constexpr int         MQTT_PORT    = 1883;

constexpr const char* TOPIC_IN     = "lab/up";
constexpr const char* TOPIC_OUT    = "lab/down";
constexpr size_t      MAX_BUF_SIZE = 4096;
