#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <string.h>
#include "config.h"

static constexpr const char* MQTT_CLIENT_ID = "esp32-relay";

WiFiClient espClient;
PubSubClient client(espClient);

static uint8_t  relayBuffer[MAX_BUF_SIZE];
static size_t   relayLen = 0;
static bool     hasPendingPacket = false;

static uint32_t forwardedPackets = 0;
static uint64_t totalBytesTransferred = 0;

void mqttCallback(char* topic, byte* payload, unsigned int length) {
    (void)topic;

    if (length > MAX_BUF_SIZE) {
        Serial.printf("[WARN] Bo qua goi vuot qua MAX_BUF_SIZE (%u > %u bytes)\n",
                      length, static_cast<unsigned int>(MAX_BUF_SIZE));
        return;
    }

    memcpy(relayBuffer, payload, length);
    relayLen = length;
    hasPendingPacket = true;
}

void connectWiFi() {
    if (WiFi.status() == WL_CONNECTED) {
        return;
    }

    Serial.print("[WiFi] Dang ket noi toi ");
    Serial.println(WIFI_SSID);

    WiFi.mode(WIFI_STA);
    WiFi.begin(WIFI_SSID, WIFI_PASS);

    while (WiFi.status() != WL_CONNECTED) {
        delay(500);
        Serial.print(".");
    }

    Serial.println();
    Serial.println("[WiFi] Da ket noi thanh cong!");
    Serial.print("[WiFi] IP cua ESP32: ");
    Serial.println(WiFi.localIP());
}

void connectMQTT() {
    while (!client.connected()) {
        if (WiFi.status() != WL_CONNECTED) {
            connectWiFi();
        }

        Serial.print("[MQTT] Dang ket noi toi broker ");
        Serial.print(MQTT_BROKER);
        Serial.print(":");
        Serial.print(MQTT_PORT);
        Serial.print(" (client_id=");
        Serial.print(MQTT_CLIENT_ID);
        Serial.println(")...");

        if (client.connect(MQTT_CLIENT_ID)) {
            Serial.println("[MQTT] Ket noi thanh cong!");
            bool subOk = client.subscribe(TOPIC_IN);
            Serial.printf("[MQTT] Subscribe '%s': %s\n", TOPIC_IN, subOk ? "OK" : "FAILED");
            Serial.printf("[SYS] FreeHeap ban dau: %u bytes | MAX_BUF_SIZE: %u bytes\n",
                          ESP.getFreeHeap(), static_cast<unsigned int>(MAX_BUF_SIZE));
        } else {
            Serial.print("[MQTT] Ket noi that bai, client.state() = ");
            Serial.println(client.state());
            Serial.println("[MQTT] Thu lai sau 3 giay...");
            delay(3000);
        }
    }
}

void setup() {
    Serial.begin(115200);
    delay(1500);

    Serial.println("\n=== Khoi dong ESP32 Relay ===");

    connectWiFi();

    client.setBufferSize(MAX_BUF_SIZE);
    client.setServer(MQTT_BROKER, MQTT_PORT);
    client.setCallback(mqttCallback);
    connectMQTT();
}

void loop() {
    if (WiFi.status() != WL_CONNECTED) {
        connectWiFi();
    }

    if (!client.connected()) {
        connectMQTT();
    }

    client.loop();

    if (hasPendingPacket) {
        unsigned long startUs = micros();
        bool pubOk = client.publish(TOPIC_OUT, relayBuffer, relayLen);
        unsigned long elapsedUs = micros() - startUs;
        hasPendingPacket = false;

        if (pubOk) {
            forwardedPackets++;
            totalBytesTransferred += relayLen;
            Serial.printf("[RELAY] #%lu | Size: %u B | Total: %llu B | Time: %lu us | FreeHeap: %u B | MinFreeHeap: %u B\n",
                          static_cast<unsigned long>(forwardedPackets),
                          static_cast<unsigned int>(relayLen),
                          static_cast<unsigned long long>(totalBytesTransferred),
                          elapsedUs,
                          ESP.getFreeHeap(),
                          ESP.getMinFreeHeap());
        } else {
            Serial.printf("[WARN] Publish that bai len '%s' | Size: %u B | Time: %lu us | FreeHeap: %u B | MinFreeHeap: %u B\n",
                          TOPIC_OUT,
                          static_cast<unsigned int>(relayLen),
                          elapsedUs,
                          ESP.getFreeHeap(),
                          ESP.getMinFreeHeap());
        }
    }
}
