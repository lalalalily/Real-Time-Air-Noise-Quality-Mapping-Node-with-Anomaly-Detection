#pragma once
#include <stdint.h>

struct WifiCred
{
    const char *ssid;
    const char *pass;
};

// Add 2.4 GHz WPA2-Personal networks (WiFiMulti picks the strongest RSSI).
// Keep a phone hotspot listed as fallback for campus/captive-portal networks.
static const WifiCred WIFI_LIST[] = {
    {"HOME_WIFI_2_4G", "CHANGE_ME"},
    {"PHONE_HOTSPOT", "CHANGE_ME"},
    {"LAB_WIFI_2_4G", "CHANGE_ME"},
};
static const size_t WIFI_COUNT = sizeof(WIFI_LIST) / sizeof(WIFI_LIST[0]);

// EMQX Cloud Serverless broker (TLS required on port 8883)
static const char *MQTT_HOST = "your-deployment.emqxsl.com";
static const uint16_t MQTT_PORT = 8883;
static const char *MQTT_USER = "esp32_01";
static const char *MQTT_PASS = "CHANGE_ME";

// Download the PEM CA certificate from the EMQX Cloud Overview page and paste below.
static const char *MQTT_CA_CERT = R"EOF(
-----BEGIN CERTIFICATE-----
PASTE_EMQX_CA_CERT_HERE
-----END CERTIFICATE-----
)EOF";
