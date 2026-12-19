#include <Wire.h>
#include <WiFi.h>
#include <WiFiMulti.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#include <RTClib.h>
#include <TinyGPSPlus.h>
#include <DHT.h>
#include <Preferences.h>
#include <string.h>
#include <stdlib.h>
#include <math.h>
#include <sys/time.h>
#include <time.h>
#include "secrets.h"

// --- Node Identity & MQTT Contract ---
const int   SCHEMA_VERSION = 1;
const char *NODE_ID        = "esp32-01";
const char *TOPIC_DATA     = "city/esp32-01/data";
const char *TOPIC_BATCH    = "city/esp32-01/batch";
const char *TOPIC_STATUS   = "city/esp32-01/status";

// --- Exact Verified Hardware Pin Map (no LCD) ---
const int     BTN      = 18;
const int     DHT_PIN  = 27;
const int     GPS_RX   = 16;   // Connects to GPS TX
const int     GPS_TX   = 17;   // Connects to GPS RX
const int     MIC_AO   = 35;   // Mic tap (analog, ADC1_CH7)
const int     MIC_DO   = 14;   // Mic OUT (digital, active-LOW)
const int     MQ_AO    = 34;   // MQ-135 via 10k/20k divider (ADC1_CH6)
const int     I2C_SDA  = 21;   // DS3231 SDA
const int     I2C_SCL  = 22;   // DS3231 SCL
const uint8_t RTC_ADDR = 0x68;

// --- Sensor & Control Constants (preserved from original sketch) ---
const uint32_t DEBOUNCE = 30, LONG_MS = 1500;
const float    NOISE_Q  = 2.0f, NOISE_L = 60.0f;
const int      MIC_N    = 1000;
const float    MQ_DIV   = 1.5f, MQ_RL = 10.0f, MQ_VC = 5000.0f;

// --- Timing, Edge MAD & Offline Buffer Constants ---
const uint32_t DHT_MS          = 3000;
const uint32_t MQ_MS           = 1000;
const uint32_t LOG_MS          = 1000;
const uint32_t PUB_MS          = 5000;
const uint32_t GPS_SYNC_MS     = 60000;
const uint32_t WIFI_RETRY_MS   = 10000;
const uint32_t MQTT_RETRY_MS   = 5000;
const uint32_t MIN_VALID_EPOCH = 1767225600UL; // 2026-01-01T00:00:00Z
const int64_t  MIC_LOCKOUT_US  = 50000LL;      // 50 ms falling-edge lockout
const size_t   EDGE_LEN        = 12;           // 12 x 5 s = 60 s window
const size_t   EDGE_MIN        = 6;
const float    EDGE_Z_THRESH   = 3.5f;
const size_t   OFFLINE_CAP     = 200;          // ~16.7 min at 5 s cadence
const size_t   BATCH_MAX       = 5;            // Fits comfortably in 2048 B
const uint16_t MQTT_BUF_SIZE   = 2048;

// --- Libraries & Objects ---
WiFiMulti        wifiMulti;
WiFiClientSecure tlsClient;
PubSubClient     mqtt(tlsClient);
RTC_DS3231       rtc;
TinyGPSPlus      gps;
DHT              dht(DHT_PIN, DHT11);
Preferences      prefs;

// --- Runtime State (starts PAUSED & static, matching original UX) ---
bool running = false, mobile = false, rtcOk = false;
bool stable = HIGH, lastRead = HIGH, longDone = false;
uint32_t changedAt = 0, downAt = 0;
uint32_t lastDht = 0, lastMq = 0, lastLog = 0, lastPub = 0, lastGpsSync = 0;
uint32_t lastWifiTry = 0, lastMqttTry = 0;
uint32_t packetSeq = 0;
float tempC = NAN, rhPct = NAN;

// GPS byte counter for Serial diagnostics
uint32_t gpsBytes = 0;

// Mic state (dual-core safe critical section)
portMUX_TYPE      micMux        = portMUX_INITIALIZER_UNLOCKED;
volatile uint32_t micHits1s     = 0;
volatile uint32_t micHitsPub    = 0;
volatile int64_t  lastMicEdgeUs = 0;
uint32_t micLow = 0, micTotal = 0;
float    loudPct = 0.0f;

volatile float micRmsMv = 0.0f, micPeakMv = 0.0f, micDcMv = 0.0f;
volatile float noiseIdx = 0.0f, noisePeakIdx = 0.0f;
volatile bool  micReady = false;
uint16_t micBuf[MIC_N];

// MQ-135 state (ADC1 is read exclusively by micTask on Core 0)
volatile uint16_t mqRawAvg = 0;
volatile float    mqAdcMv  = 0.0f;
float mqVout = 0.0f, mqRs = NAN, mqR0 = 0.0f, mqRatio = NAN;

// Non-blocking MQ-135 R0 calibration state ('c' command)
bool     calActive = false;
uint32_t calLastMs = 0;
int      calCount  = 0;
float    calSum    = 0.0f;

// Serial command buffer (supports c, p, m, or TYYYY-MM-DDTHH:MM:SSZ)
char   cmdBuf[32];
size_t cmdLen = 0;

// Edge-side rolling MAD buffers (Core 1)
float  gasBuf[EDGE_LEN], noiseBuf[EDGE_LEN];
size_t gasCount = 0, gasIdx = 0, noiseCount = 0, noiseIdxPos = 0;

// Offline RAM circular buffer
struct TelemetryRecord {
  uint32_t seq;
  uint32_t epoch;
  bool     timeFromGps;
  bool     mobile;
  bool     fix;
  uint8_t  sats;
  double   lat;
  double   lon;
  uint16_t gasRaw;
  float    gasRatio;
  float    tempC;
  float    rhPct;
  float    noiseIdx;
  float    noisePeak;
  uint32_t noiseHits;
  bool     edgeAlert;
};

TelemetryRecord offlineBuf[OFFLINE_CAP];
size_t offlineHead = 0, offlineCount = 0;

// --- I2C DS3231 Helpers ---
bool rtcPresent() {
  Wire.beginTransmission(RTC_ADDR);
  return Wire.endTransmission() == 0;
}

bool validDateTime(const DateTime &dt) {
  return dt.year() >= 2026 && dt.year() < 2100 &&
         dt.month() >= 1 && dt.month() <= 12 &&
         dt.day() >= 1 && dt.day() <= 31;
}

void syncSystemClock(uint32_t epoch) {
  if (epoch < MIN_VALID_EPOCH) return;
  struct timeval tv;
  tv.tv_sec  = (time_t)epoch;
  tv.tv_usec = 0;
  settimeofday(&tv, nullptr);
}

void setupRTC() {
  if (!rtcPresent() || !rtc.begin()) {
    Serial.println("FAIL: DS3231 not found at 0x68");
    return;
  }
  rtcOk = true;
  DateTime now = rtc.now();
  if (rtc.lostPower() || !validDateTime(now)) {
    // Host compile time is Baku UTC+4 -> subtract 4 hours for UTC
    DateTime compileLocal(F(__DATE__), F(__TIME__));
    DateTime compileUtc = compileLocal - TimeSpan(0, 4, 0, 0);
    rtc.adjust(compileUtc);
    syncSystemClock(compileUtc.unixtime());
    Serial.println("OK: DS3231 synced to compile UTC");
  } else {
    syncSystemClock(now.unixtime());
    Serial.println("OK: DS3231 running from backup battery");
  }
}

uint32_t getCurrentUtcEpoch(bool &fromGps) {
  fromGps = false;
  if (gps.date.isValid() && gps.time.isValid() && gps.date.age() < 5000 && gps.date.year() >= 2026) {
    DateTime gpsDt(
      gps.date.year(), gps.date.month(), gps.date.day(),
      gps.time.hour(), gps.time.minute(), gps.time.second()
    );
    if (validDateTime(gpsDt)) {
      fromGps = true;
      return gpsDt.unixtime();
    }
  }
  if (rtcOk && rtcPresent()) {
    DateTime now = rtc.now();
    if (validDateTime(now)) return now.unixtime();
  }
  time_t sysNow = time(nullptr);
  return (sysNow >= (time_t)MIN_VALID_EPOCH) ? (uint32_t)sysNow : 0;
}

void formatIsoUtc(uint32_t epoch, char *out, size_t outSize) {
  if (epoch == 0) {
    snprintf(out, outSize, "1970-01-01T00:00:00Z");
    return;
  }
  time_t t = (time_t)epoch;
  struct tm tmUtc;
  gmtime_r(&t, &tmUtc);
  strftime(out, outSize, "%Y-%m-%dT%H:%M:%SZ", &tmUtc);
}

void formatOptFloat(float val, const char *fmt, char *out, size_t outSize) {
  if (!isfinite(val)) snprintf(out, outSize, "null");
  else snprintf(out, outSize, fmt, val);
}

// --- NEO-6M GPS (TinyGPSPlus) ---
void pollGPS() {
  while (Serial2.available()) {
    char c = (char)Serial2.read();
    gpsBytes++;
    gps.encode(c);
  }

  // Discipline DS3231 & system clock from valid GPS UTC every 60 s
  if (gps.date.isValid() && gps.time.isValid() && gps.date.age() < 5000 && gps.date.year() >= 2026) {
    if (lastGpsSync == 0 || millis() - lastGpsSync >= GPS_SYNC_MS) {
      DateTime gpsDt(
        gps.date.year(), gps.date.month(), gps.date.day(),
        gps.time.hour(), gps.time.minute(), gps.time.second()
      );
      if (validDateTime(gpsDt)) {
        if (rtcOk && rtcPresent()) rtc.adjust(gpsDt);
        syncSystemClock(gpsDt.unixtime());
        lastGpsSync = millis();
        Serial.println("OK: DS3231 synced from GPS UTC");
      }
    }
  }
}

// --- MH Microphone (digital FALLING interrupt w/ 50 ms lockout + analog tap) ---
void IRAM_ATTR onMicEdge() {
  int64_t nowUs = esp_timer_get_time();
  portENTER_CRITICAL_ISR(&micMux);
  if (nowUs - lastMicEdgeUs >= MIC_LOCKOUT_US) {
    micHits1s++;
    micHitsPub++;
    lastMicEdgeUs = nowUs;
  }
  portEXIT_CRITICAL_ISR(&micMux);
}

float noiseIndex(float mv) {
  if (mv <= 0.01f) return 0.0f;
  float v = 10.0f + 85.0f * log10f(mv / NOISE_Q) / log10f(NOISE_L / NOISE_Q);
  if (v < 0.0f)   v = 0.0f;
  if (v > 100.0f) v = 100.0f;
  return v;
}

// Sole ADC1 owner (Core 0): mic at 1 kHz, MQ-135 every 50 ms (20 Hz).
// Uses vTaskDelay(1) so Core 0 Wi-Fi/IDLE always yields cleanly across ESP32 cores 2.x/3.x/4.x.
void micTask(void *arg) {
  for (;;) {
    uint32_t mqMvSum = 0, mqRawSum = 0;
    int mqN = 0;
    for (int i = 0; i < MIC_N; i++) {
      micBuf[i] = (uint16_t)analogReadMilliVolts(MIC_AO);
      if (i % 50 == 0) {
        mqRawSum += (uint32_t)analogRead(MQ_AO);
        mqMvSum  += (uint32_t)analogReadMilliVolts(MQ_AO);
        mqN++;
      }
      vTaskDelay(1);
    }
    if (mqN > 0) {
      mqRawAvg = (uint16_t)(mqRawSum / mqN);
      mqAdcMv  = (float)mqMvSum / mqN;
    }

    float sum = 0.0f;
    for (int i = 0; i < MIC_N; i++) sum += micBuf[i];
    float mean = sum / MIC_N, sq = 0.0f, pk = 0.0f;
    for (int i = 0; i < MIC_N; i++) {
      float d = micBuf[i] - mean;
      sq += d * d;
      if (fabsf(d) > pk) pk = fabsf(d);
    }
    float rms = sqrtf(sq / MIC_N);
    float idx = noiseIndex(rms);
    micDcMv      = mean;
    micPeakMv    = pk;
    micRmsMv     = rms;
    noiseIdx     = idx;
    noisePeakIdx = fmaxf(idx, noiseIndex(pk));
    micReady     = true;
  }
}

// --- MQ-135 (analog via 10k/20k divider) ---
void mqCompute() {
  uint16_t raw = mqRawAvg;
  float adc = mqAdcMv;
  mqVout = adc * MQ_DIV;
  // Flag open-circuit (raw=0) and saturation (raw=4095) even if mV calibration clamps near 142 mV
  if (raw == 0 || raw >= 4095 || mqVout < 50.0f || mqVout >= MQ_VC) {
    mqRs = NAN;
  } else {
    mqRs = MQ_RL * (MQ_VC - mqVout) / mqVout;
  }
  mqRatio = (mqR0 > 0.0f && !isnan(mqRs)) ? mqRs / mqR0 : NAN;
}

void startCalibration() {
  calActive = true;
  calLastMs = 0;
  calCount  = 0;
  calSum    = 0.0f;
  Serial.println("Calibrating MQ-135 R0, wait 10 s...");
}

void stepCalibration() {
  if (!calActive) return;
  uint32_t now = millis();
  if (calLastMs != 0 && now - calLastMs < 1000) return;
  calLastMs = now;
  mqCompute();
  if (!isnan(mqRs)) {
    calSum += mqRs;
    calCount++;
    Serial.printf("CAL %d/10: Rs=%.2f kOhm\n", calCount, mqRs);
  } else {
    Serial.println("FAIL: MQ-135 reading invalid during cal, check wiring");
    calActive = false;
    return;
  }
  if (calCount >= 10) {
    mqR0 = calSum / calCount;
    prefs.putFloat("r0", mqR0);
    calActive = false;
    Serial.printf("OK: MQ-135 R0=%.2f kOhm saved (clean air = ratio 1.00)\n", mqR0);
  }
}

// --- Directional Edge MAD Filter (Core 1) ---
void sortFloats(float *arr, size_t n) {
  for (size_t i = 1; i < n; i++) {
    float key = arr[i];
    size_t j = i;
    while (j > 0 && arr[j - 1] > key) {
      arr[j] = arr[j - 1];
      j--;
    }
    arr[j] = key;
  }
}

float medianOf(const float *buf, size_t n) {
  float tmp[EDGE_LEN];
  for (size_t i = 0; i < n; i++) tmp[i] = buf[i];
  sortFloats(tmp, n);
  return (n % 2 == 1) ? tmp[n / 2] : 0.5f * (tmp[n / 2 - 1] + tmp[n / 2]);
}

float madOf(const float *buf, size_t n, float med) {
  float dev[EDGE_LEN];
  for (size_t i = 0; i < n; i++) dev[i] = fabsf(buf[i] - med);
  sortFloats(dev, n);
  return (n % 2 == 1) ? dev[n / 2] : 0.5f * (dev[n / 2 - 1] + dev[n / 2]);
}

void pushSample(float *buf, size_t &count, size_t &idx, float v) {
  buf[idx] = v;
  idx = (idx + 1) % EDGE_LEN;
  if (count < EDGE_LEN) count++;
}

bool computeEdgeAlert(uint16_t raw, float ratio, float nIdx) {
  bool alert = false;
  bool gasValid = isfinite(ratio) && raw > 0 && raw < 4095;

  if (gasValid && gasCount >= EDGE_MIN) {
    float med = medianOf(gasBuf, gasCount);
    float mad = madOf(gasBuf, gasCount, med);
    if (mad > 0.0f && (0.6745f * (med - ratio) / mad) > EDGE_Z_THRESH) alert = true;
  }
  if (isfinite(nIdx) && noiseCount >= EDGE_MIN) {
    float med = medianOf(noiseBuf, noiseCount);
    float mad = madOf(noiseBuf, noiseCount, med);
    if (mad > 0.0f && (0.6745f * (nIdx - med) / mad) > EDGE_Z_THRESH) alert = true;
  }

  if (gasValid) pushSample(gasBuf, gasCount, gasIdx, ratio);
  if (isfinite(nIdx)) pushSample(noiseBuf, noiseCount, noiseIdxPos, nIdx);
  return alert;
}

// --- JSON Serialization & Offline Batch Queue ---
size_t buildPacketJson(char *out, size_t outSize, const TelemetryRecord &r) {
  char tsBuf[24], latBuf[20], lonBuf[20], gasRatioBuf[16], tempBuf[16], rhBuf[16];
  formatIsoUtc(r.epoch, tsBuf, sizeof(tsBuf));
  if (r.fix) {
    snprintf(latBuf, sizeof(latBuf), "%.6f", r.lat);
    snprintf(lonBuf, sizeof(lonBuf), "%.6f", r.lon);
  } else {
    snprintf(latBuf, sizeof(latBuf), "null");
    snprintf(lonBuf, sizeof(lonBuf), "null");
  }
  formatOptFloat(r.gasRatio, "%.2f", gasRatioBuf, sizeof(gasRatioBuf));
  formatOptFloat(r.tempC,    "%.1f", tempBuf, sizeof(tempBuf));
  formatOptFloat(r.rhPct,    "%.1f", rhBuf, sizeof(rhBuf));

  return (size_t)snprintf(
    out, outSize,
    "{\"schema_version\":%d,\"seq\":%lu,\"node_id\":\"%s\","
    "\"ts\":\"%s\",\"time_src\":\"%s\",\"mode\":\"%s\","
    "\"lat\":%s,\"lon\":%s,\"fix\":%s,\"sats\":%u,"
    "\"gas_raw\":%u,\"gas_ratio\":%s,\"temp\":%s,\"rh\":%s,"
    "\"noise_idx\":%.1f,\"noise_peak\":%.1f,\"noise_hits\":%lu,"
    "\"edge_alert\":%s,\"sim\":false}",
    SCHEMA_VERSION,
    (unsigned long)r.seq,
    NODE_ID,
    tsBuf,
    r.timeFromGps ? "gps" : "rtc",
    r.mobile ? "mobile" : "static",
    latBuf, lonBuf,
    r.fix ? "true" : "false",
    (unsigned)r.sats,
    (unsigned)r.gasRaw,
    gasRatioBuf, tempBuf, rhBuf,
    r.noiseIdx, r.noisePeak,
    (unsigned long)r.noiseHits,
    r.edgeAlert ? "true" : "false"
  );
}

void enqueueOffline(const TelemetryRecord &rec) {
  if (offlineCount < OFFLINE_CAP) {
    size_t pos = (offlineHead + offlineCount) % OFFLINE_CAP;
    offlineBuf[pos] = rec;
    offlineCount++;
  } else {
    offlineBuf[offlineHead] = rec;
    offlineHead = (offlineHead + 1) % OFFLINE_CAP;
  }
}

void flushOfflineBatch() {
  if (offlineCount == 0 || !mqtt.connected()) return;
  size_t chunk = (offlineCount < BATCH_MAX) ? offlineCount : BATCH_MAX;
  char payload[MQTT_BUF_SIZE - 64];
  size_t pos = 0;
  payload[pos++] = '[';
  for (size_t i = 0; i < chunk; i++) {
    if (i > 0) payload[pos++] = ',';
    const TelemetryRecord &rec = offlineBuf[(offlineHead + i) % OFFLINE_CAP];
    size_t written = buildPacketJson(payload + pos, sizeof(payload) - pos - 2, rec);
    if (pos + written + 2 >= sizeof(payload)) {
      if (i == 0) {
        offlineHead = (offlineHead + 1) % OFFLINE_CAP;
        offlineCount--;
      }
      return;
    }
    pos += written;
  }
  payload[pos++] = ']';
  payload[pos] = '\0';

  if (mqtt.publish(TOPIC_BATCH, payload)) {
    offlineHead = (offlineHead + chunk) % OFFLINE_CAP;
    offlineCount -= chunk;
    Serial.printf("[BATCH] Flushed %u records (%u left)\n",
                  (unsigned)chunk, (unsigned)offlineCount);
  }
}

// --- Multi-Wi-Fi & TLS MQTT ---
void setupNetwork() {
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  for (size_t i = 0; i < WIFI_COUNT; i++) {
    wifiMulti.addAP(WIFI_LIST[i].ssid, WIFI_LIST[i].pass);
  }
  tlsClient.setCACert(MQTT_CA_CERT);
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setBufferSize(MQTT_BUF_SIZE);
  mqtt.setKeepAlive(60);
}

void maintainNetwork() {
  uint32_t now = millis();
  if (WiFi.status() != WL_CONNECTED) {
    if (lastWifiTry == 0 || now - lastWifiTry >= WIFI_RETRY_MS) {
      lastWifiTry = now;
      Serial.println("[WIFI] Scanning known 2.4 GHz networks...");
      if (wifiMulti.run() == WL_CONNECTED) {
        Serial.printf("[WIFI] Connected: %s | IP %s | RSSI %d dBm\n",
                      WiFi.SSID().c_str(), WiFi.localIP().toString().c_str(), WiFi.RSSI());
      }
    }
    return;
  }

  if (!mqtt.connected()) {
    if (lastMqttTry == 0 || now - lastMqttTry >= MQTT_RETRY_MS) {
      lastMqttTry = now;
      bool fromGps = false;
      uint32_t epoch = getCurrentUtcEpoch(fromGps);
      if (epoch < MIN_VALID_EPOCH) {
        Serial.println("[MQTT] Waiting for valid UTC clock (DS3231/GPS or T-cmd) before TLS...");
        return;
      }
      syncSystemClock(epoch);

      char tsBuf[24], lwt[128], online[128];
      formatIsoUtc(epoch, tsBuf, sizeof(tsBuf));
      snprintf(lwt, sizeof(lwt),
               "{\"node_id\":\"%s\",\"status\":\"offline\",\"ts\":\"%s\"}", NODE_ID, tsBuf);
      snprintf(online, sizeof(online),
               "{\"node_id\":\"%s\",\"status\":\"online\",\"ts\":\"%s\"}", NODE_ID, tsBuf);

      Serial.printf("[MQTT] Connecting %s:%u as %s...\n", MQTT_HOST, MQTT_PORT, NODE_ID);
      if (mqtt.connect(NODE_ID, MQTT_USER, MQTT_PASS, TOPIC_STATUS, 1, true, lwt)) {
        mqtt.publish(TOPIC_STATUS, online, true);
        Serial.println("[MQTT] Connected.");
      } else {
        Serial.printf("[MQTT] Failed, rc=%d\n", mqtt.state());
      }
    }
  } else {
    mqtt.loop();
  }
}

void handleSerial() {
  while (Serial.available()) {
    char ch = (char)Serial.read();
    if (ch == '\r') continue;
    if (cmdLen == 0 && (ch == 'c' || ch == 'C')) { startCalibration(); continue; }
    if (cmdLen == 0 && (ch == 'p' || ch == 'P')) {
      running = !running;
      Serial.println(running ? "RUNNING (sending)" : "PAUSED");
      continue;
    }
    if (cmdLen == 0 && (ch == 'm' || ch == 'M')) {
      mobile = !mobile;
      Serial.printf("MODE: %s\n", mobile ? "mobile" : "static");
      continue;
    }
    if (ch == '\n') {
      if (cmdLen > 0) {
        cmdBuf[cmdLen] = '\0';
        int yr, mon, day, hr, min, sec;
        if (sscanf(cmdBuf, "T%d-%d-%dT%d:%d:%dZ", &yr, &mon, &day, &hr, &min, &sec) == 6 && yr >= 2026) {
          DateTime manualDt(yr, mon, day, hr, min, sec);
          if (rtcOk && rtcPresent()) rtc.adjust(manualDt);
          syncSystemClock(manualDt.unixtime());
          Serial.printf("OK: Manual UTC set %s\n", cmdBuf + 1);
        } else {
          Serial.printf("Unknown cmd: %s (use c, p, m, or TYYYY-MM-DDTHH:MM:SSZ)\n", cmdBuf);
        }
        cmdLen = 0;
      }
      continue;
    }
    if (cmdLen < sizeof(cmdBuf) - 1) cmdBuf[cmdLen++] = ch;
  }
}

void setup() {
  Serial.begin(115200);
  pinMode(BTN, INPUT_PULLUP);
  pinMode(MIC_DO, INPUT);
  analogReadResolution(12);
  analogSetPinAttenuation(MQ_AO, ADC_11db);
  analogSetPinAttenuation(MIC_AO, ADC_11db);

  // Preserve original NVS namespace & key so existing R0 calibration is kept
  prefs.begin("node", false);
  mqR0 = prefs.getFloat("r0", 0.0f);
  Serial.printf("NVS MQ-135 R0 = %.2f kOhm%s\n",
                mqR0, mqR0 > 0.0f ? "" : " (not calibrated yet - send 'c' in clean air)");

  attachInterrupt(digitalPinToInterrupt(MIC_DO), onMicEdge, FALLING);

  Wire.begin(I2C_SDA, I2C_SCL);
  Serial2.setRxBufferSize(1024);
  Serial2.begin(9600, SERIAL_8N1, GPS_RX, GPS_TX);
  dht.begin();

  xTaskCreatePinnedToCore(micTask, "mic", 4096, NULL, 1, NULL, 0);
  delay(200);
  setupRTC();
  setupNetwork();

  Serial.printf("Node: %s | PAUSED, static. Short = start/stop, long = mode\n", NODE_ID);
  Serial.println("Serial commands: 'c'=cal R0 | 'p'=start/stop | 'm'=mode | 'T<UTC-ISO>'=set clock");
}

void loop() {
  pollGPS();

  micTotal++;
  if (!digitalRead(MIC_DO)) micLow++;

  handleSerial();
  stepCalibration();
  maintainNetwork();

  bool r = digitalRead(BTN);
  uint32_t now = millis();

  if (r != lastRead) {
    lastRead = r;
    changedAt = now;
  }
  if (now - changedAt >= DEBOUNCE && r != stable) {
    stable = r;
    if (stable == LOW) {
      downAt = now;
      longDone = false;
    } else if (!longDone) {
      running = !running;
      Serial.println(running ? "RUNNING (sending)" : "PAUSED");
    }
  }
  if (stable == LOW && !longDone && now - downAt >= LONG_MS) {
    longDone = true;
    mobile = !mobile;
    Serial.printf("MODE: %s\n", mobile ? "mobile" : "static");
  }

  if (now - lastDht >= DHT_MS) {
    lastDht = now;
    float tNew = dht.readTemperature();
    float hNew = dht.readHumidity();
    if (!isnan(tNew) && !isnan(hNew)) {
      tempC = tNew;
      rhPct = hNew;
    } else {
      tempC = NAN;
      rhPct = NAN;
    }
  }

  if (now - lastMq >= MQ_MS) {
    lastMq = now;
    mqCompute();
  }

  if (offlineCount > 0 && mqtt.connected()) {
    flushOfflineBatch();
  }

  // 1 s local Serial diagnostics (only while RUNNING, matching original sketch)
  if (running && micReady && now - lastLog >= LOG_MS) {
    lastLog = now;
    bool fromGps = false;
    uint32_t epoch = getCurrentUtcEpoch(fromGps);
    char tsBuf[24];
    formatIsoUtc(epoch, tsBuf, sizeof(tsBuf));

    portENTER_CRITICAL(&micMux);
    uint32_t h1s = micHits1s;
    micHits1s = 0;
    portEXIT_CRITICAL(&micMux);

    loudPct = micTotal ? 100.0f * micLow / micTotal : 0.0f;
    micLow = micTotal = 0;

    char ns[120];
    snprintf(ns, sizeof(ns),
             "MIC hits=%lu loud=%.0f%% out=%d rms=%.1fmV pk=%.0fmV idx=%.0f/%0.0f dc=%.0fmV",
             (unsigned long)h1s, loudPct, digitalRead(MIC_DO),
             micRmsMv, micPeakMv, noiseIdx, noisePeakIdx, micDcMv);

    char gs[104];
    if (isnan(mqRatio)) {
      snprintf(gs, sizeof(gs), "GAS raw=%u adc=%.0fmV vout=%.0fmV rs=%.1fk ratio=--",
               (unsigned)mqRawAvg, (float)mqAdcMv, mqVout, mqRs);
    } else {
      snprintf(gs, sizeof(gs), "GAS raw=%u adc=%.0fmV vout=%.0fmV rs=%.1fk ratio=%.2f",
               (unsigned)mqRawAvg, (float)mqAdcMv, mqVout, mqRs, mqRatio);
    }

    bool hasFix = gps.location.isValid() && gps.location.age() < 5000 &&
                  (!gps.satellites.isValid() || gps.satellites.value() >= 3);
    if (hasFix) {
      Serial.printf("[%s] %s | T:%.1fC RH:%.1f%% | GPS: %.5f, %.5f (sats=%u) | %s | %s\n",
                    mobile ? "mobile" : "static", tsBuf, tempC, rhPct,
                    gps.location.lat(), gps.location.lng(),
                    gps.satellites.isValid() ? (unsigned)gps.satellites.value() : 0U,
                    ns, gs);
    } else {
      Serial.printf("[%s] %s | T:%.1fC RH:%.1f%% | GPS: searching (rx=%lu B) | %s | %s\n",
                    mobile ? "mobile" : "static", tsBuf, tempC, rhPct,
                    (unsigned long)gpsBytes, ns, gs);
    }
  }

  // 5 s MQTT telemetry publish (schema_version = 1, sim = false)
  if (running && micReady && now - lastPub >= PUB_MS) {
    lastPub = now;
    bool fromGps = false;
    uint32_t epoch = getCurrentUtcEpoch(fromGps);
    if (epoch < MIN_VALID_EPOCH) {
      Serial.println("[PUB] Skipped - invalid UTC clock");
      return;
    }

    portENTER_CRITICAL(&micMux);
    uint32_t hPub = micHitsPub;
    micHitsPub = 0;
    portEXIT_CRITICAL(&micMux);

    uint8_t sats = gps.satellites.isValid() ? (uint8_t)gps.satellites.value() : 0;
    bool hasFix  = gps.location.isValid() && gps.location.age() < 5000 &&
                   (!gps.satellites.isValid() || sats >= 3);
    bool alert   = computeEdgeAlert(mqRawAvg, mqRatio, noiseIdx);

    TelemetryRecord rec{};
    rec.seq         = ++packetSeq;
    rec.epoch       = epoch;
    rec.timeFromGps = fromGps;
    rec.mobile      = mobile;
    rec.fix         = hasFix;
    rec.sats        = hasFix ? sats : 0;
    rec.lat         = hasFix ? gps.location.lat() : 0.0;
    rec.lon         = hasFix ? gps.location.lng() : 0.0;
    rec.gasRaw      = mqRawAvg;
    rec.gasRatio    = mqRatio;
    rec.tempC       = tempC;
    rec.rhPct       = rhPct;
    rec.noiseIdx    = noiseIdx;
    rec.noisePeak   = noisePeakIdx;
    rec.noiseHits   = hPub;
    rec.edgeAlert   = alert;

    char json[512];
    buildPacketJson(json, sizeof(json), rec);

    if (mqtt.connected() && mqtt.publish(TOPIC_DATA, json)) {
      Serial.printf("[PUB] %s\n", json);
    } else {
      enqueueOffline(rec);
      Serial.printf("[BUF] Offline/publish failed - queued (%u/%u)\n",
                    (unsigned)offlineCount, (unsigned)OFFLINE_CAP);
    }
  }
}
