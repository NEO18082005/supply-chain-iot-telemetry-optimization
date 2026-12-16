#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>
#include <DHT.h>
#include <HX711.h>
#include <Wire.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include <time.h>
#include <math.h>

namespace {
constexpr uint8_t HX_DT_PIN = 4;
constexpr uint8_t HX_SCK_PIN = 5;
constexpr uint8_t DHT_PIN = 15;
constexpr uint8_t DHT_TYPE = DHT22;
constexpr uint8_t TRIG_PIN = 18;
constexpr uint8_t ECHO_PIN = 19;
constexpr uint8_t BUTTON_PIN = 13;
constexpr uint8_t ALERT_LED_PIN = 2;
constexpr float HX711_COUNTS_PER_KG = 420.0f; // Wokwi 50 kg scale: approximately 0..21000 counts.
constexpr float MAX_PAYLOAD_KG = 50.0f;
constexpr uint32_t TELEMETRY_PERIOD_MS = 3000;
constexpr uint32_t DHT_PERIOD_MS = 2500;
constexpr uint32_t DISTANCE_PERIOD_MS = 350;
constexpr uint32_t WIFI_RETRY_MS = 10000;
constexpr uint32_t MQTT_RETRY_MS = 5000;
constexpr uint64_t ECHO_TIMEOUT_US = 25000;
constexpr char WIFI_SSID[] = "Wokwi-GUEST";
constexpr char WIFI_PASSWORD[] = "";
constexpr char MQTT_HOST[] = "broker.hivemq.com";
constexpr uint16_t MQTT_PORT = 1883;
constexpr char MQTT_TOPIC[] = "iiarp/supplychain/telemetry";
constexpr char DEVICE_ID[] = "esp32-supplychain-edge-01";

const char *ZONES[] = {"Central", "East", "North", "West"};
constexpr size_t ZONE_COUNT = sizeof(ZONES) / sizeof(ZONES[0]);

WiFiClient wifiClient;
PubSubClient mqttClient(wifiClient);
HX711 scale;
DHT dht(DHT_PIN, DHT_TYPE);
Adafruit_SSD1306 display(128, 64, &Wire, -1);
struct TelemetryPacket { char json[512]; };
QueueHandle_t telemetryQueue = nullptr;
volatile bool mqttConnected = false;

size_t activeZone = 0;
float payloadKg = 0.0f;
float temperatureC = 6.0f;
float humidityPct = 65.0f;
float obstacleCm = 120.0f;
bool hasDisplay = false;
bool lastButtonReading = HIGH;
bool stableButtonState = HIGH;
uint32_t buttonChangedAt = 0;
uint32_t lastDhtReadAt = 0;
uint32_t lastDistanceReadAt = 0;
uint32_t lastTelemetryAt = 0;
uint32_t lastDisplayAt = 0;
uint32_t lastWifiAttemptAt = 0;
uint32_t lastMqttAttemptAt = 0;

String makeClientId() {
  const uint16_t suffix = static_cast<uint16_t>(esp_random() & 0xFFFF);
  char id[40];
  snprintf(id, sizeof(id), "esp32-supplychain-%04X", suffix);
  return String(id);
}

void updateButton(uint32_t now) {
  const bool reading = digitalRead(BUTTON_PIN);
  if (reading != lastButtonReading) {
    lastButtonReading = reading;
    buttonChangedAt = now;
  }
  if ((now - buttonChangedAt) >= 35 && reading != stableButtonState) {
    stableButtonState = reading;
    if (stableButtonState == LOW) {
      activeZone = (activeZone + 1) % ZONE_COUNT;
    }
  }
}

void readClimate(uint32_t now) {
  if (now - lastDhtReadAt < DHT_PERIOD_MS) return;
  lastDhtReadAt = now;
  const float nextTemperature = dht.readTemperature();
  const float nextHumidity = dht.readHumidity();
  if (isfinite(nextTemperature)) temperatureC = nextTemperature;
  if (isfinite(nextHumidity)) humidityPct = nextHumidity;
}

void readLoad() {
  if (!scale.is_ready()) return;
  const long raw = scale.get_value(1);
  const float measured = static_cast<float>(raw) / HX711_COUNTS_PER_KG;
  if (isfinite(measured)) payloadKg = max(0.0f, measured);
}

void readObstacle(uint32_t now) {
  if (now - lastDistanceReadAt < DISTANCE_PERIOD_MS) return;
  lastDistanceReadAt = now;
  digitalWrite(TRIG_PIN, LOW);
  delayMicroseconds(2);
  digitalWrite(TRIG_PIN, HIGH);
  delayMicroseconds(10);
  digitalWrite(TRIG_PIN, LOW);
  const uint32_t duration = pulseIn(ECHO_PIN, HIGH, ECHO_TIMEOUT_US);
  if (duration > 0) {
    const float measured = static_cast<float>(duration) / 58.0f;
    if (measured > 0.0f && measured <= 400.0f) obstacleCm = measured;
  }
}

String timestampUtc() {
  const time_t now = time(nullptr);
  if (now > 1700000000) {
    struct tm utc;
    gmtime_r(&now, &utc);
    char formatted[25];
    strftime(formatted, sizeof(formatted), "%Y-%m-%dT%H:%M:%SZ", &utc);
    return String(formatted);
  }
  return String("millis:") + String(millis());
}

void connectWifiIfDue(uint32_t now) {
  if (WiFi.status() == WL_CONNECTED || now - lastWifiAttemptAt < WIFI_RETRY_MS) return;
  lastWifiAttemptAt = now;
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD, 6);
}

void connectMqttIfDue(uint32_t now) {
  if (WiFi.status() != WL_CONNECTED || mqttClient.connected() ||
      now - lastMqttAttemptAt < MQTT_RETRY_MS) return;
  lastMqttAttemptAt = now;
  const String clientId = makeClientId();
  mqttConnected = mqttClient.connect(clientId.c_str());
}

void mqttWorkerTask(void *parameter) {
  TelemetryPacket packet;
  for (;;) {
    const uint32_t now = millis();
    connectMqttIfDue(now);
    if (mqttClient.connected()) {
      mqttClient.loop();
      mqttConnected = mqttClient.connected();
      if (mqttConnected && telemetryQueue != nullptr && xQueueReceive(telemetryQueue, &packet, 0) == pdTRUE) {
        mqttClient.publish(MQTT_TOPIC, packet.json, false);
      }
    } else {
      mqttConnected = false;
    }
    vTaskDelay(pdMS_TO_TICKS(15));
  }
}

void refreshDisplay(bool alert) {
  if (!hasDisplay) return;
  display.clearDisplay();
  display.setTextColor(SSD1306_WHITE);
  display.setTextSize(1);
  display.setCursor(0, 0);
  display.printf("Zone: %s\n", ZONES[activeZone]);
  display.printf("Load: %4.1f%%\n", (payloadKg / MAX_PAYLOAD_KG) * 100.0f);
  display.printf("Temp: %4.1f C\n", temperatureC);
  display.printf("Obstacle: %4.0f cm\n", obstacleCm);
  display.printf("MQTT: %s\n", mqttConnected ? "UP" : "WAIT");
  display.printf("Edge: %s", alert ? "ALERT" : "OK");
  display.display();
}

void publishTelemetry() {
  const float capacityPct = (payloadKg / MAX_PAYLOAD_KG) * 100.0f;
  const uint32_t inferenceStartedAt = micros();
  const bool overloaded = capacityPct > 95.0f;
  const bool tooWarm = temperatureC > 30.0f;
  const bool tooClose = obstacleCm < 25.0f;
  const bool alert = overloaded || tooWarm || tooClose;
  String reason;
  if (overloaded) reason += "capacity_utilization_pct>95";
  if (tooWarm) {
    if (reason.length()) reason += ",";
    reason += "temp_c>30";
  }
  if (tooClose) {
    if (reason.length()) reason += ",";
    reason += "obstacle_cm<25";
  }
  const uint32_t inferenceUs = micros() - inferenceStartedAt;
  digitalWrite(ALERT_LED_PIN, alert ? HIGH : LOW);

  const float phase = static_cast<float>(millis()) / 10000.0f;
  const float speedKmh = 32.0f + 18.0f * sinf(phase) + 3.0f * sinf(phase * 0.37f);
  JsonDocument doc;
  doc["timestamp_utc"] = timestampUtc();
  doc["device_id"] = DEVICE_ID;
  doc["zone"] = ZONES[activeZone];
  doc["payload_kg"] = roundf(payloadKg * 100.0f) / 100.0f;
  doc["capacity_utilization_pct"] = roundf(capacityPct * 100.0f) / 100.0f;
  doc["obstacle_cm"] = roundf(obstacleCm * 100.0f) / 100.0f;
  doc["temp_c"] = roundf(temperatureC * 100.0f) / 100.0f;
  doc["humidity_pct"] = roundf(humidityPct * 100.0f) / 100.0f;
  doc["speed_kmh"] = roundf(speedKmh * 100.0f) / 100.0f;
  doc["edge_alert"] = alert;
  doc["alert_reason"] = reason;
  doc["edge_inference_us"] = inferenceUs;
  char json[480];
  const size_t length = serializeJson(doc, json, sizeof(json));
  if (length == 0) return;
  Serial.println(json);
  if (telemetryQueue != nullptr) {
    TelemetryPacket packet;
    strlcpy(packet.json, json, sizeof(packet.json));
    xQueueOverwrite(telemetryQueue, &packet);
  }
  refreshDisplay(alert);
}
} // namespace

void setup() {
  Serial.begin(115200);
  pinMode(TRIG_PIN, OUTPUT);
  pinMode(ECHO_PIN, INPUT);
  pinMode(BUTTON_PIN, INPUT_PULLUP);
  pinMode(ALERT_LED_PIN, OUTPUT);
  digitalWrite(ALERT_LED_PIN, LOW);

  scale.begin(HX_DT_PIN, HX_SCK_PIN);
  scale.set_scale(HX711_COUNTS_PER_KG);
  if (scale.is_ready()) scale.tare(5);
  dht.begin();

  Wire.begin(21, 22);
  hasDisplay = display.begin(SSD1306_SWITCHCAPVCC, 0x3C);
  if (hasDisplay) {
    display.clearDisplay();
    display.display();
  }

  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD, 6);
  lastWifiAttemptAt = millis();
  configTime(0, 0, "pool.ntp.org", "time.nist.gov");

  mqttClient.setServer(MQTT_HOST, MQTT_PORT);
  mqttClient.setBufferSize(512);
  mqttClient.setSocketTimeout(1);
  mqttClient.setKeepAlive(20);
  telemetryQueue = xQueueCreate(1, sizeof(TelemetryPacket));
  if (telemetryQueue == nullptr) Serial.println("MQTT telemetry queue allocation failed");
  xTaskCreatePinnedToCore(mqttWorkerTask, "mqtt-worker", 6144, nullptr, 1, nullptr, 0);
  Serial.println("Supply-chain telemetry edge node starting");
}

void loop() {
  const uint32_t now = millis();
  updateButton(now);
  readLoad();
  readClimate(now);
  readObstacle(now);

  connectWifiIfDue(now);
  if (now - lastTelemetryAt >= TELEMETRY_PERIOD_MS) {
    lastTelemetryAt = now;
    publishTelemetry();
  }
  if (now - lastDisplayAt >= 1000) {
    lastDisplayAt = now;
    const float capacityPct = (payloadKg / MAX_PAYLOAD_KG) * 100.0f;
    refreshDisplay(capacityPct > 95.0f || temperatureC > 30.0f || obstacleCm < 25.0f);
  }
  delay(2);
}
