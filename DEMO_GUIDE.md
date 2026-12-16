# Wokwi Viva Demo Guide

## 1. Apply the cleaner circuit layout

The updated `diagram.json` spaces the ESP32, HX711, DHT22, HC-SR04, OLED, zone button, and alert LED into separate rows. The GPIO 2 alert path runs below the button and resistor row; the 220 Ω resistor remains in series with the red LED. All firmware pin assignments are unchanged. The layout is saved and reload-checked in the public Wokwi copy below.

To apply it to the browser project:

1. Open the [organized public Wokwi copy](https://wokwi.com/projects/483559701523870721). The original project belongs to a different account and remains unchanged.
2. The public copy is already saved. Its source and diagram are publicly viewable; avoid putting passwords or private data in the project.
3. Start the simulation with the green Play button. The Wokwi menu also has **Fit** and **Zoom in** controls if you need to adjust the circuit view.

The local project file is the editable copy of the arranged circuit; the browser project now contains the same layout.

## 2. Start the live cloud view

Open two PowerShell terminals in the project folder. In terminal one, start the MQTT ingestor:

```powershell
python cloud/mqtt_ingestor.py
```

In terminal two, start the dashboard:

```powershell
streamlit run cloud/dashboard.py
```

Open `http://localhost:8501` and enable the dashboard's five-second auto-refresh. The browser simulator and ingestor both use the HiveMQ public broker by default. Do not run `mock_publisher.py` during the live simulator portion; otherwise mock packets can mix with the Wokwi records.

## Current verification status

The public copy reloads with the arranged circuit intact. An earlier ESP32 run logged `assert failed` and rebooted repeatedly; keep this as a known intermittent issue and mention it honestly if it recurs. In a follow-up run on 2026-12-16, the simulator stayed up with `Wokwi-GUEST` connected. Baseline telemetry showed `edge_alert: false`; raising the DHT22 to 32 °C produced Serial JSON with `edge_alert: true` and `alert_reason: "temp_c>30"`, and the red edge-alert LED lit.

The live Wokwi-to-MQTT-to-ingestor path is confirmed: the telemetry CSV contains consecutive records from `esp32-supplychain-edge-01` at 32 °C with `edge_alert: true` and `temp_c>30`. The dashboard subsequently reported 1,106 telemetry packets and a 752.3 ms five-minute average. The checked workspace CSV snapshot contained 1,082 rows, so compare the dashboard count and CSV from the same project folder before using final counts in the thesis. Recent packet times show roughly 1.0–1.2 seconds between device and receiver timestamps; describe the dashboard value as measured ingestion latency. If the earlier assert returns, restart the simulator and use the cloud mock-data demo as a backup.

## 3. Run the sensor demonstration

1. Start Wokwi and open the Serial Monitor at 115200 baud. Wait until Wi-Fi and MQTT connect and JSON telemetry appears.
2. Set a safe baseline: DHT22 temperature below 30 °C, HC-SR04 distance above 25 cm, and load below 47.5 kg (95% of the 50 kg capacity). After the next telemetry publish, `edge_alert` should be `false` and the red LED should be off.
3. Click the DHT22 and raise temperature above 30 °C (for example 32 °C). Wait up to about three seconds for the next publish. The LED should light and Serial should show `edge_alert: true` with `temp_c>30` in `alert_reason`.
4. Set temperature below 30 °C again. Click the HC-SR04 and set distance below 25 cm (for example 10 cm). The LED should light with `obstacle_cm<25` in `alert_reason`.
5. Optional load alert: click the HX711/load control and set a load above 47.5 kg. Expect `capacity_utilization_pct>95` in `alert_reason`.
6. Return all three inputs to safe values. Click the blue **Cycle zone** button once per zone and show `Central → East → North → West → Central` in the Serial JSON and OLED.
7. Point to the ingestor's received-packet and latency lines, then show the dashboard updating. Export the table to `data/primary_telemetry_logs.csv`.

Allow up to three seconds after a change because the firmware publishes every three seconds. The LED represents the combined edge rule: capacity utilization over 95%, temperature over 30 °C, or obstacle distance under 25 cm. If it is already glowing, read `alert_reason` first; the recent capture showed `temp_c: 36.9` and `temp_c>30`, which explains the light.

## 4. Viva talk track

> “This is a simulated ESP32 edge node for supply-chain monitoring. It samples load, temperature, humidity, and obstacle distance; it evaluates alert rules on the ESP32, drives the local red warning LED, and publishes JSON telemetry over MQTT. The zone button changes the active route. The ingestor validates and timestamps packets, and the dashboard displays and exports the resulting records.”

When describing the exported file, call it **Wokwi-simulated primary telemetry**. These values come from interactive simulator sensors, not physical sensors. The latency shown is measured by the ingestor; if the device timestamp is unavailable or stale, the pipeline labels and uses its local handler-time fallback.
