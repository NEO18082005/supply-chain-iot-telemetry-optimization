# Research Overview

## Working title

**Intelligent Supply Chain Infrastructure: IoT Telemetry, Edge Alerts, and Capacity-Constrained Fleet Planning**

## Motivation

Supply-chain monitoring often spans distributed devices, unreliable networks, data-quality checks, demand estimates, and limited vehicle capacity. This prototype joins those stages in one inspectable research artifact so that a reader can follow a simulated sensor reading from edge evaluation through MQTT ingestion into analytics and an operational allocation.

## Aim

Design and evaluate a reproducible end-to-end prototype that combines ESP32 sensor telemetry, edge threshold alerts, a validated MQTT ingestion pipeline, leakage-aware zone-level demand forecasting, and fleet allocation under capacity and fleet-size constraints.

## Objectives

1. Implement an ESP32 node that samples load, temperature/humidity, and obstacle distance, reports a route zone, and activates a local LED when a configured edge rule is crossed.
2. Ingest telemetry through MQTT, validate schema/domain rules, retain accepted outliers with flags, calculate ingestion latency, and persist records in SQLite and CSV.
3. Compare chronological demand forecasts with a seasonal-naive baseline while using telemetry only through lagged features.
4. Produce an integer vehicle allocation that covers each zone's forecast capacity while respecting the configured total fleet limit.
5. Provide a dashboard, simulator diagram, test suite, and documented run path so the workflow can be reproduced and examined.

## System boundary

```text
Wokwi ESP32 + simulated sensors
        │ JSON / MQTT
        ▼
MQTT ingestor ── validation + latency ── SQLite / CSV
        │                                  │
        └──────────── dashboard ◄─────────┘
                         │
              forecast + fleet optimizer
```

The current evidence is from Wokwi and synthetic/mock telemetry. It demonstrates software flow and threshold behavior, not field performance, calibrated sensor accuracy, or causal savings in transportation cost. Physical deployment would require real sensors, calibration, electrical protection, secure broker credentials, and field validation. The HC-SR04 echo line needs level shifting or a resistor divider before connection to a physical ESP32 GPIO.

## Evaluation plan

- **Edge behavior:** cross one threshold at a time and compare the LED, serial JSON, and `alert_reason`.
- **Data pipeline:** inspect accepted/rejected records, latency basis, CSV export, and SQLite facts.
- **Forecasting:** use chronological holdout evaluation against the seasonal-naive benchmark; preserve the lagging of features to avoid leakage.
- **Fleet planning:** verify forecast coverage and the fleet-count constraint in the optimizer output and tests.

Do not report an improvement unless the generated metrics and baseline comparison support it. Label simulator and mock records separately in charts, tables, and the thesis.

## Reproducibility

Use the commands and environment notes in the root `README.md`. Run `pytest tests/test_pipeline.py -q` from the repository root. For the live simulator path, start the MQTT ingestor and dashboard, then run the linked Wokwi project. The interactive Wokwi project is public at [IIARP Supply Chain IoT Demo - Organized](https://wokwi.com/projects/483559701523870721).

## Why this repository exists

The repository provides a versioned, reviewable artifact for the thesis: firmware and wiring, cloud-side processing, testable analytics, sample telemetry, and a repeatable demonstration path are kept together. It helps supervisors and examiners inspect the design, reproduce the pipeline, and distinguish implemented behavior from conclusions that still require physical-data validation.
