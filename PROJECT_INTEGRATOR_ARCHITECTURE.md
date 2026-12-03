# Project Integrator IoT Architecture

## Overall system

DS18B20, turbidity sensor, and SR04M-2 connect to an ESP32. The ESP32 publishes one complete telemetry packet through Wi-Fi and MQTT over TLS to Mosquitto at `192.168.137.1:8883`. The backend paho-mqtt client also connects to Mosquitto using MQTT over TLS on TCP 8883. FastAPI validates telemetry, computes communication-level metrics, stores it in SQLite, and broadcasts it through one WebSocket connection to the dashboard. When served over HTTPS, the reverse path is dashboard → WSS → FastAPI → MQTT over TLS :8883 → Mosquitto → MQTT over TLS :8883 → ESP32 → GPIO 2 LED.

Both MQTT clients authenticate the Mosquitto server using the public project CA, `certs/ca.crt`. Python resolves that path from the backend project root and uses `ssl.CERT_REQUIRED` with `ssl.PROTOCOL_TLS_CLIENT`, retaining hostname/IP verification. The original external Arduino sketch embeds the same public CA and uses `WiFiClientSecure.setCACert()`. No private key or individual client certificate is embedded or supplied; this is server authentication, not mTLS. ESP32 SNTP synchronization supplies UTC for certificate validity checks without replacing telemetry's `millis()` timestamps.

Uvicorn preserves the `main:app` entry point and can serve HTTPS with the existing `certs/fastapi-server.crt` and `certs/fastapi-server.key`. The dashboard's existing protocol-aware URL selects WS for HTTP and WSS (WebSocket over TLS) for HTTPS, on the page's current host and `/ws/telemetria`. MQTT over TLS is a separate protocol from HTTPS. See [README.md](README.md) for the project-relative HTTPS startup command and manual verification steps. Mosquitto configuration and its temporary legacy listener are managed externally and unchanged.

## Hardware and acquisition

| Signal | ESP32 pin | Implemented treatment |
| --- | --- | --- |
| DS18B20 DATA | GPIO 4 | OneWire digital temperature in °C; 4.7 kΩ pull-up to 3.3 V |
| Turbidity OUT | GPIO 35 | 12-bit ADC raw and moving-average filtered value; not labelled NTU |
| SR04M-2 Echo/TX | GPIO 16 | Echo input through a voltage divider to protect 3.3 V ESP32 logic |
| SR04M-2 Trig/RX | GPIO 17 | Trigger output |
| LED | GPIO 2 | MQTT-controlled digital output |

GPIO 35 is input-only. All hardware shares GND. A ten-sample moving average filters turbidity ADC readings.

## DS18B20 acquisition
The DS18B20 uses GPIO 4 with a 4.7 kΩ pull-up to 3.3 V and external 3.3 V supply.
OneWire and DallasTemperature manage discovery and scratchpad reads. The firmware
selects one DS18B20 (family 0x28), requests a 12-bit conversion without waiting,
and reads it after at least 750 ms. MQTT servicing continues during conversion.
Temperature is digital and receives no ADC filtering. Completed valid readings from
-55 to 125 °C are published; disconnected/non-finite/out-of-range readings use null
with valid=false. Discovery is retried each conversion cycle for reconnection.
The 500 ms telemetry packets may repeat the most recent completed temperature.
Library asynchronous API reference: https://github.com/milesburton/Arduino-Temperature-Control-Library/blob/master/examples/WaitForConversion/WaitForConversion.ino


## SR04M-2 ultrasonic acquisition

The SR04M-2 is powered at 5 V and operates in confirmed Trig/Echo mode, not UART mode. GPIO 17 drives a roughly 20 microsecond trigger pulse; GPIO 16 measures the returning HIGH echo pulse through a voltage divider on the sensor Echo → ESP32 path. The 500 ms telemetry interval keeps triggers well below the required 100–200 ms maximum rate. `pulseIn()` has a 40 ms timeout, and zero, unrealistically short, below-20 cm, or above-600 cm echoes are invalid. Valid echoes use `distance_cm = (duration_us * 0.0348) / 2`.

The firmware keeps the last valid value and resets its failure counter immediately after a good echo. `ultrasonic.valid` only becomes false after three consecutive failed acquisitions; `ultrasonic.acquisition_valid` reports whether the current echo succeeded, and `ultrasonic.consecutive_failures` reports the count. This prevents the dashboard from flickering to unavailable during isolated missed echoes.

## MQTT and telemetry contract

Topics are centralized and compatible with Practice 3:

| Direction | Topic |
| --- | --- |
| ESP32 → backend | `sensores/esp32/telemetria` |
| backend → ESP32 | `dispositivos/esp32/control` |

```json
{
  "node_id": "ESP32_EDGE_01",
  "sequence_id": 15,
  "timestamp_ms": 7500,
  "temperature": {"temperature_c": 23.5, "valid": true},
  "turbidity": {"raw": 1732, "filtered": 1726.0},
  "ultrasonic": {"distance_cm": 51.2, "valid": true},
  "heap_free": 248000
}
```

The ESP32 increments `sequence_id` once per complete multi-sensor packet and uses `millis()` for `timestamp_ms`. LED messages remain exactly `{"action":"ON"}` and `{"action":"OFF"}`.

## Backend methodology

`main.py` manages the FastAPI lifespan, database initialization, MQTT lifecycle, static files, and routes. `mqtt_service.py` owns Paho callbacks and transfers MQTT-thread messages safely into the asyncio loop. `telemetry_service.py` parses and validates all nested sources, calculates metrics, persists a record, and broadcasts the processed packet. `websocket.py` owns connection management and accepts only the two LED actions.

`metrics_service.py` calculates packet loss from unique sequence IDs and resets its tracking on an ESP32 counter/timestamp restart. Because ESP32 `millis()` and server time have separate origins, the first packet establishes an offset. The displayed latency is therefore a relative estimate, not absolute one-way network latency.

SQLite uses asynchronous SQLAlchemy and stores sequence ID, server registration datetime, nullable temperature_c, temperature_valid, and raw/filtered turbidity values, nullable ultrasonic distance in centimeters, ultrasonic validity, free heap, and relative latency in one simple telemetry table.

## Dashboard

The vanilla HTML/CSS/JavaScript interface contains four viewport-oriented sections: system overview, temperature, turbidity, and ultrasonic. One `/ws/telemetria` connection updates all state. Three Chart.js charts retain the latest 50 packets: one Celsius dataset for DS18B20, two ADC datasets for turbidity, and one nullable ultrasonic distance-in-centimeters dataset. The Overview also recreates Practice 3's lightweight ESP32 orbital animation with the local ESP32 asset, CSS orbit layers, `requestAnimationFrame`, resize handling, and reduced-motion support. The aqua-blue technical palette distinguishes the engineering dashboard without introducing a frontend build system.

The overview shows communication state, sequence ID, relative latency, packet loss, latest sensor summaries, and GPIO 2 command controls. “Last command” is intentionally not presented as physical LED confirmation because the current firmware does not publish a command acknowledgement.

New records use the table `lecturas_integrador_iot`, created automatically on
startup. Earlier tables are preserved without modifying historical ADC records.
Invalid temperature packets still persist the other two sensors and communication
metrics; the WebSocket sends the complete packet with a null temperature.

## Experimental Random Forest inference

`main.py::lifespan()` initializes SQLite, calls `ClassificationService.initialize()`, then starts the existing MQTT subscriber. The service loads the trusted local Joblib artifact at `models/modelo_random_forest_iot.pkl` once per process. The configured path comes from `PROJECT_ROOT`. The loader checks the prediction interface, feature count, and ordered feature names when the estimator provides them. Missing dependencies or models, incompatible exports, and prediction failures leave classification unavailable. Version mismatches are logged. The inference environment uses Joblib, scikit-learn 1.6.1, and Pandas.

`process_telemetry()` uses the validated raw ADC integer and filtered ADC number to build a one-row DataFrame ordered as `turbidity_raw`, `turbidity_filtered`. Only those features enter the model. After the SQLite commit, one prediction at a time can run off the event loop. A busy worker or prediction exceeding 250 ms yields an unavailable result for that packet. Timed-out work keeps its slot until it finishes, so slow inference does not build an inference queue.

The broadcast adds `classification.available`, `classification.class_id`, and `classification.label`. Classes 0 and 1 map to `Agua limpia` and `Agua turbia`. Unavailable predictions carry null class and label. The turbidity section displays the estimate, resets on disconnect or missing results, and expires a stale estimate after five seconds. No predictions are stored in SQLite.

One training session per label was collected at a nominal 500 ms interval. The reported 100% accuracy used different time slices of the same two sessions. The model needs evaluation on independent sessions and provides no drinking-water safety assessment. See [README.md](README.md) for artifact provisioning and verification.

## Practice 6 · asynchronous Telegram alerts

After committing telemetry and running the existing inference once, `process_telemetry()` passes the validated turbidity numbers, device counters, and classification to `AlertService.observe()`. WebSocket messages retain their existing schema. Only alert transitions perform an alert database write. The telemetry coroutine never waits for Telegram HTTP, and an alert recording failure is logged separately from telemetry.

Each device starts `UNKNOWN`. A pending candidate and its streak are tracked separately from the confirmed state. Five valid consecutive clean predictions establish `NORMAL` silently. Three turbid predictions establish `CRITICAL_ACTIVE` and create a critical event, labeled as initial detection if the prior state was unknown. Five clean predictions after that record a linked recovery and return to `NORMAL`. Stable conditions produce no notifications. Gaps and unavailable results interrupt a streak without changing the confirmed state. Recent packet IDs and sequence/uptime high-water marks discard repeats and delayed observations. A reset of both counters early in the sequence signals a probable reboot. Without an ESP32 boot identifier, delayed packets and reboots cannot always be distinguished.

`AlertEvent` uses the existing `alert_events` schema. A confirmed notification event commits before the in-memory state advances or the worker can send. Recovery updates the original event and inserts a linked recovery row in the same transaction. Each critical event can have at most one recovery row. The initial-detection display flag is carried with the queued work. Initial detections are stored as critical events. Confirmed state is in memory and starts fresh after restart. No migration is required.

With validated configuration, lifespan starts one HTTPX client, one worker, and optionally one `getUpdates` poller. The 32-slot queue never waits for capacity in telemetry. Full queues and disabled notifications still produce event history. There is no application cooldown or periodic reminder. The worker sends escaped Spanish HTML with Mexico City display time and retains UTC in SQLite. Both event types use the same attempt, detection, queue, request, acceptance, and acknowledgment metrics. Retryable failures use bounded retries and respect Telegram's retry window. A rate-limit wait longer than 30 seconds stops the current send and suppresses subsequent sends until the window expires. Ambiguous timeouts and interrupted sends are not replayed. On shutdown the worker has up to three seconds to drain before cancellation and HTTP cleanup.

The optional inline button embeds the event ID for both event types. The poller verifies the authorized chat, accepted event, and Telegram message ID before recording the first acknowledgment. In a group chat this authorizes members of that chat, so a private chat is preferable for a single operator. The poller adds read headroom beyond Telegram's 20-second wait, bounds connection and request deadlines separately, and uses backoff with throttled warnings for transient failures. HTTP 409 stops only the poller. The process rejects a duplicate poller for the same bot, and deployments must avoid competing processes or webhooks. Telegram API acceptance records a successful API response. Operator acknowledgment records a button press and includes human reaction time. See [README.md](README.md) for environment variables, setup, and the latency query.
