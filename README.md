# Project Integrator IoT

Three-sensor extension of the Practice 3 architecture: ESP32 → MQTT over TLS → Mosquitto → paho-mqtt → Python/SQLite → FastAPI over HTTPS → WSS dashboard.

## Run manually

1. Select the intended Python environment.
2. Run `pip install -r requirements.txt`.
3. Keep the already configured Mosquitto service running at `192.168.137.1:8883`.
4. From this backend project root, start HTTPS:

   ```powershell
   uvicorn main:app --host 127.0.0.1 --port 8000 --ssl-certfile certs/fastapi-server.crt --ssl-keyfile certs/fastapi-server.key
   ```

5. Trust the public `certs/ca.crt` in the browser/OS trust store and open `https://127.0.0.1:8000`. The command binds FastAPI to loopback. The separate Mosquitto broker remains at `192.168.137.1:8883`.

The ESP32 firmware is maintained separately from this repository. Open `project_integrator_iot.ino` in Arduino IDE and configure the Wi-Fi and broker settings for your deployment before flashing.

## TLS transport and certificates

- ESP32 → Mosquitto and backend paho-mqtt → Mosquitto both use **MQTT over TLS on TCP 8883**, with broker `192.168.137.1`. There is no application fallback to port 1883. The externally managed legacy listener remains available for migration/testing; do not change Mosquitto configuration for this application update.
- Python configuration is in `app/core/config.py`. `PROJECT_ROOT` is derived from that file's location, and `MQTT_CA_CERT` resolves to `PROJECT_ROOT / "certs" / "ca.crt"` independently of the working directory. A missing CA fails clearly before connecting. Paho requires the server certificate and verifies its hostname/IP.
- The original external sketch uses `WiFiClientSecure`, embeds only the exact public `certs/ca.crt`, and calls `setCACert()` before MQTT connections. If the public CA changes, update the embedded CA and recompile/reflash manually.
- The ESP32 starts nonblocking SNTP synchronization on Wi-Fi connection and waits for a plausible UTC clock before TLS attempts. The hotspot must provide DNS and access to `pool.ntp.org` or `time.nist.gov` over UDP 123 (or use a reachable time server). Sensor acquisition continues while waiting; `timestamp_ms` still uses `millis()`.
- These MQTT connections authenticate the **server only**. Neither client presents an individual client certificate; this is not mutual TLS/mTLS. MQTT over TLS is distinct from HTTPS and WSS.
- Uvicorn uses the existing `certs/fastapi-server.crt` and `certs/fastapi-server.key` for HTTPS. Keep all private keys local. `.gitignore` excludes `certs/*.key`, `certs/*.csr`, and `certs/*.srl`; public `.crt` files, including the CA, remain eligible for version control.
- The existing dashboard selects `ws` for an HTTP page and `wss` for an HTTPS page, using the current page's host and `/ws/telemetria`. Local resources use relative URLs; external Chart.js and font resources use HTTPS. No frontend change is needed.

## Manual TLS verification

1. Start the backend with the HTTPS command above. Confirm the configured Paho connection reaches Mosquitto on port 8883 in the broker connection logs and that telemetry reaches the dashboard and existing SQLite table. Check server-side logs for CA or handshake errors; never disable verification.
2. In another terminal from the project root, observe telemetry with the existing Mosquitto tools:

   ```powershell
   mosquitto_sub -h 192.168.137.1 -p 8883 --cafile certs/ca.crt -t sensores/esp32/telemetria -v
   ```

3. Compile the external sketch for the ESP-WROOM-32 board, then upload it manually. At 115200 baud, confirm Wi-Fi connects, SNTP completes (no repeated waiting-for-time message), and `Connecting to MQTT/TLS...connected` appears followed by the control subscription. Confirm broker logs identify this ESP32 connection on 8883 and the subscriber receives complete sensor packets. A broker also relays legacy publishers, so subscriber output alone does not prove the ESP32 uses TLS.
4. Open an HTTPS dashboard URL and inspect the browser certificate: its issuer must be the trusted project CA and its SAN must match the selected host/IP. Confirm no certificate or mixed-content errors.
5. In browser DevTools → Network → WS, confirm `wss://<current-host>:8000/ws/telemetria`, a successful upgrade (101), and incoming telemetry frames. The existing HTTP option, if intentionally used, still selects WS.
6. Observe control traffic in a separate terminal:

   ```powershell
   mosquitto_sub -h 192.168.137.1 -p 8883 --cafile certs/ca.crt -t dispositivos/esp32/control -v
   ```

   Click LED ON/OFF in the HTTPS dashboard. Confirm WSS frames and MQTT control messages remain `{"action":"ON"}` / `{"action":"OFF"}`, then physically confirm GPIO 2's LED changes. The dashboard displays the last requested command; it does not receive a physical LED acknowledgement.

The requirements include `websockets` for Uvicorn and SQLAlchemy's asyncio extra for SQLite access.

## Experimental water classification

Provision the trusted Joblib export at `models/modelo_random_forest_iot.pkl`. The path resolves from the repository root. Git ignores this specific file, and FastAPI serves static files only from `app/static/`. Joblib deserialization can execute code. Use only the trusted local export and restart the application after provisioning it.

Install `requirements.txt` in the Python environment that runs Uvicorn. The classifier uses Joblib to deserialize, scikit-learn 1.6.1 to match the artifact's estimator version, and Pandas to preserve the named feature order. The exact original Python and other training dependency versions are unknown.

FastAPI initializes SQLite, attempts to load the model once per process, and starts the MQTT subscriber. The classifier receives only `turbidity_raw` followed by `turbidity_filtered`, taken directly from validated `turbidity.raw` and `turbidity.filtered`. No additional filtering or calibration is applied. After committing the telemetry row, the backend attempts inference and adds `classification` to the existing WebSocket message:

- Available example: `{"available":true,"class_id":1,"label":"Agua turbia"}`. Class `0` maps to `Agua limpia`.
- Unavailable: `{"available":false,"class_id":null,"label":null}`. Loading or inference errors are logged on the backend.

The turbidity panel displays the latest experimental estimate and clears it on disconnect, an unavailable result, or five seconds without a fresh classification. Existing payload validation still rejects invalid telemetry. SQLite stores only the original telemetry.

### Verify classification

1. Run `python -m unittest discover -s tests -v`. The tests use fake estimators and in-memory SQLite.
2. Start the independently configured broker and use the exact Uvicorn command above. Check for one `Loaded water classification model` message per process and confirm the MQTT subscriber connects.
3. With the ESP32 publishing, open `https://127.0.0.1:8000`. In browser DevTools, inspect the frames on `/ws/telemetria` for `classification`. Observe the turbidity panel and confirm that temperature, distance, metrics, and charts continue updating.
4. Query `lecturas_integrador_iot` in `project_integrator_iot.db` with SQLite tooling to confirm recent telemetry rows, then click ON and OFF and confirm the GPIO 2 LED responds.
5. With the backend stopped, temporarily set the model artifact aside. Restart, check the unavailable startup warning and dashboard label, and repeat the telemetry, database, and LED checks. Restore the artifact and restart.

Training used one independent experimental session per class at a nominal 500 ms publication interval. Reported 100% accuracy came from temporally separated observations from those same sessions, so it does not establish generalization to independent samples. The readings are ADC counts without physical turbidity calibration. The estimate distinguishes experimental clean and turbid conditions and does not certify drinking-water safety.

## Practice 6 · Telegram alerts

The backend starts each ESP32 in an unknown state. Five consecutive valid **Agua limpia** predictions establish a quiet clean baseline. If three consecutive valid **Agua turbia** predictions arrive first, the backend records a critical event and identifies it as an initial detection. After the baseline is established, three turbid predictions confirm a critical transition and five clean predictions confirm a linked recovery. Each confirmed transition queues one notification when Telegram is enabled. An unavailable prediction or packet gap breaks the pending streak. Stable conditions generate no reminders.

The five-minute cooldown has been removed. An old `ALERT_COOLDOWN_SECONDS` setting is ignored. Telegram is off by default. Both event types use Spanish HTML messages with ADC counts and the confirmation time in `America/Mexico_City`. SQLite keeps timestamps in UTC and retains existing alert history.

1. In Telegram, open the official [@BotFather](https://t.me/BotFather), use `/newbot`, and keep its token private. Open your bot and send `/start` or a new message.
2. Install `requirements.txt`. With the backend and any other poller for this bot stopped, run `python -m scripts.telegram_setup` from the project root. It reads the token from the environment, the local `.env`, or a hidden prompt, validates it with `getMe`, and displays chat IDs from incoming messages. If no chat appears, send a new message and rerun. Prefer a private operator chat.
3. Copy `.env.example` to `.env`. Enter the bot token and numeric chat ID, then set `TELEGRAM_ENABLED=true`. Restart after changes. Shell environment variables take precedence.

| Variable | Default | Purpose |
|---|---|---|
| `TELEGRAM_ENABLED` | `false` | Enable outbound notifications with valid local configuration |
| `TELEGRAM_BOT_TOKEN` | empty | BotFather token |
| `TELEGRAM_CHAT_ID` | empty | Authorized numeric destination chat ID |
| `ALERT_CRITICAL_CONFIRMATIONS` | `3` | Consecutive valid turbid predictions |
| `ALERT_RECOVERY_CONFIRMATIONS` | `5` | Consecutive valid clean predictions |
| `TELEGRAM_REQUEST_TIMEOUT_SECONDS` | `5` | Whole-request deadline for sends and callback answers, and base limit for polling timeouts |
| `TELEGRAM_MAX_RETRIES` | `3` | Additional attempts after retryable failures |
| `TELEGRAM_ACK_ENABLED` | `false` | Add **Confirmar recepción** to both event types and poll for callbacks |

Keep `.env` and other credentials out of Git. Startup validates the settings locally. Telegram remains disabled if required values are missing or malformed. Authentication failures and valid-looking chat IDs that Telegram rejects are recorded when a request runs. The single-process Uvicorn command in **Run manually** stays the same. Use one backend process and one poller per bot. Telegram requires only outbound HTTPS.

The callback poller asks Telegram to wait 20 seconds and gives HTTPX at least 10 seconds of additional read margin. An empty response is normal. Repeated failures back off and logs distinguish connection, read, and whole-request timeouts. HTTP 409 stops callback polling. If that occurs, check for another backend, the setup helper, another bot consumer, or an active webhook. Resolve the conflict and restart the backend. Sending alerts continues independently. [Telegram Bot API](https://core.telegram.org/bots/api#getupdates)

### Verify alerts and timings

1. Run `python -m unittest discover -s tests -v`. Alert tests use mock Telegram responses, an injected clock, and in-memory SQLite.
2. With Mosquitto running independently and the ESP32 connected, start the backend using the command above. Verify that the dashboard and SQLite telemetry keep updating. Hold a clean condition for five predictions and expect silence. Then hold a turbid condition for three predictions and expect one critical message. Return to clean for five predictions and expect one recovery message. Repeat the turbid transition immediately and check that another alert arrives. Stable classifications should remain quiet. Restart with a turbid condition to check the initial detection wording.
3. In a SQLite viewer, run the query below against `project_integrator_iot.db`. Check the recovery link, status, attempts, and timings for both event types. With acknowledgment enabled, press **Confirmar recepción** on each message from the authorized chat and verify a second press leaves the original timestamp intact.
4. For a failure-path check, stop the app, set `TELEGRAM_ENABLED=false`, restart, and confirm critical and recovery events are recorded with `disabled` while telemetry and LED commands still work. Automated tests cover rejected API calls, rate limits, and timeouts without sending messages.

```sql
SELECT event_id, device_id, event_type, critical_event_id, notification_status, send_attempts,
       failure_category, detected_at, confirmed_at, enqueued_at, processing_at,
       accepted_at, telegram_message_id, recovered_at, acknowledged_at,
       detection_latency_ms, queue_latency_ms, request_latency_ms,
       acceptance_latency_ms, acknowledgment_latency_ms
FROM alert_events
ORDER BY confirmed_at DESC;
```

- **Detection latency** measures first qualifying classification to confirmation. **Queue latency** measures confirmation to the worker starting. **Request latency** measures the final HTTP attempt from request start to response, when a response exists.
- **API acceptance latency** measures confirmation to successful `sendMessage` acceptance. It does not establish when or whether a phone displayed the notification.
- **Operator acknowledgment latency** measures confirmation to receipt of the button callback at the backend. It includes delivery, human reaction time, and polling delay. New event timestamps use UTC. In-process intervals use a monotonic clock, with UTC used for acknowledgments received after a backend restart.

Each backend restart starts a fresh baseline. Pending sends are marked interrupted on shutdown or next startup and are not replayed. A full queue records a dropped event. Transient rejections can retry with backoff, while ambiguous send timeouts are recorded without resending. Timings apply to both event types. The classifier identifies experimental turbidity and does not assess drinking-water safety.

## SR04M-2 status

The SR04M-2 uses confirmed Trig/Echo operation: GPIO 17 is the trigger output and GPIO 16 is the echo input through a voltage divider. The firmware emits a ~20 µs trigger, times the echo with a timeout, and publishes valid readings as `ultrasonic.distance_cm` in centimeters.

## DS18B20 temperature sensor
The potentiometer has been replaced by one externally powered DS18B20:
DATA → GPIO 4, VDD → 3.3 V, GND → common ground, and 4.7 kΩ between DATA and 3.3 V.
Install **OneWire** (Paul Stoffregen) and **DallasTemperature** (Miles Burton) through
Arduino Library Manager before compiling the sketch. Python dependencies are unchanged.

The firmware requests 12-bit conversions asynchronously, waits at least 750 ms before
reading, and sends `temperature: {"temperature_c": 23.5, "valid": true}`.
Until a completed valid conversion, or on disconnection, the value is null and valid
is false. The dashboard shows °C and gaps for invalid samples.

### Existing SQLite data
On the next application startup, SQLAlchemy creates the table
`lecturas_integrador_iot` in the existing database. Previous tables and
potentiometer records remain untouched; they are not converted into temperatures.
Deploy the updated firmware and backend together, then reload the dashboard.

Manually verify temperature changes, disconnection/reconnection, negative-temperature
chart scaling when applicable, and continuing turbidity, ultrasonic and LED operation.
Sensor and physical LED checks require the deployed ESP32 and remain manual.
