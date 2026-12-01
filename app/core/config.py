from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CLASSIFICATION_MODEL_PATH = PROJECT_ROOT / "models" / "modelo_random_forest_iot.pkl"
MQTT_BROKER = "192.168.137.1"
MQTT_PORT = 8883
MQTT_CA_CERT = PROJECT_ROOT / "certs" / "ca.crt"
MQTT_TELEMETRY_TOPIC = "sensores/esp32/telemetria"
MQTT_CONTROL_TOPIC = "dispositivos/esp32/control"
DATABASE_URL = "sqlite+aiosqlite:///./project_integrator_iot.db"
