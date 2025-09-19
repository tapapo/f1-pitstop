from quixstreams import Application
import paho.mqtt.client as paho
from paho import mqtt
from datetime import datetime, timezone
import signal, json, time, sys, os, logging

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env"))

# ----- Logging -----
log_level_str = os.getenv("LOG_LEVEL", "INFO").upper()
log_level = getattr(logging, log_level_str, logging.INFO)
logging.basicConfig(
    level=log_level,
    format='[%(asctime)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# ----- Config -----
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "f1/pitstops")
MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")  
MQTT_PORT = os.getenv("MQTT_PORT", "1883")
MQTT_QOS = os.getenv("MQTT_QOS", "1")

KAFKA_OUTPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "f1-pitstops")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "172.16.2.117:9092")
UID = os.getenv("UID", "6510301017")

def mqtt_protocol_version():
    v = os.getenv("MQTT_VERSION", "3.1.1")
    if v == "3.1":   return paho.MQTTv31
    if v == "5":     return paho.MQTTv5
    return paho.MQTTv311

def configure_authentication(mqtt_client):
    user = os.getenv("MQTT_USERNAME", "")
    if user:
        pwd = os.getenv("MQTT_PASSWORD", "")
        if not pwd:
            raise ValueError('mqtt_password must set when mqtt_username is set')
        logging.info("Using username & password authentication")
        mqtt_client.username_pw_set(user, pwd)
    else:
        logging.info("Using anonymous authentication")

# ----- Validate -----
if not KAFKA_OUTPUT_TOPIC:
    raise ValueError("output (topic) environment variable is required")
if not MQTT_TOPIC:
    raise ValueError('mqtt_topic must be supplied')
if not MQTT_PORT.isnumeric():
    raise ValueError('mqtt_port must be a numeric value')

client_id = os.getenv("QUIX__DEPLOYMENT__MODEL_NAME", "bridge" + UID)
mqtt_client = paho.Client(
    callback_api_version=paho.CallbackAPIVersion.VERSION2,
    client_id=client_id, userdata=None, protocol=mqtt_protocol_version()
)
mqtt_client.reconnect_delay_set(5, 60)
configure_authentication(mqtt_client)

# ----- Quix / Kafka -----
app = Application(
    broker_address=KAFKA_BROKER,
    loglevel="INFO",
    auto_offset_reset="earliest",
    state_dir=os.path.join(os.path.dirname(os.path.abspath(__file__)), "state"),
    consumer_group="iot-mqtt-bridge-kafka",
)
producer = app.get_producer()
# สร้าง topic object ได้ แต่ตอน produce จะส่ง .name (string)
output_topic = app.topic(KAFKA_OUTPUT_TOPIC)

logging.info(f"Connected: KAFKA={KAFKA_BROKER}")

def _season_epoch_ms(ev: dict) -> int:
    """
    คืนค่า epoch ms ของ 01-01 season 00:00:00Z
    ถ้าไม่มี season ให้ใช้เวลาปัจจุบัน
    """
    try:
        season = int(ev.get("season"))
        dt = datetime(season, 1, 1, tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return int(datetime.now(timezone.utc).timestamp() * 1000)

# ----- MQTT callbacks -----
def on_connect_cb(client: paho.Client, userdata: any, connect_flags: paho.ConnectFlags,
                  reason_code: paho.ReasonCode, properties: paho.Properties):
    if reason_code == 0:
        mqtt_client.subscribe(MQTT_TOPIC, qos=int(MQTT_QOS))
        logging.info(f"CONNECTED! MQTT={client.host}:{client.port}")
    else:
        logging.error(f"ERROR! - ({reason_code.value}). {reason_code.getName()}")

def on_message_cb(client: paho.Client, userdata: any, msg: paho.MQTTMessage):
    logging.info(f"MQTT_BROKER={MQTT_BROKER} PORT={MQTT_PORT} TOPIC={MQTT_TOPIC} QOS={str(msg.qos)}")
    try:
        payload = json.loads(msg.payload.decode('utf-8'))
        ev = payload.get("payload", {})
        if not isinstance(ev, dict):
            logging.error("Payload['payload'] is not a dict; skip.")
            return

        # --- timestamp = season เท่านั้น ---
        season_ms = _season_epoch_ms(ev)
        ev["timestamp"] = season_ms
        ev.pop("date", None)           
        payload["payload"] = ev

        message_key = str(payload.get("6510301017") or UID)

        # สำคัญ: ส่ง topic เป็น string และ value เป็น bytes
        value_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        producer.produce(
            topic=output_topic.name,   # string
            key=message_key,
            value=value_bytes,         # bytes
            timestamp=season_ms
        )

        logging.info(f"KAFKA_BROKER={KAFKA_BROKER} TOPIC={KAFKA_OUTPUT_TOPIC}")
        logging.info(f"\tKey={message_key} SeasonTS(ms)={season_ms} Payload={json.dumps(payload, ensure_ascii=False)}\n")

    except json.JSONDecodeError:
        logging.error("Failed to decode JSON from MQTT message. Skip.")
    except Exception as e:
        logging.exception(f"on_message error: {e}")

def on_subscribe_cb(client: paho.Client, userdata: any, mid: int,
                    reason_code_list: list[paho.ReasonCode], properties: paho.Properties):
    logging.info("Subscribed: " + str(mid))
    for rc in reason_code_list:
        logging.info(f"\tReason code ({rc.value}): {rc.getName()}")

def on_disconnect_cb(client: paho.Client, userdata: any, disconnect_flags: paho.DisconnectFlags,
                     reason_code: paho.ReasonCode, properties: paho.Properties):
    logging.info(f"DISCONNECTED! Reason code ({reason_code.value}) {reason_code.getName()}!")

mqtt_client.on_connect = on_connect_cb
mqtt_client.on_message = on_message_cb
mqtt_client.on_subscribe = on_subscribe_cb
mqtt_client.on_disconnect = on_disconnect_cb

mqtt_client.connect(MQTT_BROKER, int(MQTT_PORT))
mqtt_client.loop_start()

def handle_sigterm(signum, frame):
    logging.info("SIGTERM received, terminating connection")
    mqtt_client.loop_stop()
    logging.info("Exiting")
    sys.exit(0)

signal.signal(signal.SIGTERM, handle_sigterm)

try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    logging.error("Interrupted by the user, terminating connection")
    mqtt_client.loop_stop()
    logging.error("Exiting")
