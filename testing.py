import json
import time
import random
from datetime import datetime
import paho.mqtt.client as mqtt

# =========================
# 설정
# =========================
BROKER = "dev.dainlab.com"
PORT = 1883
USERNAME = "jcs"
PASSWORD = "jcs1q2w3e!"

ALIASES = [
    "voltguard-daintest",
    "voltguard-fe6f",
    "voltguard-e2a7",
    "voltguard-test",
    "voltguard-a004",
    "voltguard-a002",
    "voltguard-a003",
]

AML_INTERVAL = 5
GPS_INTERVAL = 10


# =========================
# 상태 (alias별 분리)
# =========================
STATE = {
    alias: {
        "buzzer": False,
        "red_alarm_lamp": False
    }
    for alias in ALIASES
}


# =========================
# 유틸
# =========================
def now():
    return datetime.utcnow().isoformat() + "Z"


def rand_bool(p=0.5):
    return random.random() < p


def rand_int(a, b):
    return random.randint(a, b)


# =========================
# AML 생성 (네 코드 그대로 유지)
# =========================
def build_aml(alias):
    s = STATE[alias]

    work_radius_mm = rand_int(0, 13000)
    work_height_mm = rand_int(0, 15490)
    boom_length_mm = rand_int(0, 13134)

    return json.dumps({
        "timestamp": now(),
        "aml_display": {
            "work_radius_mm": work_radius_mm,
            "work_radius_limit_mm": 13000,
            "work_height_mm": work_height_mm,
            "work_height_limit_mm": 15490,
            "boom_length_mm": boom_length_mm,
            "boom_length_limit_mm": 13134,

            "work_radius_percent": int(work_radius_mm / 13000 * 100),
            "work_height_percent": int(work_height_mm / 15490 * 100),
            "boom_length_percent": int(boom_length_mm / 13134 * 100),

            "main_pressure_bar": rand_int(0, 250),
            "boom_angle_degree": rand_int(-30, 80),
            "rotation_angle_degree": rand_int(-180, 180),

            "winch_weight_kg": {"limit": 539, "value": rand_int(0, 539)},
            "bucket_weight_kg": {"limit": 200, "value": rand_int(0, 200)},

            "mount_a_boom": rand_bool(),
            "insulation_status": rand_int(0, 1),

            "green_alarm_lamp": rand_bool(),
            "red_alarm_lamp": s["red_alarm_lamp"],
            "buzzer": s["buzzer"],
        }
    })


# =========================
# GPS 생성
# =========================
def build_gps():
    return json.dumps({
        "timestamp": now(),
        "latitude": random.uniform(36.2, 36.5),
        "longitude": random.uniform(127.2, 127.5),
        "speed": random.uniform(0, 20),
        "heading": random.uniform(0, 360),
    })


# =========================
# 초기 state 응답
# =========================
def build_initial_state(alias):
    return {
        "timestamp": now(),
        "data": {
            "aml_display": json.loads(build_aml(alias))["aml_display"],
            "frame_status": {},
            "bucket_status": {},
        }
    }


# =========================
# MQTT
# =========================
client = mqtt.Client()
client.username_pw_set(USERNAME, PASSWORD)


def extract_alias(topic):
    return topic.split("/")[-2]


def on_connect(client, userdata, flags, rc):
    print("✅ 연결됨")

    for alias in ALIASES:
        topic = f"cmd/voltguard-gw/can/{alias}/req"
        client.subscribe(topic)


def on_message(client, userdata, msg):
    try:
        data = json.loads(msg.payload.decode())
        alias = extract_alias(msg.topic)

        action = data.get("action", {})
        action_type = action.get("type")

        res_topic = f"cmd/voltguard-gw/can/{alias}/res"

        # ✅ 초기 상태 요청
        if action_type == "get_current_state":
            payload = {
                "session-id": data.get("session-id"),
                "timestamp": now(),
                "status": "success",
                "data": build_initial_state(alias)
            }

            client.publish(res_topic, json.dumps(payload))
            print(f"🧩 init 응답 → {alias}")

        # ✅ 제어 (buzzer / lamp)
        else:
            value = action.get("value", {})

            if "buzzer_output" in value:
                STATE[alias]["buzzer"] = bool(value["buzzer_output"])

            if "red_alarm_lamp" in value:
                STATE[alias]["red_alarm_lamp"] = bool(value["red_alarm_lamp"])

    except Exception as e:
        print("❌ 에러", e)


client.on_connect = on_connect
client.on_message = on_message

client.connect(BROKER, PORT)
client.loop_start()


# =========================
# 루프
# =========================
next_aml = time.time()
next_gps = time.time()

print("🚀 START")

while True:
    now_t = time.time()

    # AML
    if now_t >= next_aml:
        for alias in ALIASES:
            topic = f"dt/voltguard-gw/can/{alias}"
            client.publish(topic, build_aml(alias))
        next_aml = now_t + AML_INTERVAL

    # GPS
    if now_t >= next_gps:
        for alias in ALIASES:
            topic = f"dt/voltguard-gw/gps/{alias}"
            client.publish(topic, build_gps())
        next_gps = now_t + GPS_INTERVAL

    time.sleep(0.1)