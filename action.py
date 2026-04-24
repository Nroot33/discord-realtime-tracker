#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Voltguard CAN(AML)/GPS/UWB/BEACON MQTT 시뮬레이터 (리팩토링)
- cmd/voltguard-gw/can/{alias}/req 구독
- action.type == get_current_state -> 초기 전체 상태(data) 응답 발행
- 그 외 -> 제어(buzzer/red_alarm_lamp) 반영 + AML 1회 발행 + success 응답
- dt/voltguard-gw/can/{alias} 로 AML 주기 발행(FIRST FULL, 이후 PATCH 위주)
- dt/voltguard-gw/gps/{alias} 로 GPS 주기 발행
- dt/voltguard-gw/uwb/{alias} 로 UWB 주기 발행
- ✅ dt/voltguard-gw/beacon/{alias} 로 BEACON 주기 발행 (address 4개 풀에서 랜덤)
"""

from __future__ import annotations

import json
import logging
import random
import signal
import time
from dataclasses import dataclass
from datetime import datetime
from threading import Event, Lock, Timer
from typing import Any, Dict, Optional, Tuple

import paho.mqtt.client as mqtt


# =========================================================
# ✅ 로깅 설정
# =========================================================
def setup_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


log = logging.getLogger("voltguard-sim")


# =========================================================
# ✅ 설정(Config)
# =========================================================
@dataclass(frozen=True)
class MqttConfig:
    broker_host: str = "dev.dainlab.com"
    broker_port: int = 1883
    username: str = "jcs"
    password: str = "jcs1q2w3e!"
    alias: str = "voltguard-daintest"

    enable_aml_publish: bool = True
    enable_gps_publish: bool = True
    enable_uwb_publish: bool = False

    # ✅ BEACON 추가
    enable_beacon_publish: bool = True

    aml_interval_sec: int = 5
    gps_interval_sec: int = 10
    uwb_interval_sec: int = 10

    # ✅ BEACON 주기
    beacon_interval_sec: int = 3

    auto_off_sec: int = 11

    # ✅ 센서/게이지 범위(테스트용)
    work_radius_limit_mm: int = 13000
    work_height_limit_mm: int = 15490
    boom_length_limit_mm: int = 13134

    # ✅ 하중 기준치(kg) 고정
    winch_weight_limit_kg: int = 539
    bucket_weight_limit_kg: int = 200

    slide_step_min: int = 0
    slide_step_max: int = 4

    # ✅ PATCH 비율: 0.90이면 90% PATCH, 10% FULL
    aml_patch_ratio: float = 0.90

    @property
    def topic_aml(self) -> str:
        return f"dt/voltguard-gw/can/{self.alias}"

    @property
    def topic_gps(self) -> str:
        return f"dt/voltguard-gw/gps/{self.alias}"

    @property
    def topic_uwb(self) -> str:
        return f"dt/voltguard-gw/uwb/{self.alias}"

    # ✅ BEACON 토픽 추가
    @property
    def topic_beacon(self) -> str:
        return f"dt/voltguard-gw/beacon/{self.alias}"

    @property
    def cmd_req_topic(self) -> str:
        return f"cmd/voltguard-gw/can/{self.alias}/req"

    @property
    def cmd_res_topic(self) -> str:
        return f"cmd/voltguard-gw/can/{self.alias}/res"


# =========================================================
# ✅ 시간/세션 유틸
# =========================================================
def utc_now_z() -> str:
    """UTC ISO8601 + Z (microsecond 제거)"""
    return datetime.utcnow().replace(microsecond=0).isoformat() + "Z"


def make_session_id() -> str:
    return f"session-{int(time.time() * 1000)}-{random.randint(0, 999999)}"


def utc_time_hhmmss_ss() -> str:
    """✅ utc_time 포맷: 'HHMMSS.ss' (예: 080919.00)"""
    now = datetime.utcnow()
    hh = f"{now.hour:02d}"
    mm = f"{now.minute:02d}"
    ss = f"{now.second:02d}"
    cs = f"{int(now.microsecond / 10000):02d}"  # 00~99
    return f"{hh}{mm}{ss}.{cs}"


def utc_iso_with_tz() -> str:
    """✅ 예시와 동일하게 '+00:00' 형태 포함 (microsecond 유지)"""
    return datetime.utcnow().isoformat() + "+00:00"


# =========================================================
# ✅ 상태(State) + AUTO-OFF
# =========================================================
class ControlState:
    """
    ✅ 시뮬레이터 내부 제어 상태
    - buzzer, red_alarm_lamp
    - ON이면 auto_off_sec 후 자동 OFF (현재는 '상태 저장'만 사용)
    """

    def __init__(self, auto_off_sec: int):
        self._lock = Lock()
        self._auto_lock = Lock()
        self._auto_off_sec = auto_off_sec

        self._state: Dict[str, bool] = {
            "buzzer": False,
            "red_alarm_lamp": False,
        }
        self._timers: Dict[str, Optional[Timer]] = {
            "buzzer": None,
            "red_alarm_lamp": None,
        }

    def get(self) -> Dict[str, bool]:
        with self._lock:
            return dict(self._state)

    def set_value(self, key: str, value: bool) -> bool:
        """값을 바꾸고, 바뀌었는지 반환"""
        with self._lock:
            old = self._state.get(key)
            new = bool(value)
            self._state[key] = new
        return old != new


# =========================================================
# ✅ 초기 state 응답용 키 목록
# =========================================================
KEPCO_1_KEYS = [
    "safety_led", "engine_start_led", "engine_stop_led", "boom_folding_led",
    "engine_low_speed_led", "emergency_pump_led", "pane_light_led",
    "cooler_auto_led", "cooler_manual_led", "pto_hybrid_led",
    "emergency_stop_led", "auto_level_led", "auto_returned_led",
    "outrigger_fr_l_selection_led", "outrigger_fr_r_selection_led",
    "outrigger_re_l_selection_led", "outrigger_re_r_selection_led",
    "bucket_slide_raise_led", "bucket_slide_lower_led",
    "tool_a_led", "tool_b_led", "disable_interference_led",
    "action_enable_disable_led", "outrigger_main_selection_led",
    "boom_main_selection_led", "bucket_main_selection_led",
]

FRAME_STATUS_KEYS = [
    "sensor_boom_up_limit", "sensor_boom_down_limit",
    "sensor_boom_extension_limit", "sensor_boom_retraction_limit",
    "work_radius_limit", "boom_interference_limit",
    "boom_mount_switch", "frame_emergency_switch",
    "driver_seat_emergency_switch",
    "valve_boom_up_limit", "valve_boom_down_limit",
    "valve_boom_extension_limit", "valve_boom_retraction_limit",
    "valve_boom_cw_limit", "valve_boom_ccw_limit",
]

BUCKET_STATUS_KEYS = [
    "arm_cw_limit", "arm_ccw_limit", "bucket_cw_limit", "bucket_ccw_limit",
    "arm_bucket_max_angle_cw_limit", "arm_bucket_max_angle_ccw_limit",
    "bucket_overweight", "winch_overweight",
    "bucket_emergency_switch",
    "arm_bucket_angle_boom_interference", "boom_winch_interference",
]

OUTRIGGER_ERROR_KEYS = [
    "front_left_length_sensor_error", "front_right_length_sensor_error",
    "rear_left_length_sensor_error", "rear_right_length_sensor_error",
    "slide_retraction_jack_up_valve_error", "slide_extension_jack_down_valve_error",
    "front_left_slide_valve_error", "front_right_slide_valve_error",
    "rear_left_slide_valve_error", "rear_right_slide_valve_error",
    "front_left_jack_valve_error", "front_right_jack_valve_error",
    "rear_left_jack_valve_error", "rear_right_jack_valve_error",
    "y_port_valve_error", "boom_hydraulic_valve_error",
    "outrigger_hydraulic_valve_error", "booster_valve_error",
    "cooler_fan_error",
]

FRAME_ERROR_KEYS = [
    "comm_boom_angle_sensor", "comm_boom_rotation_sensor",
    "comm_front_angle_sensor", "comm_rear_angle_sensor",
    "comm_outrigger_switch_panel", "comm_switch_panel",
    "comm_panel_display", "comm_engine_control",
    "post_comm_boom_angle_sensor", "post_comm_boom_rotation_sensor",
    "joystick_boom_cw_ccw_error", "joystick_boom_ext_ret_error",
    "joystick_boom_up_dn_error",
    "valve_boom_cw_ccw_error", "valve_boom_ext_ret_error",
    "valve_boom_up_dn_error", "main_pressure_error",
]

BUCKET_ERROR_KEYS = [
    "comm_bucket_angle_sensor", "comm_winch_angle_sensor",
    "comm_bucket_loadcell", "comm_winch_loadcell",
    "arm_rotation_angle_sensor_error", "bucket_rotation_angle_sensor_error",
    "joystick_jib_boom_cw_ccw_error", "joystick_jib_boom_raise_lower_error",
    "joystick_winch_pay_in_out_error",
    "joystick_arm_cw_ccw_error", "joystick_bucket_cw_ccw_error",
    "joystick_boom_cw_ccw_error", "joystick_boom_ext_ret_error",
    "joystick_boom_up_dn_error",
    "jib_boom_valve_cw_ccw_error", "jib_boom_valve_raise_lower_error",
    "winch_valve_pay_in_out_error",
    "arm_valve_cw_ccw_error", "bucket_valve_cw_ccw_error",
]


# =========================================================
# ✅ Payload Builder
# =========================================================
class PayloadBuilder:
    """
    ✅ payload 생성 책임 분리
    - AML full/patch
    - GPS/UWB/BEACON
    - get_current_state 응답 data
    """

    # ✅ BEACON address 풀 (4개)
    BEACON_POOL = [
        {"address": "F7:36:CF:AD:C3:33", "name": "G-Tag300_1058"},
        {"address": "A1:B2:C3:D4:E5:F6", "name": "G-Tag300_2031"},
        {"address": "11:22:33:44:55:66", "name": "G-Tag300_3077"},
        {"address": "AA:BB:CC:DD:EE:FF", "name": "G-Tag300_9999"},
    ]

    def __init__(self, cfg: MqttConfig, control_state: ControlState):
        self.cfg = cfg
        self.control_state = control_state

    @staticmethod
    def _all_false(keys) -> Dict[str, bool]:
        return {k: False for k in keys}

    @staticmethod
    def _rand_bool(p_true=0.5) -> bool:
        return random.random() < p_true

    @staticmethod
    def _rand_int(a, b) -> int:
        return random.randint(a, b)

    def build_random_outrigger_status(self) -> Dict[str, Any]:
        return {
            "front_left_jack_landing": self._rand_bool(0.5),
            "front_right_jack_landing": self._rand_bool(0.5),
            "rear_left_jack_landing": self._rand_bool(0.5),
            "rear_right_jack_landing": self._rand_bool(0.5),

            "front_left_jack_up_limit": self._rand_bool(0.7),
            "front_right_jack_up_limit": self._rand_bool(0.7),
            "rear_left_jack_up_limit": self._rand_bool(0.7),
            "rear_right_jack_up_limit": self._rand_bool(0.7),

            "front_left_retraction_limit": self._rand_bool(0.7),
            "front_right_retraction_limit": self._rand_bool(0.7),
            "rear_left_retraction_limit": self._rand_bool(0.7),
            "rear_right_retraction_limit": self._rand_bool(0.7),

            "ccvs1_parking_brake_switch": self._rand_bool(0.5),
        }

    def build_random_aml_display(self) -> Dict[str, Any]:
        state = self.control_state.get()
        buzzer_state = state["buzzer"]
        lamp_state = state["red_alarm_lamp"]

        work_radius_mm = self._rand_int(0, self.cfg.work_radius_limit_mm)
        work_height_mm = self._rand_int(0, self.cfg.work_height_limit_mm)
        boom_length_mm = self._rand_int(0, self.cfg.boom_length_limit_mm)

        # ✅ 퍼센트는 실제 값 기반
        work_radius_percent = min(int((work_radius_mm / max(1, self.cfg.work_radius_limit_mm)) * 100), 100)
        work_height_percent = min(int((work_height_mm / max(1, self.cfg.work_height_limit_mm)) * 100), 100)
        boom_length_percent = min(int((boom_length_mm / max(1, self.cfg.boom_length_limit_mm)) * 100), 100)

        main_pressure_bar = self._rand_int(0, 250)

        # 🐋 변경한 부분: 회전각 랜덤 범위를 -180~180로 확장
        boom_angle_degree = self._rand_int(-30, 80)
        rotation_angle_degree = self._rand_int(-180, 180)  # 🐋 여기! 기존 0~180 -> -180~180

        winch_value = self._rand_int(0, self.cfg.winch_weight_limit_kg)
        bucket_value = self._rand_int(0, self.cfg.bucket_weight_limit_kg)

        outrigger_sensors = {
            "fr_l_jack_landing": self._rand_bool(0.5),
            "fr_r_jack_landing": self._rand_bool(0.5),
            "re_l_jack_landing": self._rand_bool(0.5),
            "re_r_jack_landing": self._rand_bool(0.5),

            "fr_l_jack_up": self._rand_bool(0.5),
            "fr_r_jack_up": self._rand_bool(0.5),
            "re_l_jack_up": self._rand_bool(0.5),
            "re_r_jack_up": self._rand_bool(0.5),

            "fr_l_slide_step": self._rand_int(self.cfg.slide_step_min, self.cfg.slide_step_max),
            "fr_r_slide_step": self._rand_int(self.cfg.slide_step_min, self.cfg.slide_step_max),
            "re_l_slide_step": self._rand_int(self.cfg.slide_step_min, self.cfg.slide_step_max),
            "re_r_slide_step": self._rand_int(self.cfg.slide_step_min, self.cfg.slide_step_max),
        }

        outrigger_pitch_angle = self._rand_int(-30, 30)
        outrigger_roll_angle = self._rand_int(-30, 30)

        battery = {
            "reserve_percent": self._rand_int(0, 100),
            "reserve_charging": self._rand_bool(0.4),
            "bucket_percent": self._rand_int(0, 100),
            "bucket_charging": self._rand_bool(0.4),
        }

        return {
            "work_radius_mm": work_radius_mm,
            "work_radius_limit_mm": self.cfg.work_radius_limit_mm,
            "work_height_mm": work_height_mm,
            "work_height_limit_mm": self.cfg.work_height_limit_mm,
            "boom_length_mm": boom_length_mm,
            "boom_length_limit_mm": self.cfg.boom_length_limit_mm,

            "work_radius_percent": work_radius_percent,
            "work_height_percent": work_height_percent,
            "boom_length_percent": boom_length_percent,

            "main_pressure_bar": main_pressure_bar,
            "boom_angle_degree": boom_angle_degree,
            "rotation_angle_degree": rotation_angle_degree,

            "winch_weight_kg": {"limit": self.cfg.winch_weight_limit_kg, "value": winch_value},
            "bucket_weight_kg": {"limit": self.cfg.bucket_weight_limit_kg, "value": bucket_value},

            "mount_a_boom": self._rand_bool(0.5),
            "insulation_status": self._rand_int(0, 1),

            # ✅ 예시 형식: green_alarm_lamp 포함
            "green_alarm_lamp": self._rand_bool(0.5),
            "red_alarm_lamp": lamp_state,
            "buzzer": buzzer_state,

            "outrigger_sensors": outrigger_sensors,
            "outrigger_pitch_angle": outrigger_pitch_angle,
            "outrigger_roll_angle": outrigger_roll_angle,
            "battery": battery,
        }

    def build_initial_state_data(self) -> Dict[str, Any]:
        """
        ✅ get_current_state 응답의 data 전체 구조
        - 아래 6개 그룹은 전부 False로 통일
          kepco_1_control, frame_status, bucket_status,
          outrigger_error, frame_error, bucket_error
        """
        ts = utc_now_z()

        return {
            "timestamp": ts,

            # ✅ 요청사항: 전부 false
            "kepco_1_control": self._all_false(KEPCO_1_KEYS),
            "kepco_2_control": {},

            # ✅ 화면에 값이 보여야 하면 랜덤이 유리
            "outrigger_status": self.build_random_outrigger_status(),
            "aml_display": self.build_random_aml_display(),

            # ✅ 요청사항: 전부 false
            "frame_status": self._all_false(FRAME_STATUS_KEYS),
            "bucket_status": self._all_false(BUCKET_STATUS_KEYS),

            "outrigger_error": self._all_false(OUTRIGGER_ERROR_KEYS),
            "frame_error": self._all_false(FRAME_ERROR_KEYS),
            "bucket_error": self._all_false(BUCKET_ERROR_KEYS),
        }

    def build_can_full(self) -> str:
        payload = {
            "timestamp": utc_now_z(),
            "aml_display": self.build_random_aml_display(),
            "outrigger_status": self.build_random_outrigger_status(),
        }
        return json.dumps(payload, ensure_ascii=False)

    def build_can_patch(
        self,
        include_timestamp: bool = True,
        min_keys: int = 2,
        max_keys: int = 8,
        always_include_aml: Tuple[str, ...] = ("buzzer", "red_alarm_lamp"),
        always_include_outrigger: Tuple[str, ...] = ("ccvs1_parking_brake_switch",),
    ) -> str:
        ts = utc_now_z()

        full_aml = self.build_random_aml_display()
        full_out = self.build_random_outrigger_status()

        AML_GROUPS = [
            ("work_radius_mm", "work_radius_limit_mm", "work_radius_percent"),
            ("work_height_mm", "work_height_limit_mm", "work_height_percent"),
            ("boom_length_mm", "boom_length_limit_mm", "boom_length_percent"),
        ]

        def _include_group_if_any_selected(patch: Dict[str, Any], group: Tuple[str, str, str]) -> None:
            # ✅ 그룹 중 하나라도 뽑히면, 그룹 전체를 함께 포함(화면 게이지 깨짐 방지)
            if any(k in patch for k in group):
                for k in group:
                    if k in full_aml:
                        patch[k] = full_aml[k]

        aml_patch: Dict[str, Any] = {}

        # ✅ 항상 포함
        for k in always_include_aml:
            if k in full_aml:
                aml_patch[k] = full_aml[k]

        # ✅ 랜덤 키 추가
        aml_keys = [k for k in full_aml.keys() if k not in aml_patch]
        random.shuffle(aml_keys)
        pick_n = self._rand_int(min_keys, max_keys)
        for k in aml_keys[:pick_n]:
            aml_patch[k] = full_aml[k]

        # ✅ 그룹 동기화
        for g in AML_GROUPS:
            _include_group_if_any_selected(aml_patch, g)

        # ✅ outrigger patch
        out_patch: Dict[str, Any] = {}
        for k in always_include_outrigger:
            if k in full_out:
                out_patch[k] = full_out[k]

        other_okeys = [k for k in full_out.keys() if k not in out_patch]
        random.shuffle(other_okeys)
        o_pick = self._rand_int(0, 5)
        for k in other_okeys[:o_pick]:
            out_patch[k] = full_out[k]

        payload: Dict[str, Any] = {
            "aml_display": aml_patch,
            "outrigger_status": out_patch,
        }
        if include_timestamp:
            payload["timestamp"] = ts

        return json.dumps(payload, ensure_ascii=False)

    def build_gps(self) -> str:
        timestamp = datetime.utcnow().isoformat() + "+00:00"

        latitude = random.uniform(36.20, 36.50)
        longitude = random.uniform(127.20, 127.55)

        fix_quality = random.choice([0, 1, 1, 1, 2])
        num_satellites = random.randint(4, 18)

        moving = random.random() < 0.35
        speed = random.uniform(0.0, 18.0) if moving else 0.0
        heading = random.uniform(0.0, 359.9)

        avg_snr = random.uniform(20.0, 45.0)
        min_snr = max(0.0, avg_snr - random.uniform(3.0, 10.0))
        max_snr = min(60.0, avg_snr + random.uniform(3.0, 10.0))
        satellites_with_snr = random.randint(num_satellites, max(num_satellites, 24))

        payload = {
            "timestamp": timestamp,
            "utc_time": utc_time_hhmmss_ss(),
            "latitude": latitude,
            "longitude": longitude,
            "altitude": random.uniform(0.0, 600.0),
            "fix_quality": fix_quality,
            "num_satellites": num_satellites,
            "speed": speed,
            "heading": heading,
            "avg_snr": avg_snr,
            "min_snr": min_snr,
            "max_snr": max_snr,
            "satellites_with_snr": satellites_with_snr,
        }
        return json.dumps(payload, ensure_ascii=False)

    def build_uwb(self) -> str:
        payload = {"timestamp": utc_now_z(), "distance": round(random.uniform(0.0, 3.0), 2)}
        return json.dumps(payload, ensure_ascii=False)

    # =========================================================
    # ✅ BEACON payload 생성 (요청 포맷 그대로)
    # =========================================================
    def build_beacon(self) -> str:
        chosen = random.choice(self.BEACON_POOL)

        payload = {
            "timestamp": utc_iso_with_tz(),
            "address": chosen["address"],              # ✅ 4개 중 랜덤
            "distance": round(random.uniform(0.1, 3.0), 1),
            "manufacturer_code": "0x004C",
            "name": chosen["name"],
            "rssi": random.randint(-95, -25),
        }
        return json.dumps(payload, ensure_ascii=False)


# =========================================================
# ✅ MQTT Simulator
# =========================================================
class VoltguardSimulator:
    def __init__(self, cfg: MqttConfig):
        self.cfg = cfg
        self.stop_event = Event()

        self.control_state = ControlState(auto_off_sec=cfg.auto_off_sec)
        self.builder = PayloadBuilder(cfg, self.control_state)

        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION1,
            client_id="voltguard-aml-simulator-with-initstate-refactored",
        )
        if cfg.username and cfg.password:
            self.client.username_pw_set(cfg.username, cfg.password)

        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

        # ✅ action dispatch
        self._handlers = {
            "get_current_state": self._handle_get_current_state,
        }

    # -------------------------
    # MQTT 콜백
    # -------------------------
    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            log.info("✅ 브로커 연결 성공")
            log.info("📡 제어 요청 토픽 구독: %s", self.cfg.cmd_req_topic)
            client.subscribe(self.cfg.cmd_req_topic, qos=0)
        else:
            log.error("❌ 브로커 연결 실패 rc=%s", rc)

    def _on_disconnect(self, client, userdata, rc):
        log.warning("⚠ 브로커와 연결 해제 (rc=%s)", rc)

    def _on_message(self, client, userdata, msg):
        try:
            payload_str = msg.payload.decode("utf-8")
            log.info("📩 요청 수신: topic=%s", msg.topic)
            log.debug("   payload=%s", payload_str)
            req = json.loads(payload_str)
        except Exception as e:
            log.error("❌ 요청 payload 파싱 실패: %s", e)
            return

        action = req.get("action") or {}
        action_type = action.get("type") if isinstance(action, dict) else None

        # ✅ action dispatch
        if action_type in self._handlers:
            self._handlers[action_type](req)
        else:
            self._handle_control_update(req)

    # -------------------------
    # 유틸: publish
    # -------------------------
    def _publish(self, topic: str, payload: str, qos: int = 0) -> None:
        self.client.publish(topic, payload=payload, qos=qos)

    # -------------------------
    # get_current_state 처리
    # -------------------------
    def _handle_get_current_state(self, req: Dict[str, Any]) -> None:
        session_id = req.get("session-id") or make_session_id()
        res_topic = req.get("response-topic") or self.cfg.cmd_res_topic

        data = self.builder.build_initial_state_data()

        # ✅ 초기값 생성 시, buzzer/lamp를 내부 STATE에도 맞춰두기
        aml = (data.get("aml_display") or {}) if isinstance(data, dict) else {}
        try:
            if "buzzer" in aml:
                self.control_state.set_value("buzzer", bool(aml["buzzer"]))
            if "red_alarm_lamp" in aml:
                self.control_state.set_value("red_alarm_lamp", bool(aml["red_alarm_lamp"]))
        except Exception:
            pass

        response_payload = {
            "session-id": session_id,
            "timestamp": utc_now_z(),
            "status": "success",
            "data": data,
        }
        response_str = json.dumps(response_payload, ensure_ascii=False)

        log.info("🧩 get_current_state 응답 발행 → topic=%s | session-id=%s", res_topic, session_id)
        log.debug("payload=%s", response_str)
        self._publish(res_topic, response_str, qos=0)

    # -------------------------
    # 제어 업데이트 처리 (✅ 모든 요청에 즉시 SUCCESS 응답)
    # -------------------------
    def _handle_control_update(self, req: Dict[str, Any]) -> None:
        # ✅ session-id가 없어도 "success" 응답은 무조건 내려주기
        session_id = req.get("session-id") or make_session_id()
        res_topic = req.get("response-topic") or self.cfg.cmd_res_topic

        # ✅ 1) 무조건 즉시 ACK(success) 응답 (지연 없음)
        response_payload = {
            "session-id": session_id,
            "timestamp": utc_now_z(),
            "status": "success",
        }
        response_str = json.dumps(response_payload, ensure_ascii=False)

        log.info("✅ 제어 응답(즉시/항상 success) 발행: topic=%s | session-id=%s", res_topic, session_id)
        log.debug("payload=%s", response_str)
        self._publish(res_topic, response_str, qos=0)

        # ✅ 2) 아래부터는 '부가 처리' (상태 반영/AML 발행) - 응답과 무관
        action = req.get("action") or {}
        value_map = (action.get("value") or {}) if isinstance(action, dict) else {}

        changed: Dict[str, bool] = {}

        # ✅ 들어오는 키 매핑 (요청 규격 유지)
        # - buzzer_output -> buzzer
        # - red_alarm_lamp -> red_alarm_lamp
        if "buzzer_output" in value_map:
            v = bool(value_map["buzzer_output"])
            if self.control_state.set_value("buzzer", v):
                changed["buzzer"] = v

        if "red_alarm_lamp" in value_map:
            v = bool(value_map["red_alarm_lamp"])
            if self.control_state.set_value("red_alarm_lamp", v):
                changed["red_alarm_lamp"] = v

        # ✅ 상태가 바뀐 경우에만 AML 1회 발행
        # (500ms 주기로 같은 true가 계속 와도 과도 발행 방지)
        if changed:
            instant_payload = self.builder.build_can_full()
            log.info("⚡ 제어 반영 AML 발행: topic=%s | changed=%s", self.cfg.topic_aml, changed)
            log.debug("payload=%s", instant_payload)
            self._publish(self.cfg.topic_aml, instant_payload, qos=0)

    # -------------------------
    # 루프: 주기 발행
    # -------------------------
    def _publish_periodic(self) -> None:
        next_aml = time.time()
        next_gps = time.time()
        next_uwb = time.time()
        next_beacon = time.time()

        while not self.stop_event.is_set():
            now = time.time()

            # ✅ AML
            if self.cfg.enable_aml_publish and now >= next_aml:
                send_patch = (random.random() < self.cfg.aml_patch_ratio)

                if send_patch:
                    payload = self.builder.build_can_patch(
                        include_timestamp=True,
                        min_keys=2,
                        max_keys=8,
                        always_include_aml=("buzzer", "red_alarm_lamp"),
                        always_include_outrigger=("ccvs1_parking_brake_switch",),
                    )
                    log.info("📌 CAN(PATCH) 발행: topic=%s", self.cfg.topic_aml)
                else:
                    payload = self.builder.build_can_full()
                    log.info("📌 CAN(FULL) 발행: topic=%s", self.cfg.topic_aml)

                log.debug("payload=%s", payload)
                self._publish(self.cfg.topic_aml, payload, qos=0)
                next_aml = now + self.cfg.aml_interval_sec

            # ✅ GPS
            if self.cfg.enable_gps_publish and now >= next_gps:
                payload = self.builder.build_gps()
                log.info("🛰️ GPS 발행: topic=%s", self.cfg.topic_gps)
                log.debug("payload=%s", payload)
                self._publish(self.cfg.topic_gps, payload, qos=0)
                next_gps = now + self.cfg.gps_interval_sec

            # ✅ UWB
            if self.cfg.enable_uwb_publish and now >= next_uwb:
                payload = self.builder.build_uwb()
                log.info("📏 UWB 발행: topic=%s", self.cfg.topic_uwb)
                log.debug("payload=%s", payload)
                self._publish(self.cfg.topic_uwb, payload, qos=0)
                next_uwb = now + self.cfg.uwb_interval_sec

            # ✅ BEACON (요청 추가)
            if self.cfg.enable_beacon_publish and now >= next_beacon:
                payload = self.builder.build_beacon()
                log.info("🧿 BEACON 발행: topic=%s", self.cfg.topic_beacon)
                log.debug("payload=%s", payload)
                self._publish(self.cfg.topic_beacon, payload, qos=0)
                next_beacon = now + self.cfg.beacon_interval_sec

            # ✅ CPU 절약
            if not (
                self.cfg.enable_aml_publish
                or self.cfg.enable_gps_publish
                or self.cfg.enable_uwb_publish
                or self.cfg.enable_beacon_publish
            ):
                time.sleep(1.0)
                continue

            sleep_until = min(
                next_aml if self.cfg.enable_aml_publish else float("inf"),
                next_gps if self.cfg.enable_gps_publish else float("inf"),
                next_uwb if self.cfg.enable_uwb_publish else float("inf"),
                next_beacon if self.cfg.enable_beacon_publish else float("inf"),
            )
            sleep_sec = max(0.05, sleep_until - time.time())
            time.sleep(min(sleep_sec, 1.0))

    # -------------------------
    # 실행/종료
    # -------------------------
    def start(self) -> None:
        log.info("🔌 브로커 접속 시도: %s:%s", self.cfg.broker_host, self.cfg.broker_port)
        self.client.connect(self.cfg.broker_host, self.cfg.broker_port, keepalive=60)
        self.client.loop_start()

        try:
            self._publish_periodic()
        finally:
            self.client.loop_stop()
            self.client.disconnect()
            log.info("👋 종료 완료")

    def stop(self) -> None:
        self.stop_event.set()


# =========================================================
# ✅ main
# =========================================================
def main() -> None:
    setup_logging(logging.INFO)

    cfg = MqttConfig()

    sim = VoltguardSimulator(cfg)

    # ✅ Ctrl+C / SIGTERM 종료 처리
    def _sig_handler(signum, frame):
        log.warning("🛑 종료 시그널 수신(signum=%s) → 종료 처리", signum)
        sim.stop()

    signal.signal(signal.SIGINT, _sig_handler)
    signal.signal(signal.SIGTERM, _sig_handler)

    # ✅ 실행
    sim.start()


if __name__ == "__main__":
    main()




# {
#   "timestamp": "2026-02-12T08:26:48Z",
#   "bucket_status": {
#     "bucket_overweight": true
#   },
#   "outrigger_error":{
#     "front_left_length_sensor_error":true
#   },
#   "aml_display":{
#     "bucket_riders":{
#     "people_count":2,
#     "max_rider_count":2,
#     "person1_on_board":  true,
#     "person1_safety_hook":  false,
#     "person2_on_board":   true,
#     "person2_safety_hook":false 
#   }
# }
# }