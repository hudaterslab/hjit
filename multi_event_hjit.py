import os
import sys

# ==========================================
# [0] 레이더 MSE SDK 워커 (자식 프로세스 진입점)
# ==========================================
# UMRR-11 Type 132 SDK는 Python 종료 API가 없어 자식 프로세스가 소켓/스레드를 독점합니다.
# MseRadarHub는 이 파일을 RADAR_MSE_WORKER_FLAG와 레이더 client_id들로 다시 실행하고, 아래 분기에서 바로 워커로
# 들어가므로 OpenCV/DeepX 로드, 설정 파일 쓰기 같은 엔진 초기화를 거치지 않습니다(표준 라이브러리만 사용).
# 레이더가 여러 대면 SDK routing_table.json에 client로 하나씩 적고, 워커 하나가 모두 받습니다.
MSE_CLIENT_ID = 344113  # routing_table.json을 못 읽을 때 쓰는 기본 레이더
MSE_INTERFACE_NAME = 'umrr11_t132_mse'
MSE_PREFIX = 'HAI_MSE '
MSE_MAX_LINE = 262144
RADAR_MSE_WORKER_FLAG = '--radar-mse-worker'


def mse_client_ids(smart_access_config_path):
    """SDK 설정(smart_access_config.json)의 config_path에 있는 routing_table.json에서 MSE 레이더 client_id 목록을 읽습니다.
    못 읽거나 없으면 [MSE_CLIENT_ID]."""
    import json
    try:
        with open(smart_access_config_path, encoding='utf-8') as f:
            cfg_dir = json.load(f).get('config_path') or os.path.dirname(os.path.abspath(smart_access_config_path))
        with open(os.path.join(cfg_dir, 'routing_table.json'), encoding='utf-8') as f:
            clients = json.load(f).get('clients') or []
        ids = [int(c['client_id']) for c in clients
               if c.get('user_interface_name', MSE_INTERFACE_NAME) == MSE_INTERFACE_NAME and 'client_id' in c]
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        ids = []
    return list(dict.fromkeys(ids)) or [MSE_CLIENT_ID]


def mse_object_record(data, client_id, client_ids):
    header = data.GetGenericPortHeader()
    if (client_id not in client_ids or header.GetPortId() != 67
            or header.GetPortVersionMajor() != 4 or header.GetPortVersionMinor() != 0):
        raise ValueError('unexpected MSE object port version')
    objects = [dict(id=int(row.GetObjectID()), status=int(row.GetStatus()),
                    x_m=float(row.GetxPos()), y_m=float(row.GetyPos()), z_m=float(row.GetzPos()),
                    speed_mps=float(row.GetSpeedAbsolute()), heading_rad=float(row.GetHeading()),
                    quality=float(row.GetQuality())) for row in data.GetObjectList()]
    return {'kind': 'objects', 'client_id': int(client_id),
            'timestamp_us': int(header.GetTimestamp()), 'objects': objects}


def run_mse_worker(client_ids):
    import fcntl
    import json
    import signal
    import threading
    import time
    import smart_access_binding as smart
    import umrr11_t132_mse_v1_1_1_binding as mse

    # SDK has no Python shutdown API. This child exclusively owns its sockets/threads.
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    signal.signal(signal.SIGINT, lambda *_: os._exit(0))
    lock = open('/tmp/hai-radar-mse.lock', 'a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    output_lock = threading.Lock()

    def emit(record):
        with output_lock:
            print(MSE_PREFIX + json.dumps(record, allow_nan=False), flush=True)

    def receive(data, client_id):
        try:
            emit(mse_object_record(data, client_id, client_ids))
        except Exception as error:
            emit({'kind': 'error', 'message': str(error)})

    service = smart.CommunicationServicesIface.Get()
    if not service.Init():
        raise RuntimeError('Smart Access initialization failed')
    stream = mse.DataStreamServiceIface.Get()
    for client_id in client_ids:
        status = stream.RegisterComObjectListPortReceiveCallback(client_id, receive)
        if status != smart.ErrorCode.ERROR_CODE_OK:
            raise RuntimeError(f'MSE callback registration failed for client {client_id}: {status}')
    emit({'kind': 'ready', 'client_ids': client_ids})
    while True:
        time.sleep(1)


if __name__ == '__main__' and sys.argv[1:2] == [RADAR_MSE_WORKER_FLAG]:
    try:
        run_mse_worker([int(v) for v in sys.argv[2:]] or [MSE_CLIENT_ID])
    except Exception as error:
        import json
        print(MSE_PREFIX + json.dumps({'kind': 'error', 'message': str(error)}), flush=True)
        os._exit(1)

os.environ["GST_VAAPI_DISPLAY"] = "drm"
os.environ["GST_VAAPI_DRM_DEVICE"] = "/dev/dri/renderD128"
os.environ["LIBVA_DRIVER_NAME"] = "iHD"
os.environ["GST_VAAPI_ALL_DRIVERS"] = "1"
os.environ["GST_PLUGIN_FEATURE_RANK"] = "vah264dec:MAX,vah265dec:MAX"
import gc
import json
import csv
import copy
import shutil
import subprocess
import cv2
import math
import numpy as np
import time
import datetime
import traceback
import threading
import queue
import logging
import psutil
import atexit
from collections import Counter, deque
import concurrent.futures
import re
import requests
import socket
import pytz
from urllib.parse import urlsplit, quote
from logging.handlers import TimedRotatingFileHandler, QueueHandler, QueueListener
import argparse
import signal
from pathlib import Path
from dataclasses import dataclass
try:
    import fcntl  # 리눅스 파이프 크기 조절(영상 수신기). 윈도우에는 없습니다.
except ImportError:
    fcntl = None

requests.packages.urllib3.disable_warnings(requests.packages.urllib3.exceptions.InsecureRequestWarning)

API_SEND_STATE = {"consecutive_failures": 0}
API_SEND_STATE_LOCK = threading.Lock()
EVENT_AUDIT_LOCK = threading.Lock()

# ==========================================
# [1] 시스템 기본 설정 및 상수
# ==========================================
PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
CONFIG_COMMON_FILE = os.path.join(PROJECT_ROOT, "system_config.json")
CONFIG_CAMERAS_FILE = os.path.join(PROJECT_ROOT, "cameras.json")
CAMERA_LIST_FILE = os.path.join(PROJECT_ROOT, "cameras.csv")
EVENT_ROOT_DIR = os.path.join(PROJECT_ROOT, "CCTV_EVENT_ALERT")

SCREEN_WIDTH = 1280
SCREEN_HEIGHT = 720
WATCHDOG_TIMEOUT = 30.0
# 과속 측정용 PTS 평활 구간(프레임 수). 카메라 PTS의 미세 흔들림을 평균으로 상쇄합니다.
PTS_SMOOTH_WINDOW = 15

# 과속 카메라 모델(speeding.dxnn, models.MAIN_V2) 클래스 번호입니다. 사람·차량 번호는 다른 모델(topdown) 검출을
# 사진 가리기에 넘길 때도 공통 번호로 씁니다.
# 6·7번(사람·하반신)은 지금 모델(6클래스)에 없어 이름을 비워 둔 자리입니다. 사람·하반신이 든 8클래스 모델을 넣을 때
# 이름을 채우고 model_confidences.MAIN_V2에 기준을 적으면 과속 사진의 얼굴 가리기가 다시 됩니다(그 전에는 사람 상자가
# 없어 과속 사진은 얼굴을 가리지 않습니다).
SPEEDING_CLASS_NAMES = ("trunklinetruck", "normalvehicle", "container", "reachstacker", "yardtruck", "plate", "", "")
ID_G_TRUCK = 0        # trunklinetruck
ID_G_CAR = 1          # normalvehicle
ID_CONTAINER = 2      # container
ID_REACHSTACKER = 3   # reachstacker
ID_YARDTRUCK = 4      # yardtruck
ID_PLATE = 5          # plate(쓰지 않음. 번호판은 plate.dxnn이 원본에서 찾습니다)
ID_G_PERSON = 6       # person(지금 모델에는 없는 자리)
ID_PERSON_LOW = 7     # lowerbody(지금 모델에는 없는 자리)
# 과속 대상 차량: 레이더 점이 이 상자에 붙은 과속만 관제로 보냅니다(야드트럭도 대상, 11/25).
TARGET_VEHICLES = [ID_G_CAR, ID_G_TRUCK, ID_YARDTRUCK]
# 과속 대상이 아닌 물체: 레이더 점이 이 상자에 붙으면 과속으로 보지 않습니다(리치스태커는 단속 대상이 아니고,
# 컨테이너에 붙은 점은 레이더 값이 튄 것). 관제로 보내지 않고 excluded 폴더에 남깁니다(speeding_box_verdict).
SPEEDING_EXCLUDED_CLASSES = (ID_CONTAINER, ID_REACHSTACKER)

# ------------------------------------------------------------
# 항만 이벤트: Backreach, 과속(speeding), YT 헤드압착(yt_head_crush, yt_zone_person)
# ------------------------------------------------------------
BACKREACH_EVENT = "backreach"
SPEEDING_EVENT = "speeding"
# YT 헤드압착(협의안 v2 02): 헤드압착 알람과 양하 중 위험구역 사람 진입 알람을 이벤트 둘로 나눴습니다.
# 쿨다운이 이벤트 이름 단위라서, 하나로 묶으면 사람 알람 때문에 헤드압착 알람이 쿨다운에 막힙니다.
YT_HEAD_CRUSH_EVENT = "yt_head_crush"
YT_ZONE_PERSON_EVENT = "yt_zone_person"
YT_EVENTS = (YT_HEAD_CRUSH_EVENT, YT_ZONE_PERSON_EVENT)
# 사람 자리(엔진 결과 last_topdown_res·추적기 trk_topdown)를 쓰는 이벤트입니다.
PERSON_TOPDOWN_EVENTS = (BACKREACH_EVENT, *YT_EVENTS)
# topdown.dxnn 모델 키(system_config.json models 등의 키)입니다. 이 모델을 쓰는 이벤트(Backreach·YT)는 모두
# 엔진 하나와 추적기 하나(Camera.trk_topdown)를 같이 씁니다. 사람·차량도 9클래스 topdown이 찾습니다.
TOPDOWN_MODEL = "TOPDOWN"
# topdown.dxnn 클래스(최종 구성 9클래스, 1280x736).
TOPDOWN_CLASS_NAMES = ("YT_HEADER", "CONTAINER_40FT", "CONTAINER_20FT", "YT_CHASSIS_EMPTY", "YT_CHASSIS_HALF",
                       "TANK_20FT", "SPREADER", "PERSON", "VEHICLE")
# Backreach·YT 이벤트 tid = 이 값 + topdown 추적 번호(과속 1,000,000+와 겹치지 않게).
TOPDOWN_TID_BASE = 3_000_000
# 개인정보 블러용으로 topdown 클래스 번호를 메인 모델 번호로 바꿉니다(사람=얼굴 블러, 차량·YT=번호판 블러).
TOPDOWN_PRIVACY_CLASS = {TOPDOWN_CLASS_NAMES.index(name): main_id for name, main_id in (
    ("YT_HEADER", ID_G_TRUCK), ("YT_CHASSIS_EMPTY", ID_G_TRUCK), ("YT_CHASSIS_HALF", ID_G_TRUCK),
    ("PERSON", ID_G_PERSON), ("VEHICLE", ID_G_CAR))}


def check_topdown_class_count(count):
    """올린 topdown.dxnn의 클래스 수가 이름표(TOPDOWN_CLASS_NAMES, 9클래스)와 같은지 봅니다. 다르면 클래스 번호가
    어긋나 YT·Backreach·사진 블러가 엉뚱한 물체를 보므로 경고합니다(이름표는 그대로)."""
    names = TOPDOWN_CLASS_NAMES
    if count != len(names):
        logger.warning(f"[MODEL] topdown.dxnn 클래스 수({count})가 이름표({len(names)}클래스)와 달라 클래스 번호가 "
                       f"맞지 않습니다. 9클래스 topdown을 쓰세요.")
    else:
        logger.info(f"[MODEL] topdown 클래스 {count}개: {', '.join(names)}")


# 모델의 클래스 이름(model_confidences에 이름으로 적음). 이름이 빈 칸은 아직 없는 클래스입니다(번호로는 적을 수 있음).
MODEL_CLASS_NAMES = {"MAIN_V2": SPEEDING_CLASS_NAMES, TOPDOWN_MODEL: TOPDOWN_CLASS_NAMES,
                     "FACE": ("face",),
                     "PLATE": ("plate",)}


def model_class_names(model_key):
    """모델의 {클래스 번호: 이름}(이름이 빈 칸은 뺌)."""
    return {index: name for index, name in enumerate(MODEL_CLASS_NAMES.get(model_key, ())) if name}


def model_class_ids(model_key):
    """model_confidences에 쓰는 클래스 이름(소문자) → 번호."""
    return {name.lower(): index for index, name in model_class_names(model_key).items()}


def class_confidences(model_key):
    """model_confidences.<모델>의 클래스별 값을 {클래스 번호: 기준}으로 바꿉니다. 적지 않은 클래스는 버립니다(infer).
    모르는 클래스 이름이나 숫자가 아닌 값은 경고하고 뺍니다."""
    entry = SYS_CFG["model_confidences"].get(model_key)
    if not isinstance(entry, dict):
        return {}
    ids = model_class_ids(model_key)
    table = {}
    for key, value in entry.items():
        name = str(key).strip()
        if name.isdigit():
            class_id = int(name)
        elif name.lower() in ids:
            class_id = ids[name.lower()]
        else:
            logger.warning(f"[MODEL] {model_key} 점수 기준: 모르는 클래스 '{key}'를 뺍니다"
                           f"(이름: {', '.join(ids) or '없음, 번호로 적기'})")
            continue
        try:
            table[class_id] = float(value)
        except (TypeError, ValueError):
            logger.warning(f"[MODEL] {model_key} 점수 기준: '{key}' 값 {value!r}을 숫자로 읽지 못해 뺍니다")
    return table


def apply_class_confidences(model, model_key):
    """모델에 클래스별 기준(YoLoDeepX.class_conf)을 붙이고, 클래스별 기준을 로그 한 줄로 남깁니다."""
    model.class_conf = class_confidences(model_key)
    if not model.class_conf:
        logger.warning(f"[MODEL] {model_key} 점수 기준: model_confidences.{model_key}에 적힌 클래스가 없어 "
                       f"이 모델은 아무것도 찾지 않습니다")
        return
    names = model_class_names(model_key)
    logger.info(f"[MODEL] {model_key} 점수 기준: " + ", ".join(
        f"{names.get(k, k)}({k})={v:g}" for k, v in sorted(model.class_conf.items())))

# 관제 receiver(새 API) 이벤트 번호 → 이름.
RECEIVER_EVENT_NAMES = {10: "QC_APRON_HDS", 11: "YT_HEAD_CRUSH", 12: "BACKREACH_OBSTACLE", 13: "SPEED_VIOLATION"}

# 관제 사이트(receiver.site): {사이트: (표시 이름, 기본 주소)}.
# 관제 API 문서: <루트>/docs. 주소 뒤에 /img·/video·/roi/img·/health를 붙입니다. 주소는 마법사에서 고칠 수 있습니다.
RECEIVER_SITES = {"hjit": ("HJIT(인천)", "http://100.105.106.40/hjit/receiver/api/v1/cctv")}
# 이벤트 영상(앞뒤 30초)을 관제로 보내는지(기본값). 영상은 단말에 그대로 남습니다.
# 헬스체크 응답에 activeStreaming이 오면 그 값을 따릅니다(RECEIVER_ACTIVE_STREAMING, 11/26).
RECEIVER_SEND_VIDEO = {"hjit": True}
# 헬스체크 응답의 관제 설정(HealthCheckDaemon._apply_active_settings가 채움). 켠 뒤 처음 받기 전과 헬스체크가 실패하는 동안은
# 마지막 값을 씁니다(처음에는 activeSettings 없음 = 모두 보냄, activeStreaming 없음 = RECEIVER_SEND_VIDEO).
RECEIVER_ACTIVE_SETTINGS = {}      # {관제 이벤트 이름(RECEIVER_EVENT_NAMES 값): bool} false면 그 이벤트는 현장 알람만 끔(receiver_alarm_off)
RECEIVER_ACTIVE_STREAMING = None   # bool: 이벤트 영상을 관제로 보내는지


def deep_merge_dict(base, override):
    """딕셔너리를 깊은 병합(Deep Merge)하는 유틸리티 함수"""
    result = copy.deepcopy(base)
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(result.get(k), dict):
            result[k] = deep_merge_dict(result[k], v)
        else:
            result[k] = copy.deepcopy(v)
    return result


def load_system_config():
    default_config = {
        # 새 관제 receiver API. receiver.enabled를 켜고 crane_id, cctv_ids를 넣어야 전송합니다.
        "crane_id": "",
        "cctv_server_id": "1",
        "receiver": {"enabled": False, "cctv_ids": [], "base_url": RECEIVER_SITES["hjit"][1]},
        "health_check": {"interval_sec": 60, "verify_tls": True},
        "event_api": {"verify_tls": True},
        "video_api": {"verify_tls": True, "timeout_sec": 60},
        # timeout_sec: 업로드가 느린 현장(1080p 한 장 12~15초)에서 15초면 화면이 복잡한 카메라 사진이 잘려 20초로 둡니다.
        "roi_snapshot": {"interval_sec": 3600, "verify_tls": True, "timeout_sec": 20},
        "system_performance": {
            "target_fps": 10.0,
            "dynamic_cpu_adjust_enabled": False,
            # OpenCV 내부 스레드 수(cv2.setNumThreads). 기본(코어 수)이면 카메라 스레드마다 연산 하나를 8개로 쪼개
            # 기다리는 동안 CPU를 써서, 실제 시간의 4~7배를 CPU로 씁니다.
            "opencv_threads": 1
        },
        "logging": {
            "dir": "./CCTV_EVENT_ALERT/logs",
            "retention_days": 14,
            "event_audit_enabled": True,
            "disk_free_warn_gb": 5.0
        },
        "event_config": {
            # 과속: 레이더 트랙 기준 판정. 트랙당 1회라 카메라 cooldown은 0입니다.
            # 번호판은 모자이크하지 않습니다(blur_plate false: 판정 순간 사진·관제 사진 모두). 얼굴은 모자이크합니다.
            "speeding": {
                "enabled": True, "cooldown_sec": 0, "api_event_type": 13, "blur_face": True, "blur_plate": False,
                "speed_limit_kmh": 30.0, "margin_kmh": 5.0,
                "track_timeout_sec": 1.0,
                # 재검출: 과속을 낸 레이더 점이 사라진 자리 redetect_guard_m 안에 redetect_guard_sec 안에 새로 잡힌 점은
                # 같은 점을 레이더가 새 번호로 다시 잡은 것으로 보고 다시 판정하지 않습니다.
                "redetect_guard_sec": 3.0, "redetect_guard_m": 8.0,
                # 같은 상자: 과속을 낸 차량 상자에 이 시간(초) 안에 다른 레이더 점의 과속이 또 붙으면 같은 차로 보고 내지 않습니다
                # (레이더가 차 한 대를 점 둘로 잡은 경우).
                "same_box_guard_sec": 3.0,
                # 카메라(레이더)로 다가오는 차만 단속합니다(앞번호판).
                # 속도를 재는 구간(레이더 거리 m, [가까운 끝, 먼 끝]): 이 구간 안 속도 중앙값으로 판정합니다.
                # 가까운 끝을 지날 때 판정합니다.
                "measure_m": [30.0, 80.0],
                # 측정 구간 안에서 ROI(단속 차로)를 레이더 좌표로 바꾼 다각형(roi_radar_polygon) 안에 이만큼 이상 찍힌
                # 트랙만 그 카메라 판정 대상입니다. 샘플 수 조건은 이것 하나입니다(레이더 간격 약 0.114초라 10번이면 약 1초).
                "lane_min_samples": 10,
                # 레이더 트랙 샘플을 들고 있는 시간(초): 먼 곳에서 잰 속도를 ROI에 들어온 뒤 판정할 때까지 둡니다.
                "track_keep_sec": 20.0,
                # 관제(receiver) 과속 사진: 번호판을 읽은 뒤 detectedObjects에 label "speedviolation"·regNo(차량번호, 여러 장
                # 다수결)·speed(레이더 속도 km/h)를 넣어 보냅니다(관제 요청, 관제가 TOS로 넘김). 상태(확정·불확실 등)와
                # 상관없이 다수결 번호를 보내고 상태는 plateStatus로 같이 보냅니다. 차량번호가 없으면(번호판을 못 찾음,
                # api_wait_sec 안에 못 읽음) 관제로 보내지 않고 로그만 남깁니다(사진·영상). 판독은 한 번에 한 건이라
                # 차가 몰리면 밀리므로 넉넉히 둡니다.
                "api_wait_sec": 120.0,
                # 같은 카메라에서 같은 차량번호를 이 시간(초) 안에 이미 보냈으면 다시 보내지 않습니다(0 = 끔). 레이더가 같은 차를
                # 새 번호로 다시 잡아 몇 초 뒤 이벤트가 또 나는 경우입니다. 같은 차가 한 바퀴 돌아 다시 오는 것은 몇 분 뒤라 보냅니다.
                "same_plate_guard_sec": 60.0,
                # 레이더가 보는 범위. ROI 다각형이 없는 카메라(보정값 없음)는 이 범위(와 polygon)로 차로를 정합니다.
                "zone": {"min_range_m": 0.0, "max_range_m": 200.0, "max_abs_lateral_m": 50.0}
            },
            # Backreach: 감시 ON일 때 topdown 사람·차량·YT bbox가 다각형 ROI와 겹치면 이벤트(다른 이벤트와 같은 쿨다운·중복 제한).
            # 스프레더·컨테이너·탱크는 알람하지 않습니다(BackreachDetector.ALARM_CLASSES).
            # ON·OFF(BackreachSpreaderGate): 화면의 스프레더로 정합니다: topdown이 스프레더를
            # spreader_on_sec(초) 넘게 보면 ON, spreader_miss_frames(추론 프레임)보다 오래 못 보면 OFF.
            # idle_infer_fps: 감시 OFF인 동안(이벤트를 낼 수 없음) topdown 추론 횟수(초당, 0 = 줄이지 않음).
            "backreach": {"enabled": True, "cooldown_sec": 600, "api_event_type": 12, "blur_face": True, "blur_plate": True,
                          "idle_infer_fps": 3.0, "spreader_on_sec": 3.0, "spreader_miss_frames": 3},
            # YT 헤드압착(관제 11)과 양하 중 위험구역 사람 진입(관제 10 QC_APRON_HDS). Backreach와 같은 topdown을 씁니다.
            # 판단 기준값(정지 5초, 이탈 5초 등)은 YT_DEFAULT_CONFIG이고, 바꿀 값만 yt_head_crush에 적습니다(두 이벤트가 같이 씀).
            # 사람 진입만 쓰는 값(person_hold_sec, 끊김 허용 프레임 person_miss_frames, 위험구역 가로 비율
            # danger_zone_width_ratio)은 yt_zone_person에 적습니다.
            # 헤드압착은 목숨과 연결되어 쿨다운이 50초이고, 위험이 이어지면 같은 컨테이너에도 다시 알람합니다
            # (YTHeadCrushDetector.alarm_once_per_object).
            YT_HEAD_CRUSH_EVENT: {"enabled": True, "cooldown_sec": 50, "api_event_type": 11,
                                  "blur_face": True, "blur_plate": True},
            YT_ZONE_PERSON_EVENT: {"enabled": True, "cooldown_sec": 600, "api_event_type": 10,
                                   "blur_face": True, "blur_plate": True},
        },
        # NPU 모델. 키는 model_confidences·model_output_formats·model_engine_pool_sizes와 같습니다.
        # - MAIN_V2(speeding 640x384, SPEEDING_CLASS_NAMES): 과속 카메라의 차량·컨테이너·리치스태커·야드트럭.
        #   FACE(face): 사진 얼굴 가리기. PLATE(plate): 사진 번호판 가리기·과속 번호판 인식
        # - TOPDOWN(topdown 1280x736, 9클래스): YT 헤드압착·사람 진입·Backreach
        "models": {
            "MAIN_V2": "speeding.dxnn",
            "FACE": "face.dxnn",
            "PLATE": "plate.dxnn",
            "TOPDOWN": "topdown.dxnn",
        },
        # 모델별·클래스별 점수 기준. 모델마다 {"클래스": 기준}이고, 적지 않은 클래스는 버립니다(모델이 찾아도 쓰지 않음).
        # 클래스는 이름(대소문자 무관, model_class_names) 또는 번호("7")로 적습니다.
        # - 메인 V2(speeding): 승용차·트럭·야드트럭 0.6, 컨테이너·리치스태커 0.5. plate는 적지 않아 버립니다(번호판은
        #   plate.dxnn). 사람·하반신(6·7번)은 모델에 들어오면 이름을 채우고 여기에 적습니다.
        # - topdown: 9클래스 모두 0.25(YT 헤드압착·사람 진입·Backreach가 같이 씀)
        # - PPU 출력 모델(얼굴)은 장치가 약 0.25 아래를 먼저 버려서 그보다 낮은 값은 효과가 없습니다.
        # 검출한 뒤의 판정 기준은 이벤트 설정에 따로 있습니다(번호판 인식 plr.det_conf).
        "model_confidences": {
            "MAIN_V2": {"trunklinetruck": 0.6, "normalvehicle": 0.6, "container": 0.5, "reachstacker": 0.5,
                        "yardtruck": 0.6},
            "FACE": {"face": 0.35},
            "PLATE": {"plate": 0.1},
            "TOPDOWN": {name: 0.25 for name in TOPDOWN_CLASS_NAMES},
        },
        "model_output_formats": {
            "MAIN_V2": "yolo",
            "FACE": "ppu",
            "PLATE": "yolo",
            "TOPDOWN": "yolo",
        },
        # NPU 엔진 수. 엔진 하나는 한 번에 한 장만 처리해(코어 하나), 여러 카메라가 같은 모델을 쓰면 엔진이 많아야 코어
        # 3개를 나눠 씁니다. 엔진마다 NPU 메모리를 따로 씁니다. 메인 V2(과속)·topdown(YT·Backreach 카메라 여러 대)은
        # 2개입니다. 엔진이 많을수록 NPU 메모리가 늘고 온도가 빨리 오릅니다.
        "model_engine_pool_sizes": {
            "MAIN_V2": 2,
            "FACE": 1,
            "PLATE": 1,
            "TOPDOWN": 2,
        },
        # topdown(1280x736 NHWC 입력)은 DXRT ORT 후처리를 씁니다.
        "model_use_ort": {"TOPDOWN": True},
        "video_decode": {
            "backend": "gstreamer",
            "hw_acceleration": "auto",
            "hw_device": "/dev/dri/renderD128",
            "fallback_to_cpu": True,
            "fps_limit": 10.0,
            "gstreamer_latency_ms": 50,
            "gstreamer_protocols": "tcp",
            "stats_log_interval_sec": 60.0,
            "max_pts_lag_sec": 5.0
        },
        # 이벤트 시 원본 해상도 프레임 확보. ffmpeg 디코딩 백엔드에서만 동작합니다.
        "fullres_capture": {
            "enabled": True,
            "ring_dir": "/dev/shm/hai_accel_ring",
            # 추출은 카메라마다 한 건씩(약 10~13초)이라, 이벤트가 몰려도 대기 중인 구간이 덮어써지지 않게 넉넉히 둡니다
            # (세그먼트가 2초씩이라 실제 보관은 ring_sec의 약 2배, 120이면 약 4분·카메라당 약 250MB, /dev/shm 메모리).
            # 번호판 판독을 기다리는 상한(과속 api_wait_sec)보다 길어야 밀린 이벤트의 원본이 남습니다.
            "ring_sec": 120,
            # 과속 재현 묶음(오탐을 같은 입력으로 다시 돌려 보는 용도): 번호판 읽기가 끝난 뒤 clip.ts를 판정 replay_pre_sec 앞
            # ~ 뽑는 구간 끝 replay_post_sec 뒤로 다시 쓰고, 같은 구간의 레이더 값을 radar.jsonl로 남깁니다(원본은 초당 약 1MB).
            # 판정기가 레이더 기록을 20초(track_keep_sec)까지 들고 있어 앞 20초면 판정에 쓰인 값이 다 들어갑니다.
            # replay_pre_sec이 0이면 예전처럼 뽑는 구간만 저장합니다.
            "replay_pre_sec": 20.0,
            "replay_post_sec": 5.0,
            "pre_sec": 3.0,
            "post_sec": 2.0,
            "every_n": 1,
            "events": ["speeding"],
            "jpeg_quality": 95,
            "hwaccel": True
        },
        # 번호판 인식(PLR). fullres_capture가 뽑은 원본 프레임에서 번호판을 찾고(사진 번호판 가리기와 같은
        # models.PLATE plate.dxnn 엔진), 번호판을 편 뒤(pose_model, PlateFlattener) 글자는 CPU(ONNX Runtime)로 읽습니다.
        # dxnn으로 바꾼 PP-OCR은 ONNX보다 정확도가 10% 넘게 낮아 OCR은 CPU만 씁니다.
        "plr": {
            "enabled": True,
            # 상대 경로는 프로젝트 폴더 기준입니다(resolve_model_path).
            # OCR 모델은 편 번호판으로 학습한 것입니다. 펴지 않은 번호판을 넣으면 정확도가 떨어집니다.
            "ocr_cpu_model": "plate_ocr.onnx",
            # 번호판 모서리 4점 모델(CPU ONNX). 이 4점으로 번호판을 폅니다(PlateFlattener).
            "pose_model": "pose_plate.onnx",
            "ocr_dict": "plate_dict.txt",
            "ocr_cpu_threads": 2,
            # 번호판 인식에 쓸 번호판의 최소 점수. 모델 점수 기준(model_confidences.PLATE, 사진 가리기)보다 높게 씁니다.
            "det_conf": 0.25,
            "max_dt_sec": 0.35,
            "vehicle_margin": 0.3,
            "plate_padding": 0.5,
            "compare_csv": "plr_compare.csv"
        },
        # 레이더↔카메라 연결. homography는 레이더 지면 (x, y) → 추론 프레임 픽셀 (u, v), image_size는 그때의 [w, h].
        # latency_offset_sec = 카메라 지연 - 레이더 지연.
        "radar_camera": {
            "latency_offset_sec": 0.0,
            "homography": None,
            "image_size": None,
            "assoc_gate_px": 80,
            "display_speed": True,
            "calibration_collect": False,
            "calibration_dir": "./CCTV_EVENT_ALERT/logs/radar_calib"
        },
        # 레이더 여러 대(카메라·레이더 한 쌍씩). 레이더는 SDK routing_table.json에 client로 적고, 카메라는 cameras.json의
        # radar_client_id로 자기 레이더를 고릅니다(없으면 routing_table의 첫 레이더).
        # 키는 client_id, 값은 그 레이더에만 덮어쓸 설정: radar_camera(보정값), speeding(event_config.speeding의
        # zone·measure_m·speed_limit_kmh 등). 예: {"344114": {"radar_camera": {"colocated": {...}}, "speeding": {"zone": {...}}}}
        "radars": {},
        "BATCH_SIZE": 9,
        "CURRENT_FPS_LOG_INTERVAL_SEC": 60.0,
        # 관제 이벤트 영상: 이벤트 순간 앞·뒤 초(API 담당자 요청 총 1분)
        "REC_PRE_SEC": 30,
        "REC_POST_SEC": 30,
        # 이벤트 영상 H.264 변환(transcode_to_h264). 녹화는 mp4v 임시 파일로 받고, 구간이 끝나면 ffmpeg libx264(스레드 1,
        # 낮은 우선순위)로 바꿉니다. codec이 h264가 아니거나 ffmpeg가 실패하면 mp4v 그대로 보냅니다.
        # ultrafast는 veryfast의 약 절반 CPU, 파일은 약 2배입니다.
        # max_parallel 1: 여러 대가 같이 이벤트를 내도 변환은 한 번에 하나.
        # max_kbps: 비트레이트 상한(0 = 없음). 관제 서버는 21MB 영상을 413(너무 큼)으로 거절합니다(17MB는 통과).
        # 2000이면 60초 영상이 약 15MB를 넘지 않고, 단순한 화면은 상한에 닿지 않아 그대로입니다.
        "video_record": {"codec": "h264", "preset": "ultrafast", "crf": 26, "max_parallel": 1, "max_kbps": 2000},
        # 화면(GUI) 모드를 설정으로 켭니다(--gui와 같음). display에 ":0"을 넣으면 서비스(ExecStart, 고치려면 sudo)를
        # 그대로 두고 그 화면에 Monitor 창을 띄웁니다. 그 화면에 못 붙으면 화면 없이 돕니다. 비우면 꺼짐(11/29).
        # xauthority가 비면 ~/.Xauthority.
        "gui": {"display": "", "xauthority": ""},
        "OUTPUT_RETENTION_DAYS": 14,
        "OUTPUT_CLEANUP_INTERVAL_SEC": 86400,
        "INTERACTIVE_INPUT_GUARD_SEC": 0.35,
        "VISUAL_ALARM_DURATION": 5.0
    }

    try:
        loaded_config = {}
        if os.path.exists(CONFIG_COMMON_FILE):
            with open(CONFIG_COMMON_FILE, 'r', encoding='utf-8') as f:
                loaded_config = json.load(f)
        merged_config = deep_merge_dict(default_config, loaded_config)
        # 점수 기준은 모델마다 파일에 적힌 클래스만 씁니다(기본값의 클래스를 다시 채우지 않아, 지운 클래스는 버림).
        for key, table in (loaded_config.get("model_confidences") or {}).items():
            if isinstance(table, dict):
                merged_config["model_confidences"][key] = copy.deepcopy(table)
    except Exception as e:
        print(f"[Warning] 설정 파일 로드 실패. 기본값을 사용합니다: {e}")
        return default_config

    # 기본값을 합친 설정을 파일에 저장합니다(파일이 없으면 새로 만들고, 새 항목도 파일에 보이게).
    try:
        with open(CONFIG_COMMON_FILE, 'w', encoding='utf-8') as f:
            json.dump(merged_config, f, indent=4, ensure_ascii=False)
    except Exception as e:
        print(f"[Warning] 설정 파일 쓰기 실패: {e}")
    return merged_config

SYS_CFG = load_system_config()
cv2.setNumThreads(int(SYS_CFG["system_performance"]["opencv_threads"]))
BATCH_SIZE = SYS_CFG["BATCH_SIZE"]
IMAGE_SAVER_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=1)
# 관제 전송(이벤트 사진·영상, ROI 사진) 전용. 관제가 느려도 사진 저장(IMAGE_SAVER_POOL)을 막지 않고, 줄에는 파일 경로만
# 쌓입니다(사진은 저장한 파일을 읽어 보냄). 일꾼이 1개라 사진 → 영상 순서로 보냅니다.
EVENT_SEND_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="event-send")
EVENT_SEND_MAX_PENDING = 1000
# 녹화가 끝난 영상의 H.264 변환·meta 저장·전송 예약. 카메라 녹화 스레드가 변환(1~2초)을 기다리며 화면을 쌓지 않게 따로 둡니다.
VIDEO_FINISH_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="video-finish")

def polygon_contour(points):
    """면적이 있는 다각형만 허용합니다. 빈 ROI는 전체 화면을 뜻하지 않습니다."""
    try:
        contour = np.asarray(points, dtype=np.float32)
    except (TypeError, ValueError):
        return None
    if contour.ndim != 2 or contour.shape[1] != 2 or len(contour) < 3:
        return None
    if not np.isfinite(contour).all() or cv2.contourArea(contour) <= 0:
        return None
    return contour


def _edge_intersects_box(start, end, box):
    # 선분의 x/y 구간을 박스 범위로 잘라 교차 여부를 구합니다.
    # 정수 픽셀로 반올림하지 않아 아주 작은 겹침도 유지됩니다.
    enter, leave = 0.0, 1.0
    for axis in (0, 1):
        origin = float(start[axis])
        delta = float(end[axis]) - origin
        lower, upper = box[axis], box[axis + 2]
        if delta == 0:
            if origin < lower or origin > upper:
                return False
            continue
        first, last = sorted(((lower - origin) / delta, (upper - origin) / delta))
        enter, leave = max(enter, first), min(leave, last)
        if enter > leave:
            return False
    return True


def box_overlaps_polygon(box, contour):
    """포함/부분 겹침/경계 접촉을 허용하며 오목한 ROI도 그대로 판정합니다."""
    x1, y1, x2, y2 = map(float, box)
    if not np.isfinite([x1, y1, x2, y2]).all() or x2 <= x1 or y2 <= y1:
        return False
    # 박스가 ROI 안에 완전히 포함된 경우.
    if cv2.pointPolygonTest(contour, (x1, y1), False) >= 0:
        return True
    # 나머지 겹침은 ROI의 꼭짓점 또는 변이 박스 안에 들어옵니다.
    return any(
        _edge_intersects_box(contour[index - 1], point, (x1, y1, x2, y2))
        for index, point in enumerate(contour)
    )


# 과속 카메라 메인 검출에서 화면 넓이의 이 비율을 넘는 박스는 비·적외선 노이즈로 보고 버립니다.
# 가까이 온 트럭은 화면 절반을 넘으므로(번호판이 가장 커질 때) 0.9로 둡니다.
SPEEDING_MAX_BOX_AREA_FRAC = 0.9


def filter_speed_main_detections(raw_dets, max_area_threshold):
    """과속 카메라 메인 모델 검출에서 승용차·트럭·야드트럭, 컨테이너·리치스태커, 사람·하반신만 남깁니다(plate는 버림).
    점수 기준(model_confidences.MAIN_V2
    클래스별)은 infer가 이미 걸렀습니다."""
    rows = []
    for d in raw_dets:
        # BBox 면적이 max_area_threshold(화면의 SPEEDING_MAX_BOX_AREA_FRAC)를 넘는 거대 객체(비/IR 노이즈 등) 차단
        if (float(d[2]) - float(d[0])) * (float(d[3]) - float(d[1])) > max_area_threshold:
            continue
        if int(d[5]) in (ID_G_PERSON, ID_PERSON_LOW, *TARGET_VEHICLES, *SPEEDING_EXCLUDED_CLASSES):
            rows.append(d)
    return detection_array(rows)


def resolve_model_path(model_path):
    """설정 파일의 모델 경로가 상대 경로면 프로젝트 폴더 기준 절대 경로로 바꿉니다."""
    if not model_path:
        return model_path
    if os.path.isabs(model_path):
        return model_path
    return os.path.join(PROJECT_ROOT, model_path)

def get_model_output_format(model_key):
    return SYS_CFG["model_output_formats"][model_key]

def get_model_engine_pool_size(model_key):
    """모델 엔진 수(model_engine_pool_sizes). 엔진마다 NPU 메모리를 따로 씁니다."""
    return max(1, int(SYS_CFG["model_engine_pool_sizes"][model_key]))

def detection_array(rows):
    """추론 결과 리스트를 트래커/로그가 기대하는 Nx6 numpy 배열 형태로 맞춥니다."""
    if rows is None or len(rows) == 0:
        return np.empty((0, 6))
    return np.array(rows, dtype=float)


def create_roi_snapshot(cam, frame):
    """현재 카메라 프레임에 ROI와 설정된 이벤트 명만 그립니다."""
    # 보정(rectify)을 켠 카메라도 ROI 사진(/roi/img)과 관제가 주는 roiSettings는 원본 화면 좌표로 둡니다(1·2단계 모두).
    # 관제가 보정 화면 좌표로 ROI를 그리게 되면 여기와 roiSettings 받는 곳에서 H_f(rectify_matrix)로 바꿔야 합니다.
    img = frame.copy()

    # 1. ROI Polygon 그리기
    poly = denormalize_roi_points(control_roi_poly_norm(cam.conf), img.shape[1], img.shape[0])
    if len(poly) > 2:
        cv2.polylines(img, [np.array(poly, np.int32)], True, (0, 255, 255), 2)

    # 2. ROI Line 그리기(두 점이 선 하나)
    for p1, p2 in zip(cam.roi_lines[0::2], cam.roi_lines[1::2]):
        cv2.line(img, tuple(p1), tuple(p2), (0, 0, 255), 2)

    # 3. 설정된 이벤트 명 좌측 상단에 표시
    y_pos = 30
    for evt in cam.events:
        display_name = EVENT_REGISTRY[evt].gui_name if evt in EVENT_REGISTRY else evt.upper()
        cv2.putText(img, f"Event: {display_name}", (20, y_pos), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 255, 0), 1)
        y_pos += 30

    return img

def _send_roi_snapshot_task(cam_id, crane_id, img, roi_info_str, w, h, send_type="hourly"):
    """관제 서버로 ROI 스냅샷을 백그라운드에서 전송합니다."""
    if not receiver_send_enabled(cam_id):
        return False
    url = receiver_url("roi_snapshot")
    if not url:
        return False
    send_label = {
        "roi_refresh": "ROI 설정반영 스냅샷",
        "startup": "시작 ROI 스냅샷",
        "hourly": "1시간 정기 ROI 스냅샷",
    }.get(str(send_type), f"ROI 스냅샷({send_type})")
    try:
        # 이미지를 메모리 상에서 JPEG 바이너리로 인코딩
        ok, img_encoded = cv2.imencode('.jpg', img)
        if not ok:
            raise ValueError('ROI JPEG encoding failed')

        data = {
            "craneId": str(crane_id),
            "cctvId": int(cam_id),
            "imageWidth": int(w),
            "imageHeight": int(h),
            "cctvServerId": str(SYS_CFG["cctv_server_id"]),
            "isReqRoiSetup": False,
            "roiInfo": roi_info_str
        }

        files = {
            "image": (f"snapshot_cam{cam_id}.jpg", img_encoded.tobytes(), "image/jpeg")
        }

        resp = requests.post(url, data=data, files=files, verify=SYS_CFG["roi_snapshot"]["verify_tls"],
                             timeout=SYS_CFG["roi_snapshot"]["timeout_sec"])

        if receiver_response_ok(resp):
            logger.info(f" [ROI Snapshot][{send_label}] CAM:{cam_id} 전송 성공")
            return True
        else:
            logger.error(
                f" [ROI Snapshot][{send_label}] CAM:{cam_id} API 에러 "
                f"({resp.status_code}): {resp.text}"
            )
    except Exception as e:
        logger.error(f" [ROI Snapshot][{send_label}] CAM:{cam_id} 전송 실패: {e}")
    return False

# ==========================================
# [2] 로깅 시스템 초기화
# ==========================================
LOG_DIR = SYS_CFG["logging"]["dir"]
os.makedirs(LOG_DIR, exist_ok=True)

# 파일 로그는 늘 DEBUG까지, 콘솔은 INFO까지 남깁니다(main에서 디버그 출력을 켜면 콘솔도 DEBUG).
logger = logging.getLogger("CCTV_SYSTEM")
logger.setLevel(logging.DEBUG)


_SHOWINFO_FILTER = None


# showinfo 한 줄: "n: 12 pts: 21756738558 pts_time:241742 ...". pts_time 글자는 유효숫자 6자리로만 찍혀, 프로그램을 켠 지
# 1만 초(2.8시간)가 넘으면 0.1초, 10만 초(27.8시간)가 넘으면 1초 단위로 뭉개집니다(같은 초의 프레임 시각이 모두 같아져
# 레이더·차량 상자·원본 사진의 시각 맞춤이 어긋남). 그래서 시각은 정수 pts × 시간 단위로 계산합니다.
# 시간 단위는 showinfo가 처음에 한 번 찍는 "config in time_base: 1/90000" 줄에서 읽습니다.
SHOWINFO_TIME_BASE_RE = re.compile(r"Parsed_showinfo.*?config in time_base:\s*(\d+)/(\d+)")


def showinfo_time_base(line):
    """showinfo의 시간 단위 줄이면 그 값(초, 예 1/90000), 아니면 None."""
    m = SHOWINFO_TIME_BASE_RE.search(line)
    return int(m.group(1)) / float(m.group(2)) if m and int(m.group(2)) else None


def showinfo_seconds(pts, pts_time, time_base):
    """showinfo 프레임 줄의 시각(초): 정수 pts × 시간 단위. 시간 단위 줄을 못 읽었으면 pts_time 글자를 그대로 씁니다."""
    return int(pts) * time_base if time_base else float(pts_time)


def showinfo_filter():
    """PTS를 얻는 showinfo 필터. 기본값은 프레임마다 모든 픽셀의 체크섬·평균·표준편차를 계산해
    1080p 10fps에서 ffmpeg 하나에 CPU 17%를 더 씁니다(2026-10-20 146: 39% → 23%). checksum 옵션(FFmpeg 4.4+)이 있으면 끕니다."""
    global _SHOWINFO_FILTER
    if _SHOWINFO_FILTER is None:
        try:
            out = subprocess.run(["ffmpeg", "-hide_banner", "-h", "filter=showinfo"],
                                 capture_output=True, text=True, timeout=10).stdout
            _SHOWINFO_FILTER = "showinfo=checksum=0" if re.search(r"^\s*checksum\b", out, re.M) else "showinfo"
        except Exception:
            _SHOWINFO_FILTER = "showinfo"
        logger.info(f"[DECODE] PTS 필터: {_SHOWINFO_FILTER}")
    return _SHOWINFO_FILTER
formatter = logging.Formatter('%(asctime)s | %(levelname)-7s | [%(funcName)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

log_filename = datetime.datetime.now().strftime("cctv_%Y%m%d.log")
log_filepath = os.path.join(LOG_DIR, log_filename)

log_retention_days = max(1, int(SYS_CFG["logging"]["retention_days"]))
file_handler = TimedRotatingFileHandler(log_filepath, when="H", interval=1, backupCount=24 * log_retention_days, encoding='utf-8')
file_handler.setLevel(logging.DEBUG)
file_handler.setFormatter(formatter)

stream_handler = logging.StreamHandler(sys.stdout)
stream_handler.setLevel(logging.INFO)
stream_handler.setFormatter(formatter)

# 비동기 로깅을 위한 큐(Queue) 설정
log_queue = queue.Queue(-1)
queue_handler = QueueHandler(log_queue)
queue_handler.setLevel(logging.DEBUG)
logger.addHandler(queue_handler)

LOG_LISTENER = QueueListener(log_queue, file_handler, stream_handler, respect_handler_level=True)
LOG_LISTENER.start()

def graceful_shutdown():
    """시스템 종료 시 스레드 풀과 로거를 안전하게 정리합니다."""
    logger.info("[SYSTEM] Waiting for background I/O tasks to finish.")
    # 영상 마무리·사진 저장이 전송을 예약하므로, 전송 풀은 마지막에 닫습니다.
    for pool in (VIDEO_FINISH_POOL, IMAGE_SAVER_POOL, EVENT_SEND_POOL):
        try:
            pool.shutdown(wait=True)
        except Exception:
            pass
    try:
        LOG_LISTENER.stop()
    except Exception:
        pass

atexit.register(graceful_shutdown)

def cleanup_old_files(root_dir, retention_days, label):
    """root_dir 안에서 마지막 수정이 retention_days보다 오래된 파일을 지우고 빈 폴더를 정리합니다."""
    if retention_days <= 0:
        logger.info(f"[Retention] {label} 보관 정리가 비활성화되어 있습니다.")
        return

    root_dir = os.path.abspath(root_dir)
    if not os.path.isdir(root_dir):
        logger.debug(f"[Retention] {label} 폴더가 아직 없습니다: {root_dir}")
        return

    cutoff_ts = time.time() - (float(retention_days) * 86400.0)
    removed_files = 0
    removed_dirs = 0

    for dirpath, dirnames, filenames in os.walk(root_dir, topdown=False):
        for filename in filenames:
            file_path = os.path.join(dirpath, filename)
            try:
                if os.path.getmtime(file_path) < cutoff_ts:
                    os.remove(file_path)
                    removed_files += 1
            except FileNotFoundError:
                continue
            except Exception as e:
                logger.warning(f"[Retention] 오래된 {label} 파일 삭제 실패: {file_path} | {e}")

        if dirpath == root_dir:
            continue

        try:
            if not os.listdir(dirpath):
                os.rmdir(dirpath)
                removed_dirs += 1
        except OSError:
            pass

    if removed_files or removed_dirs:
        logger.info(f"[Retention] {label} {retention_days}일 보관 정리 완료: 파일 {removed_files}개, 빈 폴더 {removed_dirs}개 삭제")

def run_output_retention_cleanup(retention_days):
    """이벤트 산출물(사진·영상·기록)과 실행 로그를 보관 기간만큼만 남깁니다."""
    cleanup_old_files(EVENT_ROOT_DIR, retention_days, "이벤트 산출물")
    cleanup_old_files(LOG_DIR, retention_days, "실행 로그")

# ==========================================
# [3] 딥엑스 NPU 엔진 및 환경변수 설정
# ==========================================
os.environ['KMP_DUPLICATE_LIB_OK'] = 'True'
os.environ["QT_QPA_PLATFORM"] = "xcb"
os.environ["OPENCV_LOG_LEVEL"] = "FATAL"
os.environ["OPENCV_FFMPEG_DEBUG"] = "0"
# 카메라 메타데이터(Data) 트랙은 받지 않습니다.
os.environ["OPENCV_FFMPEG_CAPTURE_OPTIONS"] = "rtsp_transport;tcp|stimeout;3000000|max_delay;500000"

# dx_engine이 없으면(NPU 없는 PC) HAS_DX_ENGINE을 False로 두고 계속 실행합니다.
HAS_DX_ENGINE = False
try:
    from dx_engine import InferenceEngine, InferenceOption
    HAS_DX_ENGINE = True
except ImportError:
    logger.warning(" [환경 알림] dx_engine 모듈을 찾을 수 없습니다. 서버(GPU/CPU) 환경으로 간주합니다.")

# ==========================================
# [4] 공통 유틸리티 함수
# ==========================================
def sanitize_camera_url(url: str) -> str:
    """RTSP URL에서 공백과 ASCII가 아닌 글자를 지웁니다."""
    return re.sub(r'\s+', '', str(url or "").encode('ascii', 'ignore').decode('ascii'))

def apply_camera_password(url: str) -> str:
    """CAM_PASSWORD 환경변수가 있으면 비밀번호가 비어 있는 RTSP URL에 URL 인코딩하여 넣습니다."""
    password = os.environ.get("CAM_PASSWORD", "")
    if not password or not url or "://" not in url:
        return url
    scheme, rest = url.split("://", 1)
    netloc, sep, path = rest.partition("/")
    if "@" not in netloc:
        return url
    userinfo, host = netloc.rsplit("@", 1)
    user, _, current = userinfo.partition(":")
    if current and current not in ("<PASSWORD>", "%3CPASSWORD%3E", "${CAM_PASSWORD}", "$CAM_PASSWORD"):
        return url
    return f"{scheme}://{user}:{quote(password, safe='')}@{host}{sep}{path}"

def extract_ip(rtsp_url: str) -> str:
    """RTSP URL에서 식별용 고유 ID(IP+Channel)를 추출합니다."""
    try:
        clean_url = sanitize_camera_url(rtsp_url)
        if "://" not in clean_url:
            clean_url = f"rtsp://{clean_url}"

        parsed = urlsplit(clean_url)
        host = parsed.netloc.rsplit("@", 1)[-1].strip("[]").split(":")[0].split(".")[-1]

        # Path와 Query(채널 정보 등)를 포함하여 고유한 키 생성
        path = re.sub(r'[^a-zA-Z0-9]', '_', parsed.path)
        query = re.sub(r'[^a-zA-Z0-9]', '_', parsed.query)

        uid = f"{host}{path}_{query}".strip('_')
        return uid if uid else "unknown_cam"
    except Exception as e:
        logger.warning(f"고유 식별자 추출 실패: {e}")
        return "unknown_cam"

def load_rtsp_list_from_csv(csv_path):
    """CSV 파일에서 카메라 RTSP URL 목록을 로드합니다."""
    if not os.path.exists(csv_path):
        logger.error(f"카메라 목록 CSV를 찾을 수 없습니다: {csv_path}")
        return []

    rtsp_list = []
    try:
        with open(csv_path, 'r', encoding='utf-8-sig') as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                first_col = line.split(',')[0].strip()
                if first_col.lower() in ['url', 'rtsp', 'rtsp_url', 'camera_url']:
                    continue
                url = sanitize_camera_url(first_col)
                if url:
                    rtsp_list.append(url)
    except Exception as e:
        logger.error(f"카메라 리스트 로드 중 예외 발생: {e}")

    unique_list = list(dict.fromkeys(rtsp_list))
    logger.info(f"카메라 CSV 로드 완료: {len(unique_list)}대")
    return unique_list

def calculate_iou(box1, box2):
    """두 BBox 간의 IoU(Intersection over Union)를 계산합니다."""
    x1 = max(box1[0], box2[0])
    y1 = max(box1[1], box2[1])
    x2 = min(box1[2], box2[2])
    y2 = min(box1[3], box2[3])

    inter_area = max(0, x2 - x1) * max(0, y2 - y1)
    if inter_area == 0:
        return 0

    box1_area = (box1[2] - box1[0]) * (box1[3] - box1[1])
    box2_area = (box2[2] - box2[0]) * (box2[3] - box2[1])

    return inter_area / (box1_area + box2_area - inter_area)

def to_json_safe(value):
    """numpy 값, tuple, deque 등을 JSON 저장 가능한 기본 타입으로 바꿉니다."""
    if isinstance(value, dict):
        return {str(k): to_json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, deque)):
        return [to_json_safe(v) for v in value]
    if isinstance(value, np.ndarray):
        return to_json_safe(value.tolist())
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value)
    if isinstance(value, (np.bool_,)):
        return bool(value)
    if isinstance(value, datetime.datetime):
        return value.isoformat()
    return value

def int_box(box):
    return [int(round(float(v))) for v in box]

def now_kst():
    return datetime.datetime.now(pytz.timezone('Asia/Seoul'))

def safe_id_part(value):
    text = str(value if value is not None else "-")
    text = re.sub(r"[^0-9A-Za-z_.-]+", "_", text).strip("_")
    return text or "-"

def make_event_id(cam_id, ip, event_name, tid, fid, ts=None):
    ts = ts or now_kst()
    stamp = ts.strftime('%Y%m%dT%H%M%S%f')[:-3]
    return (
        f"{stamp}_cam{safe_id_part(cam_id)}_{safe_id_part(ip)}_"
        f"{safe_id_part(event_name)}_tid{safe_id_part(tid)}_fid{safe_id_part(fid)}"
    )

# 검증 로그(11/30): 이벤트 기록(append_event_audit_record)에 들어오는 단계(판정·저장·현장 알람·관제 전송)를 이벤트마다 모아
# 판정 뒤 REC_POST_SEC + EVENT_RESULT_EXTRA_SEC에 [EVENT RESULT] 한 줄로, 단계·결과 건수와 통신(헬스체크) 성공·실패 수를
# COMM_STATS_SEC마다 [COMM] 한 줄로 남깁니다. 그 뒤에 온 단계는 이벤트 기록 파일(event_날짜.jsonl)에만 남습니다.
EVENT_RESULT_EXTRA_SEC = 90.0   # 녹화 끝(REC_POST_SEC) 뒤 영상 인코딩·전송(최대 60초)을 기다리는 시간
COMM_STATS_SEC = 600.0
_EVENT_RESULTS = {}
_COMM_STATS = {"t0": time.monotonic(), "counts": Counter()}
_VERIFY_LOCK = threading.Lock()


def _emit_event_result(event_id):
    with _VERIFY_LOCK:
        entry = _EVENT_RESULTS.pop(event_id, None)
    if entry:
        head = " ".join(f"{k}={entry['head'][k]}" for k in ("cctv_id", "event_name") if k in entry["head"])
        logger.info(f"[EVENT RESULT] event_id={event_id} {head} | " + " | ".join(f"{k} {v}" for k, v in entry["stages"].items()))


def comm_stat(name, status):
    """통신·전송 결과 한 건을 셉니다. COMM_STATS_SEC가 지났으면 그동안의 건수를 [COMM] 한 줄로 남기고 다시 셉니다."""
    with _VERIFY_LOCK:
        stats = _COMM_STATS
        stats["counts"][(name, status)] += 1
        span = time.monotonic() - stats["t0"]
        if span < COMM_STATS_SEC:
            return
        counts, stats["counts"], stats["t0"] = stats["counts"], Counter(), time.monotonic()
    names = sorted({n for n, _ in counts})
    logger.info(f"[COMM] 최근 {span / 60:.0f}분: " + " | ".join(
        f"{n} " + " ".join(f"{s} {c}" for (m, s), c in sorted(counts.items()) if m == n) for n in names))


def _verify_record(record, stage, status, extra):
    comm_stat(stage, status)
    event_id = (record or {}).get("event_id")
    if not event_id:
        return
    info = dict(record or {}, **(extra or {}))
    detail = status + "".join(f" {info[k]}" for k in ("reason", "result_code") if info.get(k))
    if info.get("elapsed_ms") is not None:
        detail += f" {info['elapsed_ms']}ms"
    if info.get("status_code") is not None:
        detail += f" HTTP {info['status_code']}"
    with _VERIFY_LOCK:
        entry = _EVENT_RESULTS.get(event_id)
        if entry is None:
            entry = _EVENT_RESULTS[event_id] = {"head": {}, "stages": {}}
            timer = threading.Timer(float(SYS_CFG["REC_POST_SEC"]) + EVENT_RESULT_EXTRA_SEC, _emit_event_result, (event_id,))
            timer.daemon = True
            timer.start()
        for key in ("cctv_id", "event_name"):
            if info.get(key) is not None:
                entry["head"][key] = info[key]
        entry["stages"][stage] = detail


def append_event_audit_record(record, stage="event", status="ok", extra=None):
    try:
        _verify_record(record, stage, status, extra)
    except Exception as e:   # 검증 로그 때문에 저장·전송이 멈추지 않게
        logger.warning(f"[EVENT RESULT] 기록 실패 event_id={(record or {}).get('event_id', '-')}: {e}")
    if not SYS_CFG["logging"]["event_audit_enabled"]:
        return
    try:
        audit_record = dict(record or {})
        if extra:
            audit_record.update(extra)
        audit_record.setdefault("ts", now_kst().isoformat())
        audit_record["audit_stage"] = stage
        audit_record["artifact_status"] = status
        ts_text = str(audit_record.get("ts", ""))
        day = ts_text[:10].replace("-", "") if len(ts_text) >= 10 else now_kst().strftime('%Y%m%d')
        audit_path = os.path.join(EVENT_ROOT_DIR, "logs", f"event_{day}.jsonl")
        with EVENT_AUDIT_LOCK:
            _write_jsonl_records(audit_path, [audit_record])
    except Exception as e:
        logger.error(f"[EVENT AUDIT] write failed | event_id={(record or {}).get('event_id', '-')} | {e}")

def log_disk_health(paths):
    """디스크 남은 용량이 logging.disk_free_warn_gb보다 적을 때만 경고합니다."""
    threshold_gb = float(SYS_CFG["logging"]["disk_free_warn_gb"])
    seen_roots = set()
    for label, path in paths:
        target = os.path.abspath(path or PROJECT_ROOT)
        while not os.path.exists(target):
            parent = os.path.dirname(target)
            if parent == target:
                target = PROJECT_ROOT
                break
            target = parent
        if target in seen_roots:
            continue
        seen_roots.add(target)
        try:
            usage = shutil.disk_usage(target)
            free_gb = usage.free / (1024 ** 3)
            total_gb = usage.total / (1024 ** 3)
            if free_gb < threshold_gb:
                logger.warning(
                    f"⚠️ [DISK HEALTH] label={label} path={target} free_gb={free_gb:.2f} "
                    f"total_gb={total_gb:.2f} threshold_gb={threshold_gb:.2f}"
                )
        except Exception as e:
            logger.warning(f"[DISK HEALTH] check failed | label={label} path={path} | {e}")

def record_api_send_state(ok, event_id="-"):
    with API_SEND_STATE_LOCK:
        failures = API_SEND_STATE["consecutive_failures"]
        if ok:
            if failures > 0:
                logger.info(f"[API SEND RECOVERED] event_id={event_id or '-'} previous_failures={failures}")
            API_SEND_STATE["consecutive_failures"] = 0
            return

        failures += 1
        API_SEND_STATE["consecutive_failures"] = failures
        if failures in (1, 3, 10) or failures % 10 == 0:
            logger.warning(f"[API SEND DEGRADED] event_id={event_id or '-'} consecutive_failures={failures}")

def normalize_roi_points(points, width, height):
    if not points or width <= 0 or height <= 0:
        return []
    return [[round(float(x) / width, 6), round(float(y) / height, 6)] for x, y in points]

def denormalize_roi_points(points, width, height):
    if not points or width <= 0 or height <= 0:
        return []
    return [[int(round(float(x) * width)), int(round(float(y) * height))] for x, y in points]


def control_roi_poly_norm(conf):
    """관제와 주고받는 ROI 다각형(정규화, roi_poly_norm)."""
    conf = conf or {}
    return conf.get("roi_poly_norm") or []

def create_mosaic_image(images, screen_w=SCREEN_WIDTH, screen_h=SCREEN_HEIGHT):
    """여러 카메라의 영상을 하나의 모자이크 화면으로 합성합니다."""
    if not images:
        return None

    count = len(images)
    cols = max(1, math.ceil(math.sqrt(count)))
    rows = max(1, math.ceil(count / cols))

    cell_w = screen_w // cols
    cell_h = screen_h // rows

    mosaic = np.zeros((rows * cell_h, cols * cell_w, 3), dtype=np.uint8)

    for i, img in enumerate(images):
        r, c = divmod(i, cols)
        x, y = c * cell_w, r * cell_h

        if img is None:
            cell_img = np.zeros((cell_h, cell_w, 3), dtype=np.uint8)
            cv2.putText(cell_img, "No Signal", (10, 50), cv2.FONT_HERSHEY_SIMPLEX, 1, (0, 0, 255), 1)
        else:
            # 비율을 지켜 칸 안에 넣고 남는 곳은 검게 둡니다(세로 화면이 가로 칸에서 늘어나지 않게, 11/29).
            h, w = img.shape[:2]
            scale = min(cell_w / w, cell_h / h)
            nw, nh = max(1, int(w * scale)), max(1, int(h * scale))
            cell_img = np.zeros((cell_h, cell_w, 3), dtype=np.uint8)
            ox, oy = (cell_w - nw) // 2, (cell_h - nh) // 2
            cell_img[oy:oy + nh, ox:ox + nw] = cv2.resize(img, (nw, nh), interpolation=cv2.INTER_AREA)

        mosaic[y:y+cell_h, x:x+cell_w] = cell_img
        cv2.rectangle(mosaic, (x, y), (x+cell_w, y+cell_h), (100, 100, 100), 1)

    return mosaic

# ==========================================
# [5] API 통신 및 이미지 저장
# ==========================================
def receiver_site():
    """관제 사이트(hjit). 마법사가 receiver.site에 적습니다."""
    site = str(SYS_CFG["receiver"].get("site") or "").strip().lower()
    if site in RECEIVER_SITES:
        return site
    return "hjit"


def receiver_url(config_key):
    suffixes = {"event_api": "/img", "video_api": "/video", "roi_snapshot": "/roi/img", "health_check": "/health"}
    base = str(SYS_CFG["receiver"]["base_url"] or "").strip().rstrip("/")
    return base + suffixes[config_key] if base else ""


def receiver_camera_allowed(cctv_id):
    ids = SYS_CFG["receiver"]["cctv_ids"]
    return isinstance(ids, list) and str(cctv_id) in {str(value) for value in ids}


def receiver_send_enabled(cctv_id=None):
    config = SYS_CFG["receiver"]
    if config["enabled"] is not True or not str(SYS_CFG["crane_id"] or "").strip():
        return False
    if cctv_id is None:
        return isinstance(config["cctv_ids"], list) and bool(config["cctv_ids"])
    return receiver_camera_allowed(cctv_id)


def receiver_collected_at(event_ts):
    """이미지와 영상에 같은 검출 시각을 KST ISO 문자열로 전달합니다."""
    value = datetime.datetime.fromisoformat(str(event_ts).replace("Z", "+00:00"))
    kst = pytz.timezone("Asia/Seoul")
    value = kst.localize(value) if value.tzinfo is None else value.astimezone(kst)
    return value.replace(tzinfo=None).isoformat(timespec="milliseconds")


def receiver_event_type(event_name, configured=None):
    """관제 이벤트 번호(event_config.<이벤트>.api_event_type). 카메라별 설정 값(configured)이 있으면 그것입니다."""
    if configured is None:
        configured = SYS_CFG["event_config"].get(event_name, {}).get("api_event_type")
    return int(configured) if configured is not None else None


def receiver_response_ok(response):
    if not 200 <= response.status_code < 300:
        return False
    try:
        payload = response.json()
        return isinstance(payload, dict) and payload.get("success") is True
    except (ValueError, TypeError):
        return False


# cameras.json 카메라별 receiver_event_status {이벤트 이름: false}로 사람이 끈 이벤트: 판정·녹화·번호판 읽기는 그대로 하고
# 관제 전송(사진·영상)만 막습니다. 관제가 헬스체크 activeSettings(eventStatus)로 끈 이벤트는 반대로 현장 알람(스피커)만
# 끄고 판정·저장·관제 전송은 합니다(receiver_alarm_off, 11/30 사용자 결정. 11/26에는 관제 전송만 막았음).
# {str(cctv_id): {이벤트 이름: bool}} — Camera가 설정을 읽을 때마다 채웁니다.
RECEIVER_EVENT_STATUS_BY_CAM = {}


def receiver_alarm_off(api_event_type):
    """관제 activeSettings에서 eventStatus false인 이벤트(관제 이벤트 번호)면 True: 현장 알람을 내지 않습니다."""
    return api_event_type is not None and \
        RECEIVER_ACTIVE_SETTINGS.get(RECEIVER_EVENT_NAMES.get(int(api_event_type))) is False


def receiver_event_send_allowed(cctv_id, event_name):
    flags = RECEIVER_EVENT_STATUS_BY_CAM.get(str(cctv_id))
    return not (isinstance(flags, dict) and flags.get(event_name) is False)


# cameras.json 카메라별 receiver_event_off_hours {이벤트 이름: ["17:30", "07:00"]}(시작, 끝): 이 시간대에 난 이벤트는
# 판정·녹화·번호판 읽기는 그대로 하고 관제 전송(사진·영상)만 막습니다. 시작 시각부터 끝 시각 직전까지이고, 시작이 끝보다
# 늦으면 자정을 넘깁니다(17:30~다음 날 07:00). 보내는 시각이 아니라 이벤트 시각(KST)으로 봅니다. 이 값이 없는 이벤트는
# 항상 보냅니다. 마법사가 과속을 고른 카메라에 기본값(RECEIVER_OFF_HOURS_DEFAULT)을 적고, 사람이 고칩니다.
RECEIVER_OFF_HOURS_DEFAULT = {SPEEDING_EVENT: ["17:30", "07:00"]}
# {str(cctv_id): {이벤트 이름: (시작 분, 끝 분)}} — Camera가 설정을 읽을 때마다 채웁니다.
RECEIVER_OFF_HOURS_BY_CAM = {}


def _clock_minutes(text):
    """"17:30" → 자정부터 센 분(1050)."""
    hour, minute = (int(part) for part in str(text).split(":"))
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(f"{text!r}은 00:00~23:59 밖")
    return hour * 60 + minute


def wizard_receiver_off_hours(events, old_hours):
    """마법사가 cameras.json에 적을 receiver_event_off_hours: 고른 이벤트 중 기본값이 있는 것(과속)에 기본값을 적고,
    전에 적어 둔 값이 있으면 그 값을 둡니다. 고르지 않은 이벤트 것은 뺍니다."""
    hours = {name: list(value) for name, value in RECEIVER_OFF_HOURS_DEFAULT.items() if name in events}
    if isinstance(old_hours, dict):
        hours.update({name: value for name, value in old_hours.items() if name in events})
    return hours


def parse_receiver_off_hours(conf, label):
    """카메라 설정의 receiver_event_off_hours를 {이벤트 이름: (시작 분, 끝 분)}으로 바꿉니다. 잘못 적은 값은 경고하고
    뺍니다(그 이벤트는 항상 보냄)."""
    parsed = {}
    for name, value in ((conf or {}).get("receiver_event_off_hours") or {}).items():
        try:
            start, end = (_clock_minutes(text) for text in value)
        except (TypeError, ValueError) as error:
            logger.warning(f"[{label}] receiver_event_off_hours.{name} 값 {value!r}을 읽지 못해 관제 전송을 끄지 않습니다"
                           f'(["17:30", "07:00"]처럼 적으세요): {error}')
            continue
        parsed[name] = (start, end)
    return parsed


def receiver_event_off_hours(cctv_id, event_name, when):
    """when(datetime, KST)이 그 카메라·이벤트의 관제 전송 꺼짐 시간대 안이면 True."""
    window = (RECEIVER_OFF_HOURS_BY_CAM.get(str(cctv_id)) or {}).get(event_name)
    if not window:
        return False
    start, end = window
    minute = when.hour * 60 + when.minute
    if start <= end:
        return start <= minute < end
    return minute >= start or minute < end


# 현장 IP 스피커 방송. cameras.json 카메라별 ip_speaker(스피커 주소, 예 "172.16.45.97")와 sound(경고 음성 파일 이름,
# 예 "06_speeding.wav". 프로젝트의 sounds 폴더에서 찾습니다. ffmpeg이 읽는 형식이면 wav·mp3·mp4 등 모두, 절대 경로를
# 적으면 그 파일)가 둘 다 적혀 있으면 그 스피커로 음성을 한 번 냅니다. 하나라도 "none"(기본값, 마법사가 적음)이면
# 방송 없이 이벤트만 냅니다.
# 방송은 같은 카메라의 speaker_enable이 true일 때만 합니다(기본값 false, 마법사가 false로 적음).
# 주소와 음성을 적어 둔 채로 speaker_enable만 바꿔 방송을 켜고 끕니다(cameras.json만 고치면 앱을 다시 켜지 않아도 됨).
# 언제 내나:
#   - YT 헤드압착·YT 사람 진입(12/02, SITE_SOUND_DETECT_EVENTS): 판정 순간. 관제 전송·회선과 상관없이 현장에 바로 알립니다.
#   - 과속: 사진이 관제로 전송됐을 때. 관제로 안 가는 과속(차량 상자 없음, 차량번호 없음, 같은 번호 중복,
#     꺼짐 시간대 receiver_event_off_hours, 전송 실패)은 방송하지 않습니다.
# shortcut: 음성은 카메라마다 하나라, 한 카메라에 위 이벤트를 둘 이상 켜면 같은 음성이 납니다. 그런 카메라가 생기면 이벤트별 음성으로.
# 스피커(Inter-M IP-1015HS)에는 계정·교환기 없이 SIP 전화를 직접 걸어(sip:<주소>) 음성을 G.711(PCMU) RTP로 보냅니다.
# 스피커 SIP 계정을 가려야 하면 ip_speaker를 "97@172.16.45.97"처럼 적습니다.
SITE_SOUND_NONE = "none"
SITE_SOUND_DIR = os.path.join(PROJECT_ROOT, "sounds")   # 경고 음성 파일 폴더(깃에 같이 올라감)
SITE_SOUND_MAX_SEC = 60.0     # 방송 한 번(반복 포함)의 최대 길이(초). 더 길면 여기서 끊습니다.
SITE_SOUND_REPEAT = 3         # 방송 한 번에 음성을 이만큼 이어서 틉니다(12/01 사용자: 모든 알람 3번씩). 전화는 한 통
SITE_SOUND_BY_CAM = {}        # {str(cctv_id): (스피커 주소, 음성 파일)} — Camera가 설정을 읽을 때마다 채웁니다(방송 안 하면 None).
SITE_SOUND_BUSY = {}          # {스피커 주소: 지금 트는 음성 파일(첫 방송을 고르는 중이면 None)} — 방송 중인 스피커
# 스피커 대기열. 방송 중에 난 이벤트는 버리지 않고 여기 두었다가 앞 방송이 끝나면
# 냅니다. {스피커 주소: [(우선순위, 들어온 시각, 음성, tag, record)]}. 우선순위 0을 1(SITE_SOUND_LOW_PRIORITY)보다 먼저, 같으면 먼저 온 것.
# 같은 음성이 이미 나가는 중이거나 대기 중이면 한 번만 냅니다.
SITE_SOUND_PENDING = {}
SITE_SOUND_LOW_PRIORITY = ()
SITE_SOUND_GATHER_SEC = 0.5     # 첫 방송이 낮은 우선순위뿐이면 이만큼 기다려, 같이 난 높은 우선순위부터 냅니다
SITE_SOUND_MAX_WAIT_SEC = 60.0  # 앞 방송을 이보다 오래 기다린 방송은 늦은 알람이라 내지 않습니다
SITE_SOUND_LOCK = threading.Lock()
# 판정 순간에 방송하는 이벤트.
SITE_SOUND_DETECT_EVENTS = (YT_HEAD_CRUSH_EVENT, YT_ZONE_PERSON_EVENT)
# 이벤트별 음성(12/01): 한 카메라에 이벤트를 둘 이상 켜면 음성을 나눠야 해서, 카메라 설정 sound_by_event
# {"이벤트": "음성 파일"}에 적은 이벤트는 그 음성을 냅니다(적지 않은 이벤트는 sound). {str(cctv_id): {이벤트: 절대 경로}}
SITE_SOUND_EVENT_BY_CAM = {}
SIP_COMPACT_HEADERS = {"v": "via", "f": "from", "t": "to", "i": "call-id", "m": "contact", "l": "content-length",
                       "c": "content-type"}
# GUI 표출(11/30): 스피커(SIP) 알람의 마지막 상태. 요청 → 성공 응답(또는 실패)까지 바뀝니다.
# {("sip", 스피커 주소): (글자, "wait"·"ok"·"fail", time.monotonic())}. 글꼴이 한글을 못 그려 영어로 씁니다.
SPEAKER_HUD = {}
SPEAKER_HUD_SEC = 10.0   # 마지막 상태를 화면에 두는 시간(초)


def speaker_hud(key, text, state):
    SPEAKER_HUD[key] = (text, state, time.monotonic())


def wizard_site_sound(events, old_conf):
    """마법사가 cameras.json에 적을 speaker_enable·ip_speaker·sound: 방송하는 이벤트(과속, SITE_SOUND_DETECT_EVENTS)를
    고른 카메라에 묻지 않고 false·"none"·"none"으로 적어 둡니다(사람이 나중에 채움). 전에 적어 둔 값은 그대로 둡니다."""
    if not any(name in events for name in (SPEEDING_EVENT, *SITE_SOUND_DETECT_EVENTS)):
        return {}
    old_conf = old_conf or {}
    out = {"speaker_enable": old_conf.get("speaker_enable") is True,
           **{key: old_conf.get(key) or SITE_SOUND_NONE for key in ("ip_speaker", "sound")}}
    by_event = old_conf.get("sound_by_event")
    if isinstance(by_event, dict):
        kept = {name: v for name, v in by_event.items() if name in events}
        if kept:
            out["sound_by_event"] = kept   # 이벤트별 음성(사람이 적은 값)은 고른 이벤트 것만 그대로 둡니다
    return out


def site_sound_conf(conf):
    """카메라 설정의 ip_speaker·sound → (스피커 주소, 음성 파일 절대 경로). speaker_enable이 true가 아니거나, 주소가 없거나
    "none"이면 None(방송 안 함). 공통 sound가 없거나 "none"이어도 sound_by_event에 음성이 있으면 (주소, "")로 두고
    그 이벤트만 방송합니다(play_site_sound)."""
    if (conf or {}).get("speaker_enable") is not True:
        return None
    speaker, sound = (str(conf.get(key) or "").strip() for key in ("ip_speaker", "sound"))
    if not speaker or speaker.lower() == SITE_SOUND_NONE:
        return None
    if not sound or sound.lower() == SITE_SOUND_NONE:
        return (speaker, "") if site_sound_event_conf(conf) else None
    return speaker, sound if os.path.isabs(sound) else os.path.join(SITE_SOUND_DIR, sound)


def site_sound_event_conf(conf):
    """카메라 설정 sound_by_event {이벤트: 음성 파일} → {이벤트: 절대 경로}("none"·빈 값은 뺌)."""
    out = {}
    table = (conf or {}).get("sound_by_event")
    if not isinstance(table, dict):
        if table:
            logger.warning(f"[SITE SOUND] sound_by_event는 이벤트: 음성 파일 모양(dict)이어야 해서 무시합니다: {table!r}")
        return out
    for event, sound in table.items():
        sound = str(sound or "").strip()
        if sound and sound.lower() != SITE_SOUND_NONE:
            out[str(event)] = sound if os.path.isabs(sound) else os.path.join(SITE_SOUND_DIR, sound)
    return out


def sip_parse(data):
    """SIP 메시지 → (첫 줄, {소문자 헤더 이름: 값}, 본문). 줄임 헤더 이름(v·f·t·i·m·l·c)은 긴 이름으로 바꿉니다."""
    head, _, body = data.decode("utf-8", "replace").partition("\r\n\r\n")
    lines = head.split("\r\n")
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(":")
        name = name.strip().lower()
        headers.setdefault(SIP_COMPACT_HEADERS.get(name, name), value.strip())
    return lines[0], headers, body


def site_sound_call(speaker, sound, tag, connect_timeout=2.0):
    """스피커에 SIP 전화를 걸어 음성 파일을 SITE_SOUND_REPEAT번 이어서 틀고 끊습니다. 방송을 끝까지 보냈으면 True.
    connect_timeout(성공 응답 200 OK를 기다리는 시간, 현장 요구 2초, 11/30)이 지나면 세션을 끝냅니다(CANCEL, 늦게 온 200 OK는 ACK·BYE)."""
    hud = ("sip", speaker)
    target = speaker[4:] if speaker.lower().startswith("sip:") else speaker
    host, _, port = target.rsplit("@", 1)[-1].partition(":")
    uri = f"sip:{target}"
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    player = None
    try:
        sock.connect((host, int(port or 5060)))
        local_ip, local_port = sock.getsockname()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.bind((local_ip, 0))
            rtp_port = probe.getsockname()[1]          # ffmpeg이 RTP를 내보낼 우리 쪽 포트
        call_id, from_tag = os.urandom(12).hex(), os.urandom(4).hex()
        from_header = f"<sip:pctc@{local_ip}>;tag={from_tag}"

        def request(method, cseq, request_uri, to_header, branch, body=""):
            lines = [f"{method} {request_uri} SIP/2.0",
                     f"Via: SIP/2.0/UDP {local_ip}:{local_port};branch=z9hG4bK{branch};rport",
                     "Max-Forwards: 70", f"From: {from_header}", f"To: {to_header}", f"Call-ID: {call_id}",
                     f"CSeq: {cseq} {method}", f"Contact: <sip:pctc@{local_ip}:{local_port}>", "User-Agent: pctc"]
            if body:
                lines.append("Content-Type: application/sdp")
            lines.append(f"Content-Length: {len(body.encode())}")
            sock.send(("\r\n".join(lines) + "\r\n\r\n" + body).encode())

        session = int(time.time())
        sdp = "\r\n".join(["v=0", f"o=pctc {session} {session} IN IP4 {local_ip}", "s=pctc", f"c=IN IP4 {local_ip}", "t=0 0",
                           f"m=audio {rtp_port} RTP/AVP 0", "a=rtpmap:0 PCMU/8000", "a=ptime:20"]) + "\r\n"
        invite_branch = os.urandom(6).hex()
        request("INVITE", 1, uri, f"<{uri}>", invite_branch, sdp)
        started = time.monotonic()
        logger.info(f"[SITE SOUND] 요청 보냄(INVITE {uri}, 성공 응답 {connect_timeout:g}초까지 기다림). {tag}")
        speaker_hud(hud, f"SPK {host} REQ", "wait")

        # 1. 스피커가 받을 때까지(200 OK). 응답이 전혀 없으면 INVITE를 다시 보냅니다.
        deadline, resend_at, resend_gap, answered = started + connect_timeout, started + 0.5, 0.5, False
        status, headers, body = 0, {}, ""
        while time.monotonic() < deadline:
            sock.settimeout(max(0.05, min(resend_at, deadline) - time.monotonic()))
            try:
                first, headers, body = sip_parse(sock.recv(8192))
            except socket.timeout:
                if not answered and time.monotonic() >= resend_at:
                    request("INVITE", 1, uri, f"<{uri}>", invite_branch, sdp)
                    resend_gap = min(resend_gap * 2, 4.0)
                    resend_at = time.monotonic() + resend_gap
                continue
            if not first.startswith("SIP/2.0 ") or " INVITE" not in headers.get("cseq", ""):
                continue
            answered, resend_at = True, deadline
            status = int(first.split()[1])
            logger.info(f"[SITE SOUND] 응답 {first[8:]} ({time.monotonic() - started:.2f}초). {tag}")
            if status >= 200:
                break
        if status < 200:
            if answered:
                request("CANCEL", 1, uri, f"<{uri}>", invite_branch)
            logger.warning(f"[SITE SOUND] {connect_timeout:g}초 안에 성공 응답이 없어 세션을 끝냅니다"
                           f"({'울리기만 함, CANCEL' if answered else '응답 없음'}). {tag}")
            speaker_hud(hud, f"SPK {host} FAIL NO ANSWER {connect_timeout:g}s", "fail")
            # 끝낸 뒤 늦게 온 INVITE 응답: 200 OK면 ACK·BYE로 끊고(스피커가 통화를 붙잡지 않게), 487 등은 ACK만 합니다.
            end = time.monotonic() + 1.0
            while time.monotonic() < end:
                sock.settimeout(max(0.05, end - time.monotonic()))
                try:
                    first, headers, _ = sip_parse(sock.recv(8192))
                except socket.timeout:
                    break
                if not first.startswith("SIP/2.0 ") or " INVITE" not in headers.get("cseq", "") or int(first.split()[1]) < 200:
                    continue
                to_header = headers.get("to", f"<{uri}>")
                if int(first.split()[1]) < 300:
                    contact = re.search(r"<([^>]+)>", headers.get("contact", ""))
                    dialog_uri = contact.group(1) if contact else uri
                    request("ACK", 1, dialog_uri, to_header, os.urandom(6).hex())
                    request("BYE", 2, dialog_uri, to_header, os.urandom(6).hex())
                else:
                    request("ACK", 1, uri, to_header, invite_branch)
                logger.info(f"[SITE SOUND] 끝낸 뒤 온 응답 {first[8:]}에 {'ACK·BYE' if int(first.split()[1]) < 300 else 'ACK'}"
                            f"로 답함. {tag}")
                break
            return False
        if status >= 300:
            request("ACK", 1, uri, headers.get("to", f"<{uri}>"), invite_branch)
            logger.warning(f"[SITE SOUND] 스피커가 전화를 거절했습니다(SIP {status}). {tag}")
            speaker_hud(hud, f"SPK {host} FAIL SIP {status}", "fail")
            return False
        logger.info(f"[SITE SOUND] 성공 응답 받음(200 OK, {time.monotonic() - started:.2f}초) → 음성 보냄. {tag}")
        speaker_hud(hud, f"SPK {host} OK {time.monotonic() - started:.2f}s PLAY", "ok")
        to_header = headers.get("to", f"<{uri}>")
        contact = re.search(r"<([^>]+)>", headers.get("contact", ""))
        dialog_uri = contact.group(1) if contact else uri
        ack_branch = os.urandom(6).hex()
        request("ACK", 1, dialog_uri, to_header, ack_branch)
        audio = re.search(r"^m=audio (\d+) ", body, re.M)
        address = re.search(r"^c=IN IP4 (\S+)", body, re.M)
        if not audio:
            request("BYE", 2, dialog_uri, to_header, os.urandom(6).hex())
            logger.warning(f"[SITE SOUND] 스피커 응답에 음성 포트가 없어 끊습니다. {tag}")
            return False

        # 2. 음성 파일을 G.711(PCMU) 20ms RTP로 실시간 속도에 맞춰 보냅니다.
        player = subprocess.Popen(
            ["ffmpeg", "-nostdin", "-loglevel", "error", "-re", "-stream_loop", str(max(0, SITE_SOUND_REPEAT - 1)),
             "-i", sound, "-vn", "-t", str(SITE_SOUND_MAX_SEC),
             "-af", "aresample=8000,asetnsamples=n=160:p=0", "-ac", "1", "-c:a", "pcm_mulaw", "-f", "rtp",
             f"rtp://{address.group(1) if address else host}:{audio.group(1)}?localrtpport={rtp_port}&pkt_size=172"],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        hung_up = False
        sock.settimeout(0.2)
        while player.poll() is None:
            try:
                first, headers, _ = sip_parse(sock.recv(8192))
            except socket.timeout:
                continue
            if first.startswith("SIP/2.0 200") and " INVITE" in headers.get("cseq", ""):
                request("ACK", 1, dialog_uri, to_header, ack_branch)      # 200 OK가 다시 왔으면 ACK를 다시 보냄
            elif first.startswith("BYE "):
                # 스피커가 먼저 끊음(최대 통화 시간 등): 200 OK로 답하고 보내기를 멈춥니다.
                reply = ["SIP/2.0 200 OK"] + [f"{name}: {headers[key]}" for name, key in
                                              (("Via", "via"), ("From", "from"), ("To", "to"), ("Call-ID", "call-id"),
                                               ("CSeq", "cseq")) if key in headers] + ["Content-Length: 0"]
                sock.send(("\r\n".join(reply) + "\r\n\r\n").encode())
                hung_up = True
                player.terminate()
        error = (player.stderr.read() or b"").decode("utf-8", "replace").strip()
        code = player.wait()
        if not hung_up:
            time.sleep(0.3)   # 마지막 소리가 스피커에서 다 나오게 잠깐 두고 끊습니다.
            request("BYE", 2, dialog_uri, to_header, os.urandom(6).hex())
            sock.settimeout(1.0)
            try:
                logger.info(f"[SITE SOUND] 끊음(BYE → {sip_parse(sock.recv(8192))[0][8:]}). {tag}")
            except socket.timeout:
                logger.info(f"[SITE SOUND] 끊음(BYE, 1초 안에 응답 없음). {tag}")
        if hung_up or code != 0:
            logger.warning(f"[SITE SOUND] 방송이 중간에 끝났습니다({'스피커가 끊음' if hung_up else f'ffmpeg {code}: {error[-300:]}'}). {tag}")
            return False
        return True
    except Exception as error:
        logger.warning(f"[SITE SOUND] 방송 실패: {error}. {tag}")
        return False
    finally:
        if player is not None and player.poll() is None:
            player.kill()
        sock.close()


def _site_sound_play(speaker, sound, tag, record):
    """음성 하나를 방송하고 결과를 화면 상태 줄·감사 기록에 남깁니다."""
    started = time.monotonic()
    hud = ("sip", speaker)
    try:
        ok = site_sound_call(speaker, sound, tag)
        elapsed = {"elapsed_ms": round((time.monotonic() - started) * 1000)}
        if ok:
            logger.info(f"[SITE SOUND] 방송 끝({time.monotonic() - started:.1f}초). {tag}")
            speaker_hud(hud, f"SPK {speaker} DONE {time.monotonic() - started:.1f}s", "ok")
        elif SPEAKER_HUD.get(hud, (None, None))[1] != "fail":
            speaker_hud(hud, f"SPK {speaker} FAIL", "fail")   # 이유는 위 [SITE SOUND] 로그
        # 실패 이유는 화면 상태 줄과 같은 짧은 글(NO ANSWER 2s, SIP 486 …)
        reason = None if ok else SPEAKER_HUD.get(hud, ("",))[0].partition(" FAIL")[2].strip() or "failed"
        append_event_audit_record(record, stage="site_sound", status="ok" if ok else "failed",
                                  extra=dict(elapsed, reason=reason))
    except Exception as error:
        logger.warning(f"[SITE SOUND] 방송 처리 실패: {error}. {tag}")


def _site_sound_worker(speaker):
    """이 스피커 대기열을 우선순위 순서로 하나씩 방송하고, 비면 스피커를 놓습니다."""
    gather = True
    while True:
        with SITE_SOUND_LOCK:
            queue = SITE_SOUND_PENDING.get(speaker) or []
            wait = gather and bool(queue) and all(item[0] for item in queue)
        if wait:
            time.sleep(SITE_SOUND_GATHER_SEC)
        gather = False
        with SITE_SOUND_LOCK:
            queue = SITE_SOUND_PENDING.get(speaker) or []
            if not queue:
                SITE_SOUND_PENDING.pop(speaker, None)
                SITE_SOUND_BUSY.pop(speaker, None)
                return
            queue.sort(key=lambda item: item[:2])
            _, queued_at, sound, tag, record = queue.pop(0)
            SITE_SOUND_BUSY[speaker] = sound
        waited = time.monotonic() - queued_at
        if waited > SITE_SOUND_MAX_WAIT_SEC:
            logger.info(f"[SITE SOUND] 앞 방송을 {waited:.0f}초 기다려 늦은 알람이라 내지 않습니다. {tag}")
            append_event_audit_record(record, stage="site_sound", status="skipped", extra={"reason": "stale"})
            continue
        if waited > 1.0:
            logger.info(f"[SITE SOUND] 앞 방송이 끝나 이어서 냅니다({waited:.1f}초 기다림). {tag}")
        _site_sound_play(speaker, sound, tag, record)


def play_site_sound(cctv_id, event_id, event_name=None):
    """이 카메라에 현장 스피커 방송이 설정돼 있으면(ip_speaker·sound) 별도 스레드로 음성을 냅니다(부른 쪽을 붙잡지 않음).
    헤드압착은 판정 순간(Camera 이벤트 처리), 과속은 사진이 관제로 전송됐을 때(_send_event_image_task) 부릅니다.
    event_name이 카메라 설정 sound_by_event에 있으면 그 음성을 냅니다(SITE_SOUND_EVENT_BY_CAM).
    방송 중이면 대기열에 넣어 앞 방송 뒤에 냅니다(_site_sound_worker).
    방송을 시작했거나 대기열에 넣었으면 True. 설정이 없으면 아무것도 하지 않고, 방송하지 않는 이유가 있으면 로그만 남깁니다."""
    conf = SITE_SOUND_BY_CAM.get(str(cctv_id))
    record = {"event_id": event_id, "cctv_id": cctv_id}
    if not conf:
        append_event_audit_record(record, stage="site_sound", status="skipped", extra={"reason": "not_configured"})
        return False
    speaker, sound = conf
    sound = (SITE_SOUND_EVENT_BY_CAM.get(str(cctv_id)) or {}).get(event_name, sound)
    if not sound:
        append_event_audit_record(record, stage="site_sound", status="skipped", extra={"reason": "no_sound_for_event"})
        return False
    record.update(speaker=speaker, sound=os.path.basename(sound))
    tag = f"event_id={event_id} cam={cctv_id} speaker={speaker} sound={os.path.basename(sound)}"
    reason, start, waiting = None, False, 0
    if not os.path.isfile(sound):
        reason = f"음성 파일 없음({sound})"
    else:
        with SITE_SOUND_LOCK:
            queue = SITE_SOUND_PENDING.setdefault(speaker, [])
            if SITE_SOUND_BUSY.get(speaker) == sound or any(item[2] == sound for item in queue):
                reason = "같은 음성이 이미 나가는 중이거나 대기 중"
            else:
                queue.append((1 if event_name in SITE_SOUND_LOW_PRIORITY else 0, time.monotonic(), sound, tag, record))
                waiting = len(queue)
                start = speaker not in SITE_SOUND_BUSY
                if start:
                    SITE_SOUND_BUSY[speaker] = None
    if reason:
        logger.info(f"[SITE SOUND] 방송하지 않습니다({reason}). {tag}")
        append_event_audit_record(record, stage="site_sound", status="skipped",
                                  extra={"reason": "same_sound" if "같은 음성" in reason else "sound_file_missing"})
        return False
    if start:
        logger.info(f"[SITE SOUND] 방송 시작. {tag}")
        threading.Thread(target=_site_sound_worker, args=(speaker,), daemon=True, name="site-sound").start()
    else:
        logger.info(f"[SITE SOUND] 앞 방송 뒤에 냅니다(대기 {waiting}건). {tag}")
    return True


def _send_receiver_file(file_path, file_field, config_key, event_meta, extra_fields=None):
    """녹화/저장이 완료된 파일만 보내고 HTTP 및 업무 처리 결과를 함께 확인합니다."""
    config = SYS_CFG[config_key]
    event_id = event_meta.get("event_id", "-")
    audit = dict(event_meta, **{file_field + "_path": str(file_path)})
    stage = "api_send" if file_field == "image" else "video_api_send"
    reason = None
    if not receiver_send_enabled(event_meta.get("cctv_id")):
        reason = "receiver_disabled_or_camera_excluded"
    elif not receiver_event_send_allowed(event_meta.get("cctv_id"), event_meta.get("event_name")):
        reason = "event_disabled_in_config"  # cameras.json에서 끈 이벤트: 전송만 막음(판정·저장은 했음)
    elif not receiver_url(config_key):
        reason = "missing_url"
    elif not event_meta.get("crane_id") or not event_meta.get("collected_at"):
        reason = "missing_event_identity"
    elif event_meta.get("api_event_type") is None:
        reason = "unknown_event_type"
    elif receiver_event_off_hours(event_meta.get("cctv_id"), event_meta.get("event_name"),
                                  datetime.datetime.fromisoformat(str(event_meta["collected_at"]))):
        reason = "event_off_hours"  # cameras.json receiver_event_off_hours 시간대에 난 이벤트: 전송만 막음(판정·저장은 했음)
    if reason:
        logger.info("[API SKIP] event_id=%s kind=%s reason=%s", event_id, file_field, reason)
        append_event_audit_record(audit, stage=stage, status="skipped", extra={"reason": reason})
        return False
    try:
        data = {"craneId": str(event_meta["crane_id"]), "cctvId": int(event_meta["cctv_id"]),
                "cctvServerId": str(SYS_CFG["cctv_server_id"]),
                "eventType": int(event_meta["api_event_type"]), "collectedAt": event_meta["collected_at"]}
        if data["cctvId"] < 1 or data["eventType"] < 1:
            raise ValueError("cctvId and eventType must be positive integers")
        data.update(extra_fields or {})
        if not os.path.isfile(file_path) or os.path.getsize(file_path) == 0:
            raise ValueError(f"{file_field} file is missing or empty")
        started = time.monotonic()
        mime = "image/jpeg" if file_field == "image" else "video/mp4"
        with open(file_path, "rb") as handle:
            response = requests.post(
                receiver_url(config_key), data=data, files={file_field: (os.path.basename(file_path), handle, mime)},
                verify=config["verify_tls"], timeout=config.get("timeout_sec", 10),
            )
        success = receiver_response_ok(response)
        try:
            payload = response.json()
        except ValueError:
            payload = {"message": response.text[:1000]}
        details = {"status_code": response.status_code, "elapsed_ms": round((time.monotonic() - started) * 1000),
                   "response": payload}
        append_event_audit_record(audit, stage=stage, status="ok" if success else "failed", extra=details)
        record_api_send_state(success, event_id)
        log = logger.info if success else logger.error
        log("[API SEND %s] kind=%s event_id=%s crane=%s cam=%s eventType=%s collectedAt=%s HTTP=%s response=%s",
            "OK" if success else "FAIL", file_field, event_id, data["craneId"], data["cctvId"],
            data["eventType"], data["collectedAt"], response.status_code, str(payload)[:1000])
        return success
    except Exception as error:
        logger.error("[API SEND FAIL] kind=%s event_id=%s error=%s", file_field, event_id, error)
        append_event_audit_record(audit, stage=stage, status="failed", extra={"reason": str(error)})
        record_api_send_state(False, event_id)
        return False


def send_event_image_to_receiver(image_path, event_name, crane_id, cctv_id, bboxes,
                                 img_width=None, img_height=None, event_id=None, api_event_type=None,
                                 event_ts=None):
    meta = {"event_id": event_id or "-", "event_name": event_name, "crane_id": crane_id, "cctv_id": cctv_id,
            "api_event_type": receiver_event_type(event_name, api_event_type),
            "collected_at": receiver_collected_at(event_ts) if event_ts else None}
    extra = {"detectedObjects": json.dumps(to_json_safe(bboxes or []), ensure_ascii=False)}
    if img_width is not None:
        extra["imageWidth"] = int(img_width)
    if img_height is not None:
        extra["imageHeight"] = int(img_height)
    return _send_receiver_file(image_path, "image", "event_api", meta, extra)


# 이벤트 영상 동시 변환 수(video_record.max_parallel). 카메라 여러 대가 같은 순간 이벤트를 내도
# 변환이 한꺼번에 몰려 판정·추론과 CPU를 다투지 않게 줄을 세웁니다.
_ENCODE_SLOTS = threading.BoundedSemaphore(max(1, int(SYS_CFG["video_record"]["max_parallel"])))


def transcode_to_h264(src, dst, fps=None, vf="pad=ceil(iw/2)*2:ceil(ih/2)*2"):
    """관제 영상은 H.264로 보냅니다(API 담당자 요청). OpenCV는 H.264로 바로 못 써서(avc1 실패)
    mp4v로 쓴 녹화 파일을 FFmpeg libx264로 바꿉니다. 브라우저에서 바로 재생되게 yuv420p·앞쪽 moov(+faststart),
    홀수 크기는 짝수로 채웁니다. fps를 주면 저장된 시각 대신 초당 fps장 간격으로 다시 매겨(입력 -r)
    재생 시간을 실제 녹화 시간에 맞춥니다. 실패하면 False(호출한 쪽이 mp4v 그대로 보냄).
    설정은 video_record: preset·crf, 변환은 max_parallel개씩만(스레드 1, nice 10), 복잡한 화면은 max_kbps로 비트레이트를
    막아 관제 업로드 한도를 넘지 않게 합니다."""
    cfg = SYS_CFG["video_record"]
    cmd = (["nice", "-n", "10"] if shutil.which("nice") else []) + [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", "-y"]
    if fps:
        cmd += ["-r", f"{float(fps):.3f}"]
    max_kbps = int(float(cfg["max_kbps"] or 0))
    rate_cap = ["-maxrate", f"{max_kbps}k", "-bufsize", f"{2 * max_kbps}k"] if max_kbps > 0 else []
    cmd += ["-i", src, "-vf", vf, "-c:v", "libx264",
            "-preset", str(cfg["preset"]), "-crf", str(cfg["crf"]), *rate_cap,
            "-pix_fmt", "yuv420p", "-movflags", "+faststart", "-an", "-threads", "1", dst]
    try:
        with _ENCODE_SLOTS:
            result = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    text=True, timeout=120)
    except Exception as e:
        logger.warning(f"[VIDEO] H.264 변환 실패({os.path.basename(src)}): {e}")
        return False
    if result.returncode != 0 or not os.path.isfile(dst) or os.path.getsize(dst) == 0:
        err = (result.stderr or "").strip()[-300:]
        logger.warning(f"[VIDEO] H.264 변환 실패({os.path.basename(src)}) rc={result.returncode}: {err}")
        return False
    return True


# ----------------------------------------------------------------------------
# 보정(rectify, 11/28 1단계): 카메라 설정 rectify(cameras.json, 코드 기본값 없음)
#   {"ref_w": 720, "ref_h": 1280, "H": [9개, 행 우선], "send": false}
# H는 ref_w×ref_h 원본 화면 좌표 → 같은 크기 보정 화면(바닥 차선이 세로, 가로선이 가로) 좌표입니다. 판정·검출은 늘 원본으로
# 하고, 증거 사진·영상을 보정본(<이름>_rect.jpg·.mp4)으로 한 벌 더 남깁니다. send true(2단계)면 관제에 보정 사진·영상·
# 보정 좌표를 보냅니다.
# ----------------------------------------------------------------------------
RECTIFY_FILL = (40, 40, 40)   # 보정 화면에서 원본이 없는 곳


def rectify_matrix(cfg, width, height):
    """width×height 화면용 보정 행렬 H_f = S·H·S⁻¹, S = diag(width/ref_w, height/ref_h, 1). cfg가 없으면 None.
    cfg는 카메라 설정 rectify 또는 이벤트 meta의 rectify(ref_w·ref_h = 그 사진 크기, H = 그 크기용 H_f)입니다."""
    if not cfg:
        return None
    S = np.diag([width / float(cfg["ref_w"]), height / float(cfg["ref_h"]), 1.0])
    return S @ np.asarray(cfg["H"], dtype=float).reshape(3, 3) @ np.linalg.inv(S)


def rectify_box(Hf, box, width, height):
    """상자 [x1, y1, x2, y2]의 네 꼭짓점을 H_f로 옮긴 뒤 감싸는 상자(화면 안으로 자름)."""
    x1, y1, x2, y2 = [float(v) for v in box[:4]]
    pts = cv2.perspectiveTransform(np.array([[[x1, y1], [x2, y1], [x2, y2], [x1, y2]]], dtype=float), Hf)[0]
    xs, ys = np.clip(pts[:, 0], 0, width - 1), np.clip(pts[:, 1], 0, height - 1)
    return [int(round(xs.min())), int(round(ys.min())), int(round(xs.max())), int(round(ys.max()))]


def rectify_image(img, Hf):
    return cv2.warpPerspective(img, Hf, (img.shape[1], img.shape[0]), borderMode=cv2.BORDER_CONSTANT,
                               borderValue=RECTIFY_FILL)


def rect_path(path):
    """보정본 파일 이름: <이름>_rect.<확장자>"""
    stem, ext = os.path.splitext(path)
    return f"{stem}_rect{ext}"


def rectify_video(src, dst, Hf, size, fps=None):
    """녹화 원본(src, H.264로 바꾸는 것과 같은 mp4v)을 보정 영상(dst, H.264)으로 한 번 더 인코딩합니다(transcode_to_h264와
    같은 변환 줄·nice·스레드 1). FFmpeg perspective는 원본 밖을 가장자리 색으로 늘려 채우므로, 어두운 테두리 1px을 붙여 돌린 뒤
    잘라 사진(warpPerspective)과 같은 색으로 채웁니다. 네 점(왼위·오위·왼아래·오아래)은 보정 화면 모서리(테두리 밖 1px)를
    H_f⁻¹로 원본에 옮긴 것입니다(sense=source). 실패하면 False(원본 영상만 남음)."""
    w, h = int(size[0]), int(size[1])
    inv = np.linalg.inv(Hf)
    quad = []
    for x, y in ((-1, -1), (w + 1, -1), (-1, h + 1), (w + 1, h + 1)):
        p = inv @ [x, y, 1.0]
        quad += [p[0] / p[2] + 1, p[1] / p[2] + 1]
    vf = (f"pad=iw+2:ih+2:1:1:color=0x282828,perspective={':'.join(f'{v:.3f}' for v in quad)}:sense=source,"
          f"crop={w}:{h}:1:1,pad=ceil(iw/2)*2:ceil(ih/2)*2")
    return transcode_to_h264(src, dst, fps, vf=vf)


def send_event_video_to_receiver(video_path, event_meta, width, height, frame_count, fps, codec="h264"):
    # derationMs는 Receiver OpenAPI의 실제 필드명입니다. codec은 실제 파일 코덱(h264, 변환 실패 때만 mp4v)입니다.
    extra = {"videoWidth": width, "videoHeight": height,
             "derationMs": round(frame_count / max(float(fps), 0.1) * 1000), "codec": codec}
    return _send_receiver_file(video_path, "video", "video_api", event_meta, extra)


def _draw_event_api_image(frame, event_type, bbox, tid, objects_meta=None):
    """관제로 보낼 사진: 객체 상자를 빨간색으로 그리고 라벨은 이벤트 이름만 적습니다(고객사 요청).
    이벤트 대상(tid)은 가는 선, 같이 찍힌 객체는 굵은 선입니다."""
    api_img = frame.copy()
    for obj in objects_meta or [{'box': bbox, 'tid': tid}]:
        x1, y1, x2, y2 = int_box(obj.get('box', bbox))
        is_target = tid is not None and obj.get('tid') is not None and int(obj['tid']) == int(tid)
        cv2.rectangle(api_img, (x1, y1), (x2, y2), (0, 0, 255), 1 if is_target else 2)
        cv2.putText(api_img, str(event_type), (x1, max(20, y1 - 8)), cv2.FONT_HERSHEY_SIMPLEX, 0.55, (0, 0, 255), 2,
                    cv2.LINE_AA)
    return api_img


def _write_image_file(path, image, label="image", event_id="-"):
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        ok = cv2.imwrite(path, image)
        if not ok:
            logger.error(f"[EVIDENCE SAVE FAIL] event_id={event_id or '-'} label={label} path={path} reason=cv2.imwrite_false")
            return False
        logger.debug(f"[EVIDENCE SAVE OK] event_id={event_id or '-'} label={label} path={path}")
        return True
    except Exception as e:
        logger.error(f"[EVIDENCE SAVE FAIL] event_id={event_id or '-'} label={label} path={path} | {e}")
        return False

def submit_event_send(fn, *args):
    """관제 전송을 EVENT_SEND_POOL에 예약합니다. 관제가 오래 막혀 EVENT_SEND_MAX_PENDING건 넘게 밀리면 보내지 않고
    경고만 남깁니다(사진·영상 파일은 단말에 저장되어 있음)."""
    if EVENT_SEND_POOL._work_queue.qsize() > EVENT_SEND_MAX_PENDING:
        logger.warning(f"[SEND] 관제 전송이 {EVENT_SEND_MAX_PENDING}건 넘게 밀려 이번 전송을 건너뜁니다: {getattr(fn, '__name__', fn)}")
        return None
    return EVENT_SEND_POOL.submit(fn, *args)


def _save_and_send_task(img, img_path, api_img, api_img_path, api_params):
    """사진 저장 일꾼(IMAGE_SAVER_POOL): 사진 두 장을 파일로 쓰고, 관제 전송은 파일 경로만 넘겨 EVENT_SEND_POOL에 맡깁니다
    (관제가 느려도 저장이 밀리지 않고, 전송 줄이 화면을 붙잡지 않음)."""
    event_id = api_params['event_id']
    audit_base = {
        "event_id": event_id,
        "ts": api_params['event_ts'],
        "event_name": api_params['event_name'],
        "crane_id": api_params['crane_id'],
        "cctv_id": api_params['cctv_id'],
        "ip": api_params['ip'],
        "image_path": img_path,
        "api_img_path": api_img_path
    }
    for path, image, label in ((img_path, img, "event_image"), (api_img_path, api_img, "api_image")):
        ok = _write_image_file(path, image, label=label, event_id=event_id)
        append_event_audit_record(audit_base, stage=f"{label}_saved", status="ok" if ok else "failed",
                                  extra={"saved_path" if ok else "failed_path": path})
        if not ok:
            return
    rect = api_params.get('rect')
    if rect is not None:
        # 보정 사진(가린 사진을 보정): 증거 사진 보정본과, 보정 좌표로 상자를 다시 그린 관제 사진 보정본. 실패하면 원본만.
        try:
            warped = rectify_image(img, rect["Hf"])
            rect_api = _draw_event_api_image(warped, api_params['event_name'], rect["bbox"], rect["tid"], rect["bboxes"])
            for path, image, label in ((rect_path(img_path), warped, "event_image_rect"),
                                       (rect_path(api_img_path), rect_api, "api_image_rect")):
                if not _write_image_file(path, image, label=label, event_id=event_id):
                    raise OSError(f"저장 실패 {path}")
        except Exception as e:
            logger.warning(f"[RECTIFY] 보정 사진을 못 만들어 원본만 남깁니다 event_id={event_id}: {e}")
            rect = None
    if rect is not None and rect["send"]:
        # 보정 2단계: 관제에 보정 사진과 보정 좌표를 보냅니다(사진 크기는 원본과 같음).
        api_img_path = rect_path(api_img_path)
        api_params = dict(api_params, bboxes=rect["bboxes"])
    elif rect is not None:
        logger.info(f"[RECTIFY] send false(1단계)라 관제에는 원본을 보냅니다. 보냈다면: 사진 {rect_path(api_img_path)}, "
                    f"상자 {len(rect['bboxes'])}개, {rect['ref_w']}x{rect['ref_h']} event_id={event_id}")
    plate_future = api_params.get('plate_future')
    if api_params['event_name'] == SPEEDING_EVENT and plate_future is None:
        # 번호판을 읽지 않는 과속 이벤트(원본 추출 꺼짐): 차량번호가 없어 관제로 보내지 않음
        RECEIVER_SKIPPED_EVENTS.append(str(event_id))
        logger.info(f"[SPEEDING API] 차량번호가 없어(번호판 읽기 안 함) 관제로 보내지 않습니다(사진·영상). event_id={event_id}")
        append_event_audit_record(audit_base, stage="api_send", status="skipped", extra={"reason": "plate_not_read"})
        return
    if plate_future is not None:
        # 과속: 번호판(원본 추출·PLR, 보통 이벤트 5~15초 뒤)을 읽은 뒤 보냅니다. 전송 일꾼을 붙잡지 않게 결과가 나오면
        # 예약하고, 차량번호가 없으면(못 찾음, api_wait_sec 안에 못 읽음) 보내지 않습니다.
        wait = float(SYS_CFG["event_config"][SPEEDING_EVENT].get("api_wait_sec", 120.0))
        timer = threading.Timer(wait, resolve_plate_future, args=(event_id, None))
        timer.daemon = True
        timer.start()

        def send(done):
            timer.cancel()
            final = done.result()
            reason = plate_number_missing_reason(final)
            if reason:
                # 차량번호 없음(번호판 못 찾음·읽기 시간초과) 또는 차량 상자 없는 과속(ghost·excluded):
                # 관제로 보내지 않고 로그만(영상도 _queue_video_upload에서 뺌)
                RECEIVER_SKIPPED_EVENTS.append(str(event_id))
                no_vehicle = reason in NO_VEHICLE_STATUS.values()
                logger.info(f"[SPEEDING API] {'차량 상자가 없어' if no_vehicle else '차량번호가 없어'}({reason}) 관제로 보내지 "
                            f"않습니다(사진·영상). event_id={event_id}")
                append_event_audit_record(audit_base, stage="api_send", status="skipped",
                                          extra={"reason": "no_vehicle_box" if no_vehicle else "no_plate_number",
                                                 "plate_status": reason})
                return
            guard = float(SYS_CFG["event_config"][SPEEDING_EVENT].get("same_plate_guard_sec", 60.0))
            gap = duplicate_plate_event(api_params['cctv_id'], final["text"], api_params['event_ts'], guard) if guard > 0 else None
            if gap is not None:
                # 같은 차량번호를 방금 보냄(같은 차의 두 번째 이벤트): 관제로 보내지 않고 로그만(영상도 _queue_video_upload에서 뺌)
                RECEIVER_SKIPPED_EVENTS.append(str(event_id))
                logger.info(f"[SPEEDING API] 같은 차량번호({final['text']})를 {gap:.0f}초 차이로 이미 보내 관제로 보내지 않습니다"
                            f"(사진·영상). event_id={event_id}")
                append_event_audit_record(audit_base, stage="api_send", status="skipped",
                                          extra={"reason": "duplicate_plate", "plate": final["text"], "gap_sec": round(gap, 1)})
                return
            params = dict(api_params, plate_final=final)
            scene = final.get("api_scene")
            if scene:
                # 관제 사진을 번호판이 읽힌 원본 장면(write_api_scene)으로 바꿉니다. 판정 순간 화면은 차가 이미 지나가
                # 번호판이 안 보일 때가 많습니다. 상자 좌표·크기도 그 사진 기준으로 보냅니다.
                try:
                    box = list(scene["box"])
                    if rect is not None and rect["send"]:
                        # 보정 2단계 + 원본 장면(FULLRES): 장면 사진도 그 크기용 H_f로 보정해 보냅니다.
                        Hs = rectify_matrix(rect, *scene["size"])
                        if not cv2.imwrite(api_img_path, rectify_image(cv2.imread(scene["path"]), Hs)):
                            raise OSError(f"cv2.imwrite 실패: {api_img_path}")
                        box = rectify_box(Hs, box, *scene["size"])
                    else:
                        shutil.copyfile(scene["path"], api_img_path)
                    params.update(bboxes=[dict(b, box=box) for b in api_params['bboxes']],
                                  img_width=scene["size"][0], img_height=scene["size"][1])
                except Exception as e:
                    logger.warning(f"[SPEEDING API] 관제 사진을 원본 장면으로 못 바꿔 판정 순간 사진을 보냅니다. event_id={event_id}: {e}")
            submit_event_send(_send_event_image_task, api_img_path, params)
        plate_future.add_done_callback(send)
        return
    submit_event_send(_send_event_image_task, api_img_path, api_params)


def _send_event_image_task(api_img_path, api_params):
    """관제 전송 일꾼(EVENT_SEND_POOL): 저장한 관제용 사진을 보냅니다."""
    event_id = api_params['event_id']
    bboxes = api_params['bboxes']
    if api_params['event_name'] == SPEEDING_EVENT:
        # 과속: 관제 요청 형식(label speedviolation, regNo 번호판)
        bboxes = speeding_api_objects(bboxes, api_params.get('plate_final'))
        logger.info(f"[SPEEDING API] 관제 사진에 번호판 포함 event_id={event_id} "
                    f"regNo='{bboxes[0]['regNo'] if bboxes else ''}' status={bboxes[0]['plateStatus'] if bboxes else '-'} "
                    f"speed={bboxes[0]['speed'] if bboxes else '-'}")

    try:
        sent = send_event_image_to_receiver(
            image_path=api_img_path,
            event_name=api_params['event_name'],
            crane_id=api_params['crane_id'],
            cctv_id=api_params['cctv_id'],
            bboxes=bboxes,
            img_width=api_params['img_width'],
            img_height=api_params['img_height'],
            event_id=event_id,
            api_event_type=api_params.get("api_event_type"),
            event_ts=api_params["event_ts"],
        )
        if api_params['event_name'] == SPEEDING_EVENT:
            # 현장 스피커 방송(cameras.json ip_speaker·sound): 과속 사진이 관제로 전송됐을 때 냅니다(관제 activeSettings false면 안 냄).
            off = "image_not_sent" if not sent else "control_alarm_off" if receiver_alarm_off(api_params.get("api_event_type")) else None
            if off:
                append_event_audit_record({"event_id": event_id, "cctv_id": api_params['cctv_id']}, stage="site_sound",
                                          status="skipped", extra={"reason": off})
            else:
                play_site_sound(api_params['cctv_id'], event_id, SPEEDING_EVENT)
    except Exception as e:
        logger.error(f"[Task 내부 API 호출 에러] {e}")

def _write_jsonl_records(path, records):
    """기록을 JSONL(한 줄에 기록 하나) 파일 끝에 덧붙입니다."""
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'a', encoding='utf-8') as f:
            for record in records:
                f.write(json.dumps(to_json_safe(record), ensure_ascii=False) + "\n")
    except Exception as e:
        logger.error(f"[InferLog] JSONL write failed: {path} | {e}")

def save_event_image_with_mark(frame, ip, event_type, bbox, tid, crane_id, cctv_id, objects_meta, event_id, event_ts,
                               api_event_type, plate_future=None, rectify=None):
    """원본 프레임 이미지를 로컬에 저장하고 탐지 메타데이터를 API 큐에 등록합니다.
    plate_future(과속)가 있으면 번호판을 읽은 뒤 regNo를 넣어 보냅니다(speeding_api_objects).
    rectify(카메라 설정)가 있으면 보정 좌표(rect_bboxes)·보정 행렬을 돌려주는 meta에 넣고, 보정 사진은 저장 일꾼이 만듭니다."""
    if IMAGE_SAVER_POOL._work_queue.qsize() > 50:
        logger.warning("이미지 저장 큐가 포화 상태입니다. 저장을 스킵합니다.")
        return

    try:
        img = frame.copy()
        x1, y1, x2, y2 = map(int, bbox)

        dpath = os.path.join(EVENT_ROOT_DIR, "events", ip, "images", str(event_type))
        api_dpath = os.path.join(EVENT_ROOT_DIR, "events", ip, "images_api", str(event_type))
        os.makedirs(dpath, exist_ok=True)
        os.makedirs(api_dpath, exist_ok=True)

        fname = f"{safe_id_part(event_id)}.jpg"
        img_path = os.path.join(dpath, fname)
        api_img_path = os.path.join(api_dpath, fname)
        evidence_paths = {
            "event_id": event_id,
            "ts": event_ts,
            "image_path": img_path,
            "api_img_path": api_img_path,
            "image_basename": fname
        }

        api_img = _draw_event_api_image(img, event_type, [x1, y1, x2, y2], tid, objects_meta)

        h, w = frame.shape[:2]

        ai_detected_bboxes = []
        for o in objects_meta:
            item = {"box": [int(b) for b in o['box']], "label": o['label'], "score": round(float(o['score']), 2)}
            if o.get('tid') is not None:
                item["tid"] = int(o['tid'])
            if o.get('speed_kmh') is not None:   # 과속: 레이더 판정 속도(관제 detectedObjects speed)
                item["speed_kmh"] = round(float(o['speed_kmh']), 1)
            ai_detected_bboxes.append(item)

        api_params = {
            'api_event_type': api_event_type,
            'ip': ip,
            'event_id': event_id,
            'event_ts': event_ts,
            'event_name': event_type,
            'crane_id': str(crane_id),
            'cctv_id': int(cctv_id),
            'bboxes': ai_detected_bboxes,
            'img_width': w,
            'img_height': h,
            'plate_future': plate_future,
            'rect': None
        }
        if rectify:
            try:
                # 보정 좌표: 상자 네 꼭짓점을 이 사진 크기용 H_f로 옮긴 감싸는 상자. meta의 rectify는 카메라 설정과 같은 모양
                # (ref_w·ref_h = 이 사진 크기, H = H_f)이라 녹화기가 영상 크기에 맞춰 다시 쓸 수 있습니다.
                Hf = rectify_matrix(rectify, w, h)
                rect = {"ref_w": w, "ref_h": h, "H": [float(v) for v in Hf.flatten()], "send": bool(rectify.get("send"))}
                rect_bboxes = [dict(b, box=rectify_box(Hf, b["box"], w, h)) for b in ai_detected_bboxes]
                api_params['rect'] = dict(rect, Hf=Hf, bboxes=rect_bboxes, bbox=rectify_box(Hf, [x1, y1, x2, y2], w, h),
                                          tid=tid)
                evidence_paths.update(rect_bboxes=rect_bboxes, rectify=rect, rect_image_path=rect_path(img_path),
                                      rect_api_img_path=rect_path(api_img_path))
            except Exception as e:
                logger.warning(f"[RECTIFY] 보정 설정을 못 써 원본만 남깁니다(cameras.json rectify 확인) event_id={event_id}: {e}")

        IMAGE_SAVER_POOL.submit(_save_and_send_task, img, img_path, api_img, api_img_path, api_params)
        append_event_audit_record(
            {
                "event_id": event_id,
                "ts": event_ts,
                "event_name": event_type,
                "crane_id": str(crane_id),
                "cctv_id": int(cctv_id),
                "ip": ip,
                "tid": int(tid),
                "bbox": [x1, y1, x2, y2],
                "image_path": img_path,
                "api_img_path": api_img_path,
                "image_basename": fname
            },
            stage="evidence_queued",
            status="queued"
        )
        return evidence_paths

    except Exception as e:
        logger.error(f"[EventLogic Error] 이미지 마킹 중 예외 발생: {e}")
        return None

# ==========================================
# [6] DeepX NPU 모델 추론
# ==========================================
class YoLoDeepX:
    # 클래스별 점수 기준 {클래스 번호: 기준}(apply_class_confidences). 적지 않은 클래스는 버립니다.
    # None(기준을 붙이지 않은 모델)이면 infer의 conf_override 하나를 모든 클래스에 씁니다.
    class_conf = None

    def __init__(self, engine_path, output_format="yolo", pool_size=1,
                 use_ort=None, match_input_shape=False, max_det=None):
        if not HAS_DX_ENGINE:
            raise RuntimeError("dx_engine is not installed; YoLoDeepX can only run on a DeepX/NPU runtime.")

        self.engine_path = engine_path
        self.output_format = self._output_format(output_format)
        self.pool_size = max(1, int(pool_size or 1))
        self.engine_pool = queue.Queue(maxsize=self.pool_size)
        self.engines_ref = []
        self.match_input_shape = match_input_shape
        self.max_det = max_det

        try:
            io = InferenceOption()
            if use_ort is not None:
                io.use_ort = bool(use_ort)
            for _ in range(self.pool_size):
                engine = InferenceEngine(self.engine_path, io)
                self.engine_pool.put(engine)
                self.engines_ref.append(engine)

            self._load_input_shape(self.engines_ref[0])
            logger.info(
                f"[DeepX] 모델 로드 성공: {os.path.basename(self.engine_path)} "
                f"(output={self.output_format}, pool={self.pool_size}, "
                f"input={self.input_width}x{self.input_height})"
            )
        except Exception as e:
            logger.error(f"[DeepX Load Fail] 엔진 초기화 실패 ({engine_path}): {e}")
            raise e

    def __del__(self):
        self.release()

    def release(self):
        while hasattr(self, "engine_pool") and not self.engine_pool.empty():
            try:
                self.engine_pool.get_nowait()
            except Exception:
                break
        for engine in getattr(self, "engines_ref", []):
            try:
                dispose = getattr(engine, "dispose", None)
                if callable(dispose):
                    dispose()
            except Exception:
                pass
        self.engines_ref = []

    @staticmethod
    def _output_format(output_format):
        """설정의 출력 형식: "ppu"(장치가 거른 상자 목록) 또는 "yolo"(raw YOLO, 앞 4칸 = 중심 x·y·폭·높이)."""
        fmt = str(output_format or "").strip().lower()
        if fmt not in ("ppu", "yolo"):
            raise ValueError(f"모델 출력 형식은 ppu 또는 yolo여야 합니다: {output_format!r}")
        return fmt

    def prepare(self, img):
        """추론 입력 준비: letter_box(비율 유지, 회색 114 여백) → BGR→RGB 텐서. (텐서, 배율, 여백, 원래 크기)를 돌려줍니다."""
        npu_input, scale, offset = self.letter_box(img)
        return self._prepare_input_tensor(npu_input), scale, offset, img.shape[:2]

    def infer(self, img, conf_override=None, prepared=None):
        """prepared(같은 그림을 같은 입력 모양으로 준비한 결과)를 주면 그림 준비를 건너뜁니다."""
        if prepared is None:
            if img is None:
                return np.empty((0,6))
            prepared = self.prepare(img)
        input_tensor, scale, offset, (h_orig, w_orig) = prepared
        engine = self.engine_pool.get()

        try:
            # 클래스별 기준(model_confidences)이 있으면 그중 가장 낮은 값까지 받은 뒤 클래스마다 거르고, 적지 않은 클래스는
            # 버립니다. NMS는 클래스마다 따로라, 낮은 점수 상자가 늘어도 다른 클래스·더 높은 점수 상자는 그대로입니다.
            class_conf = self.class_conf
            if class_conf is not None and not class_conf:
                return np.empty((0, 6))
            run_thres = (min(class_conf.values()) if class_conf
                         else conf_override if conf_override is not None else 0.40)
            output_tensor = engine.run([input_tensor])

            if self.output_format == "ppu":
                raw_dets = self.postprocess_ppu(output_tensor, conf_thres=run_thres)
            else:
                raw_dets = self.postprocess(output_tensor, conf_thres=run_thres)

            if not raw_dets:
                return np.empty((0,6))

            res = []
            dw, dh = offset

            for box, score, cls_id in raw_dets:
                if class_conf and float(score) < class_conf.get(int(cls_id), float("inf")):
                    continue
                x1 = np.clip((box[0] - dw) / scale, 0, w_orig)
                y1 = np.clip((box[1] - dh) / scale, 0, h_orig)
                x2 = np.clip((box[2] - dw) / scale, 0, w_orig)
                y2 = np.clip((box[3] - dh) / scale, 0, h_orig)
                res.append([x1, y1, x2, y2, score, cls_id])

            # 클래스별 기준으로 다 걸러져도 (0, 6) 모양으로 돌려줍니다.
            return np.array(res, dtype=float).reshape(-1, 6)
        except Exception as e:
            logger.error(f"NPU Inference Error: {e}")
            return np.empty((0,6))
        finally:
            self.engine_pool.put(engine)

    def raw_yolo_num_classes(self):
        """raw YOLO 출력([1, 4+클래스 수, 후보 수])의 클래스 수입니다. topdown 모델이 맞는 모델인지 볼 때 씁니다
        (check_topdown_class_count). 회색 빈 그림 한 장을 넣어 실제 출력 모양으로 셉니다.
        raw YOLO가 아니거나 셀 수 없으면 None."""
        if self.output_format != "yolo" or not self.engines_ref:
            return None
        engine = self.engine_pool.get()
        try:
            blank = np.full((self.input_height, self.input_width, 3), 114, dtype=np.uint8)
            outputs = engine.run([self._prepare_input_tensor(blank)])
            counts = [count for count in (self._raw_yolo_class_count(np.shape(o)) for o in outputs) if count]
        except Exception as e:
            logger.warning(f"[DeepX] 클래스 수 확인 실패({os.path.basename(self.engine_path)}): {e}")
            return None
        finally:
            self.engine_pool.put(engine)
        return counts[0] if counts else None

    @staticmethod
    def _raw_yolo_class_count(shape):
        dims = [int(x) for x in shape if int(x) > 1]
        if len(dims) == 2 and max(dims) >= 1000 and min(dims) > 4:
            return min(dims) - 4
        return None

    def _load_input_shape(self, engine):
        """입력 크기를 읽습니다. 모델은 모두 NHWC [1, 높이, 폭, 3] 입력입니다."""
        shape = [int(v) for v in engine.get_input_tensors_info()[0]["shape"]]
        if len(shape) != 4 or shape[-1] != 3:
            raise ValueError(f"NHWC [1, 높이, 폭, 3] 입력 모델이 아닙니다: {shape}")
        self.input_height, self.input_width = shape[1], shape[2]
        # 1280x736은 1280x720 그림을 줄이지 않고 위아래 8px만 채워 넣는 변환본입니다(9클래스 topdown).
        if self.match_input_shape and shape not in ([1, 1280, 1280, 3], [1, 736, 1280, 3]):
            raise ValueError(f"topdown 모델은 [1,1280,1280,3] 또는 [1,736,1280,3] NHWC 입력이 필요합니다: {shape}")

    def letter_box(self, img, new_shape=None):
        if new_shape is None:
            new_shape = (self.input_height, self.input_width)
        h, w = img.shape[:2]
        scale = min(new_shape[0]/h, new_shape[1]/w)
        if self.match_input_shape:
            # topdown 모델의 학습/변환 입력과 같은 반올림·중앙 여백입니다.
            nw, nh = int(round(w * scale)), int(round(h * scale))
        else:
            nw, nh = int(w*scale), int(h*scale)

        # 크기가 이미 맞으면(1280x720 그림 → 가로 1280 모델) 크기 바꾸기를 건너뜁니다.
        resized = img if (nw, nh) == (w, h) else cv2.resize(img, (nw, nh))
        canvas = np.full((new_shape[0], new_shape[1], 3), 114, dtype=np.uint8)

        dw, dh = (new_shape[1] - nw) // 2, (new_shape[0] - nh) // 2
        canvas[dh:dh+nh, dw:dw+nw] = resized

        return canvas, scale, (dw, dh)

    def _prepare_input_tensor(self, npu_input):
        input_tensor = cv2.cvtColor(npu_input, cv2.COLOR_BGR2RGB)
        # PPU 모델과 topdown은 SDK가 알려 준 입력 모양 [1, 높이, 폭, 3]에 맞춰 배치 차원을 붙입니다.
        # 그 밖의 raw YOLO 모델(번호판)은 HWC 그대로 넣습니다.
        if self.output_format == "ppu" or self.match_input_shape:
            input_tensor = input_tensor[np.newaxis]
        return np.ascontiguousarray(input_tensor, dtype=np.uint8)

    def postprocess(self, output_tensor, conf_thres=0.40, iou_thres=0.45):
        try:
            pred = np.array(output_tensor[0])

            # YOLOv8 배열 형태 보정
            if pred.ndim == 3 and pred.shape[1] < pred.shape[2]:
                pred = pred.transpose((0, 2, 1))
            if pred.ndim == 3:
                pred = pred[0]

            class_scores = pred[:, 4:]
            if class_scores.shape[1] == 1:
                # Single-class YOLO heads expose one score column after xywh.
                scores = class_scores[:, 0]
                class_ids = np.zeros(scores.shape, dtype=np.int32)
            else:
                scores = np.max(class_scores, axis=1)
                class_ids = np.argmax(class_scores, axis=1)

            # Confidence 필터링
            mask = scores > conf_thres
            pred = pred[mask]
            scores = scores[mask]
            class_ids = class_ids[mask]

            if len(pred) == 0:
                return []

            # NMSBoxes 포맷 맞춤 (x_min, y_min, width, height)
            boxes_xywh = pred[:, :4].copy()
            boxes_xywh[:, 0] = boxes_xywh[:, 0] - boxes_xywh[:, 2] / 2  # 중심 X -> 최소 X
            boxes_xywh[:, 1] = boxes_xywh[:, 1] - boxes_xywh[:, 3] / 2  # 중심 Y -> 최소 Y

            # Class-Aware NMS
            max_wh = 7680
            class_offset = class_ids * max_wh
            boxes_shifted = boxes_xywh.copy()
            boxes_shifted[:, 0] += class_offset
            boxes_shifted[:, 1] += class_offset

            indices = cv2.dnn.NMSBoxes(boxes_shifted.tolist(), scores.tolist(), conf_thres, iou_thres)

            results = []
            if len(indices) > 0:
                for i in indices.flatten()[:self.max_det]:
                    x_min, y_min, w, h = boxes_xywh[i]
                    results.append([[x_min, y_min, x_min + w, y_min + h], scores[i], class_ids[i]])

            return results
        except Exception as e:
            logger.error(f"NPU Postprocess Error ({os.path.basename(self.engine_path)}): {e}")
            return []

    def postprocess_ppu(self, output_tensor, conf_thres=0.40, iou_thres=0.45):
        try:
            raw_data = output_tensor[0]
            if isinstance(raw_data, bytes):
                flat = np.frombuffer(raw_data, dtype=np.uint8).copy()
            else:
                flat = np.ascontiguousarray(raw_data).view(np.uint8).ravel().copy()

            if len(flat) == 0:
                return []

            stride = 32
            if len(flat) % stride != 0:
                logger.error(f"[DeepX PPU] 출력 버퍼 길이({len(flat)})가 {stride}의 배수가 아닙니다.")
                return []

            flat_stride = flat.reshape(len(flat) // stride, stride)
            boxes_raw = np.ascontiguousarray(flat_stride[:, :16]).view(np.float32).reshape(-1, 4)
            scores = np.ascontiguousarray(flat_stride[:, 20:24]).view(np.float32).flatten()
            labels = np.ascontiguousarray(flat_stride[:, 24:28]).view(np.uint32).flatten()

            mask = scores >= conf_thres
            if not np.any(mask):
                return []

            boxes_raw = boxes_raw[mask]
            scores = scores[mask]
            labels = labels[mask]

            cx = boxes_raw[:, 0]
            cy = boxes_raw[:, 1]
            bw = boxes_raw[:, 2]
            bh = boxes_raw[:, 3]

            x1 = cx - bw * 0.5
            y1 = cy - bh * 0.5
            x2 = cx + bw * 0.5
            y2 = cy + bh * 0.5

            max_wh = 7680
            class_offset = labels.astype(np.float32) * max_wh
            boxes_shifted = np.column_stack([x1 + class_offset, y1 + class_offset, bw, bh])

            indices = cv2.dnn.NMSBoxes(boxes_shifted.tolist(), scores.tolist(), conf_thres, iou_thres)
            if indices is None or len(indices) == 0:
                return []

            results = []
            for i in np.array(indices).reshape(-1):
                results.append([[x1[i], y1[i], x2[i], y2[i]], scores[i], labels[i]])

            return results
        except Exception as e:
            logger.error(f"NPU PPU Postprocess Error ({os.path.basename(self.engine_path)}): {e}")
            return []

# ==========================================
# [7] 객체 트래커 및 영상 녹화기
# ==========================================
class SimpleTracker:
    def __init__(self, max_lost=30, history_len=60): # 15FPS 기준 약 4초 분량의 궤적 저장
        self.next_id = 1
        self.tracks = {}
        self.max_lost = max_lost
        self.history_len = history_len

    def update(self, detections):
        used_dets = set()

        for tid, trk in self.tracks.items():
            best_iou = 0
            best_idx = -1

            for i, det in enumerate(detections):
                if i in used_dets:
                    continue
                if int(det[5]) != trk['cls']:
                    continue

                iou = calculate_iou(trk['bbox'], det[:4])
                if iou > best_iou:
                    best_iou = iou
                    best_idx = i

            if best_iou > 0.2:
                # 중심점 좌표 계산 및 히스토리에 누적
                cx = int((detections[best_idx][0] + detections[best_idx][2]) / 2)
                cy = int((detections[best_idx][1] + detections[best_idx][3]) / 2)

                self.tracks[tid].update({
                    'bbox': detections[best_idx][:4],
                    'lost': 0,
                    'conf': detections[best_idx][4]
                })
                self.tracks[tid]['history'].append((cx, cy))
                used_dets.add(best_idx)
            else:
                self.tracks[tid]['lost'] += 1

        self.tracks = {tid: t for tid, t in self.tracks.items() if t['lost'] <= self.max_lost}

        res_tracks = []
        for i, det in enumerate(detections):
            if i not in used_dets:
                cx = int((det[0] + det[2]) / 2)
                cy = int((det[1] + det[3]) / 2)
                self.tracks[self.next_id] = {
                    'bbox': det[:4], 'lost': 0, 'cls': int(det[5]), 'conf': det[4],
                    'history': deque([(cx, cy)], maxlen=self.history_len) # 신규 객체 궤적 초기화
                }
                self.next_id += 1

        for tid, trk in self.tracks.items():
            if trk['lost'] == 0:
                res_tracks.append([*trk['bbox'], tid, trk['conf'], trk['cls']])

        return np.array(res_tracks)


class MotionTracker:
    """SimpleTracker의 ID 바뀜을 줄인 추적기(출력 형식 동일: [x1, y1, x2, y2, tid, conf, cls]).

    SimpleTracker와 다른 점
    - 움직임 예측: 박스 이동 속도를 기억해 다음 위치를 예측하고, 예측 박스와 검출을 비교
    - 전체 짝짓기: 오래된 추적부터 먼저 가져가지 않고, 모든 (추적, 검출) 쌍을 겹침 큰 순서로 1:1. 방금까지 보이던 추적이 놓친 추적보다 우선
    - 크기 급변 거부: 박스 넓이가 한 번에 AREA_RATIO(2.2)배 이상 바뀌면 같은 차로 보지 않음
      (주차 트럭 앞을 지나가는 차의 박스를 트럭 ID가 가져가는 경우 방지)
    - 박스 가로세로 비율이 ASPECT_RATIO(1.5)배 이상 다르면 같은 차로 보지 않음
      (주차 트럭 앞을 지나가는 승용차가 잠깐 가려졌다 다시 보일 때 트럭과 ID가 맞바뀌는 것 방지)
    - 승용/트럭 분류가 프레임마다 바뀌어도 같은 차로 이어 붙이고, 종류는 다수결
    - 놓친 추적은 MAX_LOST(30프레임)까지 유지"""
    IOU_THR = 0.2        # 예측 박스와 검출의 최소 겹침
    AREA_RATIO = 2.2
    ASPECT_RATIO = 1.5
    MAX_LOST = 30

    def __init__(self, history_len=60):
        self.history_len = history_len
        self.next_id = 1
        self.tracks = {}

    def _pred(self, trk):
        k = trk['lost'] + 1
        return [b + v * k for b, v in zip(trk['bbox'], trk['vel'])]

    def update(self, detections):
        dets = [list(map(float, d[:6])) for d in detections] if len(detections) else []
        preds = {tid: self._pred(trk) for tid, trk in self.tracks.items()}
        pairs = []
        for tid, pb in preds.items():
            pa = max(1.0, (pb[2] - pb[0]) * (pb[3] - pb[1]))
            pasp = max(1.0, pb[2] - pb[0]) / max(1.0, pb[3] - pb[1])
            for i, d in enumerate(dets):
                ov = calculate_iou(pb, d[:4])
                if ov < self.IOU_THR:
                    continue
                ratio = max(1.0, (d[2] - d[0]) * (d[3] - d[1])) / pa
                if ratio > self.AREA_RATIO or ratio < 1.0 / self.AREA_RATIO:
                    continue
                asp = max(1.0, d[2] - d[0]) / max(1.0, d[3] - d[1]) / pasp
                if asp > self.ASPECT_RATIO or asp < 1.0 / self.ASPECT_RATIO:
                    continue  # 가로로 긴 승용차 박스와 정사각형에 가까운 트럭 정면 박스가 서로 ID를 바꾸는 것 방지
                # 방금까지 보이던 추적 우선, 그다음 겹침 큰 순
                pairs.append((self.tracks[tid]['lost'] > 0, -ov, tid, i))
        used_t, used_d = set(), set()
        for _, _, tid, i in sorted(pairs):
            if tid in used_t or i in used_d:
                continue
            used_t.add(tid)
            used_d.add(i)
            trk, d = self.tracks[tid], dets[i]
            k = trk['lost'] + 1
            step = [(n - o) / k for n, o in zip(d[:4], trk['bbox'])]
            trk['vel'] = [0.6 * v + 0.4 * s for v, s in zip(trk['vel'], step)]
            trk['bbox'], trk['lost'], trk['conf'] = d[:4], 0, d[4]
            trk['cls_votes'][int(d[5])] += 1
            trk['history'].append((int((d[0] + d[2]) / 2), int((d[1] + d[3]) / 2)))
        for tid, trk in list(self.tracks.items()):
            if tid in used_t:
                continue
            trk['lost'] += 1
            trk['vel'] = [v * 0.8 for v in trk['vel']]  # 놓친 동안 예측 이동을 점점 줄임
            if trk['lost'] > self.MAX_LOST:
                del self.tracks[tid]
        for i, d in enumerate(dets):
            if i in used_d:
                continue
            self.tracks[self.next_id] = {
                'bbox': d[:4], 'vel': [0.0, 0.0, 0.0, 0.0], 'lost': 0, 'conf': d[4],
                'cls_votes': Counter({int(d[5]): 1}),
                'history': deque([(int((d[0] + d[2]) / 2), int((d[1] + d[3]) / 2))], maxlen=self.history_len)}
            self.next_id += 1
        res = [[*trk['bbox'], tid, trk['conf'], trk['cls_votes'].most_common(1)[0][0]]
               for tid, trk in self.tracks.items() if trk['lost'] == 0]
        return np.array(res)


MOVING_TRACK_MAX_MISSED = 3   # 박스가 이 프레임 수까지 연속으로 안 보여도 움직임 이력을 잇습니다(검출이 깜빡이는 차)


def moving_tracks(hist_store, tracks, now):
    """움직이는 차량 박스만 골라냅니다(레이더는 움직이는 차량만 내보내므로 연결 후보).

    - 최근 1초(window) 동안 박스 하단 중심이 박스 폭의 15%(ratio) 이상
      움직였거나, 박스 크기가 6% 이상 바뀌면(정면으로 천천히 오가는 차) 움직이는 차
    - 단, 3초(long_sec) 넘게 보인 박스가 최근 3초 동안 거의 제자리(이동 < 폭 30%, 크기 변화 < 15%)면 서 있는 차.
      앞을 지나가는 차에 가렸다 보이면서 주차 차량 박스가 1초 사이 출렁이는 것을 움직임으로 오인하지 않게 함
    - 박스가 MOVING_TRACK_MAX_MISSED 프레임까지 연속으로 안 보여도 이력을 지우지 않습니다. 다시 보이면 이어서 판단합니다
      (점수가 기준 근처라 검출이 깜빡이는 차도 0.5초 이력이 쌓이게). 안 보이는 프레임에는 박스가 없으니 후보도 아닙니다.
    hist_store: {tid: deque[(시각, 하단 중심 x, 하단 y, 폭)]} 호출하는 쪽이 보관(프레임마다 같은 것을 넘김).
    "missed" 칸에는 {tid: 연속으로 안 보인 프레임 수}를 함께 둡니다."""
    window, ratio, long_sec = 1.0, 0.15, 3.0
    live, moving = set(), []
    missed = hist_store.setdefault("missed", {})
    for t in tracks:
        tid = int(t[4])
        live.add(tid)
        missed.pop(tid, None)
        hist = hist_store.setdefault(tid, deque(maxlen=128))
        hist.append((now, (float(t[0]) + float(t[2])) / 2.0, float(t[3]), float(t[2]) - float(t[0])))
        while hist and now - hist[0][0] > long_sec + 0.5:
            hist.popleft()
        old = next((h for h in hist if now - h[0] <= window), None)
        if old is None or now - old[0] < window * 0.5:
            continue  # 이력이 짧으면 아직 판단하지 않음(연결 후보 아님)
        cur = hist[-1]
        grow = abs(cur[3] - old[3]) / max(8.0, old[3])  # 정면으로 천천히 오가는 차는 위치보다 크기가 변함
        if not (math.hypot(cur[1] - old[1], cur[2] - old[2]) >= ratio * max(8.0, cur[3]) or grow >= 0.06):
            continue
        first = hist[0]
        if now - first[0] >= long_sec:
            net = math.hypot(cur[1] - first[1], cur[2] - first[2])
            grow_long = abs(cur[3] - first[3]) / max(8.0, first[3])
            if net < 0.3 * max(8.0, cur[3]) and grow_long < 0.15:
                continue
        moving.append(t)
    for tid in [k for k in hist_store if k != "missed" and k not in live]:
        missed[tid] = missed.get(tid, 0) + 1
        if missed[tid] > MOVING_TRACK_MAX_MISSED:
            del hist_store[tid]
            del missed[tid]
    return np.array(moving) if moving else np.empty((0, 7))


def record_frame_from_display(display_fr, size):
    """녹화용 그림(Camera.draw(for_record=True) 결과)을 녹화 크기(size = (가로, 세로), 추론 프레임 크기)로 맞춥니다.
    과속(고해상도 원본) 카메라는 화면이 추론 프레임보다 커서 줄입니다(녹화 메모리는 예전과 같음).
    관제 요청으로 시각(Event Time)은 적지 않습니다."""
    w, h = int(size[0]), int(size[1])
    if display_fr.shape[1] != w or display_fr.shape[0] != h:
        return cv2.resize(display_fr, (w, h), interpolation=cv2.INTER_AREA)
    return display_fr


class VideoRecorder:
    """이벤트 영상 녹화기(카메라마다 하나).

    관제 영상은 이벤트마다 이벤트 순간 앞 REC_PRE_SEC(30초)·뒤 REC_POST_SEC(30초), 총 1분입니다(API 담당자 요청).
    이벤트가 겹쳐도 이벤트마다 따로 1분 영상을 만듭니다(겹친 시간의 화면은 두 영상에 같이 들어감).
    녹화되는 화면은 메인 루프가 처리한 장수라 초당 10장보다 적고 고르지 않아, 재생 시간은 화면 시각으로 맞춥니다(_finish_closed_clip).
    """
    # 녹화 스레드에 쌓아 둘 화면 수 상한(초당 10장 30초 분량). 정상일 때는 바로 비워져 닿지 않고, 저장이 밀릴 때 메모리를 지킵니다.
    MAX_QUEUED_FRAMES = 300

    def __init__(self, ip):
        self.ip = ip
        self.pre_sec = float(SYS_CFG["REC_PRE_SEC"])
        self.post_sec = float(SYS_CFG["REC_POST_SEC"])
        # 최근 화면은 앞 pre_sec(+2초 여유)만큼만 시각 기준으로 남깁니다. 초당 15장으로 쳐도 넘지 않게 개수 상한도 둡니다.
        self.buffer = deque(maxlen=int(15 * (self.pre_sec + 2.0)))
        self.write_queue = queue.Queue()
        self.dropped = 0   # 녹화 대기열이 MAX_QUEUED_FRAMES를 넘어 버린 화면 수(풀리면 로그 남기고 0)
        self.lock = threading.Lock()
        # 녹화 중인 이벤트 구간(이벤트마다 하나): event, meta, time(이벤트 순간), start, end, fps(시각을 모를 때 쓸 값)
        self.clips = []
        self.running = True

        self.thread = threading.Thread(target=self._writer_loop, daemon=True)
        self.thread.start()

    def update(self, frame, infer_meta=None, timestamp=None):
        if frame is None: return
        ts = timestamp or time.time()
        item = (frame.copy(), infer_meta, ts)
        with self.lock:
            self.buffer.append(item)
            while self.buffer and self.buffer[0][2] < ts - self.pre_sec - 2.0:
                self.buffer.popleft()
            if not self.clips:
                return
            # 이벤트 뒤 post_sec가 지난 구간은 닫고(이 화면은 넣지 않음), 아직 열린 구간이 있으면 이 화면을 녹화합니다.
            for clip in [clip for clip in self.clips if ts > clip["end"]]:
                self.clips.remove(clip)
                self.write_queue.put(("__clip_end__", clip))
            if not self.clips:
                return
            if self.write_queue.qsize() >= self.MAX_QUEUED_FRAMES:
                # 저장이 밀려 화면이 쌓이면 이 화면은 버립니다(영상에서 그만큼 빠짐). 구간 시작·끝 표시는 버리지 않습니다.
                if self.dropped == 0:
                    logger.warning(f"[VIDEO] {self.ip} 녹화 대기열이 {self.MAX_QUEUED_FRAMES}장을 넘어 화면을 버립니다(저장 지연).")
                self.dropped += 1
                return
            if self.dropped:
                logger.warning(f"[VIDEO] {self.ip} 녹화 대기열이 풀렸습니다. 버린 화면 {self.dropped}장.")
                self.dropped = 0
            self.write_queue.put(item)

    def trigger(self, event_name, event_meta=None, now=None):
        """이벤트 순간(now)을 가운데 둔 구간을 엽니다. 앞 pre_sec는 최근 화면에서 넣고, 뒤 post_sec는 update가 채웁니다."""
        now = time.time() if now is None else now
        clip = {"event": event_name, "meta": event_meta, "time": now, "start": now - self.pre_sec,
                "end": now + self.post_sec, "fps": 3.0}
        with self.lock:
            pre_frames = [item for item in self.buffer if item[2] >= clip["start"]]
            self.clips.append(clip)
            self.write_queue.put(("__clip_start__", clip, pre_frames))
        logger.info(f" [녹화시작] {self.ip} - {event_name} (이벤트 앞 {self.pre_sec:g}초·뒤 {self.post_sec:g}초, "
                    f"앞 화면 {len(pre_frames)}장)")

    @staticmethod
    def _finish_clip(raw_path, fpath, fps=None):
        """녹화가 끝난 mp4v 임시 파일(raw_path)을 H.264(fpath)로 바꿉니다. fps를 주면 재생 속도를 실제 녹화 속도에 맞춥니다.
        실패하거나 video_record.codec이 h264가 아니면 mp4v 파일을 그대로 fpath로 옮깁니다. 돌려주는 값은 실제 코덱
        (h264 또는 mp4v)이고, 관제 영상 전송의 codec에 씁니다."""
        want_h264 = str(SYS_CFG["video_record"]["codec"]).lower() == "h264"
        if want_h264 and transcode_to_h264(raw_path, fpath, fps):
            try:
                os.remove(raw_path)
            except OSError:
                pass
            return "h264"
        try:
            os.replace(raw_path, fpath)
        except OSError as e:
            logger.error(f"[VIDEO] 녹화 파일 정리 실패({raw_path}): {e}")
        return "mp4v"

    def _queue_video_upload(self, fpath, frame_count, size, meta, codec, fps):
        """새 receiver API: 녹화가 끝난 영상을 그 이벤트의 사진과 같은 collectedAt으로 보냅니다.
        과속: 아직 번호판을 읽는 중이면 결과를 기다렸다가 보내고, 차량번호가 없는 이벤트는 보내지 않습니다."""
        if not isinstance(meta, dict) or not meta.get("event_id"):
            return
        event_id = str(meta["event_id"])
        with PLATE_FUTURES_LOCK:
            pending = PLATE_FUTURES.get(event_id)
        if pending is not None:
            pending.add_done_callback(lambda _: self._queue_video_upload(fpath, frame_count, size, meta, codec, fps))
            return
        kind = NO_VEHICLE_EVENTS.get(event_id)
        if kind:
            gdir = no_vehicle_event_dir(self.ip, event_id, kind)
            stem = fpath[:-4] if fpath.endswith(".mp4") else fpath
            try:
                os.makedirs(gdir, exist_ok=True)
                for path in (fpath, stem + ".meta.json", stem + ".infer.jsonl"):
                    if os.path.exists(path):
                        shutil.move(path, os.path.join(gdir, os.path.basename(path)))
            except Exception as e:
                logger.error(f"{NO_VEHICLE_LOG_TAG[kind]} 영상 옮기기 실패 event_id={event_id}: {e}")
            logger.info(f"{NO_VEHICLE_LOG_TAG[kind]} 관제로 보내지 않는 과속이라 영상을 {gdir}로 옮기고 "
                        f"보내지 않습니다. event_id={event_id}")
            return
        if event_id in RECEIVER_SKIPPED_EVENTS:
            logger.info(f"[VIDEO API] 관제로 보내지 않기로 한 과속 이벤트(차량번호 없음·같은 번호 중복)라 영상도 보내지 않습니다. "
                        f"event_id={event_id}")
            return
        send_video = (RECEIVER_ACTIVE_STREAMING if RECEIVER_ACTIVE_STREAMING is not None
                      else RECEIVER_SEND_VIDEO.get(receiver_site(), True))
        if not send_video:
            why = "관제 activeStreaming false" if RECEIVER_ACTIVE_STREAMING is False else f"{receiver_site().upper()} 기본값"
            logger.info(f"[VIDEO API] 영상을 관제로 보내지 않습니다({why}, 사진만). 단말에 남김: {fpath} event_id={event_id}")
            return
        rect = meta.get("rectify")
        if rect and rect.get("send") and meta.get("rect_video_path"):
            fpath, codec = meta["rect_video_path"], "h264"   # 보정 2단계: 보정 영상을 보냅니다(크기는 원본과 같음)
        elif rect:
            logger.info(f"[RECTIFY] send {bool(rect.get('send'))}라 관제에는 원본 영상을 보냅니다. 보정 영상: "
                        f"{meta.get('rect_video_path') or '못 만듦'}, {size[0]}x{size[1]} event_id={event_id}")
        try:
            submit_event_send(send_event_video_to_receiver, fpath, copy.deepcopy(meta),
                              size[0], size[1], frame_count, fps, codec)
        except Exception as e:
            logger.error(f"[VIDEO API] 전송 예약 실패 event_id={meta.get('event_id')} | {e}")

    def _open_clip(self, clip, frame, fps):
        """구간 하나의 녹화 파일을 엽니다. OpenCV는 H.264로 바로 못 써서 mp4v 임시 파일(.mp4v.mp4, 확장자가 .mp4여야
        mp4로 씀)에 쓰고, 구간이 끝나면 H.264로 바꿔 .mp4에 둡니다(_close_clip)."""
        dpath = os.path.join(EVENT_ROOT_DIR, "events", self.ip, "videos", clip["event"])
        os.makedirs(dpath, exist_ok=True)
        time_str = datetime.datetime.fromtimestamp(clip["time"]).strftime('%Y%m%d_%H%M%S')
        base = stem = os.path.join(dpath, f"{time_str}_{self.ip}_{clip['event']}")
        n = 1
        while os.path.exists(stem + ".mp4") or os.path.exists(stem + ".mp4v.mp4"):
            n += 1
            stem = f"{base}_{n}"
        h, w = frame.shape[:2]
        state = {"clip": clip, "fpath": stem + ".mp4", "raw": stem + ".mp4v.mp4", "size": (w, h),
                 "infer_log_path": stem + ".infer.jsonl", "meta_path": stem + ".meta.json",
                 "frames": 0, "first_ts": None, "last_ts": None, "infer_log": None, "ts": [],
                 "writer": cv2.VideoWriter(stem + ".mp4v.mp4", cv2.VideoWriter_fourcc(*'mp4v'), fps, (w, h))}
        try: state["infer_log"] = open(state["infer_log_path"], 'w', encoding='utf-8')
        except Exception: pass
        return state

    def _write_entry(self, entry, item):
        """구간에 화면 한 장을 씁니다. 파일은 첫 화면이 올 때 엽니다."""
        frame, infer_meta, ts = item
        if entry["state"] is None:
            entry["state"] = self._open_clip(entry["clip"], frame, entry["fps"])
        state = entry["state"]
        if state["infer_log"] and infer_meta is not None:
            try:
                log_record = dict(infer_meta)
                log_record["video_frame_index"] = state["frames"]
                state["infer_log"].write(json.dumps(to_json_safe(log_record), ensure_ascii=False) + "\n")
            except Exception: pass
        state["writer"].write(frame)
        state["frames"] += 1
        state["ts"].append(ts)
        if state["first_ts"] is None:
            state["first_ts"] = ts
        state["last_ts"] = ts

    def _close_clip(self, state):
        """파일을 닫고, H.264 변환·meta 저장·전송 예약은 VIDEO_FINISH_POOL에 맡깁니다(변환하는 동안 녹화 스레드가 밀리지 않게)."""
        state["writer"].release()
        if state["infer_log"]:
            state["infer_log"].close()
        VIDEO_FINISH_POOL.submit(self._finish_closed_clip, state)

    def _finish_closed_clip(self, state):
        try:
            clip, frames = state["clip"], state["frames"]
            span = state["last_ts"] - state["first_ts"]
            # 재생 속도 = 실제로 녹화한 장수 ÷ 걸린 시간. 1분 구간이면 영상도 약 1분입니다.
            fps = (frames - 1) / span if frames > 1 and span > 0 else clip["fps"]
            meta = clip["meta"]
            rect_cfg = meta.get("rectify") if isinstance(meta, dict) else None
            if rect_cfg:
                # 보정 영상: H.264 변환(_finish_clip)이 녹화 원본(mp4v)을 지우기 전에 같은 원본으로 한 번 더 인코딩합니다.
                # 녹화 화면에 그린 상자·글자도 같이 보정됩니다. 실패하면 원본 영상만(rect_video_path None).
                rect_video = rect_path(state["fpath"])
                try:
                    ok = rectify_video(state["raw"], rect_video, rectify_matrix(rect_cfg, *state["size"]), state["size"], fps)
                except Exception as e:
                    logger.warning(f"[RECTIFY] 보정 영상을 못 만들어 원본만 남깁니다({os.path.basename(rect_video)}): {e}")
                    ok = False
                meta["rect_video_path"] = rect_video if ok else None
            codec = self._finish_clip(state["raw"], state["fpath"], fps)
            if isinstance(meta, dict):
                meta.update({"video_path": state["fpath"], "infer_log_path": state["infer_log_path"],
                             "recorded_fps": round(fps, 3), "video_frames": frames, "video_codec": codec})
                try:
                    with open(state["meta_path"], 'w', encoding='utf-8') as f_meta:
                        json.dump(to_json_safe(meta), f_meta, indent=4, ensure_ascii=False)
                except Exception as e:
                    logger.error(f"메타데이터 저장 실패: {e}")
            logger.info(f"[VIDEO] {os.path.basename(state['fpath'])} {frames}장 {frames / fps:.1f}초({fps:.1f}fps, {codec}) "
                        f"이벤트 앞 {clip['time'] - state['first_ts']:.1f}초·뒤 {state['last_ts'] - clip['time']:.1f}초")
            self._queue_video_upload(state["fpath"], frames, state["size"], meta, codec, fps)
        except Exception as e:
            logger.error(f"[VIDEO] {self.ip} 영상 마무리 실패: {e}")

    def _handle_item(self, entries, item):
        """녹화 스레드가 받은 것 하나(구간 시작·끝 또는 화면)를 처리합니다."""
        kind = item[0] if isinstance(item[0], str) else None
        if kind == "__clip_start__":
            _, clip, pre_frames = item
            times = [frame_item[2] for frame_item in pre_frames]
            span = times[-1] - times[0] if len(times) > 1 else 0.0
            # 파일은 앞 화면의 실제 속도로 엽니다(H.264 변환이 실패해 mp4v를 그대로 보내도 재생 시간이 크게 틀리지 않게).
            entry = {"clip": clip, "state": None, "fps": (len(times) - 1) / span if span > 0 else clip["fps"]}
            entries.append(entry)
            for frame_item in pre_frames:
                self._write_entry(entry, frame_item)
        elif kind == "__clip_end__":
            entry = next((e for e in entries if e["clip"] is item[1]), None)
            if entry is None:
                return
            entries.remove(entry)
            if entry["state"] is not None:
                self._close_clip(entry["state"])
            else:
                logger.warning(f"[VIDEO] {self.ip} - {item[1]['event']}: 녹화된 화면이 없어 영상을 만들지 않았습니다.")
        else:
            # 이 화면 시각이 구간(이벤트 앞 pre_sec ~ 뒤 post_sec) 안인 구간마다 씁니다.
            for entry in entries:
                if entry["clip"]["start"] <= item[2] <= entry["clip"]["end"]:
                    self._write_entry(entry, item)

    def _writer_loop(self):
        entries = []   # 녹화 중인 구간: {"clip": 구간, "state": 파일 상태(첫 화면에서 엶), "fps": 파일을 열 때 쓸 값}
        while self.running:
            try: item = self.write_queue.get(timeout=1.0)
            except queue.Empty: continue
            try:
                self._handle_item(entries, item)
            except Exception as e:
                logger.error(f"[VIDEO] {self.ip} 녹화 처리 실패: {e}")
            # 처리한 것을 다음 것이 올 때까지 붙잡지 않습니다(구간 시작에 딸린 앞 화면 목록은 녹화 1건에 수백 MB).
            item = None


# ==========================================
# [8] 이벤트 감지
# ==========================================
def fps_cap(value, default):
    """설정의 초당 장수 상한. 0 이하면 제한 없음(None), 읽을 수 없으면 default."""
    try:
        value = float(default if value is None else value)
    except (TypeError, ValueError):
        value = float(default)
    return value if value > 0 else None


class BaseEventDetector:
    gui_name = "BASE"
    # ---- 영상 수신 이름표: 카메라가 자기 이벤트들의 이름표를 모아 수신기를 하나 만듭니다(Camera._reader_spec). ----
    # 새 이벤트는 아무것도 적지 않으면 공통 수신기(FrameReader)로 초당 video_decode.fps_limit(기본 10)장, 가로 720으로 받습니다.
    # 다르게 받아야 하는 이벤트만 아래 값(또는 stream_spec)을 바꿉니다.
    stream_reader = "FrameReader"    # 수신기 클래스 이름. 자기 수신 방식이 있는 이벤트만 바꿉니다(과속: "SpeedFrameReader").
    stream_max_width = 720           # 원본 그림 가로 상한(더 큰 그림이 필요한 이벤트만 키움)
    stream_all_frames = False        # True면 프레임을 줄이지 않고 모두 받습니다(과속: 레이더 시각 맞춤).
    # 같은 객체(추적 번호)에 같은 이벤트는 한 번만 냅니다. 위험이 이어지는 동안 쿨다운마다 다시 내야 하는 이벤트만 False.
    alarm_once_per_object = True
    cooldown_per_object = False   # True면 쿨다운을 카메라가 아니라 객체(추적 번호)마다 셉니다(YT 사람 진입, 12/01)

    @classmethod
    def stream_spec(cls):
        """이 이벤트가 바라는 영상 수신 (수신기 이름, 초당 장수 상한(None = 전부), 원본 가로 상한)."""
        max_fps = None if cls.stream_all_frames else fps_cap(SYS_CFG["video_decode"]["fps_limit"], 10.0)
        return cls.stream_reader, max_fps, int(cls.stream_max_width)

    def __init__(self, config, roi_poly=None, roi_lines=None):
        self.config = config
        self.roi_poly = np.array(roi_poly, dtype=np.int32) if roi_poly and len(roi_poly) >= 3 else np.empty((0, 2), dtype=np.int32)
        self.roi_lines = roi_lines or []

    def process(self, tracks, track_map, frame, fid, **kwargs):
        return []


# ==========================================
# 실제 레이더 입력: UMRR-11 Type 132 MSE (SDK 워커 프로세스 수신)
# ==========================================
# Object SpeedAbsolute는 이미 m/s 단위 절대 속도이며 raw Doppler가 아닙니다.
MSE_LOGGER = logging.getLogger("CCTV_SYSTEM.radar_mse")


def radar_unit_cfg(client_id):
    """system_config radars.<client_id>: 이 레이더에만 덮어쓸 설정(없으면 {})."""
    if client_id is None:
        return {}
    return SYS_CFG["radars"].get(str(client_id)) or {}


def radar_camera_cfg(client_id=None):
    """레이더↔카메라 보정값: radar_camera 위에 radars.<client_id>.radar_camera를 덮어씁니다."""
    base = SYS_CFG["radar_camera"]
    over = radar_unit_cfg(client_id).get("radar_camera")
    return deep_merge_dict(base, over) if over else base


def radar_speeding_cfg(client_id=None):
    """과속 판정 설정: event_config.speeding 위에 radars.<client_id>.speeding을 덮어씁니다."""
    base = SYS_CFG["event_config"]["speeding"]
    over = radar_unit_cfg(client_id).get("speeding")
    return deep_merge_dict(base, over) if over else base


class MseRadarHub:
    """MSE SDK 워커 프로세스 1개로 routing_table.json의 레이더 전부를 받아 client_id별 MseRadarInput에 나눠 줍니다.
    SDK가 센서 UDP 포트를 독점하므로 레이더가 여러 대여도 워커는 하나입니다."""
    _shared = None
    _shared_lock = threading.Lock()

    @classmethod
    def shared(cls):
        with cls._shared_lock:
            if cls._shared is None or cls._shared._closed:
                cls._shared = cls()
            return cls._shared

    @classmethod
    def close_shared(cls):
        with cls._shared_lock:
            return True if cls._shared is None else cls._shared.close()

    def __init__(self, config_path=None):
        self.config_path = Path(config_path) if config_path else (
            Path(PROJECT_ROOT) / 'hardware_check/config/smart_access_config.json')
        self.client_ids = mse_client_ids(self.config_path)
        self._lock = threading.RLock()
        self._process = None
        self._thread = None
        self._closed = False
        self._error = None
        self._retry_at = 0.0
        self._last_log = -math.inf
        self._inputs = {}

    def input(self, client_id=None):
        """client_id 레이더의 입력(없으면 routing_table의 첫 레이더). routing_table에 없는 id면 경고하고 데이터 없이 둡니다."""
        if client_id in (None, ''):
            if len(self.client_ids) > 1:
                MSE_LOGGER.warning('[Radar] radar_client_id가 없는 과속 카메라는 첫 레이더 %s를 씁니다(레이더 %s대). '
                                   'cameras.json에 radar_client_id를 적어 주세요.', self.client_ids[0], len(self.client_ids))
            client_id = self.client_ids[0]
        client_id = int(client_id)
        with self._lock:
            radar = self._inputs.get(client_id)
            if radar is None:
                if client_id not in self.client_ids:
                    MSE_LOGGER.warning('[Radar] client %s is not in routing_table.json %s', client_id, self.client_ids)
                radar = self._inputs[client_id] = MseRadarInput(self, client_id)
            return radar

    def start(self):
        with self._lock:
            if self._closed:
                return False
            if self._process is not None and self._process.poll() is None:
                return True
            if self._thread is not None and self._thread.is_alive():
                return False
            if time.monotonic() < self._retry_at:
                return False
            process = None
            try:
                cfg = json.loads(self.config_path.read_text(encoding='utf-8'))
                library = str(Path(cfg['shared_lib_path']).resolve())
                env = os.environ.copy()
                for name in ('PYTHONPATH', 'LD_LIBRARY_PATH'):
                    env[name] = library + (os.pathsep + env[name] if env.get(name) else '')
                env['SMART_ACCESS_CFG_FILE_PATH'] = str(self.config_path.resolve())
                for radar in self._inputs.values():
                    radar.reset()
                self._error = None
                process = subprocess.Popen(
                    ['/usr/bin/python3', '-u', os.path.abspath(__file__), RADAR_MSE_WORKER_FLAG,
                     *[str(c) for c in self.client_ids]],
                    env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, text=True, encoding='utf-8', errors='replace',
                    start_new_session=True)
                self._process = process
                self._thread = threading.Thread(target=self._read, args=(process,),
                                                name='radar-mse-reader', daemon=True)
                self._thread.start()
                MSE_LOGGER.info('[Radar] real MSE input started; sensors=%s', self.client_ids)
                return True
            except Exception as error:
                if process is not None:
                    self._stop_process(process)
                    process.stdout.close()
                self._fail(str(error))
                self._retry_at = time.monotonic() + 5.0
                return False

    def _fail(self, message):
        with self._lock:
            for radar in self._inputs.values():
                radar.reset()
            self._error = message
            now = time.monotonic()
            if now - self._last_log >= 30.0:
                MSE_LOGGER.warning('[Radar] real MSE input: %s', message)
                self._last_log = now

    def error(self):
        with self._lock:
            return 'closed' if self._closed else self._error

    def _accept(self, record):
        if record.get('kind') == 'error':
            raise ValueError(str(record.get('message', 'SDK error')))
        if record.get('kind') == 'ready':
            return
        client_id = record.get('client_id')
        if record.get('kind') != 'objects' or client_id not in self.client_ids:
            raise ValueError('unexpected MSE message or sensor')
        with self._lock:
            radar = self._inputs.get(client_id)
            self._error = None
        if radar is not None:  # 이 레이더를 쓰는 카메라가 없으면 버립니다.
            radar.accept(record)

    def _read(self, process):
        try:
            while True:
                line = process.stdout.readline(MSE_MAX_LINE + 1)
                if not line:
                    break
                if len(line) > MSE_MAX_LINE:
                    raise ValueError('MSE worker message exceeds size limit')
                if line.startswith(MSE_PREFIX):
                    self._accept(json.loads(line[len(MSE_PREFIX):]))
            if not self._closed:
                self._fail('MSE worker stopped')
        except Exception as error:
            if not self._closed:
                self._fail(str(error))
        finally:
            self._stop_process(process)
            process.stdout.close()
            with self._lock:
                for radar in self._inputs.values():
                    radar.reset()
                self._retry_at = time.monotonic() + 5.0

    @staticmethod
    def _stop_process(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)

    def close(self):
        with self._lock:
            self._closed = True
            process, thread = self._process, self._thread
            for radar in self._inputs.values():
                radar.reset()
        if process is not None:
            self._stop_process(process)
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=7)
        return ((process is None or process.poll() is not None)
                and (thread is None or not thread.is_alive()))


class MseRadarInput:
    """레이더 1대(client_id)의 최근 프레임. 수신·워커 관리는 MseRadarHub가 합니다."""

    def __init__(self, hub, client_id):
        self.hub = hub
        self.client_id = int(client_id)
        self._lock = threading.RLock()
        self._latest = None
        self._last_timestamp = None
        self._frame_listeners = []
        self._history = deque(maxlen=64)  # 최근 레이더 프레임(약 8초). 화면 두 곳이 같은 프레임을 그리도록 시각으로 찾습니다.
        self._replay_frames = deque()     # 최근 REPLAY_KEEP_SEC 동안의 레이더 프레임(과속 재현 묶음 radar.jsonl용)

    def add_frame_listener(self, listener):
        """레이더 프레임마다 listener({'timestamp_us','arrival','objects','client_id'})를 수신 스레드에서 호출합니다."""
        with self._lock:
            if listener not in self._frame_listeners:
                self._frame_listeners.append(listener)

    def start(self):
        return self.hub.start()

    def reset(self):
        """워커 재시작·오류 때 지난 프레임을 버립니다(센서 시각 기준도 새로 잡음)."""
        with self._lock:
            self._latest = None
            self._last_timestamp = None

    def accept(self, record):
        stamp = record.get('timestamp_us')
        rows = record.get('objects')
        if type(stamp) is not int or stamp <= 0 or not isinstance(rows, list) or len(rows) > 1024:
            raise ValueError('invalid MSE frame')
        objects, dropped, ids = [], [], set()
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError('invalid MSE object')
            oid, status = row.get('id'), row.get('status')
            if (type(oid) is not int or not 0 <= oid <= 65535 or oid in ids
                    or type(status) is not int or not 0 <= status <= 255):
                raise ValueError('invalid or duplicate MSE object identity')
            ids.add(oid)
            for key in ('x_m', 'y_m', 'z_m', 'speed_mps', 'heading_rad', 'quality'):
                value = row.get(key)
                if type(value) not in (int, float) or not math.isfinite(value):
                    raise ValueError('non-finite MSE object field')
            if not 0 <= row['speed_mps'] <= 300.0/3.6:
                raise ValueError('MSE absolute speed outside 0..300 km/h')
            if status != 0:  # Vendor definition: 0 = object, 2 = guardrail.
                dropped.append(dict(row))  # 판정·화면에는 안 쓰고 분석 기록(.infer.jsonl radar.dropped)에만 남깁니다.
                continue
            obj = dict(row)
            obj['speed_kmh'] = row['speed_mps'] * 3.6
            objects.append(obj)
        with self._lock:
            # A repeated timestamp does not refresh an old frame. A backwards timestamp
            # invalidates the old observation and becomes the baseline for a sensor reboot.
            if self._last_timestamp is not None and stamp <= self._last_timestamp:
                if stamp < self._last_timestamp:
                    self._latest = None
                    self._history.clear()
                    self._last_timestamp = stamp
                return
            self._last_timestamp = stamp
            self._latest = {'timestamp_us': stamp, 'arrival': time.monotonic(), 'objects': objects,
                            'dropped': dropped, 'client_id': self.client_id}
            self._history.append(self._latest)
            self._replay_frames.append(self._latest)
            while self._replay_frames[0]['arrival'] < self._latest['arrival'] - self.REPLAY_KEEP_SEC:
                self._replay_frames.popleft()
            latest, listeners = self._latest, list(self._frame_listeners)
        for listener in listeners:
            try:
                listener(latest)
            except Exception as error:
                MSE_LOGGER.error('[Radar] frame listener failed: %s', error)

    REPLAY_KEEP_SEC = 180.0  # 재현 묶음용 보관 시간(초): 판정 앞 구간 + 따라가기 최대 30초 + 원본 추출·번호판 읽기 대기보다 길게

    def frames_between(self, t0, t1):
        """도착 시각이 t0~t1인 레이더 프레임 목록(오래된 것부터, 최근 REPLAY_KEEP_SEC 안)."""
        with self._lock:
            return [f for f in self._replay_frames if t0 <= f['arrival'] <= t1]

    def frame_at(self, t_arrival, max_gap=0.3, max_age=1.0):
        """도착 시각 t_arrival에 가장 가까운 레이더 프레임 {'timestamp_us','arrival','objects'} (없으면 None).
        t_arrival이 최신 프레임보다 미래면(지연값이 음수라 맞는 레이더 값이 아직 안 온 경우) 최신 프레임을 돌려줍니다.
        t_arrival=None이면 최신 프레임."""
        if self.hub.error():
            return None
        with self._lock:
            latest = self._latest
            if latest is None or time.monotonic() - latest['arrival'] > max_age:
                return None
            if t_arrival is None or t_arrival >= latest['arrival']:
                return latest
            best = min(self._history, key=lambda f: abs(f['arrival'] - t_arrival))
            return best if abs(best['arrival'] - t_arrival) <= max_gap else None

    def get_status_lines(self):
        """GUI 레이더 상태 줄: 상태(live·stale·waiting·error·closed), 최근 프레임 물체 수와 앞 3개의 속도."""
        error = self.hub.error()
        with self._lock:
            latest = self._latest
            age = time.monotonic() - latest['arrival'] if latest else None
            if error == 'closed':
                state = 'closed'
            elif error:
                state = 'error'
            elif latest and 0 <= age <= 1.0:
                state = 'live'
            elif latest:
                state = 'stale'
            else:
                state = 'waiting'
            rows = [dict(row) for row in latest['objects']] if state == 'live' else []
        name = f" {self.client_id}" if len(self.hub.client_ids) > 1 else ""
        lines = [f"RADAR{name} {state.upper()} | objects: {len(rows)}"]
        if rows:
            lines.append('Sensor: ' + ' / '.join(
                f"R{row['id']} {row['speed_kmh']:.1f} km/h" for row in rows[:3]))
        return lines


RADAR_EVENT_TID_BASE = 1_000_000  # 레이더 트랙 이벤트 tid 공간(RGB 트랙 ID와 겹치지 않게)


def speeding_lane_settings(cfg):
    """과속 차로(카메라)별 판정 설정: 속도를 재는 구간 measure (가까운 끝, 먼 끝)(레이더 거리 m)."""
    lo, hi = (float(v) for v in (cfg.get("measure_m") or (30.0, 80.0)))
    return {"measure": (min(lo, hi), max(lo, hi))}


class RadarSpeedJudge:
    """레이더 트랙 기준 과속 판정기. 레이더(client_id)마다 하나씩 둡니다.

    - ROI(단속 차로): 측정 구간(measure_m) 안에서, ROI를 레이더 좌표로 바꾼 다각형 안에 lane_min_samples 이상 찍힌
      트랙만 그 카메라의 판정 대상입니다. 측정 구간 끝을 지날 때(또는 레이더가 놓칠 때)까지 모자라면 그 차로는 판정하지
      않습니다(로그만 남김). 판정 순간(레이더가 놓쳤으면 마지막으로 본 위치)에도 차로 안이어야 합니다(차로를 벗어난 차는
      이 차로의 차가 아님). 속도 샘플은 ROI와 상관없어서, 카메라에 안 보이는 먼 곳에서 잰 속도도 씁니다.
    - 방향: 센서로 다가오는 차만 단속합니다(트랙을 처음 본 거리보다 2m 넘게 가까워진 것, _approaching).
    - 속도: 측정 구간(레이더 거리, measure_m) 안 샘플의 중앙값.
    - 판정 시점: 측정 구간 가까운 끝을 지날 때입니다. 그 전에 레이더가 놓치면 놓쳤을 때 판정합니다.
    - 트랙당 이벤트 1회. 과속을 낸 점이 사라진 자리 근처에 곧 새로 잡힌 점은 재검출로 보고 판정하지 않습니다(_track_for).
    - 차량 상자가 없는 과속(ghost·excluded)은 여기서 거르지 않고, 판정 구간에 어떤 상자가 붙었는지로 이벤트 뒤에 가립니다
      (SpeedingDetector speeding_box_verdict, no_vehicle_kind).
    """
    _by_client = {}
    _shared_lock = threading.Lock()

    @classmethod
    def for_radar(cls, radar):
        with cls._shared_lock:
            judge = cls._by_client.get(radar.client_id)
            if judge is None or judge.radar is not radar:
                judge = cls._by_client[radar.client_id] = cls(radar)
                radar.add_frame_listener(judge.on_frame)
            return judge

    def __init__(self, radar=None, cfg=None):
        self.radar = radar
        self._cfg_override = cfg
        self._lock = threading.Lock()
        self._tracks = {}            # 레이더 id -> 트랙 상태
        self._fired_lost = deque(maxlen=64)
        self._seq = 0
        self._consumers = {}         # camera_key -> 이벤트 deque
        self._frame_hooks = []
        self._camera_zones = {}      # camera_key -> 차로 {polygon, 측정 구간}(set_camera_zone)
        # 레이더가 여러 대면 로그에 어느 레이더인지 붙입니다.
        hub = getattr(radar, 'hub', None)
        self.client_label = f"{radar.client_id}:" if hub is not None and len(hub.client_ids) > 1 else ""

    def _cfg(self):
        return self._cfg_override if self._cfg_override is not None else radar_speeding_cfg(getattr(self.radar, 'client_id', None))

    def params(self):
        cfg = self._cfg()
        zone = cfg.get("zone", {}) or {}
        limit = float(cfg.get("speed_limit_kmh", 30.0))
        margin = float(cfg.get("margin_kmh", 5.0))
        return {
            "limit": limit, "margin": margin, "threshold": limit + margin,
            "timeout": float(cfg.get("track_timeout_sec", 1.0)),
            "redetect_sec": float(cfg.get("redetect_guard_sec", 3.0)),
            "redetect_m": float(cfg.get("redetect_guard_m", 8.0)),
            "min_range": float(zone.get("min_range_m", 0.0)), "max_range": float(zone.get("max_range_m", 200.0)),
            "max_lat": float(zone.get("max_abs_lateral_m", 50.0)),
            # 레이더 좌표 다각형 [[x, y], ...](선택). ROI 다각형이 없는 차로(보정값 없음)는 이것으로 고릅니다.
            "polygon": zone.get("polygon") or None,
            "lane_min_samples": int(cfg.get("lane_min_samples", 10)),
            "keep_sec": float(cfg.get("track_keep_sec", 20.0)),
            # 판정 차로: 카메라마다 {polygon, measure}. 카메라 차로가 없으면 설정만으로 하나(None).
            "lanes": self._camera_zones or {None: dict(speeding_lane_settings(cfg), polygon=None)},
        }

    def register(self, camera_key):
        with self._lock:
            self._consumers.setdefault(camera_key, deque(maxlen=64))

    def pop_events(self, camera_key):
        with self._lock:
            q = self._consumers.setdefault(camera_key, deque(maxlen=64))
            events = list(q)
            q.clear()
            return events

    def add_frame_hook(self, hook):
        with self._lock:
            if hook not in self._frame_hooks:
                self._frame_hooks.append(hook)

    def set_camera_zone(self, camera_key, polygon, settings=None):
        """카메라 차로: ROI(단속 차로)를 레이더 좌표로 바꾼 다각형과 그 카메라의 측정 구간(speeding_lane_settings,
        없으면 이 레이더 설정). polygon이 None이면(보정값 없음·망가짐) 설정 구역(zone)으로 차로를 고릅니다.
        그 차로에서 난 이벤트는 그 카메라로만 갑니다."""
        if settings is None:
            settings = speeding_lane_settings(self._cfg())
        zones = dict(self._camera_zones)        # 통째로 바꿔 끼웁니다(params()가 잠금 없이 읽음)
        zones[camera_key] = dict(settings, polygon=polygon or None)
        self._camera_zones = zones

    @staticmethod
    def _in_bounds(obj, p):
        """설정 구역(zone)의 거리·좌우 범위 안인지(판정·보정 수집 공통)."""
        x, y = float(obj['x_m']), float(obj['y_m'])
        return p["min_range"] <= math.hypot(x, y) <= p["max_range"] and abs(y) <= p["max_lat"]

    @staticmethod
    def _in_lane(lane, x, y, p):
        """차로 다각형(없으면 설정 polygon, 그것도 없으면 범위 전체) 안인지."""
        poly = lane.get("polygon") or p.get("polygon")
        return point_in_polygon(poly, x, y) if poly else True

    def on_frame(self, frame):
        p = self.params()
        arrival = float(frame['arrival'])
        events, near = [], []
        with self._lock:
            for obj in frame.get('objects', []):
                if not self._in_bounds(obj, p):
                    continue
                x, y = float(obj['x_m']), float(obj['y_m'])
                st = self._track_for(obj, arrival, p)
                st['last_arrival'] = arrival
                st['samples'].append((arrival, frame.get('timestamp_us'), float(obj['speed_kmh']), x, y))
                while st['samples'] and st['samples'][0][0] < arrival - p["keep_sec"]:
                    st['samples'].popleft()
                rng = math.hypot(x, y)
                for key, lane in p["lanes"].items():
                    lo, hi = lane["measure"]
                    if not self._in_lane(lane, x, y, p):
                        continue
                    if lo <= rng <= hi:
                        st['lane_hits'][key] = st['lane_hits'].get(key, 0) + 1
                    elif key in st.get('lane_late', ()):
                        # 측정 구간에서는 차로 안에 한 번도 안 찍혔다가 구간을 지난 뒤에야 차로에 들어온 점(로그 한 번)
                        st['lane_late'].discard(key)
                        logger.info(f"[RADAR SPEEDING] {self.client_label}R{st['radar_id']} seq={st['seq']} 측정 구간"
                                    f"({lo:.0f}~{hi:.0f}m)을 지난 뒤에 차로에 들어와(x={x:.1f} y={y:.1f}, "
                                    f"{float(obj['speed_kmh']):.1f}km/h) 판정하지 않습니다.")
                self._judge(st, p, events, near, lost=False)
            for oid in [k for k, st in self._tracks.items() if arrival - st['last_arrival'] > p["timeout"]]:
                st = self._tracks.pop(oid)
                self._judge(st, p, events, near, lost=True)
                if st['fired'] and st['samples'] and not st.get('released'):
                    last = st['samples'][-1]
                    self._fired_lost.append((st['last_arrival'], last[3], last[4], st.get('continues') or st['seq']))
            for ev in events:
                # 그 차로(카메라)로만 보냅니다. 카메라 차로가 없으면(설정 구역) 모든 카메라로.
                keys = [ev['camera_key']] if ev.get('camera_key') is not None else list(self._consumers)
                for key in keys:
                    self._consumers.setdefault(key, deque(maxlen=64)).append(ev)
            hooks = list(self._frame_hooks)
        for ev in events:
            logger.warning(
                f"[RADAR SPEEDING] {self.client_label}R{ev['radar_id']} seq={ev['seq']} "
                f"median={ev['median_kmh']:.1f}km/h (min {ev['min_kmh']:.1f} / max {ev['max_kmh']:.1f}, n={ev['samples']}, "
                f"{ev['window_range_m'][0]:.0f}->{ev['window_range_m'][1]:.0f}m) > "
                f"{ev['threshold_kmh']:.1f} (limit {ev['limit_kmh']:.1f} + margin {ev['margin_kmh']:.1f}) "
                f"at x={ev['x_m']:.1f} y={ev['y_m']:.1f} {ev['decided_by']} first={ev['track_first_range_m']:.0f}m"
            )
        for ev in near:
            # 분석용: 측정은 끝났고 기준(제한+여유) 아래지만 제한속도는 넘은 차(기준값이 맞는지 볼 때)
            logger.info(
                f"[RADAR SPEEDING] {self.client_label}R{ev['radar_id']} seq={ev['seq']} 과속 아님"
                f"(제한 {ev['limit_kmh']:.0f} 넘음, 기준 {ev['threshold_kmh']:.0f} 이하) median={ev['median_kmh']:.1f}km/h "
                f"(min {ev['min_kmh']:.1f} / max {ev['max_kmh']:.1f}, n={ev['samples']}, "
                f"{ev['window_range_m'][0]:.0f}->{ev['window_range_m'][1]:.0f}m) cam={ev['camera_key']} "
                f"at x={ev['x_m']:.1f} y={ev['y_m']:.1f} {ev['decided_by']} first={ev['track_first_range_m']:.0f}m"
            )
        if hooks:
            # 보정 기록용: ROI 차로는 지금 보정값으로 만든 것이라 빼고, 설정 구역만 씁니다.
            calib_objs = [obj for obj in frame.get('objects', [])
                          if self._in_bounds(obj, p)
                          and self._in_lane({}, float(obj['x_m']), float(obj['y_m']), p)]
        for hook in hooks:
            try:
                hook(frame, calib_objs)
            except Exception as e:
                logger.error(f"[RADAR] frame hook failed: {e}")

    def _track_for(self, obj, arrival, p):
        """ID 재사용(timeout 초과 후 재등장)은 새 트랙. 이벤트를 낸 차량 근처에서 새로 잡힌 트랙은 이벤트 표시를 물려받고
        (같은 차 재검출), 따라가기(position_at)가 이 트랙으로 이어집니다(continues = 처음 이벤트를 낸 트랙 seq)."""
        oid = int(obj['id'])
        st = self._tracks.get(oid)
        if st is not None and arrival - st['last_arrival'] <= p["timeout"]:
            return st
        self._seq += 1
        st = {'seq': self._seq, 'radar_id': oid, 'first_arrival': arrival, 'last_arrival': arrival,
              'samples': deque(maxlen=1024), 'fired': False, 'lane_hits': {}, 'done': set()}
        x, y = float(obj['x_m']), float(obj['y_m'])
        candidates = list(self._fired_lost) + [
            (other['last_arrival'], other['samples'][-1][3], other['samples'][-1][4], other.get('continues') or other['seq'])
            for other in self._tracks.values() if other['fired'] and other['samples'] and other['last_arrival'] < arrival
            and not other.get('released')]
        for lost_at, lx, ly, root in candidates:
            if arrival - lost_at <= p["redetect_sec"] and math.hypot(x - lx, y - ly) <= p["redetect_m"]:
                st['fired'], st['continues'] = True, root
                logger.info(f"[RADAR SPEEDING] {self.client_label}R{oid} seq={self._seq}는 직전 이벤트 차량의 재검출로 보고 이벤트 대상에서 뺍니다.")
                break
        self._tracks[oid] = st
        return st

    @staticmethod
    def _approaching(st):
        """트랙을 처음 본 거리보다 지금 2m 넘게 가까워졌는지(다가오는 차만 단속합니다)."""
        first, last = st['samples'][0], st['samples'][-1]
        return math.hypot(last[3], last[4]) - math.hypot(first[3], first[4]) < -2.0

    def receding_at(self, t_arrival, max_dt=0.3, max_ahead=1.0):
        """t_arrival(레이더 도착 시각 기준)에 레이더에서 멀어지고 있던 물체들의 위치 [(x, y), ...].
        멀어짐 = 그 트랙을 처음 본 거리보다 2m 넘게 멀어짐. 번호판이 멀어지는 차 것인지 가리는 데 씁니다(plate_on_receding).
        t_arrival이 최신 샘플보다 미래면(지연값이 음수라 이 영상 시각의 레이더 값이 아직 안 옴) position_at처럼
        max_ahead초까지는 최근 0.5초 이동으로 앞으로 밀어 계산합니다."""
        out = []
        with self._lock:
            for st in self._tracks.values():
                if not st['samples']:
                    continue
                first, last = st['samples'][0], st['samples'][-1]
                ahead = t_arrival - last[0]
                if 0.0 < ahead <= max_ahead:
                    ref = next((q for q in st['samples'] if q[0] >= last[0] - 0.5), first)
                    span = last[0] - ref[0]
                    k = ahead / span if span >= 0.05 else 0.0
                    x, y = last[3] + (last[3] - ref[3]) * k, last[4] + (last[4] - ref[4]) * k
                else:
                    best = min(st['samples'], key=lambda q: abs(q[0] - t_arrival))
                    if abs(best[0] - t_arrival) > max_dt:
                        continue
                    x, y = best[3], best[4]
                if math.hypot(x, y) - math.hypot(first[3], first[4]) > 2.0:
                    out.append((x, y))
        return out

    def _judge(self, st, p, events, near, lost):
        """트랙 하나를 차로(카메라)마다 판정합니다(판정 시점은 클래스 설명). lost: 레이더가 이 트랙을 놓침.
        판정한 차로는 측정이 모자라거나 과속이 아니어도 다시 보지 않습니다(done).
        events: 과속을 모을 목록, near: 과속은 아니지만 제한속도를 넘은 차를 모을 목록(분석 로그)."""
        if st['fired'] or len(st['samples']) < 2 or not self._approaching(st):
            return
        last = st['samples'][-1]
        rng = math.hypot(last[3], last[4])
        for key, lane in p["lanes"].items():
            if key in st['done']:
                continue
            lo, hi = lane["measure"]
            if not (lost or rng < lo):
                continue
            # 측정 구간 안에서 차로 안에 찍힌 횟수가 모자라면 이 차로의 차가 아닙니다. 한 번도 안 찍힌 점은 여기서는
            # 로그를 남기지 않고, 뒤늦게 차로에 들어오면 그때 남깁니다(on_frame, lane_late).
            hits = st['lane_hits'].get(key, 0)
            if hits < p["lane_min_samples"]:
                st['done'].add(key)
                if not hits:
                    st.setdefault('lane_late', set()).add(key)
                else:
                    logger.info(f"[RADAR SPEEDING] {self.client_label}R{st['radar_id']} seq={st['seq']} 측정 구간"
                                f"({lo:.0f}~{hi:.0f}m)에서 차로 안에 찍힌 횟수가 모자라({hits}/{p['lane_min_samples']}, "
                                f"x={last[3]:.1f} y={last[4]:.1f}, {last[2]:.1f}km/h, {'놓침' if lost else '측정 구간 끝'}) "
                                f"판정하지 않습니다.")
                continue
            st['done'].add(key)
            # 판정 위치가 차로 밖이면 이 차로의 차가 아닙니다(차로를 벗어난 차). 판정하지 않고 끝냅니다
            # (나중에 다시 차로에 들어와도 보지 않음: 판정은 이 순간 한 번만).
            if not self._in_lane(lane, last[3], last[4], p):
                logger.info(f"[RADAR SPEEDING] {self.client_label}R{st['radar_id']} seq={st['seq']} 판정 위치가 차로 밖"
                            f"(x={last[3]:.1f} y={last[4]:.1f}, {last[2]:.1f}km/h, {'놓침' if lost else '측정 구간 끝'})"
                            f"이라 판정하지 않습니다.")
                continue
            ev = self._evaluate(st, p, lo, hi)
            if ev is None:
                continue
            # 판정한 까닭: 레이더가 놓침 / 측정 구간 끝을 지나서
            ev.update(camera_key=key, lane_hits=hits, decided_by="radar_lost" if lost else "passed_near_end")
            if ev['median_kmh'] <= p["threshold"]:
                if ev['median_kmh'] > p["limit"]:
                    near.append(ev)
                continue
            st['fired'] = True        # 이 트랙은 더 판정하지 않습니다.
            events.append(ev)
            return

    def release(self, seq):
        """seq 트랙이 낸 과속이 관제로 안 가게 됐을 때(레이더 점에 차량 상자가 없음, 컨테이너·리치스태커에 붙음)
        부릅니다(SpeedingDetector). 그 과속의 재검출로 보고 판정에서 뺐던 트랙을 다시 판정 대상으로 돌리고,
        앞으로도 이 트랙 근처에 새로 잡힌 점을 재검출로 보지 않습니다. 그 트랙 자신은 다시 판정하지 않습니다."""
        with self._lock:
            self._fired_lost = deque((q for q in self._fired_lost if q[3] != seq), maxlen=64)
            for st in self._tracks.values():
                if st['seq'] == seq:
                    st['released'] = True
                elif st.get('continues') == seq:
                    st['fired'] = False
                    del st['continues']

    def _evaluate(self, st, p, lo, hi):
        """측정 구간(레이더 거리 lo~hi m) 안 샘플로 잰 결과(이벤트 dict 모양, 속도 중앙값 median_kmh).
        과속인지는 부르는 쪽이 정합니다. 샘플 수는 부르는 쪽이 차로 안 횟수(lane_min_samples)로 이미 봤습니다.
        구간 안 샘플이 하나도 안 남았으면(track_keep_sec보다 오래 걸려 지나간 느린 물체) None."""
        win = [q for q in st['samples'] if lo <= math.hypot(q[3], q[4]) <= hi]
        if not win:
            return None
        speeds = [q[2] for q in win]
        median = float(np.median(speeds))
        last, first = st['samples'][-1], st['samples'][0]
        return {
            'seq': st['seq'], 'radar_id': st['radar_id'], 'tid': RADAR_EVENT_TID_BASE + st['seq'],
            'median_kmh': median, 'min_kmh': float(min(speeds)), 'max_kmh': float(max(speeds)),
            'samples': len(win), 'window_arrival': [win[0][0], win[-1][0]], 'decision_arrival': last[0],
            'measure_m': [lo, hi],
            'window_range_m': [round(math.hypot(win[0][3], win[0][4]), 1), round(math.hypot(win[-1][3], win[-1][4]), 1)],
            'sensor_ts': last[1], 'x_m': last[3], 'y_m': last[4],
            'limit_kmh': p["limit"], 'margin_kmh': p["margin"], 'threshold_kmh': p["threshold"],
            # 이 차가 지나온 레이더 경로 (도착 시각, x, y, 속도): 번호판 사진 구간 고르기
            'path': [(q[0], q[3], q[4], q[2]) for q in st['samples']],
            # 분석용: 측정 구간 레이더 값 하나하나 [판정 시각 기준 초, 거리 m, x, y, 속도 km/h]와 이 트랙을 처음 본 거리·시각
            'window_samples': [[round(q[0] - last[0], 3), round(math.hypot(q[3], q[4]), 2), round(q[3], 2), round(q[4], 2),
                                round(q[2], 2)] for q in win],
            'track_first_range_m': round(math.hypot(first[3], first[4]), 1),
            'track_first_sec': round(first[0] - last[0], 2),
        }

    def position_at(self, seq, t_arrival, max_dt=None, max_ahead=1.0):
        """seq 트랙에서 t_arrival(레이더 도착 시각 기준)에 가장 가까운 샘플 (x, y, speed_kmh).
        max_dt를 주면 그보다 시간이 먼 샘플뿐일 때(구역을 벗어났거나 트랙이 끊김) None.
        t_arrival이 최신 샘플보다 미래면(지연값이 음수라 이 영상 시각의 레이더 값이 아직 안 옴) max_ahead초까지는
        최근 0.5초 이동으로 앞으로 밀어 계산합니다."""
        with self._lock:
            # 그 트랙, 없으면 그 트랙을 이어받은 트랙(레이더 번호가 바뀐 같은 차, continues) 중 가장 최근 것
            cands = [st for st in self._tracks.values() if st['samples'] and (st['seq'] == seq or st.get('continues') == seq)]
            if not cands:
                return None
            st = max(cands, key=lambda c: c['last_arrival'])
            last = st['samples'][-1]
            ahead = t_arrival - last[0]
            if 0.0 < ahead <= max_ahead:
                ref = next((q for q in st['samples'] if q[0] >= last[0] - 0.5), st['samples'][0])
                span = last[0] - ref[0]
                if span < 0.05:
                    return last[3], last[4], last[2]
                return (last[3] + (last[3] - ref[3]) / span * ahead, last[4] + (last[4] - ref[4]) / span * ahead,
                        last[2])
            best = min(st['samples'], key=lambda q: abs(q[0] - t_arrival))
            if max_dt is not None and abs(best[0] - t_arrival) > max_dt:
                return None
            return best[3], best[4], best[2]

    def rows_for_frame(self, frame):
        """레이더 프레임 한 장의 모든 객체를 화면 표시 행으로(어느 카메라 차로에도 없는 객체는 in_zone=False).
        속도는 그 프레임 도착 시각 ±0.25초 트랙 속도 중앙값(구역 밖은 측정값 그대로)."""
        if frame is None:
            return []
        p = self.params()
        arrival = float(frame['arrival'])
        rows = []
        with self._lock:
            for obj in frame.get('objects', []):
                x, y = float(obj['x_m']), float(obj['y_m'])
                in_zone = (self._in_bounds(obj, p)
                           and any(self._in_lane(lane, x, y, p) for lane in p["lanes"].values()))
                st = self._tracks.get(int(obj['id'])) if in_zone else None
                around = [s[2] for s in st['samples'] if abs(s[0] - arrival) <= 0.25] if st else []
                speed = float(np.median(around)) if around else float(obj['speed_kmh'])
                rows.append({'radar_id': int(obj['id']), 'x_m': float(obj['x_m']), 'y_m': float(obj['y_m']),
                             'speed_kmh': speed, 'over': in_zone and speed > p["threshold"], 'in_zone': in_zone})
        return rows


def point_in_polygon(poly, x, y):
    inside, n = False, len(poly)
    for i in range(n):
        (x1, y1), (x2, y2) = poly[i], poly[(i + 1) % n]
        if (y1 > y) != (y2 > y) and x < (x2 - x1) * (y - y1) / ((y2 - y1) or 1e-12) + x1:
            inside = not inside
    return inside


def roi_radar_polygon(roi_norm, rc):
    """카메라 ROI(정규화 화면 좌표)를 레이더 지면 좌표 다각형 [[x, y], ...]으로 바꿉니다(호모그래피의 역변환).
    호모그래피가 없거나 보정이 망가졌으면(거의 특이 행렬, 정상 보정은 조건수 1e4 안팎) None.
    ROI 꼭짓점이 레이더 뒤쪽이나 수평선 너머로 가도(화면 전체 ROI 등) None입니다. rc: 그 레이더 보정값(radar_camera_cfg)."""
    H, size = rc.get("homography"), rc.get("image_size")
    if not H or not size or not roi_norm or len(roi_norm) < 3:
        return None
    H = np.asarray(H, dtype=np.float64).reshape(3, 3)
    if not np.all(np.isfinite(H)) or np.linalg.cond(H) > 1e7:
        return None
    Hi = np.linalg.inv(H)
    pts = [Hi @ np.array([float(px) * float(size[0]), float(py) * float(size[1]), 1.0]) for px, py in roi_norm]
    if any(abs(p[2]) < 1e-12 for p in pts) or len({bool(p[2] > 0) for p in pts}) != 1:
        return None
    poly = [[round(float(p[0] / p[2]), 2), round(float(p[1] / p[2]), 2)] for p in pts]
    return poly if all(x > 0 for x, _ in poly) else None


def colocated_projector(col, shape, reflector_z=0.5):
    """카메라·레이더가 위아래로 붙어 같은 정면을 볼 때의 기하 투영."""
    size = col.get("image_size") or [shape[1], shape[0]]
    s = shape[1] / float(size[0])
    f = float(col["f_px"]) * s
    cx, cy = shape[1] / 2.0, shape[0] / 2.0
    yaw, pitch = math.radians(float(col.get("yaw_deg", 0.0))), math.radians(float(col.get("pitch_deg", 0.0)))
    cam_h = float(col.get("cam_height_m", 1.7))

    def project(x, y):
        x, y = float(x), float(y)
        if x <= 0.5:
            return None
        az = math.atan2(y, x) - yaw
        el = math.atan2(cam_h - reflector_z, x) - pitch  # pitch: 카메라 광축 하향각(+)
        if abs(az) >= math.radians(85) or abs(el) >= math.radians(85):
            return None
        return cx - f * math.tan(az), cy + f * math.tan(el)
    return project


def radar_camera_projector(shape, rc=None):
    """레이더 지면 (x, y) → 지금 추론 프레임 픽셀 (u, v) 함수.
    호모그래피가 있으면 그것을, 없으면 같은 정면 기하 모델(radar_camera.colocated)을 씁니다. 둘 다 없으면 None.
    rc: 이 카메라 레이더의 보정값(radar_camera_cfg). 없으면 radar_camera."""
    rc = SYS_CFG["radar_camera"] if rc is None else rc
    H = rc.get("homography")
    if not H or shape is None:
        col = rc.get("colocated") or {}
        if shape is not None and col.get("enabled") and col.get("f_px"):
            return colocated_projector(col, shape)
        return None
    H = np.asarray(H, dtype=np.float64).reshape(3, 3)
    size = rc.get("image_size") or [shape[1], shape[0]]
    sx, sy = shape[1] / float(size[0]), shape[0] / float(size[1])

    def project(x, y):
        v = H @ np.array([float(x), float(y), 1.0])
        if abs(v[2]) < 1e-9:
            return None
        return float(v[0] / v[2] * sx), float(v[1] / v[2] * sy)
    return project


def box_point_distance(t, u, v):
    """레이더 점(u, v)과 차량 박스 '하단 띠'의 거리(px). 점이 띠 안이면 0.
    띠 = 가로는 박스 폭, 세로는 박스 높이의 하단 35% ~ 박스 아래 30%까지.
    레이더 대표점은 가까운 차일수록(특히 큰 트럭) 박스 하단보다 아래로 찍히고 좌우로도 흔들리므로,
    하단 중앙 한 점까지의 거리 대신 이 띠까지의 거리로 비교합니다."""
    x1, y1, x2, y2 = (float(c) for c in t[:4])
    h = max(1.0, y2 - y1)
    top, bottom = y2 - 0.35 * h, y2 + 0.30 * h
    dx = 0.0 if x1 <= u <= x2 else min(abs(u - x1), abs(u - x2))
    dy = 0.0 if top <= v <= bottom else min(abs(v - top), abs(v - bottom))
    return math.hypot(dx, dy)


def box_ground_range(box, shape, rc=None):
    """차량 박스 아래 변 가운데를 호모그래피 역변환으로 레이더 지면 위치로 바꿔, 레이더에서 그 박스까지의 거리(m).
    레이더 점의 거리와 비교해 허상을 거르는 데 씁니다(box_range_ratio). 호모그래피가 없거나, 박스가 화면 끝에 닿아
    아래 변이 땅에 닿은 곳이 아니면 None. shape: 추론 프레임 크기, rc: 이 카메라 레이더의 보정값."""
    rc = SYS_CFG["radar_camera"] if rc is None else rc
    H = rc.get("homography")
    if not H or shape is None:
        return None
    h, w = shape[:2]
    x1, y1, x2, y2 = (float(c) for c in box[:4])
    if y2 >= h - 7 or x1 <= 2 or x2 >= w - 3:
        return None
    size = rc.get("image_size") or [w, h]
    g = np.linalg.inv(np.asarray(H, dtype=np.float64).reshape(3, 3)) @ np.array(
        [(x1 + x2) / 2.0 * float(size[0]) / w, y2 * float(size[1]) / h, 1.0])
    if abs(g[2]) < 1e-9:
        return None
    return float(math.hypot(g[0] / g[2], g[1] / g[2]))


def projection_focal_px(frame_shape, rc=None):
    """지금 투영의 초점거리(추론 프레임 px). 같은 정면 기하 모델일 때만 알 수 있고, 호모그래피면 None."""
    rc = SYS_CFG["radar_camera"] if rc is None else rc
    col = rc.get("colocated") or {}
    if rc.get("homography") or not col.get("enabled") or not col.get("f_px") or frame_shape is None:
        return None
    size = col.get("image_size") or [frame_shape[1], frame_shape[0]]
    return float(col["f_px"]) * frame_shape[1] / float(size[0])


def size_consistent(t, row, focal_px):
    """박스 폭이 레이더 거리에서 차 한 대(폭 1.8m의 0.4~4배)로 보일 만한 크기인지(focal_px가 None이면 검사 안 함)."""
    if focal_px is None:
        return True
    rng = max(1.0, math.hypot(float(row['x_m']), float(row['y_m'])))
    ratio = (float(t[2]) - float(t[0])) / (focal_px * 1.8 / rng)
    return 0.4 <= ratio <= 4.0


def box_band_in_roi(t, roi_poly):
    """차량 박스 하단 띠(박스 높이 아래 35%)가 ROI(단속 차로, 추론 프레임 px 다각형)에 조금이라도 걸치는지.
    ROI가 없으면(점 3개 미만) True. 가까이 와서 박스 아래가 ROI 밖으로 나간 차도 띠 위쪽이 걸치면 인정합니다."""
    if roi_poly is None or len(roi_poly) < 3:
        return True
    poly = [(float(q[0]), float(q[1])) for q in roi_poly]
    x1, y1, x2, y2 = (float(c) for c in t[:4])
    h = max(1.0, y2 - y1)
    return any(point_in_polygon(poly, x1 + fx * (x2 - x1), y2 - fy * h)
               for fy in (0.0, 0.175, 0.35) for fx in (0.0, 0.25, 0.5, 0.75, 1.0))


def associate_radar_tracks(tracks, track_map, radar_rows, project, gate_px, extra_tracks=None, frame_shape=None,
                           focal_px=None, roi_poly=None, classes=TARGET_VEHICLES):
    """투영한 레이더 점을 gate_px 이내에서 가장 가까운 차량 박스(하단 띠, box_point_distance) 하나에 붙입니다(박스 하나에 점 하나).
    그 박스를 더 가까운 다른 점이 차지하면 다른 박스로 보내지 않고 짝 없이 둡니다(그 박스의 옆 점, shared_box_points).
    옆 박스와 억지로 짝지으면 한 차에 찍힌 두 번째 점(레이더 허상)이 옆 컨테이너·옆 차에 붙습니다.
    extra_tracks: tracks(움직이는 차량)와 짝이 안 된 점은, 정지로 보였던 박스라도 점이 하단 띠 안에 있으면 연결
    (멀리서 천천히 다가오는 큰 차는 박스가 거의 안 움직여 정지로 오판되기 때문).
    frame_shape: 주면 화면 밖으로 투영된 점(센서 옆을 지나가는 차 등)은 연결하지 않습니다.
    focal_px: 주면 박스 크기가 레이더 거리와 맞지 않는 쌍은 연결하지 않습니다(size_consistent).
    roi_poly: 주면(추론 프레임 px 다각형, 단속 차로) 하단 띠가 ROI에 걸친 박스만 연결합니다(box_band_in_roi).
    classes: 연결할 박스 클래스(기본 과속 대상 차량). 과속 판정은 RADAR_BOX_CLASSES(대상이 아닌 물체 포함)를 넘겨,
    레이더 점이 컨테이너 등에 더 가까우면 차량 대신 그 박스에 붙게 합니다.
    반환: {rgb tid: (row, (u, v))}, 그리고 모든 행의 투영점 [(row, (u, v))]."""
    projected = []
    for row in radar_rows:
        uv = project(row['x_m'], row['y_m'])
        if uv is not None:
            projected.append((row, uv))
    if frame_shape is not None:
        fh, fw = frame_shape[:2]
        usable = [i for i, (_, uv) in enumerate(projected) if -0.02 * fw <= uv[0] <= 1.02 * fw and uv[1] <= 1.15 * fh]
    else:
        usable = list(range(len(projected)))

    def pairs(cands, gate):
        out = []
        for t in cands:
            tid = int(t[4])
            if track_map.get(tid) not in classes:
                continue
            if roi_poly is not None and not box_band_in_roi(t, roi_poly):
                continue
            bx, by = (float(t[0]) + float(t[2])) / 2.0, float(t[3])
            for i in usable:
                uv = projected[i][1]
                d = box_point_distance(t, uv[0], uv[1])
                if d <= gate and size_consistent(t, projected[i][0], focal_px):
                    # 띠가 겹치는 박스끼리는 하단 중앙에 더 가까운 쪽 우선
                    out.append((d, math.hypot(uv[0] - bx, uv[1] - by), tid, i))
        return out
    matched, used_tids, used_rows = {}, set(), set()

    def take(cands):
        """점마다 가장 가까운 박스 하나만 후보로 두고, 박스마다 가장 가까운 점을 붙입니다. 후보가 있었던 점들을 돌려줍니다."""
        nearest = {}
        for c in sorted(cands):
            nearest.setdefault(c[3], c)
        for d, _, tid, i in sorted(nearest.values()):
            if tid in used_tids or i in used_rows:
                continue
            used_tids.add(tid)
            used_rows.add(i)
            matched[tid] = projected[i]
        return set(nearest)
    # 가장 가까운 박스를 다른 점에 내준 점(bumped)은 정지로 보였던 박스(extra_tracks)에도 붙이지 않습니다.
    bumped = take(pairs(tracks, gate_px)) - used_rows
    if extra_tracks is not None and len(extra_tracks):
        moving_ids = {int(t[4]) for t in tracks}
        take([c for c in pairs([t for t in extra_tracks if int(t[4]) not in moving_ids], 0.0) if c[3] not in bumped])
    return matched, projected


def shared_box_points(tracks, matched, projected, gate_px):
    """박스에 못 붙은 레이더 점 가운데, 다른 레이더 점이 붙은 박스의 하단 띠 gate_px 안에 있는 것
    [(row, 그 박스 tid, 그 박스에 붙은 점 row)]. 박스는 1:1이라 가까운 점 하나만 붙고, 나머지 점이 여기에 나옵니다
    (차 한 대를 레이더가 점 둘로 잡은 경우 등). tracks·matched·projected: associate_radar_tracks에 넘긴 박스와 그 결과."""
    held = {id(row) for row, _ in matched.values()}
    boxes = {int(t[4]): t for t in tracks if int(t[4]) in matched}
    out = []
    for row, uv in projected:
        if id(row) in held:
            continue
        near = [(box_point_distance(t, uv[0], uv[1]), tid) for tid, t in boxes.items()]
        near = [x for x in near if x[0] <= gate_px]
        if near:
            tid = min(near)[1]
            out.append((row, tid, matched[tid][0]))
    return out


def shared_box_frames(ev, shared_votes, offset):
    """판정 구간(vote_event_track과 같은 구간) 동안 이 레이더 점이 다른 레이더 점과 한 박스에 함께 걸려 있던 기록
    (이 점이 박스에 붙었든 옆에 있었든) → (프레임 수, 가장 자주 함께 걸린 박스의 클래스,
    그 박스의 가장 느린 점보다 빨랐던 정도 km/h 중앙값).
    shared_votes: 프레임마다 적어 둔 [(카메라 시각, 레이더 id, 박스 tid, 박스 클래스, 가장 느린 점과의 속도 차 km/h), ...]
    (Camera.assoc_shared). 기록이 없으면 (0, None, None)."""
    t0 = float(ev['window_arrival'][0]) + offset - 0.5
    t1 = float(ev['decision_arrival']) + offset + 0.2
    rows = [v for v in list(shared_votes or []) if v[1] == ev['radar_id'] and t0 <= v[0] <= t1]
    if not rows:
        return 0, None, None
    classes = [v[3] for v in rows]
    diffs = sorted(v[4] for v in rows)
    return len(rows), max(set(classes), key=classes.count), diffs[len(diffs) // 2]


def box_range_ratio(ev, range_votes, offset):
    """판정 구간(vote_event_track과 같은 구간) 동안 '이 레이더 점의 거리 ÷ 그 점이 붙은 박스의 지면 거리'
    → (프레임 수, 중앙값). 진짜 차의 점이면 1에 가깝고(현장 기록 1.02~1.17), 허상은 같은 차보다 멀리 찍혀 큽니다(1.6).
    range_votes: 프레임마다 적어 둔 [(카메라 시각, 레이더 id, 거리 비율), ...](Camera.assoc_range). 기록이 없으면 (0, None)."""
    t0 = float(ev['window_arrival'][0]) + offset - 0.5
    t1 = float(ev['decision_arrival']) + offset + 0.2
    vals = sorted(v[2] for v in list(range_votes or []) if v[1] == ev['radar_id'] and t0 <= v[0] <= t1)
    return (len(vals), vals[len(vals) // 2]) if vals else (0, None)


def radar_approach_kmh(hist, rows, t):
    """레이더 점마다 거리 변화로 잰 다가오는 속도(km/h, 멀어지면 음수) → {레이더 id: 속도 또는 None}.
    hist: {레이더 id: deque[(레이더 프레임 도착 시각, 거리 m)]}(Camera.radar_range_hist, 여기서 갱신). 최근 GHOST_APPROACH_SEC초의
    거리 변화로 재고, 기록이 그 절반도 안 되면 None(아직 모름). 같은 id가 1초 넘게 끊겼거나 거리가 5m 넘게 튀면 다른 물체로 보고
    새로 잽니다. 레이더가 보고한 속도는 멈춘 점에도 4~20km/h로 찍히는 일이 있어(11/16 녹화) 거리 변화로 잽니다."""
    out = {}
    for r in rows:
        rid, rng = int(r['radar_id']), math.hypot(r['x_m'], r['y_m'])
        h = hist.get(rid)
        if h is None or t < h[-1][0] or t - h[-1][0] > 1.0 or abs(rng - h[-1][1]) > 5.0:
            h = hist[rid] = deque()
        if not h or t > h[-1][0]:
            h.append((t, rng))
        while t - h[0][0] > GHOST_APPROACH_SEC:
            h.popleft()
        span = h[-1][0] - h[0][0]
        out[rid] = (h[0][1] - h[-1][1]) / span * 3.6 if span >= GHOST_APPROACH_SEC / 2 else None
    for rid in [k for k, h in hist.items() if t - h[-1][0] > 1.0]:
        del hist[rid]
    return out


def nearer_slower_points(rows, approach):
    """레이더 점마다, 같은 방향(레이더에서 본 방위 차 GHOST_SAME_DIR_DEG 이내)으로 더 가까운 곳(이 점의 거리가 그 점 거리의
    GHOST_RANGE_RATIO배 초과)에 있는, 실제로 다가오는 점(approach: radar_approach_kmh, GHOST_SLOW_APPROACH_KMH 이상) 가운데
    가장 느린 점을 찾습니다 → [(점 row, 그 점보다 빠른 정도 km/h, 그 느린 점 row), ...]. 그런 점이 없으면 빠집니다.
    레이더 허상은 진짜 점과 같은 방향에 더 멀리·더 빠르게 찍힙니다(11/20~26 현장 기록: 거리 1.5~2.8배, 10~25km/h 빠름).
    앞차를 바짝 따라온 진짜 차는 거리가 1.0~1.1배라 여기에 안 걸립니다. 멈춰 있거나 멀어지는 점은 진짜 차가 아니라서
    기준으로 삼지 않습니다(11/16 녹화: 19m에 멈춘 점·천천히 멀어지는 점 때문에 진짜 과속 2건이 허상으로 걸러짐)."""
    out = []
    for r in rows:
        rng, az = math.hypot(r['x_m'], r['y_m']), math.atan2(r['y_m'], r['x_m'])
        near = [q for q in rows if q is not r and (approach.get(int(q['radar_id'])) or 0.0) >= GHOST_SLOW_APPROACH_KMH
                and math.hypot(q['x_m'], q['y_m']) * GHOST_RANGE_RATIO < rng
                and abs(math.degrees(az - math.atan2(q['y_m'], q['x_m']))) <= GHOST_SAME_DIR_DEG]
        if near:
            slow = min(near, key=lambda q: float(q['speed_kmh']))
            out.append((r, float(r['speed_kmh']) - float(slow['speed_kmh']), slow))
    return out


def nearer_slower_frames(ev, nearer_votes, offset):
    """판정 구간(vote_event_track과 같은 구간) 동안 이 레이더 점이, 같은 방향으로 더 가까운 곳의 점보다 GHOST_FASTER_KMH 넘게
    빨랐던 기록 → (프레임 수, 빠른 정도 km/h 중앙값, 가장 자주 나온 그 느린 점 id, 그 점 속도 중앙값).
    nearer_votes: 프레임마다 적어 둔 [(카메라 시각, 레이더 id, 빠른 정도, 느린 점 id, 느린 점 속도), ...](Camera.assoc_nearer).
    기록이 없으면 (0, None, None, None)."""
    t0 = float(ev['window_arrival'][0]) + offset - 0.5
    t1 = float(ev['decision_arrival']) + offset + 0.2
    rows = [v for v in list(nearer_votes or []) if v[1] == ev['radar_id'] and t0 <= v[0] <= t1 and v[2] > GHOST_FASTER_KMH]
    if not rows:
        return 0, None, None, None
    diffs, ids = sorted(v[2] for v in rows), [v[3] for v in rows]
    top = max(set(ids), key=ids.count)
    speeds = sorted(v[4] for v in rows if v[3] == top)
    return len(rows), diffs[len(diffs) // 2], top, speeds[len(speeds) // 2]


class RadarCameraCalibrationRecorder:
    """보정용 쌍 수집: 움직이는 차량 박스가 1개인 카메라 프레임과, 설정 구역 안 객체가 1개인 레이더 프레임을 각각 jsonl로
    남깁니다(ROI 판정 구역은 지금 보정값으로 만든 것이라 레이더 쪽에 적용하지 않음).
    시간 맞추기와 호모그래피 계산은 오프라인 보정 도구가 합니다."""
    _instance = None
    _lock = threading.Lock()

    @classmethod
    def get(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance

    def __init__(self):
        root = Path(SYS_CFG["radar_camera"]["calibration_dir"])
        if not root.is_absolute():
            root = Path(PROJECT_ROOT) / root
        root.mkdir(parents=True, exist_ok=True)
        self.path = root / f"calib_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}_{os.getpid()}.jsonl"
        self._file = self.path.open('a', encoding='utf-8', buffering=1)
        self._write_lock = threading.Lock()
        logger.info(f"[RADAR CALIB] 보정 데이터 수집 시작: {self.path}")

    def _write(self, record):
        with self._write_lock:
            self._file.write(json.dumps(record, ensure_ascii=False) + "\n")

    def radar_hook(self, frame, objs):
        """objs: 설정 구역 안 레이더 객체(ROI 판정 구역 제한 없음). 한 개뿐인 프레임만 기록합니다."""
        if len(objs) == 1:
            obj = objs[0]
            self._write({"type": "radar", "client_id": frame.get('client_id'), "t": frame['arrival'], "id": int(obj['id']),
                         "x": float(obj['x_m']),
                         "y": float(obj['y_m']), "speed_kmh": float(obj['speed_kmh'])})

    def camera_obs(self, camera_key, t_cam, pts, track, shape):
        x1, y1, x2, y2 = (float(v) for v in track[:4])
        self._write({"type": "camera", "cam": str(camera_key), "t": t_cam, "pts": pts, "tid": int(track[4]),
                     "box": [x1, y1, x2, y2], "uv": [(x1 + x2) / 2.0, y2], "shape": [int(shape[0]), int(shape[1])]})


def radar_log_points(rows, project, matched):
    """분석용(.infer.jsonl "radar") 레이더 점: 차로 안이거나 움직이는(3km/h 이상) 점만
    [레이더 id, 거리 m, x, y, 속도 km/h, 차로 안, 화면 u, v, 붙은 박스 tid]. matched: associate_radar_tracks 결과."""
    tid_of = {int(row['radar_id']): int(tid) for tid, (row, _) in matched.items()}
    points = []
    for r in rows:
        if not r['in_zone'] and abs(float(r['speed_kmh'])) < 3.0:
            continue
        x, y = float(r['x_m']), float(r['y_m'])
        uv = project(x, y) if project is not None else None
        points.append([int(r['radar_id']), round(math.hypot(x, y), 1), round(x, 2), round(y, 2),
                       round(float(r['speed_kmh']), 1), bool(r['in_zone'])]
                      + ([round(float(uv[0]), 1), round(float(uv[1]), 1)] if uv is not None else [None, None])
                      + [tid_of.get(int(r['radar_id']))])
    return points


def radar_log_dropped(frame):
    """분석용(.infer.jsonl "radar") 레이더가 보냈지만 버린 물체(status 0이 아님, 업체 정의 2 = 가드레일).
    dropped_n = 그 프레임에서 버린 개수, dropped = 그중 움직이는(3km/h 이상) 것만 [레이더 id, 거리 m, x, y, 속도 km/h, status].
    진짜 가드레일은 멈춰 있어 움직이는 것만 적습니다. 판정·화면·관제 전송에는 쓰지 않습니다
    (레이더가 차를 놓친 동안 그 차가 가드레일로 왔는지 확인용)."""
    if frame is None:
        return {}
    rows = frame.get('dropped') or []
    moving = []
    for o in rows:
        kmh = float(o['speed_mps']) * 3.6
        if kmh >= 3.0:
            x, y = float(o['x_m']), float(o['y_m'])
            moving.append([int(o['id']), round(math.hypot(x, y), 1), round(x, 2), round(y, 2), round(kmh, 1), int(o['status'])])
    return {"dropped_n": len(rows), "dropped": moving}


def vote_event_track(ev, votes, offset):
    """판정 구간(측정 구간 시작 0.5초 전 ~ 판정 0.2초 뒤) 동안 이 레이더 점이 붙었던 박스 tid 표
    → (다수 tid 또는 None, {tid: 표}). 1등이 3표 이상이고 전체의 60% 이상이어야 다수 tid입니다.
    votes: 프레임마다 적어 둔 연결 [(카메라 시각, 레이더 id, 박스 tid, 박스 클래스), ...](Camera.assoc_votes)."""
    if not votes:
        return None, {}
    t0 = float(ev['window_arrival'][0]) + offset - 0.5
    t1 = float(ev['decision_arrival']) + offset + 0.2
    counts = {}
    for ct, rid, tid, _ in list(votes):
        if rid == ev['radar_id'] and t0 <= ct <= t1:
            counts[tid] = counts.get(tid, 0) + 1
    if not counts:
        return None, {}
    tid, n = max(counts.items(), key=lambda kv: kv[1])
    if n >= 3 and n / float(sum(counts.values())) >= 0.6:
        return tid, counts
    return None, counts


def pick_event_box(voted, counts, single, live):
    """과속 이벤트의 레이더 점이 붙은 박스를 고릅니다 → (박스 tid 또는 None, 고른 방법).
    voted·counts: 판정 구간 다수결(vote_event_track), single: 판정 순간 한 프레임 연결(박스 하단 띠 + 레이더 거리-박스
    크기 검사, 없으면 None), live: 지금 화면의 박스 {tid: track}.
    - "vote": 다수결 박스가 지금 화면에 있고, 한 프레임 연결도 있거나 그 박스 표가 6개 이상
    - "frame": 위가 아니고, 한 프레임 연결이 있으며 표가 없거나 그 박스가 표 1등
    - "conflict": 한 프레임 연결이 표 1등과 달라 고르지 않음(tid None)
    - None: 한 프레임 연결도 믿을 다수결도 없음(tid None)"""
    if voted is not None and voted in live and (single is not None or counts.get(voted, 0) >= 6):
        return voted, "vote"
    if single is not None and (not counts or single == max(counts, key=counts.get)):
        return single, "frame"
    return None, ("conflict" if single is not None else None)


# 과속 판정에서 레이더 점을 붙여 보는 박스: 과속 대상 차량 + 대상이 아닌 물체
RADAR_BOX_CLASSES = (*TARGET_VEHICLES, *SPEEDING_EXCLUDED_CLASSES)


def speeding_box_verdict(assoc_tid, counts, class_of):
    """레이더 과속 이벤트에 붙은 박스로 관제에 보낼지 정합니다.
    assoc_tid: 다수결·한 프레임 연결로 고른 박스(없으면 None), counts: 판정 구간 {박스 tid: 붙은 프레임 수},
    class_of(tid): 그 박스의 클래스 번호.
    - 고른 박스가 승용차·트럭·야드트럭이면 그 차의 과속입니다(보냄).
    - 고른 박스가 컨테이너·리치스태커면 과속으로 보지 않습니다(안 보냄, 그 이름을 돌려줌).
    - 고른 박스가 없으면, 판정 구간에 차량 박스가 GHOST_MIN_BOX_FRAMES 프레임 이상 붙었을 때만 차가 있었던 것으로
      봅니다. 그만큼 안 붙었으면 과속으로 보지 않습니다(안 보냄, ghost·excluded는 no_vehicle_kind가 가름).
    반환 (과속 차량 박스 tid 또는 None, 대상이 아닌 물체 이름 또는 None, 차량 박스 프레임 수,
          대상이 아닌 박스 프레임 수, 보낼 차가 있었는지)."""
    target = max((n for tid, n in counts.items() if class_of(tid) in TARGET_VEHICLES), default=0)
    others = {tid: n for tid, n in counts.items() if class_of(tid) in SPEEDING_EXCLUDED_CLASSES}
    other = max(others.values(), default=0)
    excluded = None
    if assoc_tid is not None and class_of(assoc_tid) in SPEEDING_EXCLUDED_CLASSES:
        excluded, assoc_tid = SPEEDING_CLASS_NAMES[class_of(assoc_tid)], None
    elif assoc_tid is None and target < GHOST_MIN_BOX_FRAMES <= other:
        excluded = SPEEDING_CLASS_NAMES[class_of(max(others, key=others.get))]
    has_vehicle = excluded is None and (assoc_tid is not None or target >= GHOST_MIN_BOX_FRAMES)
    return assoc_tid, excluded, target, other, has_vehicle


def speeding_scene(tracks, track_map, radar_log, radar_id, box_tid):
    """과속 판정 순간의 화면(추론 프레임 좌표). 안 보낸 과속의 증거 사진에 그립니다(make_unsent_evidence_image).
    boxes: 레이더 점을 붙여 보는 박스 전부 [x1, y1, x2, y2, 종류 이름, tid], points: 레이더 점 전부 [레이더 id, 화면 u, v,
    속도 km/h, 붙은 박스 tid], box_tid: 이 과속의 레이더 점이 붙은 박스(못 골랐으면 다른 점과 함께 걸린 박스, 그것도 없으면
    None), same_box: 그 점과 한 박스에 걸린 다른 레이더 점 id. radar_log: 이 프레임 레이더 기록(Camera.radar_log)."""
    boxes = [[int(t[0]), int(t[1]), int(t[2]), int(t[3]), SPEEDING_CLASS_NAMES[track_map[int(t[4])]], int(t[4])]
             for t in tracks if track_map.get(int(t[4])) in RADAR_BOX_CLASSES]
    points = [[p[0], p[6], p[7], p[4], p[8]] for p in (radar_log or {}).get("points") or [] if p[6] is not None]
    shared_tid, same = next(((tid, ids) for tid, ids in (radar_log or {}).get("on_box") or [] if radar_id in ids), (None, []))
    return {"boxes": boxes, "points": points, "box_tid": box_tid if box_tid is not None else shared_tid,
            "same_box": [i for i in same if i != radar_id]}


class SpeedingDetector(BaseEventDetector):
    gui_name = "SPEEDING"
    # 과속은 자기 수신기(SpeedFrameReader: 프레임별 PTS·원본 링버퍼)로 모든 프레임을 받습니다(레이더 시각 맞춤).
    stream_reader = "SpeedFrameReader"
    stream_all_frames = True

    def process(self, tracks, track_map, frame, fid, **kwargs):
        """판정은 레이더 판정기(RadarSpeedJudge)가 센서 속도로 합니다. 실제 MSE 레이더가 없으면 이벤트도 없습니다."""
        if kwargs.get('radar_judge') is None:
            return []
        return self._process_radar_judge(tracks, track_map, frame, fid, **kwargs)

    def _process_radar_judge(self, tracks, track_map, frame, fid, **kwargs):
        """레이더 판정기가 낸 이벤트를 기존 dispatch 형식으로 바꿉니다. 판정 구역은 레이더 쪽(ROI를 바꾼 다각형)이고,
        차량 박스 연결은 ROI(단속 차로)에 걸친 박스만 씁니다."""
        judge = kwargs['radar_judge']
        camera_key = kwargs.get('camera_key')
        project = kwargs.get('radar_projector')
        offset = float(kwargs.get('radar_latency_offset', 0.0))
        camera_time = kwargs.get('camera_time')
        pts_at = kwargs.get('pts_at')
        gate = float(kwargs.get('radar_assoc_gate_px', 80))
        privacy_tracks = kwargs.get('privacy_tracks', [])
        h, w = (frame.shape[:2] if frame is not None else (0, 0))
        triggered = []
        moving = kwargs.get('radar_moving_tracks')
        moving = moving if moving is not None else tracks
        votes = kwargs.get('radar_votes')
        for ev in judge.pop_events(camera_key):
            # 이 레이더 점이 붙은 박스: 판정 구간 다수결과 판정 순간 한 프레임 연결로 고릅니다(pick_event_box).
            assoc_track, single = None, None
            if project is not None and camera_time is not None:
                # 이 카메라 프레임과 같은 순간의 레이더 위치(카메라 시각 - 지연 차)로 박스를 찾습니다.
                pos = judge.position_at(ev['seq'], camera_time - offset)
                if pos is not None:
                    row = {'radar_id': ev['radar_id'], 'x_m': pos[0], 'y_m': pos[1], 'speed_kmh': pos[2]}
                    matched, _ = associate_radar_tracks(moving, track_map, [row], project, gate, frame_shape=frame.shape
                                                        if frame is not None else None,
                                                        focal_px=projection_focal_px(frame.shape if frame is not None else None,
                                                                                     kwargs.get('radar_camera_cfg')),
                                                        roi_poly=self.roi_poly if len(self.roi_poly) >= 3 else None,
                                                        classes=RADAR_BOX_CLASSES)
                    if matched:
                        single = next(iter(matched))
            voted, counts = vote_event_track(ev, votes, offset)
            live = {int(t[4]): t for t in tracks}
            assoc_tid, method = pick_event_box(voted, counts, single, live)
            # 판정 순간 화면 기록: 이 점이 붙은 박스는 위에서 고른 박스, 못 골랐으면 판정 구간에 가장 많이 붙은 박스
            scene = speeding_scene(tracks, track_map, kwargs.get('radar_log'), ev['radar_id'],
                                   assoc_tid if assoc_tid is not None else (max(counts, key=counts.get) if counts else None))
            # 붙은 박스가 과속 대상(승용차·트럭·야드트럭)인지 봅니다. 컨테이너·리치스태커면 과속으로 보지 않습니다.
            # 박스 클래스는 지금 화면의 박스(track_map), 화면에서 사라진 박스는 표에 적어 둔 클래스로 압니다.
            vote_class = {int(v[2]): int(v[3]) for v in list(votes or [])}
            assoc_tid, excluded_class, box_frames, other_frames, has_vehicle = speeding_box_verdict(
                assoc_tid, counts, lambda box_tid: track_map.get(box_tid, vote_class.get(box_tid)))
            if excluded_class:
                logger.info(f"[RADAR SPEEDING] R{ev['radar_id']} seq={ev['seq']} {ev['median_kmh']:.1f}km/h는 레이더 점이 "
                            f"{excluded_class} 상자에 붙어({other_frames}프레임) 과속으로 보지 않습니다.")
            # 다른 레이더 점이 붙은 박스 옆에 있던 기록(ghost·excluded를 가르는 데 씀, no_vehicle_kind)
            shared_frames, shared_class, shared_faster = shared_box_frames(ev, kwargs.get('radar_shared_votes'), offset)
            if (has_vehicle and shared_frames >= GHOST_MIN_BOX_FRAMES and shared_faster is not None
                    and shared_faster > GHOST_FASTER_KMH):
                # 한 박스에 레이더 점이 여럿이면 가장 느린 점이 그 차의 속도입니다. 그보다 GHOST_FASTER_KMH 넘게 빠른 점은
                # 박스가 붙었어도 그 차의 과속이 아닙니다(레이더 허상: 같은 차가 더 멀리·더 빠르게 한 번 더 찍힌 점.
                # 진짜 점이 판정 구역을 벗어나면 허상이 그 박스를 물려받아 박스 프레임 수로는 못 거릅니다). 안 보냅니다.
                logger.info(f"[RADAR SPEEDING] R{ev['radar_id']} seq={ev['seq']} {ev['median_kmh']:.1f}km/h는 같은 박스의 "
                            f"가장 느린 레이더 점보다 {shared_faster:.1f}km/h 빨라({shared_frames}프레임) 그 차의 과속으로 "
                            f"보지 않습니다.")
                assoc_tid, has_vehicle = None, False
            range_frames, range_ratio = box_range_ratio(ev, kwargs.get('radar_range_votes'), offset)
            if has_vehicle and range_frames >= GHOST_MIN_BOX_FRAMES and range_ratio > GHOST_RANGE_RATIO:
                # 레이더 점이 붙은 박스보다 GHOST_RANGE_RATIO배 넘게 멀리 찍혔습니다. 그 박스의 차가 낸 점이 아닙니다
                # (레이더 허상: 같은 차가 더 멀리·더 빠르게 한 번 더 찍힌 점. 진짜 점이 안 잡혀 속도 비교를 못 할 때도 거름). 안 보냅니다.
                logger.info(f"[RADAR SPEEDING] R{ev['radar_id']} seq={ev['seq']} {ev['median_kmh']:.1f}km/h는 붙은 박스보다 "
                            f"{range_ratio:.2f}배 멀리 찍혀({range_frames}프레임) 그 차의 과속으로 보지 않습니다.")
                assoc_tid, has_vehicle = None, False
            nearer_frames, nearer_faster, nearer_id, nearer_kmh = nearer_slower_frames(ev, kwargs.get('radar_nearer_votes'), offset)
            if has_vehicle and nearer_frames >= GHOST_MIN_BOX_FRAMES:
                # 같은 방향으로 더 가까운 곳에 GHOST_FASTER_KMH 넘게 느린 점이 있었습니다. 그 느린 점이 진짜 차이고 이 점은 그 차가
                # 더 멀리·더 빠르게 한 번 더 찍힌 허상입니다(진짜 점이 화면 밖으로 나가 박스에 안 붙어 있어 위 두 규칙이
                # 못 거르는 경우). 박스가 붙었어도 안 보냅니다.
                logger.info(f"[RADAR SPEEDING] R{ev['radar_id']} seq={ev['seq']} {ev['median_kmh']:.1f}km/h는 같은 방향으로 더 "
                            f"가까운 R{nearer_id}({nearer_kmh:.1f}km/h)보다 {nearer_faster:.1f}km/h 빨라({nearer_frames}프레임) "
                            f"그 차의 허상으로 봅니다.")
                assoc_tid, has_vehicle = None, False
            if project is not None and not has_vehicle:
                # 관제로 안 가는 과속(차량 상자 없음·대상 아닌 물체): 이 점의 재검출로 보고 뺐던 트랙을 다시 판정하게 합니다.
                judge.release(ev['seq'])
            if assoc_tid is not None:
                # 같은 상자: same_box_guard_sec 안에 이 카메라에서 같은 차량 상자에 붙어 과속을 낸 레이더 점이 있으면
                # 속도·간격이 달라도 같은 차(레이더가 차 한 대를 점 둘로 잡음). 차량 상자 하나가 차 한 대라는 전제.
                now_m = time.monotonic()
                guard = float(self.config.get("same_box_guard_sec", 3.0))
                recent = self.__dict__.setdefault("_recent_box_events", deque(maxlen=32))
                dup = next((r for r in recent if r[1] == assoc_tid and now_m - r[0] <= guard), None)
                if dup is not None:
                    logger.info(f"[RADAR SPEEDING] R{ev['radar_id']} seq={ev['seq']} {ev['median_kmh']:.1f}km/h는 "
                                f"{now_m - dup[0]:.1f}초 전 과속을 낸 R{dup[2]}({dup[3]:.1f}km/h)와 같은 차 박스(tid {assoc_tid})에 "
                                f"붙어 같은 차로 보고 이벤트를 내지 않습니다.")
                    continue
                recent.append((now_m, assoc_tid, ev['radar_id'], float(ev['median_kmh'])))
                assoc_track = live[assoc_tid]
            if assoc_track is not None:
                bbox = assoc_track[:4]
                class_id = track_map.get(assoc_tid)
                objects = [{'label': 'car' if class_id == ID_G_CAR else 'truck', 'box': [int(x) for x in bbox],
                            'score': float(assoc_track[5]), 'tid': assoc_tid, 'class_id': int(class_id),
                            'speed_kmh': round(ev['median_kmh'], 1), 'radar_id': ev['radar_id']}]
            else:
                bbox = [0, 0, max(0, w - 1), max(0, h - 1)]
                objects = [{'label': 'radar_vehicle', 'box': [int(x) for x in bbox], 'score': 1.0,
                            'tid': ev['tid'], 'class_id': -1,
                            'speed_kmh': round(ev['median_kmh'], 1), 'radar_id': ev['radar_id']}]
            fullres_window, radar_path = None, []
            if callable(pts_at):
                event_pts, ring_dir = pts_at(ev['decision_arrival'] + offset)
                # 측정 구간이 길어(먼 곳 수십 m) 기본 원본 구간은 판정 순간 앞 1.5초까지만(따라가며 고른 구간이 없을 때)
                start_pts, start_ring = pts_at(max(ev['window_arrival'][0], ev['decision_arrival'] - 1.5) + offset)
                if event_pts is not None and ring_dir and start_ring == ring_dir:
                    fullres_window = {'event_pts': event_pts, 'start_pts': start_pts, 'ring_dir': ring_dir}
                # 이 차가 판정 전에 지나온 레이더 경로 [pts, 거리, 속도, (화면 u, v)]. 번호판 원본은 이 경로와 판정 뒤 따라간
                # 경로에서 레이더 점이 화면 안에 있던 동안 전부를 원본 링버퍼에서 꺼냅니다(screen_window).
                for t_arr, x, y, kmh in ev.get('path') or []:
                    q_pts, _ = pts_at(t_arr + offset)
                    if q_pts is None:
                        continue
                    uv = project(x, y) if project is not None else None
                    radar_path.append([round(float(q_pts), 4), round(math.hypot(x, y), 2), round(float(kmh), 1)]
                                      + ([round(float(uv[0]), 1), round(float(uv[1]), 1)] if uv is not None else []))
            triggered.append({
                'tid': ev['tid'],
                'bbox': bbox,
                'frame': frame.copy() if frame is not None else None,
                'fid': fid,
                'privacy_tracks': privacy_tracks,
                'privacy_fid': fid,
                'objects': objects,
                'fullres_window': fullres_window,
                'radar_path': radar_path,
                'decision_trace': {
                    'detector': 'SpeedingDetector',
                    'reason': 'radar_track_median_speed_exceeded',
                    'radar_client_id': getattr(judge.radar, 'client_id', None),
                    'radar_id': ev['radar_id'], 'radar_track_seq': ev['seq'],
                    'speed_kmh': round(ev['median_kmh'], 2),
                    'speed_min_kmh': round(ev['min_kmh'], 2), 'speed_max_kmh': round(ev['max_kmh'], 2),
                    'samples': ev['samples'],
                    'window_sec': round(ev['window_arrival'][1] - ev['window_arrival'][0], 2),
                    'measure_m': ev.get('measure_m'), 'window_range_m': ev.get('window_range_m'),
                    # 분석용: 판정한 까닭, ROI 차로 안 샘플 수, 이 트랙을 처음 본 거리·시각(판정 기준 초),
                    # 측정 구간 레이더 값 하나하나 [판정 기준 초, 거리 m, x, y, 속도 km/h]
                    'decided_by': ev.get('decided_by'), 'lane_hits': ev.get('lane_hits'),
                    'track_first_range_m': ev.get('track_first_range_m'), 'track_first_sec': ev.get('track_first_sec'),
                    'window_samples': ev.get('window_samples'),
                    'speed_limit_kmh': ev['limit_kmh'], 'margin_kmh': ev['margin_kmh'],
                    'threshold_kmh': ev['threshold_kmh'],
                    'radar_sensor_ts': ev['sensor_ts'], 'radar_x_m': round(ev['x_m'], 2), 'radar_y_m': round(ev['y_m'], 2),
                    'camera_association': 'matched' if assoc_track is not None else (
                        'no_calibration' if project is None else (
                            'excluded' if excluded_class else ('conflict' if method == 'conflict' else 'no_match'))),
                    'camera_tid': assoc_tid,
                    'assoc_method': method, 'assoc_votes': {str(k): v for k, v in counts.items()},
                    'assoc_single_frame': single,
                    # 판정 구간 동안 이 레이더 점에 차량 박스가 붙은 프레임 수와, 보낼 차가 있었는지(False면 관제로 안 보냄,
                    # no_vehicle_kind). 보정값이 없으면(투영 불가) 알 수 없어 None.
                    'vehicle_box_frames': box_frames,
                    'vehicle_box': None if project is None else has_vehicle,
                    # 레이더 점이 과속 대상이 아닌 물체에 붙었으면 그 이름(container·reachstacker)과 붙은 프레임 수
                    'excluded_class': excluded_class, 'excluded_box_frames': other_frames,
                    # 판정 구간 동안 이 레이더 점이 다른 레이더 점과 한 박스에 함께 걸린 프레임 수, 그 박스가 과속 대상 차량인지,
                    # 그 박스의 가장 느린 점보다 빨랐던 정도(km/h 중앙값). GHOST_MIN_BOX_FRAMES 프레임 이상 GHOST_FASTER_KMH
                    # 넘게 빨랐으면 박스가 붙었어도 안 보냅니다(vehicle_box False, excluded: no_vehicle_kind)
                    'shared_box_frames': shared_frames,
                    'shared_box_vehicle': shared_class in TARGET_VEHICLES if shared_class is not None else None,
                    'shared_faster_kmh': round(shared_faster, 1) if shared_faster is not None else None,
                    # 판정 구간 동안 이 점의 거리 ÷ 붙은 박스의 지면 거리(중앙값)와 그 프레임 수. GHOST_MIN_BOX_FRAMES 프레임 이상
                    # GHOST_RANGE_RATIO 넘게 멀었으면 박스가 붙었어도 안 보냅니다(vehicle_box False, excluded: no_vehicle_kind)
                    'box_range_frames': range_frames,
                    'box_range_ratio': round(range_ratio, 2) if range_ratio is not None else None,
                    # 판정 구간 동안 이 점이 같은 방향으로 더 가까운 곳의 점보다 GHOST_FASTER_KMH 넘게 빨랐던 프레임 수, 빠른 정도
                    # (km/h 중앙값), 그 느린 점의 id와 속도. GHOST_MIN_BOX_FRAMES 프레임 이상이면 그 차의 허상으로 보고
                    # 박스가 붙었어도 안 보냅니다(vehicle_box False, excluded: no_vehicle_kind)
                    'nearer_slower_frames': nearer_frames,
                    'nearer_faster_kmh': round(nearer_faster, 1) if nearer_faster is not None else None,
                    'nearer_slower_id': nearer_id,
                    'nearer_slower_kmh': round(nearer_kmh, 1) if nearer_kmh is not None else None,
                    # 판정 순간의 박스·레이더 점(speeding_scene). 안 보낸 과속의 증거 사진에 그립니다
                    'scene': scene,
                    'latency_offset_sec': offset,
                    'radar_source': 'umrr11_t132_mse_live',
                }
            })
        return triggered


def topdown_privacy_tracks(t_topdown):
    """Backreach·YT topdown 트랙을 개인정보 블러용 메인 모델 번호(사람·차량)로 바꿉니다(트랙이 없으면 None)."""
    rows = []
    for t in (t_topdown if t_topdown is not None else []):
        class_id = TOPDOWN_PRIVACY_CLASS.get(int(t[6]))
        if class_id is not None:
            rows.append([float(t[0]), float(t[1]), float(t[2]), float(t[3]), int(t[4]), float(t[5]), class_id])
    return np.asarray(rows, dtype=float).reshape(-1, 7)


def event_model_keys(events):
    """설정된 이벤트가 쓰는 메인·Backreach 모델 키입니다(NPU에 올릴 모델).
    과속: 메인 V2(speeding.dxnn: 승용차·트럭·컨테이너·리치스태커·야드트럭). Backreach·YT: topdown(같은 엔진을 같이 씀).
    매 프레임 돌리는 것은 main의 run_camera_inference입니다."""
    keys = []
    if SPEEDING_EVENT in events:
        keys.append("MAIN_V2")
    if any(name in events for name in PERSON_TOPDOWN_EVENTS):
        keys.append(TOPDOWN_MODEL)
    return keys


def person_pass_model(events):
    """카메라의 topdown 자리(검출·추적기 trk_topdown)에서 돌릴 모델 키. Backreach·YT가 있으면 topdown, 없으면 None."""
    if any(name in events for name in PERSON_TOPDOWN_EVENTS):
        return TOPDOWN_MODEL
    return None


def format_ai_fps_log(cam):
    """카메라 AI FPS 로그 한 줄. 메인 루프가 CURRENT_FPS_LOG_INTERVAL_SEC(기본 60초)마다 카메라별로 남깁니다.
    ai_fps는 초당 추론·이벤트 판정 횟수(Camera.current_fps, 화면의 AI FPS와 같음)입니다."""
    receive_max = cam.reader.max_fps
    target = SYS_CFG["system_performance"]["target_fps"]
    line = (f"[AI FPS] CAM:{cam.cam_id}({cam.ip}) events={','.join(cam.events) or '-'} "
            f"ai_fps={cam.current_fps:.1f} target={target:g}"
            + (f" receive_max={receive_max:g}" if receive_max else ""))
    if any(name in cam.events for name in PERSON_TOPDOWN_EVENTS):
        # topdown 실제 추론 횟수입니다. 감시 대기 중(Backreach는 감시 OFF, YT는 양하 감시 전)에는 덜 돌리므로 따로 적습니다.
        line += f" infer_fps={cam.backreach_infer_fps():.1f}(topdown)"
    if BACKREACH_EVENT in cam.events:
        # Backreach 감시 ON·OFF(스프레더로 정함)
        line += f" backreach={'ON' if cam._read_backreach_state()[0] == 1 else 'OFF'}"
    return line


class BackreachSpreaderGate:
    """Backreach 감시 ON·OFF(카메라마다).

    화면의 스프레더로 정합니다: topdown이 스프레더를
    spreader_on_sec(3초) 넘게 보면 ON, spreader_miss_frames(3) 추론 프레임보다 오래 못 보면 OFF입니다.
    그 이하로 끊긴 것은 검출 깜빡임으로 보고 ON 상태와 ON까지의 3초 세기를 이어 갑니다.
    read_state()는 (1·0, 변경 번호)입니다. 변경 번호는 ON·OFF가 바뀔 때마다 늘어, 추론·블러 중에
    구간이 바뀐 이벤트를 버리는 데 씁니다."""

    def __init__(self, config, name=""):
        self.on_sec = float(config.get("spreader_on_sec", 3.0))
        self.miss_frames = int(config.get("spreader_miss_frames", 3))
        self.spreader_ids = {TOPDOWN_CLASS_NAMES.index(n) for n in config.get("spreader_classes", ["SPREADER"])
                             if n in TOPDOWN_CLASS_NAMES}
        self.name = name
        self.on = False
        self.generation = 0
        self.seen_since = None   # 스프레더가 (끊김 허용 안에서) 계속 보이기 시작한 시각
        self.missed = 0          # 스프레더를 못 본 연속 추론 프레임 수

    def update(self, detections, now=None):
        """새로 추론한 topdown 검출(행: x1, y1, x2, y2, 점수, 클래스)로 상태를 갱신합니다.
        직전 검출을 다시 쓰는 프레임에는 부르지 않습니다(프레임 = topdown 추론 한 번)."""
        now = time.monotonic() if now is None else now
        seen = detections is not None and any(int(d[5]) in self.spreader_ids for d in detections)
        if seen:
            self.missed = 0
            if self.seen_since is None:
                self.seen_since = now
            if not self.on and now - self.seen_since >= self.on_sec:
                self._set(True, f"스프레더 {now - self.seen_since:.1f}초")
        else:
            self.missed += 1
            if self.missed > self.miss_frames:
                self.seen_since = None
                if self.on:
                    self._set(False, f"스프레더 {self.missed}프레임 안 보임")

    def _set(self, on, reason):
        self.on = on
        self.generation += 1
        logger.info(f"[BACKREACH] {self.name} {reason} → 감시 {'ON' if on else 'OFF'}")

    def read_state(self):
        return (1 if self.on else 0), self.generation


class BackreachDetector(BaseEventDetector):
    """Backreach 감시. 감시 ON(스프레더, BackreachSpreaderGate)이면 topdown의 사람·차량·YT(ALARM_CLASSES) 중
    bbox가 다각형 ROI와 조금이라도 겹치거나 경계에 닿는 객체를 이벤트로 냅니다.
    중심점·하단점 기준이 아니고, 오목한 ROI도 그대로 판정합니다. 빈 ROI에서는 이벤트가 없습니다.
    쿨다운(기본 600초)과 같은 객체 중복 제한은 Camera 공통 처리가 다른 이벤트와 똑같이 적용합니다."""
    gui_name = "BACKREACH"
    # topdown(1280 입력)은 1920 원본을 1280x720으로 줄여 넣는 기준으로 만들어졌습니다.
    # 가로 720으로 받으면 GPU가 줄인 그림을 CPU가 모델에 넣을 때 다시 1280으로 키워 작은 물체를 놓칠 수 있어,
    # 가로 1280으로 받습니다(GPU가 1920 → 1280으로 바로 줄이고, CPU는 위아래 빈칸만 채움).
    stream_max_width = 1280
    # 크레인이 옮기는 스프레더·컨테이너·탱크는 빼고, 구역에 들어온 사람·차량·YT만 알람합니다(2026-11-24 결정).
    # 감시가 켜질 때(스프레더가 보임)는 크레인 자신의 스프레더·매단 컨테이너가 백리치에 닿아 사람 없이도 알람이 났습니다.
    ALARM_CLASSES = frozenset(TOPDOWN_CLASS_NAMES.index(n) for n in
                              ("PERSON", "VEHICLE", "YT_HEADER", "YT_CHASSIS_EMPTY", "YT_CHASSIS_HALF"))

    def process(self, tracks, track_map, frame, fid, **kwargs):
        if kwargs.get('backreach_on') != 1:
            return []
        contour = polygon_contour(self.roi_poly)
        if contour is None:
            return []
        triggered = []
        frame_copy = frame.copy() if frame is not None else None
        privacy_tracks = kwargs.get('privacy_tracks', [])
        tracks = kwargs.get('topdown_tracks')
        for t in (tracks if tracks is not None else []):
            box = [float(v) for v in t[:4]]
            if int(t[6]) not in self.ALARM_CLASSES or not box_overlaps_polygon(box, contour):
                continue
            raw_tid, score, class_id = int(t[4]), float(t[5]), int(t[6])
            tid = TOPDOWN_TID_BASE + raw_tid
            label = TOPDOWN_CLASS_NAMES[class_id] if 0 <= class_id < len(TOPDOWN_CLASS_NAMES) else f"class_{class_id}"
            triggered.append({
                'tid': tid,
                'bbox': box,
                'frame': frame_copy,
                'fid': fid,
                'privacy_tracks': privacy_tracks,
                'privacy_fid': fid,
                # raw_tid: 이벤트 궤적을 topdown 추적기(Camera.trk_topdown)에서 찾는 번호
                'objects': [{'label': label, 'box': [int(v) for v in box], 'score': score, 'tid': tid,
                             'class_id': class_id, 'raw_tid': raw_tid}],
                'decision_trace': {
                    'detector': 'BackreachDetector',
                    'reason': 'spreader_on_and_bbox_overlaps_roi',
                    'backreach_on': 1,
                    'signal_generation': kwargs.get('signal_generation'),
                    'model': TOPDOWN_MODEL,
                    'raw_tid': raw_tid,
                    'class_id': class_id,
                    'score': score,
                    'roi_match': 'bbox_overlap',
                },
            })
        return triggered


# ============================================================================
# [YT 헤드압착 모듈 시작] 항만 AI 이벤트 02 - YT 헤드압착 위험 감지
# ----------------------------------------------------------------------------
# 판단 순서 (협의안 v2 슬라이드 4·5):
#   YT·샤시 인식 → YT(헤드나 빈·반 샤시) 정지 5초 → 양하 감시 시작 →
#   스프레더 결착 컨테이너 인식·규격(20ft/40ft) → 적재영역(빨강) 설정 →
#   하락 예측 지점이 적재영역을 벗어난 상태가 5초 이상 → yt_head_crush (4번, 관제 11)
#   감시 중 빈 샤시로 만든 위험구역(노랑)에 작업자 → yt_zone_person (5번, 관제 10)
# ROI: 4번은 작업 차선(초록, 카메라 roi_poly_norm, 선택 = 그 안의 YT만 감시).
#      5번 위험구역(노랑)은 그리지 않습니다. 감시가 시작되면 빈 샤시 박스로 자동으로 만듭니다(yt_danger_zone).
# 통합본 연결:
#   - 모델·추적: Backreach와 같은 topdown 엔진과 추적기(Camera.trk_topdown)를 같이 씁니다(NPU 메모리 추가 없음).
#     4번은 YT·컨테이너·스프레더, 5번은 작업자(PERSON)를 같은 topdown 검출에서 봅니다. 사진 얼굴·번호판 블러도
#     topdown PERSON·VEHICLE·YT 상자로 합니다.
#   - 감시 상태: 카메라마다 YTDischargeMonitor 하나(Camera.yt_monitor)를 프레임마다 한 번 갱신하고,
#     두 이벤트는 그 결과(yt_snapshot)를 받아 판단만 합니다.
#   - 감시 시작(정차)은 영상으로만 합니다.
# ============================================================================
# 클래스 이름은 Backreach와 같은 topdown 표(TOPDOWN_CLASS_NAMES)입니다.
YT_DEFAULT_CONFIG = {
    # 양하 감시 시작: YT 헤드나 빈·반 샤시가 이 시간 동안 서 있으면 감시합니다(빈 샤시가 없어도 됨, 11/28).
    "arm_stop_sec": 5.0,
    # 샤시 길이 대비 이 비율보다 많이 움직이면 정지 시간을 처음부터 다시 잽니다.
    "stop_move_ratio": 0.05,
    # 감시 중에는 컨테이너가 헤드를 일부 가려 박스가 흔들리므로, 이 비율 넘게 움직여야 출발로 봅니다.
    "depart_move_ratio": 0.25,
    "head_classes": ["YT_HEADER"],
    "empty_chassis_classes": ["YT_CHASSIS_EMPTY", "YT_CHASSIS_HALF"],
    # 반 샤시(20ft 하나가 실림)는 상자가 비어 있는 절반(20ft 길이)만 감쌉니다. 그래서 샤시 전체 길이(40ft)를
    # 상자 길이의 2배로 보고 바닥면 길이·여유·움직임 기준을 정하고, 헤드와 묶을 때 실린 20ft만큼 떨어져 있어도 묶습니다.
    "half_chassis_classes": ["YT_CHASSIS_HALF"],
    "container_classes": {"CONTAINER_40FT": "40ft", "CONTAINER_20FT": "20ft", "TANK_20FT": "20ft"},
    # 스프레더와 겹친 컨테이너만 하역 중으로 봅니다.
    "spreader_classes": ["SPREADER"],
    # 짐(일반화물) 실은 YT는 VEHICLE 하나로 잡힐 때가 많아, 감시 중 그 자리에 보이면 YT가 있는 것으로 봅니다(keep_alive).
    "vehicle_classes": ["VEHICLE"],
    # 사람 진입(5번)이 보는 topdown 클래스
    "person_classes": ["PERSON"],
    # 적재영역(빨강) = 샤시 박스를 차선 방향으로 샤시 길이 × 이 비율만큼 넓힌 영역입니다.
    # 정상 하역도 컨테이너가 샤시보다 2~4% 넘쳐서 0.05면 오알람이 나고, 0.15는 헤드 위험 영상만 알람합니다.
    "load_margin_ratio": 0.15,
    # 차선 폭 방향으로 컨테이너 중심이 샤시 중심에서 샤시 폭 × 이 비율 넘게 어긋나면 이탈입니다.
    "cross_offset_ratio": 0.5,
    # 하락 예측 지점이 적재영역을 벗어난 상태가 이 시간 이상 이어지면 알람합니다(협의안 5초).
    "deviation_hold_sec": 5.0,
    # 검출이 이 시간 이하로 끊기면 상태를 유지합니다.
    "lost_grace_sec": 1.0,
    # YT가 이 시간 동안 보이지 않으면 감시를 끝냅니다. 감시 전에는 헤드나 샤시, 감시 중에는 그 자리의 헤드·빈 샤시·컨테이너·스프레더·
    # 차량 중 하나라도 보이면 YT가 있는 것으로 봅니다(하역 중 헤드·샤시가 짐에 가려지는 건 괜찮음, _YTUnit.keep_alive).
    "release_sec": 3.0,
    # 하역 중 컨테이너를 찾는 범위 = YT 박스를 샤시 폭 × 이 비율만큼 사방으로 넓힌 영역입니다.
    # 사람 진입(5번)의 위험구역(노랑)과는 관계없습니다(그 가로는 danger_zone_width_ratio).
    "danger_margin_ratio": 0.5,
    # 위험구역(노랑) 안에 사람이 이 시간 이상 있으면 알람합니다(사람마다 따로, 구역을 나가면 다시 0초). 0이면 바로 알람합니다.
    # 사람 진입(yt_zone_person) 설정에 적습니다.
    "person_hold_sec": 3.0,
    # 사람이 구역 안으로 안 잡힌 프레임(검출이 끊기거나 박스가 경계 밖으로 잠깐 흔들림)이 연속 이 수 이하면
    # 머문 시간을 이어 셉니다. 이보다 길면 구역을 나간 것으로 보고 다시 0초부터입니다. 사람 진입(yt_zone_person) 설정에 적습니다.
    "person_miss_frames": 3,
    # 이 시간(초) 넘게 10초 중앙값 상자가 static_person_px 안에 머문 "사람"은 물체로 보고 사람 진입에서 뺍니다(_StaticSpots). 0이면 안 뺌.
    # topdown이 바닥에 쌓인 물체(콘 더미 등)를 PERSON으로 보면 사람 진입 오알람이 납니다. 서 있는 작업자도 한동안 제자리일 수
    # 있어 기본은 끄고, 켤 때는 카메라 설정에 static_person_sec(예 180)를 적습니다. px는 topdown 추론 화면 기준입니다. 사람 진입(yt_zone_person) 설정에 적습니다.
    "static_person_sec": 0,
    "static_person_px": 1.5,
    # 위험구역(노랑) 가로 = 빈 샤시 높이(차선 방향 길이) × 이 값, 샤시 가운데 기준입니다. 높이는 빈 샤시 그대로입니다.
    # 예: 1.5면 가로가 샤시 높이의 1.5배. 사람 진입(yt_zone_person) 설정에 적습니다.
    "danger_zone_width_ratio": 1.0,
    # 운전자 하차 구역(주황, 11/30 요청): 위 위험구역이 켜진 동안 감시 중인 YT 헤드 상자를 x축 양쪽으로 헤드 폭 × 이 값씩
    # 키운 구역을 하나 더 두고, 사람이 있으면 같은 사람 진입 이벤트(reason driver_alighting_zone)로 알람합니다
    # (머무름·제자리 빼기 기준도 같음). 0이면 끔. 현장 보정 전 처음 값이고, 사람 진입(yt_zone_person) 설정에 적습니다.
    "driver_zone_ratio": 1.0,
    # 작업 차선 ROI(초록, 카메라 roi_poly_norm)가 있으면 그 안에 중심이 있는 YT만 감시합니다. 없으면 화면 전체입니다.
    # Backreach와 같은 카메라면 Backreach 다각형 ROI를 같이 씁니다.
    "use_roi": True,
    # 헤드만 보이고 샤시가 안 보인 YT는 헤드 뒤(헤드가 움직여 온 쪽)에 가상 샤시를 두고 감시합니다(11/28).
    # 헤드+샤시 짝을 볼 때마다 차선 방향·샤시 길이(반 샤시는 상자 2배)·폭·헤드와의 간격을 그 짝으로 바꾸고, 아래는 짝을 보기
    # 전 처음 값입니다. axis "auto"는 헤드가 움직인 방향(그것도 모르면 헤드 상자의 짧은 변)을 차선 방향으로 보고,
    # length_px·width_px가 None이면 헤드 상자로 어림합니다(폭 = 헤드 폭, 길이 = 헤드 길이 × 4.5).
    # head_side는 헤드가 처음부터 서 있어 움직인 방향을 모를 때 헤드 쪽입니다: -1 = 작은 좌표(세로 차선이면 위), 1 = 큰 좌표.
    # 세로 화면에서 아래에서 위로 달리는 카메라가 -1입니다. 다른 카메라는 yt_head_crush에 적습니다.
    "virtual_chassis": {"axis": "auto", "length_px": None, "width_px": None, "gap_px": 0, "head_side": -1},
    # 스프레더 방식(12/01, 기본 None = 끔): 매달린 컨테이너가 안 잡히는 카메라용입니다
    # (내려오는 동안 SPREADER만 잡히고 CONTAINER는 착지한 뒤에야 잡히는 화면). 스프레더 상자를 offset_px만큼 옮긴 것을
    # 짐이 내려앉을 바닥면 F로 보고, 다음 기준(check_drop: 헤드가 F에 min_ioa 넘게 듦 / 헤드를 못 봤으면
    # F가 샤시 끝 밖으로 나감)으로 deviation_hold_sec 동안 이어지면 헤드압착입니다. 사람 진입 위험구역도 F가 그 YT 자리에
    # 닿아 있는 동안만 켭니다(없으면 YT가 서 있는 내내 켜져 짐 없는 YT 옆 사람·착지 뒤 콘 작업자에 울림).
    # 카메라 설정 yt_head_crush에 적습니다: {"offset_px": [dx, dy], "ref_w": 414, "ref_h": 736, "min_ioa": 0.3}
    #   offset_px: 스프레더 상자 → 착지한 컨테이너 자리(ref_w × ref_h 화면 기준 px). 스프레더가 높이 있어 카메라 쪽으로 밀려 보이는 만큼입니다.
    # shortcut: 오프셋이 고정값이라 착지 직전 높이에서만 맞음(더 높이 있으면 F가 옆으로 밀려 판정이 늦어짐), 높이를 알게 되면 높이별로
    # 높이 보정(12/02): spreader_proxy에 "height"를 적으면 고정 offset_px 대신 스프레더 상자 길이로 높이 배율을 구해 F를 잡습니다.
    #   {"len_px": {"20": 117, "40": 230}, "width_px": 64, "nadir": [347, 362], "max_scale": 1.25, "hold_sec": 1.0}
    #   len_px·width_px: 착지 높이에서 보이는 길이·폭(ref 화면 px, 샤시 위 컨테이너 상자 크기로 잼). nadir: 카메라 바로 아래 점.
    #   배율 s = 상자 길이 / len_px(길이/폭 < aspect_20(2.6)이면 20ft, 아니면 40ft·트윈). F = nadir 기준으로 상자를 1/s로 줄인 것.
    #   s > max_scale(아직 높이 있음)인 상자는 안 씁니다. hold_sec: 이 방식의 유지 시간(없으면 deviation_hold_sec).
    "spreader_proxy": None,
}


def yt_height_footprint(box, hcfg, proxy, frame_size):
    """스프레더 상자 → (높이 배율 s, 낙하 자리 F) 또는 None(spreader_proxy.height). s 1이면 착지 높이, 클수록 높이 있음.
    위아래 끝에 잘린 상자는 길이를 못 재서 None. 좌우 끝에 잘린 상자는 길이로 s를 구하고(40ft로 봄: s가 작게 나와 알람 쪽으로 안전)
    안 잘린 변에서 s × width_px로 폭을 다시 잡습니다. shortcut: 세로 차선(길이 = 화면 세로)만 봅니다. 가로 차선 카메라는 축을 바꿔야 함."""
    kx, ky = frame_size[0] / proxy["ref_w"], frame_size[1] / proxy["ref_h"]
    x1, y1, x2, y2 = box[0] / kx, box[1] / ky, box[2] / kx, box[3] / ky
    edge = float(hcfg.get("edge_px", 8))
    if y1 <= edge or y2 >= proxy["ref_h"] - edge:
        return None
    w, h = x2 - x1, y2 - y1
    left, right = x1 <= edge, x2 >= proxy["ref_w"] - edge
    if (left and right) or w < 1 or h < 1:
        return None
    if left or right:
        s = max(1.0, h / float(hcfg["len_px"]["40"]))
        width = s * float(hcfg["width_px"])
        x1, x2 = (x2 - width, x2) if left else (x1, x1 + width)
    else:
        s = max(1.0, h / float(hcfg["len_px"]["20" if h / w < float(hcfg.get("aspect_20", 2.6)) else "40"]))
    cx, cy = (float(v) for v in hcfg["nadir"])
    return s, [(cx + (x1 - cx) / s) * kx, (cy + (y1 - cy) / s) * ky, (cx + (x2 - cx) / s) * kx, (cy + (y2 - cy) / s) * ky]


def _yt_box_area(box):
    return max(0.0, box[2] - box[0]) * max(0.0, box[3] - box[1])


def _yt_intersection(a, b):
    return _yt_box_area([max(a[0], b[0]), max(a[1], b[1]), min(a[2], b[2]), min(a[3], b[3])])


def _yt_center(box):
    return ((box[0] + box[2]) / 2.0, (box[1] + box[3]) / 2.0)


def _yt_expand(box, dx, dy):
    return [box[0] - dx, box[1] - dy, box[2] + dx, box[3] + dy]


def _yt_union(*boxes):
    return [min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)]


def _yt_point_in_box(point, box):
    return box[0] <= point[0] <= box[2] and box[1] <= point[1] <= box[3]


def _yt_boxes_touch(a, b):
    """두 박스가 겹치거나 경계가 닿으면 True."""
    return a[0] <= b[2] and b[0] <= a[2] and a[1] <= b[3] and b[1] <= a[3]


def yt_danger_zone(chassis_box, axis, width_ratio):
    """빈 샤시 박스로 만든 위험구역(노랑) [x1, y1, x2, y2].

    높이(차선 방향)는 샤시 박스 그대로이고, 가로(차선을 가로지르는 방향)는 샤시 높이 × width_ratio를
    샤시 가운데에 둡니다. axis는 차선 방향("y" 세로 차선, "x" 가로 차선)입니다."""
    x1, y1, x2, y2 = chassis_box
    if axis == "y":
        half, center = (y2 - y1) * width_ratio / 2.0, (x1 + x2) / 2.0
        return [center - half, y1, center + half, y2]
    half, center = (x2 - x1) * width_ratio / 2.0, (y1 + y2) / 2.0
    return [x1, center - half, x2, center + half]


def yt_lane_polygon(box, lane_dir):
    """상자 [x1, y1, x2, y2]를 차선 방향(lane_dir, YTDischargeMonitor가 YT 진행으로 잡은 단위 벡터)으로 기울인 평행사변형
    네 점(왼쪽 위부터 시계 방향). 가운데·차선 방향 길이·가로지르는 폭은 상자 그대로이고, 긴 변이 차선과 나란합니다.
    lane_dir이 None이면 상자 네 꼭짓점입니다."""
    x1, y1, x2, y2 = [float(v) for v in box[:4]]
    if lane_dir is None:
        return [[x1, y1], [x2, y1], [x2, y2], [x1, y2]]
    ux, uy = lane_dir
    if abs(uy) >= abs(ux):   # 세로 차선: 위아래 변은 가로 그대로, 옆 변이 차선을 따름
        k, cy = ux / uy, (y1 + y2) / 2.0
        return [[x1 + k * (y1 - cy), y1], [x2 + k * (y1 - cy), y1], [x2 + k * (y2 - cy), y2], [x1 + k * (y2 - cy), y2]]
    k, cx = uy / ux, (x1 + x2) / 2.0
    return [[x1, y1 + k * (x1 - cx)], [x2, y1 + k * (x2 - cx)], [x2, y2 + k * (x2 - cx)], [x1, y2 + k * (x1 - cx)]]


def _yt_box_touches_polygon(box, poly):
    """상자와 볼록 다각형(위험구역 네 점)이 겹치면 True."""
    rect = np.array([[box[0], box[1]], [box[2], box[1]], [box[2], box[3]], [box[0], box[3]]], np.float32)
    return cv2.intersectConvexConvex(rect, np.array(poly, np.float32))[0] > 0


@dataclass
class _YTObj:
    box: list
    tid: int
    score: float
    name: str
    cls: int = -1


def _yt_event_object(label, box, score, raw_tid, class_id):
    """공통 처리(사진·궤적·관제 detectedObjects)에 넘기는 객체입니다. 번호는 Backreach와 같은 규칙(TOPDOWN_TID_BASE +
    추적 번호)이고, 궤적을 찾을 수 있게 추적기 번호(raw_tid)를 함께 넣습니다."""
    return {"label": label, "box": [int(v) for v in box], "score": float(score),
            "tid": TOPDOWN_TID_BASE + int(raw_tid), "class_id": int(class_id), "raw_tid": int(raw_tid)}


# YT 신고(12/02): 앱 폴더에 파일을 만들면(ythead = 헤드압착, ythds = 사람 진입, 내용 = 카메라 IP 일부, 비우면 그
# 이벤트 카메라 첫 대) 메인 루프가 약 1초 안에 파일을 지우고, 그 카메라의 다음 판정 프레임에서 실제 이벤트와 같은 길(사진·녹화,
# 스피커 알람, 관제 전송)로 한 건을 냅니다. 상자는 화면 전체, 단말 기록에는 reason operator_reported·source operator.
YT_REPORT_FILES = {"ythead": (YT_HEAD_CRUSH_EVENT, 0), "ythds": (YT_ZONE_PERSON_EVENT, 7)}   # 파일 이름: (이벤트, topdown 클래스)
YT_REPORT_BOX_ORDER = {2: 1}   # 신고 상자: 20ft 컨테이너(2)는 40ft(1)와 같은 칸에 기억(헤드 0 → 스프레더 6 → 컨테이너 1)
YT_REPORT_BOX_SEC = 10.0        # 이 시간 안에 본 상자만 씁니다(오래된 자리는 안 씀)
_YT_REPORT_COUNT = [0]


def report_yt_event(cams):
    fired = False
    for name, (ename, _) in YT_REPORT_FILES.items():
        path = os.path.join(PROJECT_ROOT, name)
        if not os.path.exists(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                want = f.read().strip()
            os.remove(path)
        except OSError as e:
            logger.warning(f"[YT] 신고 파일 {name}을 못 읽음: {e}")
            continue
        cam = next((c for c in cams if ename in c.handlers and (not want or want in c.ip)), None)
        if cam is None:
            logger.warning(f"[YT] 신고 {name}: {ename} 카메라가 없음(파일 내용 '{want}')")
            continue
        _YT_REPORT_COUNT[0] += 1
        number = 100000 + _YT_REPORT_COUNT[0]   # 실제 추적 번호와 겹치지 않게
        if ename in cam.last_evt_t:
            cam.last_evt_t[ename] = 0           # 신고는 카메라 쿨다운에 막히지 않게(카메라 스레드가 도는 dict라 지우지 않고 0)
        cam.handlers[ename].reported = [*cam.handlers[ename].reported, number]
        logger.info(f"[YT] 신고 {name}: CAM {cam.cam_id}({cam.ip})의 다음 판정 프레임에서 {ename}를 냄 (tid {number})")
        fired = True
    return fired


def _yt_reported_events(handler, ename, frame, fid, kwargs):
    """report_yt_event가 쌓아 둔 신고를 이벤트로 바꿉니다(프레임이 없으면 다음 프레임으로 미룸). 상자는 마지막으로 본 YT 헤드,
    최근 YT_REPORT_BOX_SEC초 안에 헤드가 없으면 스프레더, 그것도 없으면 컨테이너, 다 없으면 화면 전체입니다(상자는 하나,
    12/02 사용자 결정)."""
    now = time.time()
    for obj in sorted(_yt_parse_tracks(kwargs.get('topdown_tracks')), key=lambda o: o.score):
        handler.report_seen[YT_REPORT_BOX_ORDER.get(obj.cls, obj.cls)] = (now, obj)   # 종류별 마지막 상자(같은 프레임이면 점수 높은 것)
    if not handler.reported or frame is None:
        return []
    numbers, handler.reported = handler.reported, ()
    h, w = frame.shape[:2]
    seen = next((handler.report_seen[k][1] for k in (0, 6, 1)
                 if k in handler.report_seen and now - handler.report_seen[k][0] <= YT_REPORT_BOX_SEC), None)
    class_id = seen.cls if seen else next(cid for event, cid in YT_REPORT_FILES.values() if event == ename)
    box = [float(v) for v in seen.box] if seen else [0.0, 0.0, float(w), float(h)]
    out = []
    for number in numbers:
        obj = _yt_event_object(TOPDOWN_CLASS_NAMES[class_id], box, seen.score if seen else 1.0, number, class_id)
        out.append({'tid': obj['tid'], 'bbox': list(box), 'frame': frame.copy(), 'fid': fid,
                    'privacy_tracks': kwargs.get('privacy_tracks', []), 'privacy_fid': fid, 'objects': [obj],
                    'decision_trace': {'detector': type(handler).__name__, 'reason': 'operator_reported',
                                       'source': 'operator', 'box_from': TOPDOWN_CLASS_NAMES[class_id] if seen else 'frame'}})
    return out


def _yt_parse_tracks(tracks):
    """topdown 트랙 배열 → _YTObj 목록(클래스 이름은 TOPDOWN_CLASS_NAMES). 트랙이 없으면(None) 빈 목록."""
    if tracks is None:
        return []
    objects = []
    for row in np.asarray(tracks, dtype=float).reshape(-1, 7):
        class_id = int(row[6])
        name = TOPDOWN_CLASS_NAMES[class_id] if 0 <= class_id < len(TOPDOWN_CLASS_NAMES) else f"class_{class_id}"
        objects.append(_YTObj([float(v) for v in row[:4]], int(row[4]), float(row[5]), name, class_id))
    return objects


def _yt_pair_heads(heads, chassis, half_classes=()):
    """헤드마다 차선 방향으로 붙어 있는 샤시를 짝짓습니다. 샤시가 안 보이면 None.
    반 샤시(half_classes)는 비어 있는 절반만 잡히므로, 헤드와 그 사이에 실린 20ft(상자 길이)만큼 떨어져 있어도 짝짓습니다."""
    pairs, used = [], set()
    for head in sorted(heads, key=lambda obj: -obj.score):
        best, best_gap = None, None
        for index, ch in enumerate(chassis):
            if index in used:
                continue
            axis = 1 if (ch.box[3] - ch.box[1]) >= (ch.box[2] - ch.box[0]) else 0
            cross = 1 - axis
            cross_len = ch.box[cross + 2] - ch.box[cross]
            overlap = min(head.box[cross + 2], ch.box[cross + 2]) - max(head.box[cross], ch.box[cross])
            if overlap < 0.5 * min(cross_len, head.box[cross + 2] - head.box[cross]):
                continue
            gap = max(0.0, max(head.box[axis], ch.box[axis]) - min(head.box[axis + 2], ch.box[axis + 2]))
            max_gap = cross_len + (ch.box[axis + 2] - ch.box[axis] if ch.name in half_classes else 0.0)
            if gap > max_gap:
                continue
            if best_gap is None or gap < best_gap:
                best, best_gap = index, gap
        if best is not None:
            used.add(best)
        pairs.append((head, chassis[best] if best is not None else None))
    return pairs


class _YTUnit:
    """한 자리에 멈춘 YT 한 대의 양하 감시 상태. 헤드+샤시, 헤드만(헤드 뒤에 가상 샤시), 샤시만 보인 YT가 있습니다(11/28).
    head나 chassis 중 하나는 None일 수 있습니다(chassis가 None이면 hint로 가상 샤시를 만듦)."""

    def __init__(self, uid, head, chassis, t, half=False, name="", hint=None):
        self.uid = uid
        self.name = name   # 로그의 카메라 이름(CAM:번호(ip))
        self.waited = False   # 이번 정차에서 "정차 시간이 찼는데 감시를 못 켬"을 남겼는지
        self.half = half   # 반 샤시(상자 = 비어 있는 절반)
        self.cycle = 0
        self.armed = False
        self.armed_at = None
        self.stop_since = t
        self.empty_seen = None
        self.head_seen = None if head is None else t
        self.last_seen = t
        self.head = head
        self.chassis = chassis   # 마지막으로 본 빈·반 샤시(샤시만 보인 YT에 헤드를 짝지을 때, view의 헤드 대신)
        self.travel = None       # 헤드가 마지막으로 달려온 (dx, dy). 가상 샤시를 그 반대쪽(지나온 쪽)에 둡니다.
        self.head_max = None     # 이번 정차에서 본 가장 큰 헤드 상자(observe)
        # 헤드를 봤으면 헤드 가운데로, 샤시만 봤으면 샤시 가운데로 정지를 잽니다.
        self.anchor = _yt_center((head or chassis).box)
        self.drive_from = self.anchor   # travel을 재는 기준점(헤드가 헤드 길이 이상 달릴 때마다 옮김)
        self.container = None
        self.container_seen = None
        self.evaluation = None
        self.dev_since = None
        self.drop = None          # 스프레더 방식에서 이 YT가 낙하 바닥면에 걸린 상태(check_drop)
        self.drop_since = None
        self.drop_logged = None   # "헤드를 못 봄" 로그를 남긴 창 번호(창마다 한 번)
        # 스프레더 방식(spreader_proxy): F가 이 YT 자리에 닿아 있는지(None = 방식 안 씀), 마지막으로 닿은 시각, 화면·기록용 값
        self.spreader_over = None
        self.spreader_seen = None
        self.drop_box = None
        self.proxy = None
        if chassis is None:
            self.set_virtual(head.box, hint)
        else:
            # "detected" 헤드+샤시, "virtual" 헤드만(가상 샤시), "chassis_only" 샤시만(헤드 상자 = 샤시 상자)
            self.chassis_source = "detected" if head is not None else "chassis_only"
            self.set_geometry((head or chassis).box, chassis.box)

    def set_geometry(self, head_box, chassis_box, half=None):
        if half is not None:
            self.half = bool(half)
        self.head_box = list(head_box)
        self.chassis_box = list(chassis_box)
        width, height = chassis_box[2] - chassis_box[0], chassis_box[3] - chassis_box[1]
        self.axis = 1 if height >= width else 0
        # length = 샤시 전체(40ft) 길이. 반 샤시 상자는 그 절반이라 2배로 봅니다.
        self.length = max(1.0, max(width, height) * (2.0 if self.half else 1.0))
        self.width = max(1.0, min(width, height))
        # 0 = 헤드를 못 봐 어느 쪽이 헤드인지 모름(샤시만 보인 YT)
        self.head_side = 0 if self.head is None else \
            1 if _yt_center(head_box)[self.axis] > _yt_center(chassis_box)[self.axis] else -1

    def set_virtual(self, head_box, hint):
        """샤시가 안 보인 YT: 헤드 뒤(지나온 쪽)에 가상 샤시(전체 길이)를 둡니다. 차선 방향·크기·간격은 이 카메라에서
        마지막으로 본 헤드+샤시 짝(hint, YTDischargeMonitor._learn_chassis), 짝을 본 적 없으면 virtual_chassis 값입니다.
        헤드 쪽은 헤드가 멈추기 전 움직인 방향(YT는 헤드가 앞)이고, 처음부터 서 있었으면 virtual_chassis.head_side입니다."""
        axis = {"y": 1, "x": 0}.get(hint["axis"])
        if axis is None:
            # 헤드 상자는 정사각형에 가까워 움직인 방향을 먼저 보고, 그것도 없으면 짧은 변을 차선 방향으로 봅니다.
            axis = (1 if abs(self.travel[1]) >= abs(self.travel[0]) else 0) if self.travel else \
                (1 if head_box[3] - head_box[1] <= head_box[2] - head_box[0] else 0)
        cross = 1 - axis
        # 40ft 샤시(약 12.2m) ÷ 위에서 본 헤드 길이(약 2.7m) ≈ 4.5. 폭은 헤드 ≈ 샤시(약 2.5m)입니다.
        length = hint["length_px"] or 4.5 * (head_box[axis + 2] - head_box[axis])
        width = hint["width_px"] or head_box[cross + 2] - head_box[cross]
        gap = float(hint["gap_px"] or 0.0)
        side = hint["head_side"] if not self.travel or not self.travel[axis] else (1 if self.travel[axis] > 0 else -1)
        box = [0.0] * 4
        if side > 0:   # 헤드가 큰 좌표 쪽이면 샤시는 작은 좌표 쪽
            box[axis], box[axis + 2] = head_box[axis] - gap - length, head_box[axis] - gap
        else:
            box[axis], box[axis + 2] = head_box[axis + 2] + gap, head_box[axis + 2] + gap + length
        middle = (head_box[cross] + head_box[cross + 2]) / 2.0
        box[cross], box[cross + 2] = middle - width / 2.0, middle + width / 2.0
        self.chassis_source = "virtual"
        self.set_geometry(head_box, box, False)

    def disarm(self):
        self.armed = False
        self.armed_at = None
        self.container = None
        self.container_seen = None
        self.evaluation = None
        self.dev_since = None
        self.drop = self.drop_since = None

    def observe(self, head, chassis, t, cfg, hint):
        """이번 프레임의 헤드·샤시를 반영합니다(둘 중 하나는 None일 수 있음)."""
        if chassis is not None:
            self.chassis = chassis
        if head is None and self.head is not None:
            # 헤드로 재는 YT인데 이번 프레임은 그 자리(샤시 박스 안)에 샤시만 보임: 샤시를 본 것으로만 둡니다.
            # 다만 샤시가 유닛 샤시 자리에서 움직였으면 새 정차로 다시 셉니다. 그러면 옛 헤드(head_seen < stop_since)는
            # 낙하 판정에 안 씁니다(11/29 YT가 굴러 들어오며 한 번 잡힌 헤드가 남아 헤드압착 오알람 5건, 02:25는 초당 6px로
            # 기어 오며 감시가 켜짐). 기준은 헤드와 같습니다(감시 전 stop_move_ratio, 감시 중 depart_move_ratio. 서 있는 샤시 상자는 2~3px 흔들림).
            shift = None if chassis is None else [
                b - a for a, b in zip(_yt_center(self.chassis_box), _yt_center(chassis.box))]
            limit = (cfg["depart_move_ratio"] if self.armed else cfg["stop_move_ratio"]) * self.length
            if shift is not None and math.hypot(*shift) > limit:
                self.log_restart(t, cfg, f"헤드 없이 샤시 {math.hypot(*shift):.0f}px 움직임(기준 {limit:.0f}px)")
                dx, dy = shift
                self.anchor = (self.anchor[0] + dx, self.anchor[1] + dy)
                self.stop_since = t
                self.head_max = None
                self.waited = False
                self.disarm()
                self.chassis_source = "detected"
                self.set_geometry([self.head_box[0] + dx, self.head_box[1] + dy, self.head_box[2] + dx, self.head_box[3] + dy],
                                  chassis.box, chassis.name in cfg["half_chassis_classes"])
            self.empty_seen = self.last_seen = t
            return
        if head is not None and self.head is None:
            # 샤시만 보던 YT에 헤드가 붙음: 한 YT로 합쳐 정차 시간은 이어 세고, 이제부터 헤드로 잽니다.
            self.head = head
            self.anchor = self.drive_from = _yt_center(head.box)
            self.chassis_source = "detected"
            self.set_geometry(head.box, self.chassis_box)
        box = (head or chassis).box
        center = _yt_center(box)
        ratio = cfg["depart_move_ratio"] if self.armed else cfg["stop_move_ratio"]
        moved = math.dist(center, self.anchor) > ratio * self.length
        if moved:
            # YT가 움직였으면 새 정차로 보고 처음부터 다시 판단합니다.
            self.log_restart(t, cfg, f"{'헤드' if head is not None else '샤시'} {math.dist(center, self.anchor):.0f}px "
                                     f"움직임(기준 {ratio * self.length:.0f}px)")
            dx, dy = center[0] - self.anchor[0], center[1] - self.anchor[1]
            if head is not None:
                # 가상 샤시 방향(travel)은 실제로 달려온 이동으로만 정합니다: 기준점에서 차선 방향으로 헤드 길이 이상.
                # 상자 흔들림(정지 기준 8~13px)은 정차만 다시 셉니다.
                drive = (center[0] - self.drive_from[0], center[1] - self.drive_from[1])
                if abs(drive[self.axis]) >= head.box[self.axis + 2] - head.box[self.axis]:
                    self.travel = drive
                    self.drive_from = center
            self.anchor = center
            self.stop_since = t
            self.head_max = None   # 새 정차: 이전 자리에서 본 헤드로 낙하 판정하지 않음
            self.waited = False
            self.empty_seen = None
            self.disarm()
            if chassis is None and self.chassis_source != "virtual":
                self.set_geometry(head.box, [self.chassis_box[0] + dx, self.chassis_box[1] + dy,
                                             self.chassis_box[2] + dx, self.chassis_box[3] + dy])
        if chassis is not None and (moved or not self.armed or self.chassis_source == "virtual"):
            # 감시 전에는 최신 박스를 따라가고, 감시 중에는 정차 위치(와 빈·반 샤시)를 고정합니다.
            # 가상 샤시는 감시 중이어도 짝지은 샤시가 보이면 그 샤시로 바꿉니다.
            if head is not None:
                self.chassis_source = "detected"
            self.set_geometry(box, chassis.box, chassis.name in cfg["half_chassis_classes"])
        elif chassis is None and self.chassis_source == "virtual" and (moved or not self.armed):
            self.set_virtual(head.box, hint)
        if head is not None:
            self.head = head
            self.head_seen = t
            if self.head_max is None or _yt_box_area(head.box) > _yt_box_area(self.head_max):
                self.head_max = list(head.box)   # 이번 정차에서 본 가장 큰 헤드 상자(짐에 반쯤 가려지면 작아짐, check_drop)
        self.last_seen = t
        if chassis is not None and chassis.name in cfg["empty_chassis_classes"]:
            self.empty_seen = t

    def log_restart(self, t, cfg, reason):
        """감시가 끝나거나, 정차 시간(arm_stop_sec)의 절반 넘게 센 정차가 처음부터 다시 시작될 때 이유를 한 줄 남깁니다
        (거의 다 됐다 실패한 순간, 정탐·오탐 분석용)."""
        stopped = t - self.stop_since
        if self.armed:
            logger.info(f"[YT] {self.name} YT{self.uid} 감시 끝(감시 {t - self.armed_at:.1f}초): {reason}")
        elif stopped >= cfg["arm_stop_sec"] / 2:
            logger.info(f"[YT] {self.name} YT{self.uid} 정차 {stopped:.1f}초에서 처음부터 다시 셈: {reason}")

    def _log_deviation_end(self, t, cfg, reason):
        """알람 기준(deviation_hold_sec)의 절반 넘게 이어진 이탈이 끝날 때 몇 초였는지 남깁니다."""
        hold = cfg["deviation_hold_sec"]
        if self.dev_since is None or t - self.dev_since < hold / 2:
            return
        result = "알람 기준 채움" if t - self.dev_since >= hold else f"알람 기준 {hold:g}초 못 채움"
        logger.info(f"[YT] {self.name} YT{self.uid} 이탈 {t - self.dev_since:.1f}초 만에 끝남({result}): {reason}")

    def update_arming(self, t, cfg):
        if self.armed:
            return
        # 정차 시간이 찬 순간 헤드나 빈·반 샤시 중 하나를 release_sec(3초) 안에 봤으면 켭니다(빈 샤시가 없어도 됨, 11/28:
        # 빈·반 샤시가 잘 안 잡히는 화면이 있음). 짐 실은 YT도 켜지지만 스프레더에 매달린 컨테이너가 없으면 알람할 것이 없습니다.
        seen = [f"{what} {t - at:.1f}초 전" for what, at in (("헤드", self.head_seen), ("빈·반 샤시", self.empty_seen))
                if at is not None and at >= self.stop_since and t - at <= cfg["release_sec"]]
        if t - self.stop_since < cfg["arm_stop_sec"]:
            return
        if seen:
            self.armed = True
            self.armed_at = t
            self.cycle += 1
            source = {"detected": "", "virtual": "(가상 샤시)", "chassis_only": "(샤시만, 헤드 못 봄)"}[self.chassis_source]
            logger.info(f"[YT] {self.name} YT{self.uid} 감시 시작: 정차 {t - self.stop_since:.1f}초, "
                        f"{'·'.join(seen)}에 봄{source}")
        elif not self.waited:
            # 정차 시간이 찼는데 못 켠 이유를 이번 정차에 한 번만 남깁니다(조건이 채워지면 그때 켜짐).
            self.waited = True
            logger.info(f"[YT] {self.name} YT{self.uid} 정차 {t - self.stop_since:.1f}초가 찼는데 감시를 못 켬: "
                        f"헤드·빈 샤시를 {cfg['release_sec']:g}초 안에 못 봄")

    def load_area(self, cfg):
        margin = cfg["load_margin_ratio"] * self.length
        return _yt_expand(self.chassis_box, margin if self.axis == 0 else 0.0, margin if self.axis == 1 else 0.0)

    def container_search_zone(self, cfg):
        """하역 중 컨테이너를 찾는 범위: YT(헤드+샤시) 박스를 샤시 폭 × danger_margin_ratio만큼 넓힌 영역."""
        margin = cfg["danger_margin_ratio"] * self.width
        return _yt_expand(_yt_union(self.head_box, self.chassis_box), margin, margin)

    def keep_alive(self, objects, t, cfg):
        """감시 중에는 헤드가 안 보여도 그 자리(container_search_zone)에 YT 헤드·빈 샤시·컨테이너·스프레더·차량이 하나라도
        보이면 YT가 있는 것으로 봅니다. 하역 중에는 헤드·샤시가 내려오는 짐·스프레더에 가려지고, 일반화물은 컨테이너로 잘 안
        잡히지만 스프레더는 거의 늘 잡힙니다(11/28). YT가 출발하거나(observe) 그 자리에 release_sec 동안 아무것도 없으면 감시가 끝납니다."""
        zone = self.container_search_zone(cfg)
        if any(_yt_point_in_box(_yt_center(o.box), zone) for o in objects):
            self.last_seen = t

    def track_container(self, containers, spreaders, t, cfg):
        zone = self.container_search_zone(cfg)
        chassis_center = _yt_center(self.chassis_box)
        candidates = []
        for obj in containers:
            if not _yt_point_in_box(_yt_center(obj.box), zone):
                continue
            spreader = next((s for s in spreaders if _yt_intersection(obj.box, s.box)
                             >= 0.3 * min(_yt_box_area(obj.box), _yt_box_area(s.box))), None)
            if spreader is None:
                continue
            candidates.append((math.dist(_yt_center(obj.box), chassis_center), obj, spreader))
        if candidates:
            _, obj, spreader = min(candidates, key=lambda item: item[0])
            size = cfg["container_classes"][obj.name]
            self.container = {"obj": obj, "size": size, "spreader": spreader}
            self.container_seen = t
            self.last_seen = t
            self.evaluation = self.evaluate(obj, self.container["size"], cfg)
            if self.evaluation["deviated"]:
                self.dev_since = self.dev_since if self.dev_since is not None else t
            else:
                self._log_deviation_end(t, cfg, "적재영역 안으로 돌아옴")
                self.dev_since = None
        elif self.container is not None and t - self.container_seen > cfg["lost_grace_sec"]:
            self._log_deviation_end(t, cfg, f"하역 중 컨테이너를 {t - self.container_seen:.1f}초 동안 못 봄")
            self.container = None
            self.container_seen = None
            self.evaluation = None
            self.dev_since = None

    def check_drop(self, drop, t):
        """스프레더 방식(spreader_proxy): 창이 열린 동안 짐이 내려앉을 바닥면 F(drop["box"])에 걸린 시간을 셉니다.
        이번 정차에서 헤드를 봤으면 헤드 상자가 F에 min_ioa 넘게 들어감(head_under_load). 지금 짐에 가려졌으면 마지막으로 본
        헤드 상자를 씁니다. 가로로 비켜 내리는 건 정상 작업이라 헤드가 F 밖이면 안 셉니다. 헤드를 못 봤으면 F가 샤시 앞뒤 끝
        밖으로 overhang_px 넘게 나감(head_unseen_overhang: 안 보이는 헤드가 그 끝에 있을 수 있음)."""
        self.container = self.container_seen = self.evaluation = self.dev_since = None   # 이 방식에서는 컨테이너 이탈을 안 셈
        hit = None
        if drop["open"]:
            F = drop["box"]
            if self.head is not None and self.head_seen >= self.stop_since:
                # 지금(가려졌으면 마지막으로) 본 헤드와 이번 정차에서 본 가장 큰 헤드 중 F에 더 많이 든 쪽.
                # 짐에 반쯤 가려지면 헤드 상자가 작아져 IoA가 기준 밑으로 떨어지고 시간이 처음부터 다시 세지기 때문입니다.
                ioa, source, box = max(((_yt_intersection(b, F) / max(1.0, _yt_box_area(b)), s, b) for b, s in (
                    (self.head.box, "current" if self.head_seen == t else "remembered"), (self.head_max, "remembered"))),
                    key=lambda c: c[0])
                if ioa >= drop["min_ioa"]:
                    hit = {"reason": "head_under_load", "box": list(box), "ioa": round(ioa, 3), "source": source}
            elif _yt_intersection(self.chassis_box, F) > 0:
                # shortcut: 세로 차선만 봅니다(F와 같음). 가로 차선 카메라에 쓰려면 x 끝으로 바꿉니다.
                # head_end: 헤드가 붙는 샤시 끝만 봄("top" 화면 위, "bottom" 아래, 없으면 양쪽). 헤드가 늘 위쪽인 화면은
                # "top". 양쪽을 보면 40ft 샤시 뒤에 내린 20ft가 샤시 뒤쪽을 가려 샤시가 짧게 잡힐 때 뒤 끝으로 오알람이 납니다.
                top, bottom = self.chassis_box[1] - F[1], F[3] - self.chassis_box[3]
                over = {"top": top, "bottom": bottom}.get(drop.get("head_end"), max(top, bottom))
                if self.drop_logged != drop["carry"]:
                    self.drop_logged = drop["carry"]
                    logger.info(f"[YT] {self.name} YT{self.uid} 낙하 위치가 샤시에 걸리는데 헤드를 못 봐 헤드압착 판정 못 함: "
                                f"짐이 샤시 끝 밖으로 {over:.0f}px 나가는지로 봄(기준 {drop['overhang_px']:.0f}px)")
                if over >= drop["overhang_px"]:
                    hit = {"reason": "head_unseen_overhang", "box": list(self.chassis_box), "overhang_px": round(over, 1),
                           "source": "unseen"}
        if hit is None:
            self.drop = self.drop_since = None
            return
        self.drop_since = t if self.drop_since is None else self.drop_since
        hit["sec"] = round(t - self.drop_since, 2)
        self.drop = hit

    def evaluate(self, obj, size, cfg):
        """컨테이너 중심을 하락 예측 지점으로 보고, 규격 길이만큼의 바닥면이 적재영역 안인지 봅니다.

        매달린 컨테이너는 카메라에 가까워 박스가 실제보다 크게 보이므로 박스 크기 대신
        샤시 길이에 대한 규격 비율(40ft=샤시 전체, 20ft=절반, 45ft=45/40)로 바닥면을 추정합니다.
        반 샤시는 상자(비어 있는 절반)의 2배를 샤시 길이로 보므로, 20ft 바닥면이 그 빈 절반만 하고
        적재영역도 빈 절반 + 앞뒤 여유(샤시 전체 길이의 load_margin_ratio)입니다.
        """
        axis, cross = self.axis, 1 - self.axis
        start, end = self.chassis_box[axis], self.chassis_box[axis + 2]
        margin = cfg["load_margin_ratio"] * self.length
        half = self.length / 2.0 * {"20ft": 0.5, "40ft": 1.0, "45ft": 45 / 40}[size]
        center = _yt_center(obj.box)
        low, high = center[axis] - half, center[axis] + half
        over_low = max(0.0, (start - margin) - low)
        over_high = max(0.0, high - (end + margin))
        cross_offset = center[cross] - _yt_center(self.chassis_box)[cross]
        cross_out = abs(cross_offset) > cfg["cross_offset_ratio"] * self.width
        head_over = over_high if self.head_side > 0 else over_low
        tail_over = over_low if self.head_side > 0 else over_high
        if self.head_side == 0 and max(over_low, over_high) > 0:
            direction = "end"   # 샤시만 보인 YT: 헤드를 못 봐 어느 끝으로 넘쳤는지 모름
        elif head_over > 0:
            direction = "head"
        elif tail_over > 0:
            direction = "tail"
        elif cross_out:
            direction = "cross"
        else:
            direction = None
        footprint = [0.0, 0.0, 0.0, 0.0]
        footprint[axis], footprint[axis + 2] = low, high
        footprint[cross] = center[cross] - self.width / 2.0
        footprint[cross + 2] = center[cross] + self.width / 2.0
        return {
            "deviated": direction is not None,
            "direction": direction,
            "head_over_px": round(head_over, 1),
            "tail_over_px": round(tail_over, 1),
            "cross_offset_px": round(cross_offset, 1),
            "over_ratio": round(max(head_over, tail_over) / self.length, 3),
            "predicted_footprint": [round(v, 1) for v in footprint],
        }

    def view(self, t, cfg):
        deviation_sec = t - self.dev_since if self.dev_since is not None else 0.0
        container = None
        if self.container is not None:
            obj, spreader = self.container["obj"], self.container["spreader"]
            container = {"label": obj.name, "size": self.container["size"], "box": list(obj.box),
                         "tid": obj.tid, "score": obj.score, "class_id": obj.cls, "visible": self.container_seen == t,
                         "spreader_box": list(spreader.box) if spreader is not None else None}
        head = self.head or self.chassis   # 샤시만 보인 YT는 헤드 자리에 샤시(이벤트 객체도 샤시)
        return {
            "uid": self.uid, "cycle": self.cycle, "armed": self.armed,
            "head_box": list(self.head_box), "chassis_box": list(self.chassis_box),
            "chassis_half": self.half, "chassis_length": round(self.length, 1),
            "chassis_source": self.chassis_source,
            "head_tid": head.tid, "head_score": head.score,
            "head_label": head.name, "head_class_id": head.cls,
            "axis": "y" if self.axis == 1 else "x", "head_side": self.head_side,
            "stopped_sec": round(t - self.stop_since, 2),
            "load_area": self.load_area(cfg),
            "container": container, "evaluation": copy.deepcopy(self.evaluation),
            "deviation_sec": round(deviation_sec, 2), "deviation_hold_sec": cfg["deviation_hold_sec"],
            "drop": copy.deepcopy(self.drop),
            "spreader_over": self.spreader_over, "proxy": copy.deepcopy(self.proxy),
        }


class YTDischargeMonitor:
    """카메라 한 대의 YT 양하 감시 상태(Camera.yt_monitor). 같은 프레임은 한 번만 계산합니다."""

    def __init__(self, config=None, name=""):
        self.lock = threading.RLock()
        self.name = name   # 로그의 카메라 이름
        self.config = deep_merge_dict(YT_DEFAULT_CONFIG, config)
        self.units = []
        self.next_uid = 1
        self.frame_key = None
        self.snapshot = {"timestamp": None, "units": []}
        self._stats = None      # 10초 동안 topdown에서 본 컨테이너·탱크 수([YT] stats 로그)
        # 가상 샤시 값(virtual_chassis). 헤드+샤시 짝을 볼 때마다 그 짝으로 바꿉니다(_learn_chassis).
        self.hint = dict(self.config["virtual_chassis"])
        if self.config.get("spreader_proxy"):
            logger.info(f"[YT] {name} 스프레더 방식 켬: {self.config['spreader_proxy']}")
        # 화면 속 차선 방향(단위 벡터, 앞뒤 구별 없음): 헤드가 헤드 길이 이상 실제로 달린 이동(_YTUnit.travel)을 모아 정합니다
        # (11/30). 위험구역(노랑)을 차선과 평행한 사변형으로 그리는 데 씁니다(yt_lane_polygon). 켠 뒤 YT가 한 대 달리기 전에는 None.
        self.lane_dir = None

    def _learn_lane(self, vec):
        n = math.hypot(*vec)
        if n <= 0:
            return
        u = (vec[0] / n, vec[1] / n)
        if self.lane_dir is None:
            axis = 1 if abs(u[1]) >= abs(u[0]) else 0
            self.lane_dir = u if u[axis] > 0 else (-u[0], -u[1])
            logger.info(f"[YT] {self.name} 차선 방향을 YT 진행으로 잡음: ({self.lane_dir[0]:.3f}, {self.lane_dir[1]:.3f})")
            return
        if u[0] * self.lane_dir[0] + u[1] * self.lane_dir[1] < 0:
            u = (-u[0], -u[1])   # 반대로 달린 YT도 같은 차선 방향
        # shortcut: 최근 이동에 0.2씩 따라감. 차선이 화면 곳곳에서 많이 다르게 기울면 자리별로 나눠 기억합니다.
        x, y = 0.8 * self.lane_dir[0] + 0.2 * u[0], 0.8 * self.lane_dir[1] + 0.2 * u[1]
        n = math.hypot(x, y)
        self.lane_dir = (x / n, y / n)

    def update(self, fid, t, tracks, roi_poly=None, frame_size=None):
        """프레임 하나를 반영합니다. tracks는 topdown 트랙 [x1, y1, x2, y2, 추적 번호, 점수, 클래스] 배열(t_topdown),
        roi_poly는 카메라 작업 차선 ROI(초록, 픽셀), frame_size는 (가로, 세로) 픽셀입니다."""
        with self.lock:
            key = (fid, float(t))
            if key == self.frame_key:
                return self.snapshot
            self.frame_key = key
            t = float(t)
            cfg = self.config
            objects = _yt_parse_tracks(tracks)
            heads = [o for o in objects if o.name in cfg["head_classes"]]
            chassis = [o for o in objects if o.name in cfg["empty_chassis_classes"]]
            containers = [o for o in objects if o.name in cfg["container_classes"]]
            self._log_stats(t, containers)
            spreaders = [o for o in objects if o.name in cfg["spreader_classes"]]
            vehicles = [o for o in objects if o.name in cfg["vehicle_classes"]]
            roi = polygon_contour(roi_poly if roi_poly is not None else []) if cfg["use_roi"] else None
            if roi is not None:
                roi = roi.tolist()
                heads = [o for o in heads if point_in_polygon(roi, *_yt_center(o.box))]
                chassis = [o for o in chassis if point_in_polygon(roi, *_yt_center(o.box))]

            matched = set()
            half_classes = cfg["half_chassis_classes"]
            pairs = _yt_pair_heads(heads, chassis, half_classes)
            for head, ch in pairs:
                if ch is not None:
                    self._learn_chassis(head, ch, half_classes)
                unit = self._match_unit(head.box, matched) or self._match_chassis_only(head, ch, matched, half_classes)
                if unit is None:
                    # 샤시와 짝이 안 된 헤드도 감시합니다(헤드 뒤에 가상 샤시, 11/28).
                    unit = _YTUnit(self.next_uid, head, ch, t, ch is not None and ch.name in half_classes, self.name,
                                   self.hint)
                    self.next_uid += 1
                    self.units.append(unit)
                matched.add(unit.uid)
                travel = unit.travel
                unit.observe(head, ch, t, cfg, self.hint)
                if unit.travel is not travel:
                    self._learn_lane(unit.travel)
            for ch in chassis:
                if any(ch is paired for _, paired in pairs):
                    continue
                # 헤드와 짝이 안 된 빈·반 샤시: 그 자리(샤시 박스 안)에 YT가 있으면 그 YT가 본 것으로, 없으면 샤시만 보인 YT로 감시합니다.
                unit = next((u for u in self.units if _yt_point_in_box(_yt_center(ch.box), u.chassis_box)), None)
                if unit is None:
                    unit = _YTUnit(self.next_uid, None, ch, t, ch.name in half_classes, self.name)
                    self.next_uid += 1
                    self.units.append(unit)
                elif unit.uid in matched:
                    continue
                matched.add(unit.uid)
                unit.observe(None, ch, t, cfg, self.hint)
            proxy = cfg.get("spreader_proxy") if frame_size else None
            for unit in self.units:
                unit.update_arming(t, cfg)
                unit.spreader_over = unit.proxy = None
                if unit.armed and proxy:
                    unit.check_drop(self._spreader_drop(unit, spreaders, t, proxy, frame_size, cfg), t)
                elif unit.armed:
                    unit.track_container(containers, spreaders, t, cfg)
                if unit.armed:
                    unit.keep_alive(heads + chassis + containers + spreaders + vehicles, t, cfg)
            for unit in self.units:
                gone = t - unit.last_seen
                if gone > cfg["release_sec"]:
                    what = "그 자리에 헤드·빈 샤시·컨테이너·스프레더·차량이" if unit.armed else "헤드·빈 샤시가"
                    unit.log_restart(t, cfg, f"{what} {gone:.1f}초 동안 안 보임(기준 {cfg['release_sec']:g}초)")
            self.units = [unit for unit in self.units if t - unit.last_seen <= cfg["release_sec"]]
            self.snapshot = {"timestamp": t, "units": [unit.view(t, cfg) for unit in self.units],
                             "lane_dir": self.lane_dir}
            return self.snapshot

    @staticmethod
    def _spreader_drop(unit, spreaders, t, proxy, frame_size, cfg):
        """스프레더 방식(spreader_proxy, 12/01): 이 YT 자리(container_search_zone)에 닿은 스프레더 상자를 offset_px만큼 옮긴
        바닥면 F로 check_drop이 받는 값을 만듭니다. 스프레더가 lost_grace_sec 안에 안 보이면 마지막 F로 이어 봅니다."""
        offset = proxy.get("offset_px") or (0.0, 0.0)   # 높이 보정(height)을 쓰면 없어도 됨
        dx = offset[0] * frame_size[0] / proxy["ref_w"]
        dy = offset[1] * frame_size[1] / proxy["ref_h"]
        zone, centre = unit.container_search_zone(cfg), _yt_center(unit.chassis_box)
        hcfg = proxy.get("height")
        if hcfg:
            # 높이 보정: 상자 길이로 구한 배율이 max_scale 이하(충분히 내려옴)인 스프레더만 낙하 자리로 씁니다.
            feet = (yt_height_footprint(s.box, hcfg, proxy, frame_size) for s in spreaders)
            boxes = [f[1] for f in feet if f is not None and f[0] <= float(hcfg.get("max_scale", 1.25))]
        else:
            boxes = [[s.box[0] + dx, s.box[1] + dy, s.box[2] + dx, s.box[3] + dy] for s in spreaders]
        boxes = [b for b in boxes if _yt_boxes_touch(b, zone)]
        if boxes:
            unit.spreader_seen = t
            box = min(boxes, key=lambda b: math.dist(_yt_center(b), centre))
        else:
            box = (unit.drop_box if unit.spreader_seen is not None and t - unit.spreader_seen <= cfg["lost_grace_sec"]
                   else None)
        if (box is not None) != (unit.drop_box is not None):
            logger.info(f"[YT] {unit.name} YT{unit.uid} 스프레더 바닥면이 YT 자리에 {'닿음' if box is not None else '안 닿음'}"
                        f"(위험구역 {'켬' if box is not None else '끔'}): F={[round(v) for v in box or unit.drop_box]}")
        unit.drop_box = box
        unit.spreader_over = box is not None
        length = 0.0 if box is None else box[unit.axis + 2] - box[unit.axis]
        unit.proxy = {"box": box, "hold_sec": float((hcfg or {}).get("hold_sec", cfg["deviation_hold_sec"])),
                      "min_ioa": float(proxy.get("min_ioa", 0.3)),
                      "overhang_px": float(proxy["overhang_px"]) * frame_size[1] / proxy["ref_h"] if "overhang_px" in proxy
                      else 0.1 * length, "offset_px": [round(dx, 1), round(dy, 1)]}
        # 헤드를 못 본 YT(샤시만)는 overhang_px를 적은 카메라만 판정합니다: 높이 있는 스프레더는 상자가 길게 보이고, 짐에 가려 짧게 잡힌
        # 샤시만 남은 YT에서 F가 샤시 끝 밖으로 나간 것으로 보입니다.
        judged = "overhang_px" in proxy or (unit.head is not None and unit.head_seen is not None
                                            and unit.head_seen >= unit.stop_since)
        return dict(unit.proxy, open=box is not None and judged, head_end=proxy.get("head_end"), carry=unit.cycle)

    def _log_stats(self, t, containers):
        """topdown에서 본 컨테이너·탱크를 10초씩 모아, 하나라도 봤으면 한 줄 남깁니다(11/27).
        녹화기(record.py)가 이 줄로 YT 카메라 녹화를 켜고 끕니다. 문구를 바꾸면 녹화기도 같이 고쳐야 합니다."""
        s = self._stats
        if s is None or t - s["t0"] >= 10.0:
            if s is not None and s["seen"]:
                logger.info(f"[YT] stats {self.name} frames={s['frames']} seen={s['seen']} "
                            f"containers={s['container']} tanks={s['tank']}")
            s = self._stats = {"t0": t, "frames": 0, "seen": 0, "container": 0, "tank": 0}
        s["frames"] += 1
        if containers:
            s["seen"] += 1
        for o in containers:
            s["tank" if o.name.startswith("TANK") else "container"] += 1

    def _match_unit(self, head_box, exclude):
        best, best_dist = None, None
        center = _yt_center(head_box)
        limit = 0.5 * math.hypot(head_box[2] - head_box[0], head_box[3] - head_box[1])
        for unit in self.units:
            if unit.uid in exclude or unit.head is None:
                continue
            # 감시 중 고정한 박스가 아니라 마지막으로 본 헤드 위치와 비교해야 출발하는 YT를 따라갑니다.
            dist = math.dist(center, _yt_center(unit.head.box))
            if dist <= max(limit, unit.width) and (best_dist is None or dist < best_dist):
                best, best_dist = unit, dist
        return best

    def _match_chassis_only(self, head, ch, exclude, half_classes):
        """헤드가 붙을 샤시만 보던 YT: 헤드와 짝지은 샤시가 그 YT 샤시 박스 안에 있거나, 이번에 샤시가 안 보였으면
        그 YT가 마지막으로 본 샤시와 헤드가 짝지어지면(_yt_pair_heads 간격) 그 YT입니다."""
        for unit in self.units:
            if unit.head is not None or unit.uid in exclude:
                continue
            if (_yt_point_in_box(_yt_center(ch.box), unit.chassis_box) if ch is not None
                    else _yt_pair_heads([head], [unit.chassis], half_classes)[0][1] is not None):
                return unit
        return None

    def _learn_chassis(self, head, ch, half_classes):
        """헤드+샤시 짝의 차선 방향·샤시 길이(반 샤시는 상자 2배)·폭·헤드와의 간격을 가상 샤시 값(hint)으로 둡니다."""
        w, h = ch.box[2] - ch.box[0], ch.box[3] - ch.box[1]
        axis, half = (1 if h >= w else 0), ch.name in half_classes
        self.hint.update(axis="y" if axis else "x", length_px=max(w, h) * (2.0 if half else 1.0), width_px=min(w, h))
        if not half:   # 반 샤시는 헤드와의 사이에 실린 20ft가 있을 수 있어 간격은 배우지 않습니다.
            self.hint["gap_px"] = max(0.0, max(head.box[axis], ch.box[axis]) - min(head.box[axis + 2], ch.box[axis + 2]))

    def armed(self):
        """양하 감시 중인 YT가 있는지. 있으면 topdown을 매 프레임 추론합니다(Camera.backreach_inference_due)."""
        return any(unit["armed"] for unit in self.snapshot["units"])


class _YTDetectorBase(BaseEventDetector):
    """YT 이벤트 공통. 카메라의 양하 감시 상태(kwargs['yt_snapshot'])를 받아 판단만 합니다."""
    gui_name = "YT"
    # topdown(1280 입력)을 Backreach와 같이 쓰므로 Backreach처럼 가로 1280으로 받습니다.
    stream_max_width = 1280
    reported = ()   # 작업자 신고로 쌓인 번호(report_yt_event → _yt_reported_events)

    def __init__(self, config, roi_poly=None, roi_lines=None):
        super().__init__(deep_merge_dict(YT_DEFAULT_CONFIG, config), roi_poly, roi_lines)
        self.report_seen = {}   # 신고 상자용: 종류별 마지막으로 본 topdown 상자(_yt_reported_events)


class YTHeadCrushDetector(_YTDetectorBase):
    """하락 예측 지점이 적재영역을 벗어난 상태가 deviation_hold_sec 이상이면 알람합니다."""
    gui_name = "YT HEAD CRUSH"
    alarm_once_per_object = False   # 목숨과 연결: 같은 컨테이너라도 위험이 이어지면 쿨다운(50초)마다 다시 알람

    def process(self, tracks, track_map, frame, fid, **kwargs):
        snapshot = kwargs.get('yt_snapshot') or {}
        hold = float(self.config["deviation_hold_sec"])
        triggered = _yt_reported_events(self, YT_HEAD_CRUSH_EVENT, frame, fid, kwargs)
        for unit in snapshot.get("units", []):
            hit = unit["drop"]
            proxy = unit.get("proxy")
            if proxy and hit is not None and unit["armed"] and hit["sec"] >= proxy["hold_sec"]:
                # 스프레더 방식(spreader_proxy, 12/01): 스프레더 상자를 옮긴 바닥면으로 같은 기준을 봅니다.
                alarm = _yt_event_object(unit["head_label"], hit["box"], unit["head_score"], unit["head_tid"],
                                         unit["head_class_id"])
                triggered.append({
                    'tid': alarm['tid'], 'bbox': [float(v) for v in hit["box"]],
                    'frame': frame.copy() if frame is not None else None, 'fid': fid,
                    'privacy_tracks': kwargs.get('privacy_tracks', []), 'privacy_fid': fid, 'objects': [alarm],
                    'decision_trace': {
                        'detector': 'YTHeadCrushDetector', 'reason': hit["reason"], 'direction': hit["reason"],
                        'unit': unit["uid"], 'cycle': unit["cycle"], 'window': 'spreader', 'hit': hit,
                        'hold_sec': proxy["hold_sec"], 'min_ioa': proxy["min_ioa"], 'overhang_px': proxy["overhang_px"],
                        'footprint': proxy["box"], 'offset_px': proxy["offset_px"],
                        'chassis_box': unit["chassis_box"], 'head_box': unit["head_box"],
                    },
                })
                continue
            container, evaluation = unit["container"], unit["evaluation"]
            if not unit["armed"] or container is None or not evaluation or not evaluation["deviated"]:
                continue
            if unit["deviation_sec"] < hold:
                continue
            alarm = _yt_event_object(container["label"], container["box"], container["score"], container["tid"],
                                     container["class_id"])
            head = _yt_event_object(unit["head_label"], unit["head_box"], unit["head_score"], unit["head_tid"],
                                    unit["head_class_id"])
            triggered.append({
                'tid': alarm['tid'],
                'bbox': [float(v) for v in container["box"]],
                'frame': frame.copy() if frame is not None else None,
                'fid': fid,
                'privacy_tracks': kwargs.get('privacy_tracks', []),
                'privacy_fid': fid,
                'objects': [alarm, head],
                'decision_trace': {
                    'detector': 'YTHeadCrushDetector',
                    'reason': f"drop_point_outside_load_area_{evaluation['direction']}",
                    'unit': unit["uid"], 'cycle': unit["cycle"],
                    'container_size': container["size"],
                    'deviation_sec': unit["deviation_sec"], 'deviation_hold_sec': hold,
                    'evaluation': evaluation, 'load_area': unit["load_area"],
                    'chassis_box': unit["chassis_box"], 'head_box': unit["head_box"],
                    'spreader_box': container["spreader_box"],
                },
            })
        return triggered


class _StaticSpots:
    """제자리에서 안 움직이는 "사람" 검출 자리(바닥에 쌓인 콘 더미 등)를 찾습니다(사람 진입이 씀, 11/29).
    BUCKET초마다 자리(가운데가 NEAR px 안)에 잡힌 상자의 중앙값 상자를 내고, 기준 상자에서 움직인 거리(_shift)가
    still_px 안인 채로 static_sec 넘게 머물면 물체로 봅니다. 움직임이 still_px를 넘거나 GAP초 넘게 안 보이면 그 자리에서 다시
    셉니다. 물체로 본 자리는 FORGET초 동안 안 보여도(짐·YT에 가려짐) 기억합니다."""
    BUCKET, NEAR, GAP, FORGET = 10.0, 12.0, 60.0, 600.0

    def __init__(self, static_sec, still_px):
        self.static_sec, self.still_px = float(static_sec), float(still_px)
        self.spots = []

    def update(self, t, boxes):
        b = int(t // self.BUCKET)
        for box in boxes:
            c = _yt_center(box)
            near = [s for s in self.spots if math.dist(c, s["ref"]) <= self.NEAR]
            spot = min(near, key=lambda s: math.dist(c, s["ref"])) if near else None
            if spot is None:
                spot = {"ref": c, "anchor": None, "since": None, "last_b": None, "b": b, "pts": [], "static": False}
                self.spots.append(spot)
            if spot["b"] != b:
                self._close(spot)
                spot["b"], spot["pts"] = b, []
            spot["pts"].append(box)
            spot["seen"] = t
        self.spots = [s for s in self.spots if t - s["seen"] <= (self.FORGET if s["static"] else self.GAP)]

    def _close(self, spot):
        """끝난 BUCKET 하나의 중앙값으로 기준점을 이어 가거나 다시 셉니다. 3장 안 되면(깜빡임) 건너뜁니다."""
        pts, b = spot["pts"], spot["b"]
        if len(pts) < 3:
            return
        m = [float(v) for v in np.median(np.asarray(pts, dtype=float)[:, :4], axis=0)]
        moved = spot["anchor"] is None or self._shift(m, spot["anchor"]) > self.still_px
        # 물체로 보기 전에는 중앙값이 GAP초 넘게 끊기면 다시 셈(다른 사람이 같은 자리에 섰다가 또 선 것을 잇지 않게)
        lapsed = not spot["static"] and spot["last_b"] is not None and (b - spot["last_b"]) * self.BUCKET > self.GAP
        if moved or lapsed:
            spot["anchor"], spot["ref"], spot["since"] = m, _yt_center(m), b * self.BUCKET
        spot["last_b"] = b
        spot["static"] = (b + 1) * self.BUCKET - spot["since"] >= self.static_sec

    @staticmethod
    def _shift(a, b):
        """두 상자가 움직인 거리(px): 가로·세로마다 양쪽 변 중 덜 움직인 변의 값, 그중 큰 쪽.
        한쪽 변만 늘었다 줄었다 하는 상자(콘 더미 그림자, 11/29 10:04)는 그대로로, 통째로 옮겨 간 상자는 옮긴 만큼으로 봅니다."""
        d = np.abs(np.subtract(a[:4], b[:4]))
        return float(max(min(d[0], d[2]), min(d[1], d[3])))

    def match(self, box):
        """상자가 물체로 본 자리의 기준 상자에서 still_px × 2 안(_shift)이면 그 자리, 아니면 None."""
        return next((s for s in self.spots if s["static"] and self._shift(box, s["anchor"]) <= 2 * self.still_px), None)


class YTZonePersonDetector(_YTDetectorBase):
    """YT 양하 감시 중(YT 헤드나 빈·반 샤시가 5초 정지)에 위험구역(노랑) 안에 작업자가 있으면 알람합니다.
    위험구역은 감시 중인 YT마다 빈 샤시 박스로 만듭니다(yt_danger_zone, 가로 비율 danger_zone_width_ratio).
    차선 방향을 잡았으면 차선과 나란하게 기울입니다(zone_shapes). 운전자 하차 구역(주황)도 같이 봅니다.
    작업 차선 ROI가 있으면 그 안의 사람만 봅니다.
    사람 박스가 구역에 조금이라도 겹치면 안으로 봅니다. 안으로 안 잡힌 프레임이 연속 person_miss_frames
    이하면 머문 시간을 이어 셉니다(검출 깜빡임). static_person_sec가 0보다 크면 그 시간 넘게 제자리(static_person_px 안)인
    "사람"은 물체(콘 더미 등)로 보고 뺍니다(_StaticSpots, 감시 창과 관계없이 늘 셈)."""
    gui_name = "YT ZONE PERSON"
    # 12/01 시험 피드백: 한 사람이 알람을 내도 다른 사람은 바로 알람하고, 같은 사람은 구역에 계속 있으면 쿨다운마다 다시 알람합니다.
    # 추적 번호가 바뀌면(가려졌다 다시 잡힘) 같은 사람도 새 사람으로 봅니다.
    alarm_once_per_object = False
    cooldown_per_object = True

    def __init__(self, config, roi_poly=None, roi_lines=None):
        super().__init__(config, roi_poly, roi_lines)
        sec = float(self.config.get("static_person_sec", 0))
        self.static = _StaticSpots(sec, self.config.get("static_person_px", 1.5)) if sec > 0 else None
        self.inside_since = {}   # 추적 번호 -> 구역 안으로 처음 잡힌 시각
        self.missed = {}         # 추적 번호 -> 구역 안으로 안 잡힌 연속 프레임 수
        self.last_inside = {}    # 추적 번호 -> 구역 안으로 마지막으로 잡힌 시각(기준 전에 나간 사람 로그용)

    def danger_zones(self, snapshot):
        """감시 중인 YT마다 (YT 상태, 위험구역 [x1, y1, x2, y2]). 화면(Camera.draw)도 이 구역을 그립니다."""
        ratio = float(self.config["danger_zone_width_ratio"])
        return [(unit, yt_danger_zone(unit["chassis_box"], unit["axis"], ratio))
                for unit in snapshot.get("units", [])
                # 스프레더 방식이면 스프레더 바닥면이 그 YT 자리에 닿아 있는 동안만(spreader_over, 방식을 안 쓰면 None)
                if unit["armed"] and unit.get("spreader_over") is not False]

    def driver_zones(self, snapshot, zones):
        """운전자 하차 구역(driver_zone_ratio): 위험구역(zones = danger_zones)이 켜진 동안, 헤드를 본 감시 중 YT마다
        헤드 상자를 x축 양쪽으로 헤드 폭 × driver_zone_ratio씩 키운 구역 (YT 상태 + hds_kind "driver", [x1, y1, x2, y2]).
        위험구역이 켜진 YT만 봅니다.
        shortcut: 진행 방향을 따지지 않아 조수석 쪽 사람도 하차로 봅니다(11/30 사용자 결정). x축이라 세로 차선 카메라용입니다."""
        ratio = float(self.config["driver_zone_ratio"])
        if ratio <= 0 or not zones:
            return []
        units = [u for u, _ in zones]
        out = []
        for unit in units:
            if unit["chassis_source"] == "chassis_only":
                continue   # 헤드를 못 본 YT(헤드 상자 = 샤시 상자)
            x1, y1, x2, y2 = unit["head_box"]
            grow = (x2 - x1) * ratio
            out.append((dict(unit, hds_kind="driver"), [x1 - grow, y1, x2 + grow, y2]))
        return out

    def zone_shapes(self, snapshot):
        """판정·화면에 쓰는 구역 [(YT 상태, 네 점)]: 위험구역은 차선 방향(snapshot lane_dir)으로 기울인 평행사변형
        (yt_lane_polygon, 방향을 아직 못 잡았으면 직사각형), 운전자 하차 구역은 직사각형입니다."""
        zones = self.danger_zones(snapshot)
        lane = snapshot.get("lane_dir")
        return ([(where, yt_lane_polygon(zone, lane)) for where, zone in zones]
                + [(where, yt_lane_polygon(zone, None)) for where, zone in self.driver_zones(snapshot, zones)])

    def process(self, tracks, track_map, frame, fid, **kwargs):
        snapshot = kwargs.get('yt_snapshot') or {}
        t = snapshot.get("timestamp")
        zones = self.zone_shapes(snapshot)
        persons = [obj for obj in _yt_parse_tracks(kwargs.get('topdown_tracks'))
                   if obj.name in self.config["person_classes"]]
        if self.config["use_roi"] and len(self.roi_poly) >= 3:
            # 관제(또는 마법사)가 준 작업 차선 ROI가 있으면 그 안에 가운데가 있는 사람만 봅니다(YT와 같은 기준). 없으면 화면 전체.
            roi = self.roi_poly.tolist()
            persons = [person for person in persons if point_in_polygon(roi, *_yt_center(person.box))]
        if self.static is not None and t is not None:
            self.static.update(t, [person.box for person in persons])
        if t is None or not zones:
            self._log_left(kwargs.get('camera_key'), list(self.inside_since), "감시가 끝남")
            self.inside_since, self.missed, self.last_inside = {}, {}, {}
            return _yt_reported_events(self, YT_ZONE_PERSON_EVENT, frame, fid, kwargs)
        hold = float(self.config["person_hold_sec"])
        triggered, inside = _yt_reported_events(self, YT_ZONE_PERSON_EVENT, frame, fid, kwargs), set()
        frame_copy = None
        for person in persons:
            hits = [(unit, zone) for unit, zone in zones if _yt_box_touches_polygon(person.box, zone)]
            if not hits:
                continue
            spot = self.static.match(person.box) if self.static is not None else None
            if spot is not None:
                if spot.get("logged") != hits[0][0]["cycle"]:
                    spot["logged"] = hits[0][0]["cycle"]
                    logger.info(f"[YT ZONE] cam={kwargs.get('camera_key')} 사람 tid={person.tid} 점수 {person.score:.2f} "
                                f"자리 ({spot['ref'][0]:.0f},{spot['ref'][1]:.0f})가 {t - spot['since']:.0f}초 넘게 안 움직여 "
                                f"물체(콘 더미 등)로 보고 위험구역 판정에서 뺌")
                continue
            # 구역이 겹친 YT가 여럿이면 사람과 가장 가까운 YT로 기록합니다. 위험구역과 운전자 하차 구역에 함께 걸리면 하차 구역입니다
            # (위험구역이 옆 차선까지 넓으면 헤드 옆 대부분이 위험구역 안이라, 위험구역을 먼저 보면 하차가 거의 안 남음).
            unit, zone = min(hits, key=lambda hit: (hit[0].get("hds_kind") != "driver",
                                                    math.dist(_yt_center(person.box), _yt_center(hit[0]["chassis_box"]))))
            inside.add(person.tid)
            since = self.inside_since.setdefault(person.tid, t)
            self.last_inside[person.tid] = t
            if t - since < hold:
                continue
            if frame_copy is None and frame is not None:
                frame_copy = frame.copy()
            obj = _yt_event_object(person.name, person.box, person.score, person.tid, person.cls)
            triggered.append({
                'tid': obj['tid'],
                'bbox': [float(v) for v in person.box],
                'frame': frame_copy,
                'fid': fid,
                'privacy_tracks': kwargs.get('privacy_tracks', []),
                'privacy_fid': fid,
                'objects': [obj],
                'decision_trace': {
                    'detector': 'YTZonePersonDetector',
                    'reason': 'driver_alighting_zone' if unit.get("hds_kind") == "driver" else 'person_in_discharge_danger_zone',
                    'unit': unit["uid"], 'cycle': unit["cycle"],
                    'danger_zone': [[float(x), float(y)] for x, y in zone],
                    'lane_dir': snapshot.get("lane_dir"),
                    'danger_zone_width_ratio': float(self.config["danger_zone_width_ratio"]),
                    'inside_sec': round(t - since, 2), 'person_hold_sec': hold,
                },
            })
        # 이번 프레임에 구역 안으로 안 잡힌 사람은 끊긴 프레임을 세고, person_miss_frames를 넘으면 지웁니다(다시 0초).
        limit = int(self.config["person_miss_frames"])
        missed = {tid: 0 if tid in inside else self.missed.get(tid, 0) + 1 for tid in self.inside_since}
        self.missed = {tid: n for tid, n in missed.items() if n <= limit}
        self._log_left(kwargs.get('camera_key'), [tid for tid in self.inside_since if tid not in self.missed], "나감")
        self.inside_since = {tid: since for tid, since in self.inside_since.items() if tid in self.missed}
        self.last_inside = {tid: last for tid, last in self.last_inside.items() if tid in self.inside_since}
        return triggered

    def _log_left(self, camera_key, tids, reason):
        """위험구역에 알람 기준(person_hold_sec)의 절반 넘게 머물다 기준 전에 사라진 사람을 한 줄 남깁니다(정탐·오탐 분석용)."""
        hold = float(self.config["person_hold_sec"])
        for tid in tids:
            since = self.inside_since[tid]
            stayed = self.last_inside.get(tid, since) - since
            if hold / 2 <= stayed < hold:
                logger.info(f"[YT ZONE] cam={camera_key} 사람 tid={tid} 위험구역에 {stayed:.1f}초 머물다 {reason}"
                            f"(기준 {hold:g}초)")


def yt_draw_overlay(image, snapshot, scale=(1.0, 1.0), ui=1.0):
    """감시 중인 YT의 적재영역(빨강), 하락 예측 바닥면(초록/자홍), 이탈 시간을 BGR 이미지에 그립니다.
    작업 차선 ROI(초록)는 사용자가 그린 ROI라 Camera.draw가 항상 그리고, 위험구역(노랑)은 Camera.draw가
    감시 중에만 사람 진입(5번) 설정으로 그립니다(YTZonePersonDetector.danger_zones).
    scale은 추론 좌표 → 그리는 화면 배율, ui는 글자·선 굵기 배율입니다(Camera.draw와 같음)."""
    sx, sy = float(scale[0]), float(scale[1])

    def pt(x, y):
        return int(round(x * sx)), int(round(y * sy))

    def th(v):
        return max(1, int(round(v * ui)))

    def rect(box, color, thickness):
        cv2.rectangle(image, pt(box[0], box[1]), pt(box[2], box[3]), color, th(thickness))

    def label(text, box, color, size):
        x, y = pt(box[0], box[1])
        cv2.putText(image, text, (max(0, x), max(th(12), y - th(6))), cv2.FONT_HERSHEY_SIMPLEX, size * ui, color, th(1))

    for unit in snapshot.get("units", []):
        # 가상 샤시(헤드만 보임)·샤시만 보인 YT 표시(글꼴이 한글을 못 그려 영어로)
        source = {"virtual": " VIRTUAL", "chassis_only": " NO HEAD"}.get(unit["chassis_source"], "")
        if not unit["armed"]:
            label(f"YT {unit['uid']}{source} WAIT {unit['stopped_sec']:.0f}s", unit["chassis_box"], (200, 200, 200), 0.4)
            continue
        rect(unit["load_area"], (0, 0, 255), 2)
        evaluation = unit["evaluation"]
        status = f"YT {unit['uid']}{source} DISCHARGE"
        if evaluation:
            deviated = evaluation["deviated"]
            # 빨간 적재영역과 구분되도록 예측 바닥면은 이탈 시 자홍, 정상 시 초록으로 그립니다.
            rect(evaluation["predicted_footprint"], (255, 0, 255) if deviated else (0, 255, 0), 2)
            if deviated:
                status += f" | OFF {evaluation['direction']} {unit['deviation_sec']:.1f}/{unit['deviation_hold_sec']:.0f}s"
            else:
                status += " | ALIGNED"
        proxy = unit.get("proxy")
        if proxy and proxy["box"]:
            # 스프레더 방식 바닥면(자홍)과 헤드가 그 안에 든 시간
            rect(proxy["box"], (255, 0, 255), 2)
            status += f" | SPREADER {unit['drop']['sec']:.1f}/{proxy['hold_sec']:.0f}s" if unit["drop"] else " | SPREADER"
        label(status, unit["load_area"], (0, 0, 255), 0.45)
    return image
# ============================================================================
# [YT 헤드압착 모듈 끝]
# ============================================================================


EVENT_REGISTRY = {
    BACKREACH_EVENT: BackreachDetector,
    SPEEDING_EVENT: SpeedingDetector,
    YT_HEAD_CRUSH_EVENT: YTHeadCrushDetector,
    YT_ZONE_PERSON_EVENT: YTZonePersonDetector,
}

# ==========================================
# [9] 터미널 마법사 및 설정 UI
# ==========================================
def _flush_terminal_input():
    """원격 터미널에서 다음 질문으로 넘어온 잔여 키 입력을 비웁니다."""
    try:
        if not sys.stdin or not sys.stdin.isatty():
            return
        import termios
        termios.tcflush(sys.stdin, termios.TCIFLUSH)
    except Exception as e:
        logger.debug(f"터미널 입력 버퍼 정리 실패: {e}")

def _flush_cv2_key_buffer(duration_sec=0.10):
    """OpenCV 창에 남은 Enter/ESC 키 이벤트가 다음 단계로 넘어가지 않게 비웁니다."""
    end_time = time.time() + max(0.0, float(duration_sec))
    while time.time() < end_time:
        try:
            cv2.waitKey(1)
        except Exception:
            break
        time.sleep(0.01)

def guard_interactive_input():
    # RDP/VNC/SSH 환경에서는 키 입력이 늦게 도착해 다음 input/ROI 창에 들어가는 경우가 있습니다.
    # 짧게 기다린 뒤 OpenCV 키 큐와 터미널 입력 큐를 비워 연속 Enter 오입력을 줄입니다.
    guard_sec = max(0.0, float(SYS_CFG["INTERACTIVE_INPUT_GUARD_SEC"]))
    if guard_sec > 0:
        time.sleep(guard_sec)
    _flush_cv2_key_buffer(min(0.15, guard_sec if guard_sec > 0 else 0.10))
    _flush_terminal_input()

def guarded_input(prompt):
    guard_interactive_input()
    return input(prompt)

def capture_snapshot(url):
    """설정 마법사용 스냅샷 캡처"""
    try:
        cap = cv2.VideoCapture(sanitize_camera_url(url), cv2.CAP_FFMPEG)
        cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
        if not cap.isOpened():
            return None
        ret, frame = cap.read()
        cap.release()
        return frame if ret else None
    except Exception as e:
        logger.error(f"스냅샷 캡처 실패: {e}")
        return None

def get_roi_points_scaled(frame, title, required=False):
    """마우스 클릭으로 다각형 ROI(관심 영역)를 받습니다."""
    pts = []
    orig_h, orig_w = frame.shape[:2]
    scale = 960 / orig_w
    disp_h = int(orig_h * scale)
    disp_frame = cv2.resize(frame, (960, disp_h))

    guard_interactive_input()

    cv2.namedWindow(title)
    def mouse_cb(e, x, y, f, p):
        if e == cv2.EVENT_LBUTTONDOWN:
            pts.append([int(x / scale), int(y / scale)])

    cv2.setMouseCallback(title, mouse_cb)

    if required:
        logger.info(f"'{title}' 설정 - 경계를 따라 3개 이상의 점을 클릭하십시오. (Enter: 완료, ESC: 이 카메라 설정 취소)")
    else:
        logger.info(f"'{title}' 설정 - 화면을 클릭하여 점을 찍으십시오. (전체 화면 적용 시 그냥 Enter 또는 ESC)")

    while True:
        temp = disp_frame.copy()
        dp = [[int(p[0] * scale), int(p[1] * scale)] for p in pts]

        if len(dp) > 0:
            cv2.polylines(temp, [np.array(dp, np.int32)], True, (0, 255, 0), 2)

        cv2.imshow(title, temp)
        k = cv2.waitKey(1)
        if k == 13: # Enter
            if required and polygon_contour(pts) is None:
                logger.warning("면적이 있는 다각형이 필요합니다. 점을 추가하거나 ESC로 취소하십시오.")
                continue
            break
        if k == 27: # ESC
            pts = []
            break

    cv2.destroyWindow(title)
    guard_interactive_input()
    return normalize_roi_points(pts, orig_w, orig_h)

def get_numbered_points(frame, title, count):
    """번호를 붙여 보여 주며 점 count개를 클릭받습니다(Backspace 마지막 점 지우기, Enter 완료, ESC 취소).
    반환 정규화 점 목록(취소하면 None)."""
    pts = []
    orig_h, orig_w = frame.shape[:2]
    scale = 960 / orig_w
    disp_frame = cv2.resize(frame, (960, int(orig_h * scale)))
    guard_interactive_input()
    cv2.namedWindow(title)

    def mouse_cb(e, x, y, f, p):
        if e == cv2.EVENT_LBUTTONDOWN and len(pts) < count:
            pts.append([int(x / scale), int(y / scale)])

    cv2.setMouseCallback(title, mouse_cb)
    while True:
        temp = disp_frame.copy()
        for i, (x, y) in enumerate(pts):
            pt = (int(x * scale), int(y * scale))
            cv2.circle(temp, pt, 5, (0, 0, 255), -1)
            cv2.putText(temp, str(i + 1), (pt[0] + 7, pt[1] - 7), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 0, 0), 3)
            cv2.putText(temp, str(i + 1), (pt[0] + 7, pt[1] - 7), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 255, 255), 1)
        if len(pts) >= 2:
            cv2.line(temp, (int(pts[0][0] * scale), int(pts[0][1] * scale)),
                     (int(pts[1][0] * scale), int(pts[1][1] * scale)), (255, 0, 0), 2)
        cv2.imshow(title, temp)
        k = cv2.waitKey(1)
        if k == 13:
            if len(pts) < count:
                logger.warning(f"점 {count}개가 필요합니다(지금 {len(pts)}개).")
                continue
            break
        if k == 8 and pts:
            pts.pop()
        if k == 27:
            pts = None
            break
    cv2.destroyWindow(title)
    guard_interactive_input()
    return None if pts is None else normalize_roi_points(pts, orig_w, orig_h)


def run_wizard_batch_mode(rtsp_list, existing_configs=None):
    logger.info("=== 설정 마법사 시작 ===")
    # 기존 설정을 복사해 둡니다. 마법사에서 고르지 않은 카메라는 그대로 두고, 다시 정한 카메라만 새로 씁니다.
    configs = existing_configs.copy() if existing_configs else {}

    for i in range(0, len(rtsp_list), BATCH_SIZE):
        batch = rtsp_list[i : i + BATCH_SIZE]

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            frames = list(executor.map(capture_snapshot, batch))

        display = []
        for frm in frames:
            if frm is None:
                blk = np.zeros((360, 640, 3), dtype=np.uint8)
                cv2.putText(blk, "Conn Fail", (50, 180), cv2.FONT_HERSHEY_SIMPLEX, 1, (0, 0, 255), 1)
                display.append(blk)
            else:
                display.append(frm)

        mosaic = create_mosaic_image(display)
        cols = max(1, math.ceil(math.sqrt(len(display))))
        rows = max(1, math.ceil(len(display) / cols))
        cw = SCREEN_WIDTH // cols
        ch = SCREEN_HEIGHT // rows

        for idx in range(len(display)):
            r, c = divmod(idx, cols)
            cx, cy = c * cw, r * ch
            cv2.rectangle(mosaic, (cx, cy), (cx + 50, cy + 50), (255, 255, 255), -1)

            # 배치 안 번호가 아니라 CSV 전체 기준 번호
            abs_cam_id = i + idx + 1
            cv2.putText(mosaic, str(abs_cam_id), (cx + 10, cy + 40), cv2.FONT_HERSHEY_SIMPLEX, 1.5, (0, 0, 0), 1)

        cv2.imshow("Select Cameras", mosaic)
        cv2.waitKey(1)

        # 입력 안내도 CSV 전체 기준 번호
        example_ids = f"{i+1},{i+2}" if len(batch) > 1 else f"{i+1}"
        sel = guarded_input(f">> [Batch {i//BATCH_SIZE + 1}] 설정할 카메라 번호 (예: {example_ids} / 건너뛰기: 엔터): ").strip()
        if not sel:
            continue

        try:
            nums = [int(s.strip()) for s in sel.split(',')]
            for n in nums:
                # 입력한 CSV 기준 번호를 이 배치 안 위치로 바꿉니다.
                local_idx = n - i - 1
                if 0 <= local_idx < len(batch) and frames[local_idx] is not None:
                    url = batch[local_idx]
                    ip = extract_ip(url)

                    print(f"[{ip}] 1.Backreach 2.과속 4.YT 헤드압착 5.YT 위험구역 사람 진입")
                    evts = guarded_input(f"[{ip}] 이벤트 선택 (예: 1,4): ")
                    events = []

                    selected_events = {s.strip() for s in evts.split(',') if s.strip()}

                    if '1' in selected_events: events.append(BACKREACH_EVENT)
                    if '2' in selected_events: events.append(SPEEDING_EVENT)
                    if '4' in selected_events: events.append(YT_HEAD_CRUSH_EVENT)
                    if '5' in selected_events: events.append(YT_ZONE_PERSON_EVENT)

                    roi_p = []

                    if BACKREACH_EVENT in events:
                        # Backreach는 다각형 ROI가 반드시 필요합니다. ESC로 취소하면 이 카메라는 기존 설정을 유지합니다.
                        roi_p = get_roi_points_scaled(frames[local_idx], f"Backreach Polygon - CAM: {ip}", required=True)
                        if polygon_contour(roi_p) is None:
                            logger.info(f"[CAM:{ip}] Backreach ROI 설정을 취소했습니다. 기존 설정을 유지합니다.")
                            continue
                    elif YT_HEAD_CRUSH_EVENT in events:
                        # YT 작업 차선 ROI(초록, 선택): 있으면 그 안의 YT만 감시하고, 없으면 화면 전체를 감시합니다.
                        if guarded_input("YT 작업 차선 ROI(초록)를 설정하시겠습니까? (없으면 화면 전체 감시) [y/N]: ").strip().lower() == 'y':
                            roi_p = get_roi_points_scaled(frames[local_idx], f"YT Work Lane (green) - CAM: {ip}")
                    elif SPEEDING_EVENT in events:
                        roi_p = get_roi_points_scaled(frames[local_idx], f"Polygon - CAM: {ip}")
                    # YT 위험구역(5번, 노랑)은 그리지 않습니다. 감시가 시작되면 빈 샤시로 자동으로 만듭니다.
                    old_conf = configs.get(ip) or {}
                    speeding_cfg = None
                    if SPEEDING_EVENT in events:
                        # 과속: 카메라별 설정(cameras.json event_config.speeding, 사람이 적은 값)은 다시 정해도 그대로 둡니다.
                        speeding_cfg = (old_conf.get("event_config") or {}).get(SPEEDING_EVENT)

                    # 다시 정한 카메라는 예전 설정 위에 덧쓰지 않고 새로 씁니다.
                    # 관제 전송 켜짐·꺼짐(receiver_event_status, 사람이 적는 값)은 새로 고른 이벤트 것만 남깁니다.
                    old_status = (configs.get(ip) or {}).get("receiver_event_status")
                    configs[ip] = {
                        "url": url,
                        "events": events,
                        "roi_poly_norm": roi_p,
                        "roi_lines_norm": []
                    }
                    event_cfg = {}
                    if speeding_cfg:
                        event_cfg[SPEEDING_EVENT] = speeding_cfg
                    if event_cfg:
                        configs[ip]["event_config"] = event_cfg
                    if SPEEDING_EVENT in events and old_conf.get("radar_client_id") is not None:
                        # 과속 카메라의 레이더 번호(사람이 적은 값)는 다시 정해도 그대로 둡니다.
                        configs[ip]["radar_client_id"] = old_conf["radar_client_id"]
                    if isinstance(old_status, dict):
                        kept_status = {name: on for name, on in old_status.items() if name in events}
                        if kept_status:
                            configs[ip]["receiver_event_status"] = kept_status
                    # 관제 전송 꺼짐 시간대(receiver_event_off_hours): 과속을 고르면 기본값 17:30~07:00을 적고, 전에 적어 둔
                    # 값은 그대로 둡니다.
                    off_hours = wizard_receiver_off_hours(events, old_conf.get("receiver_event_off_hours"))
                    # 현장 스피커 방송(speaker_enable·ip_speaker·sound): 과속·헤드압착 카메라에 묻지 않고
                    # false·"none"·"none"으로 적어 둡니다(사람이 나중에 채움).
                    configs[ip].update(wizard_site_sound(events, old_conf))
                    if off_hours:
                        configs[ip]["receiver_event_off_hours"] = off_hours
                        print(f"[{ip}] 관제 전송 꺼짐 시간대: "
                              + ", ".join(f"{name} {'~'.join(map(str, hours))}" for name, hours in off_hours.items())
                              + " (이 시간대에는 판정만 하고 관제로 보내지 않습니다. cameras.json receiver_event_off_hours에서 고칩니다)")
        except Exception as e:
            logger.error(f"마법사 설정 중 오류 발생: {e}")

    cv2.destroyWindow("Select Cameras")
    return configs


def wizard_receiver_site():
    """마법사 첫 단계: receiver 주소를 정해 실행 중 설정(SYS_CFG)과 system_config.json에 씁니다.
    주소 기본값은 지금 주소(현장에서 바꾼 주소를 지키려고), 없으면 RECEIVER_SITES의 주소입니다."""
    site = receiver_site()
    base = str(SYS_CFG["receiver"]["base_url"] or "").strip()
    default_url = base or RECEIVER_SITES[site][1]
    while True:
        url = guarded_input(f">> {RECEIVER_SITES[site][0]} 관제 주소 [엔터={default_url}]: ").strip() or default_url
        if url.startswith(("http://", "https://")):
            break
        print("   http:// 또는 https://로 시작하는 주소를 넣으세요.")
    SYS_CFG["receiver"].update(site=site, base_url=url)
    try:
        with open(CONFIG_COMMON_FILE, 'r', encoding='utf-8') as f:
            cfg = json.load(f)
        cfg.setdefault("receiver", {}).update(site=site, base_url=url)
        with open(CONFIG_COMMON_FILE, 'w', encoding='utf-8') as f:
            json.dump(cfg, f, indent=4, ensure_ascii=False)
    except Exception as e:
        logger.error(f"system_config.json에 관제 사이트 저장 실패: {e}")
    logger.info(f"[RECEIVER] site={site} base_url={url}")



# ==========================================
# [10] 카메라 제어 (FrameReader / Camera)
# ==========================================


class PacketRing:
    """카메라 1대의 원본 HEVC 세그먼트 링버퍼.
    상시 디코딩과 같은 ffmpeg 프로세스가 -c copy로 쓰므로 세그먼트 PTS가 frame_meta['pts']와 프레임 단위로 같습니다."""
    LIST_NAME = "list.csv"

    def __init__(self, cam_key, cfg):
        self.ring_sec = max(4.0, float(cfg["ring_sec"]))
        # -c copy는 키프레임에서만 잘리므로 세그먼트는 최소 1초(실제로는 GOP 길이)입니다.
        # 개수를 ring_sec+2로 두면 보존 시간이 ring_sec 이상으로 보장됩니다.
        self.wrap = int(math.ceil(self.ring_sec)) + 2
        safe_key = re.sub(r"[^0-9A-Za-z_.-]", "_", str(cam_key))
        self.root = Path(cfg["ring_dir"]) / safe_key
        self.gen = 0

    def new_generation(self):
        """ffmpeg 재시작마다 PTS가 0부터 다시 시작하므로 실행마다 디렉터리를 새로 씁니다."""
        self.gen += 1
        self.root.mkdir(parents=True, exist_ok=True)
        self._cleanup()
        gen_dir = self.root / f"{os.getpid()}_{self.gen:04d}"
        if gen_dir.exists():
            shutil.rmtree(gen_dir, ignore_errors=True)
        gen_dir.mkdir()
        return gen_dir

    def _cleanup(self):
        """마지막 기록 후 ring_sec*3이 지난 이전 실행 디렉터리를 지웁니다(추출 대기 중인 요청 보호)."""
        now = time.time()
        for child in self.root.iterdir():
            if not child.is_dir():
                continue
            try:
                last = max([child.stat().st_mtime] + [f.stat().st_mtime for f in child.iterdir()])
            except OSError:
                continue
            if now - last > self.ring_sec * 3:
                shutil.rmtree(child, ignore_errors=True)

    def segment_args(self, gen_dir):
        # list_size를 wrap-1로 두어 지금 덮어쓰는 중인 파일이 목록에 남지 않게 합니다.
        # muxdelay/muxpreload 0: mpegts 기본 지연(1.4초) 없이 라이브 showinfo PTS와 같은 값을 씁니다.
        return ["-map", "0:v:0", "-an", "-c", "copy",
                "-f", "segment", "-segment_time", "1", "-segment_format", "mpegts",
                "-muxdelay", "0", "-muxpreload", "0", "-reset_timestamps", "0",
                "-segment_wrap", str(self.wrap),
                "-segment_list", str(gen_dir / self.LIST_NAME), "-segment_list_type", "csv",
                "-segment_list_size", str(self.wrap - 1),
                str(gen_dir / "seg_%03d.ts")]

    @staticmethod
    def read_list(gen_dir):
        """[(파일명, 시작 PTS, 끝 PTS)] 시작 순. ffmpeg가 목록을 다시 쓰는 중이면 빈 목록일 수 있습니다."""
        try:
            text = (Path(gen_dir) / PacketRing.LIST_NAME).read_text(encoding="utf-8")
        except OSError:
            return []
        entries = []
        for line in text.splitlines():
            parts = line.strip().split(",")
            if len(parts) != 3:
                continue
            try:
                entries.append((parts[0], float(parts[1]), float(parts[2])))
            except ValueError:
                continue
        return sorted(entries, key=lambda e: e[1])

    @staticmethod
    def segments_for(gen_dir, t0, t1):
        return [e for e in PacketRing.read_list(gen_dir) if e[2] > t0 and e[1] <= t1]


MPEGTS_PTS_WRAP_SEC = 2 ** 33 / 90000.0  # mpegts 시각(33비트, 90kHz)이 한 바퀴 도는 시간: 약 95443.7초(26.5시간)


class FullResExtractor:
    """이벤트 구간 [t0, t1]의 원본 프레임을 링버퍼 세그먼트에서 디코딩해 이벤트 폴더에 저장합니다.
    카메라마다 워커 1개로 직렬 처리합니다(카메라끼리는 동시에). 한 건에 약 10~13초라, 워커 하나를 모든 카메라가
    나눠 쓰면 이벤트가 몰릴 때 대기 중 링버퍼가 덮어써져 번호판을 놓칩니다."""
    _SHOWINFO_PTS_RE = re.compile(r"Parsed_showinfo.*?\bn:\s*\d+\s+pts:\s*(-?\d+)\s+pts_time:\s*(-?[\d.]+)")

    def __init__(self, cfg):
        self.cfg = cfg
        self._workers = {}  # 카메라 ip -> (요청 큐, 워커 스레드)
        self._lock = threading.Lock()

    def request(self, job):
        key = str(job.get("ip"))
        with self._lock:
            jobs, thread = self._workers.get(key) or (queue.Queue(maxsize=32), None)
            if thread is None or not thread.is_alive():
                thread = threading.Thread(target=self._worker, args=(jobs,), name=f"fullres-{job.get('cam_id')}",
                                          daemon=True)
                thread.start()
            self._workers[key] = (jobs, thread)
        try:
            jobs.put_nowait(job)
            return True
        except queue.Full:
            logger.warning(f"[FULLRES] 요청 큐가 가득 차 건너뜁니다. event_id={job.get('event_id')}")
            return False

    def _worker(self, jobs):
        while True:
            job = jobs.get()
            try:
                self._process(job)
            except Exception as e:
                logger.error(f"[FULLRES] 처리 실패 event_id={job.get('event_id')} | {e}\n{traceback.format_exc()}")

    def _wait_segments(self, gen_dir, t0, t1, event_pts):
        """t1까지 담긴 세그먼트가 닫힐 때까지 기다립니다. 재접속 등으로 끝내 안 오면 있는 것만 씁니다."""
        deadline = time.monotonic() + max(0.0, t1 - event_pts) + 10.0
        segs = []
        while True:
            segs = PacketRing.segments_for(gen_dir, t0, t1) or segs
            if segs and segs[-1][2] >= t1:
                return segs, True
            if time.monotonic() > deadline:
                return segs, False
            time.sleep(0.5)

    def _process(self, job):
        started = time.monotonic()
        gen_dir, t0, t1 = Path(job["ring_dir"]), job["t0"], job["t1"]
        out_dir = Path(job["out_dir"])
        meta = {k: job[k] for k in ("event_id", "event_name", "cam_id", "ip", "fid", "event_pts", "t0", "t1",
                                    "every_n", "event_bbox", "inference_shape", "full_shape")}
        if job.get("follow_boxes"):
            meta["follow_boxes"] = job["follow_boxes"]
        if job.get("evidence"):
            meta["evidence"] = job["evidence"]
        for key in ("radar_path", "search_box", "photo_source", "follow_end", "radar_away"):
            if job.get(key):
                meta[key] = job[key]
        meta.update({"ring_dir": str(gen_dir), "created_at": now_kst().isoformat(), "frames": []})

        segs, complete = self._wait_segments(gen_dir, t0, t1, job["event_pts"])
        waited = time.monotonic() - started
        out_dir.mkdir(parents=True, exist_ok=True)
        if not segs:
            meta["status"] = "no_segments"
            self._write_meta(out_dir, meta)
            logger.warning(f"[FULLRES] 링버퍼에 해당 구간이 없습니다. event_id={job['event_id']} window=[{t0:.3f},{t1:.3f}] ring={gen_dir}")
            self._file_without_plate(out_dir, meta)
            return

        # 링이 덮어쓰기 전에 이벤트 폴더로 이어 붙여 고정합니다(mpegts는 바이트 연결로 이어집니다).
        clip = out_dir / "clip.ts"
        with open(clip, "wb") as dst:
            for name, _, _ in segs:
                with open(gen_dir / name, "rb") as src:
                    shutil.copyfileobj(src, dst)
        still_listed = {(e[0], e[1]) for e in PacketRing.read_list(gen_dir)}
        overwritten = [name for name, start, _ in segs if (name, start) not in still_listed]
        meta.update({"clip": clip.name, "segments": [list(e) for e in segs],
                     "covered": [segs[0][1], segs[-1][2]], "complete": complete,
                     "ring_overwrite_suspect": overwritten})

        frames_dir = out_dir / "frames"
        frames_dir.mkdir(exist_ok=True)
        use_hw = bool(self.cfg["hwaccel"])
        frames = self._decode(clip, job, frames_dir, use_hw)
        if not frames and use_hw:
            logger.warning(f"[FULLRES] VAAPI 디코딩 결과가 없어 CPU로 재시도합니다. event_id={job['event_id']}")
            use_hw = False
            frames = self._decode(clip, job, frames_dir, use_hw)

        meta["frames"] = frames
        meta["decode"] = {"hwaccel": use_hw, "wait_sec": round(waited, 3),
                          "decode_sec": round(time.monotonic() - started - waited, 3),
                          "elapsed_sec": round(time.monotonic() - started, 3)}
        meta["status"] = "ok" if frames else "decode_failed"
        self._write_meta(out_dir, meta)
        if meta["status"] != "ok":
            self._save_replay(job, gen_dir, out_dir, meta)
            self._file_without_plate(out_dir, meta)
        logger.info(
            f"[FULLRES] event_id={job['event_id']} status={meta['status']} frames={len(frames)} "
            f"window=[{t0:.3f},{t1:.3f}] covered=[{segs[0][1]:.3f},{segs[-1][2]:.3f}] complete={complete} "
            f"wait={meta['decode']['wait_sec']}s decode={meta['decode']['decode_sec']}s dir={out_dir}"
        )
        if meta["status"] == "ok":
            try:
                # 번호판 인식기(검출 NPU·OCR CPU)와 결과 CSV는 하나라 카메라 워커끼리 한 건씩 씁니다(약 3초).
                with PLR_LOCK:
                    result = run_plr_on_fullres(out_dir, meta)
                self._drop_unused_frames(out_dir, meta, result)
            finally:
                self._save_replay(job, gen_dir, out_dir, meta)
                kind = NO_VEHICLE_EVENTS.get(str(meta.get("event_id")))
                if kind:
                    # 관제로 안 보내는 과속(excluded, 그 밖은 ghost): 안 쓴 원본을 지운 뒤 사진·원본을 그 폴더로 옮깁니다
                    # (영상은 녹화가 끝나면 _queue_video_upload).
                    try:
                        gdir = move_no_vehicle_event(meta, out_dir, kind)
                        logger.info(f"{NO_VEHICLE_LOG_TAG[kind]} 사진·원본을 옮겼습니다. event_id={meta.get('event_id')} dir={gdir}")
                    except Exception as e:
                        logger.error(f"{NO_VEHICLE_LOG_TAG[kind]} 사진·원본 옮기기 실패 event_id={meta.get('event_id')}: {e}")

    def _file_without_plate(self, out_dir, meta):
        """원본 추출이 실패해 번호판을 읽지 못한 과속: 차량번호가 없어 관제로 보내지 않으므로 기다리지 않고 바로 그렇게 알리고,
        사진·원본을 ghost 폴더(규칙이 거른 과속이면 excluded)로 옮깁니다(영상은 녹화가 끝나면 _queue_video_upload)."""
        if meta.get("event_name") != SPEEDING_EVENT:
            return
        kind = no_vehicle_kind(meta) or ("excluded" if speeding_in_off_hours(meta) else "ghost")
        mark_unsent_speeding(meta.get("event_id"), kind)
        logger.warning(f"{NO_VEHICLE_LOG_TAG[kind]} 원본 추출 실패({meta.get('status')})로 번호판을 읽지 못한 과속입니다. "
                       f"관제로 보내지 않습니다. event_id={meta.get('event_id')}")
        resolve_plate_future(meta.get("event_id"),
                             {"text": "", "status": NO_VEHICLE_STATUS[kind] if kind == "excluded" else "원본 추출 실패"})
        try:
            gdir = move_no_vehicle_event(meta, out_dir, kind)
            logger.info(f"{NO_VEHICLE_LOG_TAG[kind]} 사진·원본을 옮겼습니다. event_id={meta.get('event_id')} dir={gdir}")
        except Exception as e:
            logger.error(f"{NO_VEHICLE_LOG_TAG[kind]} 사진·원본 옮기기 실패 event_id={meta.get('event_id')}: {e}")

    def _save_replay(self, job, gen_dir, out_dir, meta):
        """과속 재현 묶음: clip.ts를 재현 구간(job["replay"]["window"])으로 다시 쓰고 레이더 값을 radar.jsonl로 남깁니다.
        사진 뽑기·번호판 읽기가 끝난 뒤에 하므로 그쪽 동작과 시간은 그대로입니다. 실패해도 이벤트 처리는 이어집니다."""
        replay = job.get("replay")
        if not replay:
            return
        try:
            c0, c1 = replay["window"]
            segs = PacketRing.segments_for(gen_dir, c0, c1)
            if segs:
                tmp = out_dir / ".clip.tmp"
                with open(tmp, "wb") as dst:
                    for name, _, _ in segs:
                        with open(gen_dir / name, "rb") as src:
                            shutil.copyfileobj(src, dst)
                # 쓰는 동안 링이 덮어쓴 세그먼트가 있으면(목록에서 빠짐) 길게 쓴 것을 버리고 처음 clip.ts를 둡니다.
                listed = {(e[0], e[1]) for e in PacketRing.read_list(gen_dir)}
                if all((name, start) in listed for name, start, _ in segs):
                    tmp.replace(out_dir / "clip.ts")
                    covered = [segs[0][1], segs[-1][2]]
                else:
                    tmp.unlink()
                    covered = meta.get("covered")
            else:
                covered = meta.get("covered")
            info = {"window": [c0, c1], "clip_covered": covered}
            if replay.get("radar") is not None and covered:
                info["radar"] = write_replay_radar(out_dir, replay, covered)
            meta["replay"] = info
            self._write_meta(out_dir, meta)
            logger.info(f"[REPLAY] 재현 묶음 저장 event_id={job['event_id']} clip=[{covered[0]:.3f},{covered[1]:.3f}] "
                        f"({covered[1] - covered[0]:.1f}초) radar={(info.get('radar') or {}).get('frames')}프레임")
        except Exception as e:
            logger.error(f"[REPLAY] 재현 묶음 저장 실패 event_id={job.get('event_id')}: {e}")

    def _drop_unused_frames(self, out_dir, meta, result):
        """번호판을 찾아보지 않은 원본 프레임 파일을 지웁니다. 초당 15장으로 뽑아 장수가 많은데(한 장 약 1.4MB),
        PLR은 가까운 장부터 찾다가 번호판이 충분히 모이면 멈추므로 그보다 먼 장은 쓰이지 않습니다.
        번호판 찾기가 돌지 않았으면(result 없음) 그대로 둡니다. 뽑았던 장수는 frames_extracted에 남깁니다."""
        used = {r["frame"] for r in (result or {}).get("frames") or []}
        if not used or len(used) >= len(meta["frames"]):
            return
        for f in meta["frames"]:
            if f["file"] not in used:
                try:
                    os.remove(out_dir / f["file"])
                except OSError:
                    pass
        meta["frames_extracted"] = len(meta["frames"])
        meta["frames"] = [f for f in meta["frames"] if f["file"] in used]
        self._write_meta(out_dir, meta)

    @staticmethod
    def _clip_wrap_offset(clip, t0):
        """clip.ts의 첫 영상 시각과 t0를 견줘, 파일 시각이 몇 바퀴(26.5시간 단위) 돌았는지를 초로 돌려줍니다.
        돌지 않았거나 첫 시각을 못 읽으면 0.0."""
        try:
            out = subprocess.run(
                ["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries", "packet=pts_time",
                 "-read_intervals", "%+#1", "-of", "csv=p=0", str(clip)],
                stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10).stdout
            first = float(out.strip().splitlines()[0].split(",")[0])
        except Exception:
            return 0.0
        return round((float(t0) - first) / MPEGTS_PTS_WRAP_SEC) * MPEGTS_PTS_WRAP_SEC

    def _decode(self, clip, job, frames_dir, use_hw):
        full_w, full_h = job["full_shape"][1], job["full_shape"][0]
        frame_size = full_w * full_h * 3 // 2
        # clip.ts(mpegts) 안의 시각은 33비트라 약 26.5시간(MPEGTS_PTS_WRAP_SEC)마다 0으로 돌아갑니다. job의 t0·t1은
        # 계속 늘어나는 시각이라, 카메라 연결이 26.5시간을 넘기면 둘이 한 바퀴(또는 여러 바퀴)만큼 어긋납니다.
        # 파일 첫 시각으로 몇 바퀴 어긋났는지 구해, 고를 구간은 파일 시각으로 낮추고 결과 pts는 다시 올립니다.
        wrap_offset = self._clip_wrap_offset(clip, job["t0"])
        # 두 번째 select의 n은 첫 select를 통과한 프레임만 셉니다 → 구간 안에서 every_n장마다 1장.
        vf = (f"select='between(t,{job['t0'] - wrap_offset:.6f},{job['t1'] - wrap_offset:.6f})',"
              f"select='not(mod(n,{int(job['every_n'])}))'")
        cmd = ["ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "info", "-copyts"]
        if use_hw:
            hw_device = str(SYS_CFG["video_decode"]["hw_device"]).strip()
            cmd.extend(["-hwaccel", "vaapi", "-hwaccel_device", hw_device, "-hwaccel_output_format", "vaapi"])
            vf += ",hwdownload,format=nv12"
        cmd.extend(["-i", str(clip), "-an", "-vf", vf + "," + showinfo_filter(), "-vsync", "passthrough",
                    "-f", "rawvideo", "-pix_fmt", "nv12", "pipe:1"])

        pts_list = []
        def drain(pipe):
            time_base = None
            for raw_line in iter(pipe.readline, b""):
                line = raw_line.decode("utf-8", "replace")
                time_base = showinfo_time_base(line) or time_base
                m = self._SHOWINFO_PTS_RE.search(line)
                if m:
                    pts_list.append(showinfo_seconds(m.group(1), m.group(2), time_base) + wrap_offset)
        quality = int(self.cfg["jpeg_quality"])
        written = []
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        drain_thread = threading.Thread(target=drain, args=(proc.stderr,), daemon=True)
        drain_thread.start()
        try:
            while True:
                raw = proc.stdout.read(frame_size)
                if len(raw) != frame_size:
                    break
                yuv = np.frombuffer(raw, dtype=np.uint8).reshape((full_h * 3 // 2, full_w))
                bgr = cv2.cvtColor(yuv, cv2.COLOR_YUV2BGR_NV12)
                name = f"frame_{len(written):03d}.jpg"
                if cv2.imwrite(str(frames_dir / name), bgr, [cv2.IMWRITE_JPEG_QUALITY, quality]):
                    written.append(name)
        finally:
            proc.stdout.close()
            proc.wait(timeout=30)
            drain_thread.join(timeout=2)
        # showinfo는 출력 직전 필터라 n번째 출력 프레임과 n번째 pts 줄이 1:1입니다.
        return [{"index": i, "file": f"frames/{name}",
                 "pts": pts_list[i] if i < len(pts_list) else None,
                 "dt_from_event": round(pts_list[i] - job["event_pts"], 4) if i < len(pts_list) else None}
                for i, name in enumerate(written)]

    @staticmethod
    def _write_meta(out_dir, meta):
        tmp = out_dir / ".fullres_meta.tmp"
        tmp.write_text(json.dumps(to_json_safe(meta), ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(out_dir / "fullres_meta.json")


FULLRES_EXTRACTOR = None
PLR_LOCK = threading.Lock()
REPLAY_RADAR_FILE = "radar.jsonl"


def replay_request(cam, window, event_pts):
    """과속 재현 묶음에 넣을 것(원본 추출 요청 때 잡아 둠): 재현 구간 window (시작 PTS, 끝 PTS), 레이더 입력,
    영상 시각(PTS)↔PC 시각 맞춤값, 그때 설정. 레이더가 없거나 시각을 맞출 수 없으면 영상만 길게 저장합니다(radar None)."""
    radar = cam.radar_provider if isinstance(cam.radar_provider, MseRadarInput) else None
    cam_t0 = cam.reader.camera_time_of(window[0])
    if radar is None or cam_t0 is None:
        return {"window": window, "radar": None}
    return {"window": window, "radar": radar,
            "header": {"type": "header", "event_pts": event_pts, "client_id": radar.client_id,
                       # 카메라 시각(PC monotonic) = PTS + pts_to_mono. 레이더 프레임의 arrival과 같은 시계입니다.
                       "pts_to_mono": cam_t0 - window[0],
                       "camera": {k: v for k, v in (cam.conf or {}).items() if k != "url"},
                       "speeding": radar_speeding_cfg(radar.client_id),
                       "radar_camera": radar_camera_cfg(radar.client_id),
                       # 그때 설정 전체(모델·점수 기준 등). test_hjit.py가 이 설정으로 다시 돌립니다.
                       "system_config": SYS_CFG}}


def write_replay_radar(out_dir, replay, covered):
    """clip.ts가 담은 구간 covered (시작 PTS, 끝 PTS)의 레이더 프레임을 radar.jsonl로 씁니다. 첫 줄은 header(시각 맞춤값·설정),
    이어서 프레임마다 한 줄 {"type": "radar", "arrival", "timestamp_us", "objects", "dropped"}(받은 그대로).
    돌려주는 값은 fullres_meta.json에 남길 요약."""
    header = dict(replay["header"], clip_covered=list(covered))
    # 영상 앞뒤 2초의 레이더 값까지(지연값만큼 어긋난 프레임과 트랙의 앞 기록)
    shift = header["pts_to_mono"]
    frames = replay["radar"].frames_between(covered[0] + shift - 2.0, covered[1] + shift + 2.0)
    path = Path(out_dir) / REPLAY_RADAR_FILE
    with open(path, "w", encoding="utf-8") as f:
        f.write(json.dumps(to_json_safe(header), ensure_ascii=False) + "\n")
        for fr in frames:
            f.write(json.dumps(to_json_safe({"type": "radar", "arrival": fr["arrival"], "timestamp_us": fr["timestamp_us"],
                                             "objects": fr["objects"], "dropped": fr["dropped"]}),
                               ensure_ascii=False) + "\n")
    return {"file": path.name, "frames": len(frames),
            "arrival": [frames[0]["arrival"], frames[-1]["arrival"]] if frames else None}


def fullres_out_dir(cam, event_name, event_id):
    return os.path.join(EVENT_ROOT_DIR, "events", cam.ip, "fullres", str(event_name), str(event_id))


def fullres_enabled(event_name):
    cfg = SYS_CFG["fullres_capture"]
    return bool(cfg["enabled"]) and event_name in cfg["events"]


def radar_seen_points(radar_path, frame_shape):
    """레이더 경로 중 화면 안(가로 8~92%, 세로 115% 위)에 투영된 점. 가로는 화면 끝에 걸린 차를 뺍니다(번호판이 잘리기 쉬움).
    세로는 화면 아래 끝을 조금 넘을 때까지 봅니다. 레이더 점(땅 위)이 화면 아래 끝에 닿아도 번호판은 조금 더 보입니다."""
    if frame_shape is None:
        return []
    h, w = float(frame_shape[0]), float(frame_shape[1])
    return [q for q in radar_path or [] if len(q) >= 5 and q[3] is not None and q[4] is not None
            and 0.08 * w <= float(q[3]) <= 0.92 * w and float(q[4]) <= 1.15 * h]


PLR_WINDOW_MAX_SEC = 30.0      # 원본 추출 구간 최대 길이(초). 넘으면 가까운 쪽을 남깁니다.
PLR_LATE_TRACK_PRE_SEC = 2.0   # 레이더 기록이 화면 안에서 시작한 차(레이더가 늦게 잡음)는 구간을 이만큼(초) 앞에서 시작
PLR_BOX_TAIL_SEC = 0.6         # 마지막 차량 박스 뒤로 더 뽑는 시간(초). 박스를 놓친 직후가 차가 가장 가까울 때입니다.
PLR_EXTRACT_MAX_FRAMES = 150   # 원본 추출 상한 장수(초당 15장으로 10초). 구간이 더 길면(기어오는 차) every_n을 키워 맞춥니다.
PLR_PHOTO_START_M = 30.0       # 레이더 거리가 이 안쪽(m)일 때만 원본을 뽑습니다(판정 구간이 끝난 30m부터 차가 사라질 때까지).
PLR_SOURCE_FPS = 15.0          # 원본(링버퍼) 영상 fps. every_n 계산용.


def screen_window(radar_path, frame_shape, max_sec=PLR_WINDOW_MAX_SEC, pad=0.2):
    """번호판 원본 추출 구간 (t0, t1)(pts): 그 차의 레이더 점이 화면 안(radar_seen_points)에 있던 동안 전부.
    radar_path: [[pts, 거리 m, 속도 km/h, 화면 투영 u, v], ...](판정 전 경로 + 판정 뒤 따라간 경로).
    여기서는 거리로 자르지 않습니다. 30m 안쪽만 남기는 것은 near_range_window가 하고,
    그중 번호판이 온전한 가장 가까운 장을 PLR이 고릅니다(_plr_on_fullres).
    레이더 기록이 화면 안에서 시작했으면(레이더가 차를 늦게 잡음) 차는 그 전부터 화면에 있었으므로 PLR_LATE_TRACK_PRE_SEC
    앞에서 시작합니다.
    길이가 max_sec를 넘으면 가까운 쪽(뒤쪽)을 남깁니다.
    화면 안 점이 없으면(투영 없음·화면에 안 들어옴) None."""
    seen = radar_seen_points(radar_path, frame_shape)
    if not seen:
        return None
    t0, t1 = min(float(q[0]) for q in seen), max(float(q[0]) for q in seen)
    if t0 <= min(float(q[0]) for q in radar_path) + 1e-6:
        t0 -= PLR_LATE_TRACK_PRE_SEC
    if t1 - t0 > max_sec:
        t0 = t1 - max_sec
    return t0 - pad, t1 + pad


def near_range_window(radar_path, window, start_m=PLR_PHOTO_START_M, pad=0.2):
    """window (t0, t1) 중 그 차가 레이더 거리 start_m 안쪽에 있던 부분만 남깁니다(사진은 가까이 왔을 때부터):
    start_m 안으로 처음 들어온 때부터 끝까지.
    레이더 기록이 start_m 안쪽에서 시작했거나(늦게 잡힌 차) 한 번도 안쪽으로 안 들어왔으면(멀리서 놓친 차) 그대로 둡니다."""
    path = sorted(([float(q[0]), float(q[1])] for q in radar_path or [] if len(q) >= 2 and q[1] is not None),
                  key=lambda q: q[0])
    inside = [t for t, rng in path if rng <= start_m]
    if window is None or not inside:
        return window
    t0, t1 = window
    if path[0][1] > start_m:
        t0 = max(t0, min(inside) - pad)
    return (t0, t1) if t1 > t0 else window


def request_fullres_capture(cam, event_name, event_id, event_fid, bbox, inference_shape, pts_window=None, follow_boxes=None,
                            evidence=None, radar_path=None, follow_end=None, radar_away=None):
    """원본 프레임 추출을 예약하고 결과 폴더 경로를 돌려줍니다.
    pts_window가 있으면(레이더 이벤트) [start_pts - pre, event_pts + post], 없으면 이벤트 프레임 PTS 기준 [pre, post].
    과속은 한 가지 규칙으로 뽑습니다: 그 차가 레이더 30m(PLR_PHOTO_START_M) 안쪽으로 들어온 때부터 화면에서 사라질
    때까지 매 장(초당 15장). 화면에 보인 동안 = 레이더 점이 화면 안에 있던 동안(radar_path: 판정 전후 그 차의 레이더 경로,
    screen_window)과 그 차에 붙은 차량 박스가 보인 동안(follow_boxes [[pts, 박스], ...])을 합친 것이고, 그중 30m 안쪽만
    남깁니다(near_range_window, 최대 PLR_WINDOW_MAX_SEC·PLR_EXTRACT_MAX_FRAMES장). 어느 장을 읽을지는 PLR이 가까운 장부터 찾아
    잘림·선명도로 고릅니다(_plr_on_fullres). follow_end: 따라가기가 끝난 까닭, radar_away: 따라가는 동안 레이더에서
    멀어지던 물체들의 화면 위치 [[pts, u, v], ...](그 자리의 번호판은 이 차 것이 아님, plate_on_receding)."""
    global FULLRES_EXTRACTOR
    if not fullres_enabled(event_name):
        return None
    cfg = SYS_CFG["fullres_capture"]
    if not isinstance(cam.reader, SpeedFrameReader):
        # 원본 링버퍼와 PTS는 과속 카메라 수신기(SpeedFrameReader)에만 있습니다.
        logger.warning(f"[FULLRES] 이 카메라 수신기는 원본 추출을 지원하지 않아 건너뜁니다(과속 카메라 전용). event_id={event_id}")
        return None
    if pts_window:
        frame_meta = {"pts": pts_window["event_pts"], "ring_dir": pts_window["ring_dir"]}
    else:
        frame_meta = cam.reader.get_frame_meta(event_fid)
    if not frame_meta or frame_meta.get("pts") is None or not frame_meta.get("ring_dir") or not cam.reader.source_shape:
        logger.warning(f"[FULLRES] 원본 구간을 특정할 수 없어 건너뜁니다. event_id={event_id} fid={event_fid} "
                       f"pts={(frame_meta or {}).get('pts')} ring={(frame_meta or {}).get('ring_dir')}")
        return None
    event_pts = float(frame_meta["pts"])
    start_pts = float(pts_window.get("start_pts", event_pts)) if pts_window else event_pts
    out_dir = fullres_out_dir(cam, event_name, event_id)
    full_w, full_h = cam.reader.source_shape
    job = {
        "event_id": event_id, "event_name": event_name, "cam_id": cam.cam_id, "ip": cam.ip,
        "fid": int(event_fid), "event_pts": event_pts,
        "t0": start_pts - float(cfg["pre_sec"]), "t1": event_pts + float(cfg["post_sec"]),
        "every_n": max(1, int(cfg["every_n"])),
        "ring_dir": frame_meta["ring_dir"], "out_dir": out_dir,
        # bbox는 추론 프레임 좌표입니다. 원본 좌표 = bbox * (full_shape / inference_shape).
        "event_bbox": int_box(bbox), "inference_shape": list(inference_shape[:2]) if inference_shape else None,
        "full_shape": [int(full_h), int(full_w)],
    }
    if evidence:
        job["evidence"] = evidence  # 증거 3장 묶음 글자(시각·레이더 속도·영상 재검증)
    # 분석용: 레이더 경로와, 원본 구간을 어떻게 골랐는지(박스 따라가기 / 레이더 경로 / 판정 순간 기본 구간)
    if radar_path:
        job["radar_path"] = radar_path
    if follow_end:
        job["follow_end"] = follow_end
    if radar_away:
        job["radar_away"] = radar_away
    job["photo_source"] = "event_window"
    if follow_boxes:
        job["follow_boxes"] = follow_boxes
    # 원본 구간은 한 가지 규칙: 그 차가 화면에 보인 동안 = 레이더 점이 화면 안에 있던 동안(screen_window)과
    # 그 차에 붙은 차량 박스가 보인 동안(레이더 점이 화면 끝을 벗어난 뒤에도 차 앞머리는 더 보임)을 합친 구간.
    window = screen_window(radar_path, inference_shape)
    if follow_boxes:
        b0, b1 = float(follow_boxes[0][0]) - 0.2, float(follow_boxes[-1][0]) + PLR_BOX_TAIL_SEC
        window = (min(window[0], b0), max(window[1], b1)) if window is not None else (b0, b1)
    # 그중 레이더 30m(PLR_PHOTO_START_M) 안쪽에 있던 동안만 뽑습니다. 그보다 먼 장은 번호판이 작아 쓰지 않습니다.
    window = near_range_window(radar_path, window)
    if window is not None and window[1] - window[0] > PLR_WINDOW_MAX_SEC:
        # 너무 길면 가까운 쪽(뒤쪽)을 남깁니다.
        window = (window[1] - PLR_WINDOW_MAX_SEC, window[1])
    if window is not None:
        job["t0"], job["t1"] = window
        # photo_source(분석용): 차 박스가 한 번이라도 붙었으면 follow_boxes, 끝내 안 붙었으면 radar_path
        job["photo_source"] = "follow_boxes" if follow_boxes else "radar_path"
        box = roi_search_box(cam, inference_shape)
        if box:
            job["search_box"] = box
    # 과속 재현 묶음: 번호판 읽기가 끝난 뒤 clip.ts를 판정 replay_pre_sec 앞 ~ 구간 끝 replay_post_sec 뒤로 다시 쓰고
    # 레이더 값을 같이 남깁니다(FullResExtractor._save_replay). 사진을 뽑는 구간(t0~t1)은 그대로입니다.
    replay_pre = float(cfg["replay_pre_sec"])
    if event_name == SPEEDING_EVENT and replay_pre > 0:
        job["replay"] = replay_request(cam, (min(job["t0"], event_pts - replay_pre),
                                             job["t1"] + float(cfg["replay_post_sec"])), event_pts)
    # 구간이 길면 전체 장수가 PLR_EXTRACT_MAX_FRAMES를 넘지 않게 every_n을 키웁니다.
    job["every_n"] = max(job["every_n"],
                         int(math.ceil(max(0.0, job["t1"] - job["t0"]) * PLR_SOURCE_FPS / PLR_EXTRACT_MAX_FRAMES)))
    if FULLRES_EXTRACTOR is None:
        FULLRES_EXTRACTOR = FullResExtractor(cfg)
    if not FULLRES_EXTRACTOR.request(job):
        return None
    logger.info(f"[FULLRES] 요청 event_id={event_id} pts={event_pts:.3f} window=[{job['t0']:.3f},{job['t1']:.3f}] dir={out_dir}")
    return out_dir


# ==========================================
# 번호판 펴기: 번호판 모서리 4점(pose_plate.onnx, CPU) → 실제 번호판 비율의 반듯한 직사각형
# ==========================================
# 번호판 OCR(plate_ocr.onnx)은 편 번호판으로 학습했습니다. 그래서 읽기 전에 폅니다(_plr_on_fullres).
# 173의 flatten.py(OCR 학습 사진을 편 코드)를
# 옮긴 것입니다. 계산이 달라지면 학습 사진과 어긋나므로, 고칠 때는 173 test 사진으로 flatten.py와 결과가 같은지 다시 봅니다.
PLATE_FLAT_RATIO = {"long": 520 / 110, "short": 2.0}   # 긴 번호판 520x110, 짧은·두 줄 번호판(335x155·335x170·440x220)은 2:1 하나로
PLATE_FLAT_KIND_SPLIT = 2.6     # 보이는 가로/세로가 이 값 이상이면 긴 번호판
PLATE_FLAT_CONTEXT = 0.35       # 모서리 모델에 넣는 크롭 = 번호판 상자 둘레를 이만큼 넓힌 것(모델 학습 크롭과 같음)
PLATE_FLAT_PAD = 0.10           # 편 사진 둘레 여백(원본의 실제 둘레가 들어감)
PLATE_FLAT_MIN_BOX = 0.25       # 모서리 모델이 번호판으로 본 점수가 이 값 이하면 못 찾은 것(no_plate)
PLATE_FLAT_MIN_KPT = 0.5        # 4점 점수 중 가장 낮은 것이 이보다 낮으면 펴지 않음(low_kpt)
PLATE_FLAT_MIN_PLATE_H = 10.0   # 번호판 세로(px)가 이보다 작으면 펴지 않음(small)
PLATE_FLAT_MAX_W = 640          # 편 사진 가로 상한(px, 여백 제외)
PLATE_FLAT_SIZE = 320           # 모서리 모델 입력(정사각 px)


def plate_quad_sides(q):
    """4점(왼위·오위·오아래·왼아래)의 (가로, 세로) = 마주 보는 변의 평균 길이."""
    w = (np.linalg.norm(q[1] - q[0]) + np.linalg.norm(q[2] - q[3])) / 2
    h = (np.linalg.norm(q[3] - q[0]) + np.linalg.norm(q[2] - q[1])) / 2
    return float(w), float(h)


def plate_quad_kind(q):
    """긴 번호판 "long" / 짧은·두 줄 번호판 "short"."""
    w, h = plate_quad_sides(q)
    return "long" if w / max(h, 1e-6) >= PLATE_FLAT_KIND_SPLIT else "short"


def check_plate_quad(q, shape, min_plate_h=PLATE_FLAT_MIN_PLATE_H):
    """펼 수 있는 4점이면 "", 아니면 이유(small: 너무 작음, bad_quad: 사각형이 뒤틀림, out_of_image: 화면 밖으로 잘림).
    shape: 4점 좌표가 놓인 사진(원본 프레임) 크기."""
    w, h = plate_quad_sides(q)
    if h < min_plate_h or w < 1.5 * min_plate_h:
        return "small"
    c = q.reshape(-1, 1, 2).astype(np.float32)
    if not cv2.isContourConvex(c) or cv2.contourArea(c) < 0.5 * w * h:
        return "bad_quad"
    if q[1][0] - q[0][0] <= 0 or q[2][0] - q[3][0] <= 0 or q[3][1] - q[0][1] <= 0 or q[2][1] - q[1][1] <= 0:
        return "bad_quad"                                     # 점 순서가 뒤집힘
    for i in range(4):                                        # 모서리 각 40~140도
        a, b = q[i - 1] - q[i], q[(i + 1) % 4] - q[i]
        ang = math.degrees(math.acos(float(np.clip(np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b) + 1e-6), -1, 1))))
        if not 40 <= ang <= 140:
            return "bad_quad"
    top, bot = np.linalg.norm(q[1] - q[0]), np.linalg.norm(q[2] - q[3])
    lef, rig = np.linalg.norm(q[3] - q[0]), np.linalg.norm(q[2] - q[1])
    if min(top, bot) / max(top, bot) < 0.5 or min(lef, rig) / max(lef, rig) < 0.5 or not 1.0 <= w / h <= 8.0:
        return "bad_quad"
    H, W = shape[:2]
    tol = 2 + 0.05 * h                                        # 화면 밖으로 이만큼 넘게 나가면 잘린 번호판
    if q[:, 0].min() < -tol or q[:, 1].min() < -tol or q[:, 0].max() > W - 1 + tol or q[:, 1].max() > H - 1 + tol:
        return "out_of_image"
    return ""


def warp_plate_quad(src, q, kind=None, pad=PLATE_FLAT_PAD, max_w=PLATE_FLAT_MAX_W):
    """4점을 실제 번호판 비율로 폅니다(src에서 보간 1번). 해상도는 번호판이 가진 화소 수를 그대로 둡니다(줄이지 않음)."""
    r = PLATE_FLAT_RATIO[kind or plate_quad_kind(q)]
    top, bot = np.linalg.norm(q[1] - q[0]), np.linalg.norm(q[2] - q[3])
    lef, rig = np.linalg.norm(q[3] - q[0]), np.linalg.norm(q[2] - q[1])
    W = min(max(top, bot, max(lef, rig) * r), max_w)          # 가로·세로 중 화소가 더 많은 쪽 기준
    Hh = W / r
    mx, my = W * pad, Hh * pad
    dst = np.float32([[mx, my], [mx + W, my], [mx + W, my + Hh], [mx, my + Hh]])
    M = cv2.getPerspectiveTransform(q.astype(np.float32), dst)
    return cv2.warpPerspective(src, M, (int(round(W + 2 * mx)), int(round(Hh + 2 * my))),
                               flags=cv2.INTER_CUBIC, borderMode=cv2.BORDER_REPLICATE)


class PlateFlattener:
    """번호판 모서리 4점 찾기(YOLO11s-pose, 입력 320x320, CPU ONNX)와 펴기.
    모델 출력 [1, 17, 2100]: 후보마다 상자 cx·cy·w·h, 번호판 점수, 4점(왼위·오위·오아래·왼아래)의 x·y·점수."""

    def __init__(self, model_path, threads=2):
        import onnxruntime as ort
        options = ort.SessionOptions()
        options.intra_op_num_threads = max(1, int(threads))
        options.inter_op_num_threads = 1
        self.session = ort.InferenceSession(model_path, options, providers=["CPUExecutionProvider"])
        self._input = self.session.get_inputs()[0].name

    def locate(self, crop):
        """번호판 둘레 크롭에서 4점을 찾습니다 → (4점(크롭 좌표) 또는 None, 번호판 점수, 4점 점수 중 가장 낮은 것).
        전처리·좌표 되돌리기는 ultralytics(flatten.py가 쓴 것)와 같습니다: 비율을 지켜 320에 맞추고 남는 곳은 회색 114,
        되돌릴 때 여백은 반올림 전 값으로 빼고 크롭 밖으로 나간 점은 크롭 끝으로 당깁니다."""
        h, w = crop.shape[:2]
        size = PLATE_FLAT_SIZE
        r = min(size / h, size / w)
        nw, nh = int(round(w * r)), int(round(h * r))
        dw, dh = (size - nw) / 2.0, (size - nh) / 2.0
        img = cv2.resize(crop, (nw, nh), interpolation=cv2.INTER_LINEAR) if (w, h) != (nw, nh) else crop
        img = cv2.copyMakeBorder(img, int(round(dh - 0.1)), int(round(dh + 0.1)), int(round(dw - 0.1)), int(round(dw + 0.1)),
                                 cv2.BORDER_CONSTANT, value=(114, 114, 114))
        x = np.ascontiguousarray(img[:, :, ::-1].transpose(2, 0, 1)[None], dtype=np.float32) / 255.0
        out = self.session.run(None, {self._input: x})[0][0]
        i = int(out[4].argmax())                              # 가장 확실한 후보 하나
        box_conf = float(out[4, i])
        if box_conf <= PLATE_FLAT_MIN_BOX:
            return None, 0.0, 0.0
        k = out[5:, i].reshape(4, 3)
        q = np.empty((4, 2), np.float32)
        q[:, 0] = np.clip((k[:, 0] - (size - w * r) / 2.0) / r, 0, w)
        q[:, 1] = np.clip((k[:, 1] - (size - h * r) / 2.0) / r, 0, h)
        return q, box_conf, float(k[:, 2].min())

    def flatten(self, image, box, origin=(0, 0), full_shape=None):
        """번호판 하나를 폅니다.
        image: 번호판 둘레가 PLATE_FLAT_CONTEXT 넘게 들어 있는 사진(원본 프레임, 또는 원본에서 origin (x, y)부터 잘라 낸 크롭),
        box: 번호판 상자 [x1, y1, x2, y2](원본 좌표), full_shape: 원본 프레임 크기(없으면 image 크기).
        반환 {"ok", "image": 편 사진(못 폈으면 None), "quad": 4점(원본 좌표, 못 찾았으면 None), "kind": long·short,
              "reason": 못 편 이유(no_plate·low_kpt·small·bad_quad·out_of_image), "box_conf", "kpt_conf"}.
        못 폈으면 부르는 쪽이 크롭을 그대로 읽습니다(OCR 학습 사진도 못 편 것은 그대로 썼음)."""
        ox, oy = int(origin[0]), int(origin[1])
        H, W = (full_shape if full_shape is not None else image.shape)[:2]
        x1, y1, x2, y2 = (float(v) for v in box[:4])
        ex, ey = (x2 - x1) * PLATE_FLAT_CONTEXT, (y2 - y1) * PLATE_FLAT_CONTEXT
        cx1, cy1 = max(ox, 0, int(x1 - ex)), max(oy, 0, int(y1 - ey))
        cx2, cy2 = min(int(W), int(math.ceil(x2 + ex))), min(int(H), int(math.ceil(y2 + ey)))
        crop = image[cy1 - oy:cy2 - oy, cx1 - ox:cx2 - ox]
        res = {"ok": False, "image": None, "quad": None, "kind": "", "reason": "no_plate", "box_conf": 0.0, "kpt_conf": 0.0}
        if crop.shape[0] < 2 or crop.shape[1] < 2:
            return res
        q, box_conf, kpt_conf = self.locate(crop)
        if q is None:
            return res
        q = q + np.float32([cx1, cy1])                        # 원본 좌표
        res.update(quad=q, kind=plate_quad_kind(q), box_conf=box_conf, kpt_conf=kpt_conf,
                   reason="low_kpt" if kpt_conf < PLATE_FLAT_MIN_KPT else check_plate_quad(q, (H, W)))
        if res["reason"]:
            return res
        # image가 크롭이면 4점을 크롭 좌표로 옮겨 폅니다(편 결과는 원본 프레임에서 편 것과 같음).
        res["image"] = warp_plate_quad(image, q - np.float32([ox, oy]), res["kind"])
        res["ok"] = True
        return res


# ==========================================
# 번호판 인식(PLR): 원본 프레임 → 번호판 검출(plate.dxnn, NPU) → 번호판 펴기(pose_plate.onnx, CPU)
#                   → OCR(plate_ocr.onnx, CPU)
# ==========================================
# 한국 번호판 형식: 신형 "12가3456"/"123가4567", 구형 지역 "서울12가3456"(지역 + 1~2자리)
PLATE_REGIONS = ("서울", "부산", "대구", "인천", "광주", "대전", "울산", "세종", "경기", "강원",
                 "충북", "충남", "전북", "전남", "경북", "경남", "제주")
PLATE_HANGUL = set("가나다라마거너더러머버서어저고노도로모보소오조구누두루무부수우주아바사자배하허호육해공국합")
PLATE_RE = re.compile(r"^(?:(" + "|".join(PLATE_REGIONS) + r")(\d{1,2})|(\d{2,3}))([가-힣])(\d{4})$")


_PLATE_PREFIX_RES = [re.compile(p) for p in (
    r"^\d{0,3}$", r"^\d{2,3}[가-힣]\d{0,4}$",
    r"^(?:" + "|".join(PLATE_REGIONS) + r")\d{0,2}$", r"^(?:" + "|".join(PLATE_REGIONS) + r")\d{1,2}[가-힣]\d{0,4}$")]


def plate_prefix_ok(text):
    """text 뒤에 글자를 더 붙여 올바른 번호판이 될 수 있으면 True(형식 제한 디코딩용)."""
    if len(text) <= 2 and not text[:1].isdigit() and any(r.startswith(text) for r in PLATE_REGIONS):
        return True
    if not any(p.match(text) for p in _PLATE_PREFIX_RES):
        return False
    m = re.search(r"\d([가-힣])\d*$", text)
    return m is None or m.group(1) in PLATE_HANGUL


def plate_shape(text):
    """형식이 맞으면 자리 모양(지역/숫자/글자 구분 문자열), 아니면 None."""
    m = PLATE_RE.match(text or "")
    if not m or m.group(4) not in PLATE_HANGUL:
        return None
    head = (m.group(1) + "D" * len(m.group(2))) if m.group(1) else "D" * len(m.group(3))
    return head + "H" + "DDDD"


def plate_read_text(o, rule_min=0.5):
    """OCR 결과 하나(o)에서 다수결에 쓰는 번호 (text, conf, source).
    숫자·한글만 남기고, 형식이 깨졌으면 형식 제한 디코딩 결과(rule, 신뢰도 rule_min 이상)로 바꿉니다."""
    text = re.sub(r"[^0-9가-힣]", "", o.get("text") or "")
    conf, source = float(o.get("conf") or 0.0), "ocr"
    rule = o.get("rule") or {}
    if not plate_shape(text) and rule.get("text") and float(rule.get("conf") or 0.0) >= rule_min:
        # 가장 확률 높은 글자만 이으면 형식이 깨졌지만, 2·3등 후보로 형식을 채운 결과가 충분히 그럴듯할 때
        text, conf, source = rule["text"], float(rule["conf"]), "rule"
    return text, conf, source


def finalize_plate(rows):
    """여러 프레임의 OCR 결과를 통째 다수결로 하나로 정합니다(가장 많이 읽힌 번호를 보냄).

    1) 숫자·한글만 남깁니다. 형식(신형/구형 지역, 용도 글자)이 깨졌으면 형식 제한 디코딩 결과(rule, 신뢰도 0.5 이상)로 바꿔 봅니다.
    2) 형식에 맞는 결과가 있으면 그중에서, 없으면 읽은 결과 전체에서 가장 많이 나온 번호를 고릅니다(같으면 신뢰도 합이 큰 쪽).
       예: 5장 중 A 3장, B 2장 → A.
    3) 상태(관제 plateStatus, 참고용): 형식에 맞는 결과의 60% 이상(2장 이상)이 같거나 1장뿐인데 신뢰도 0.9 이상이면 '확정',
       형식은 맞는데 표가 갈리면 '불확실', 형식에 맞는 결과가 없으면 '형식 불일치', 번호판을 못 찾았으면 '미인식'.
       상태와 상관없이 고른 번호를 보냅니다. 후보별 표는 plr_meta.json final.candidates에 남깁니다."""
    reads = []
    for r in rows:
        for backend, o in ((r.get("plate") or {}).get("ocr") or {}).items():
            text, conf, source = plate_read_text(o)
            if text:
                reads.append({"text": text, "conf": conf, "backend": backend, "source": source, "shape": plate_shape(text)})
    if not reads:
        return {"text": "", "status": "미인식", "support": 0, "valid_reads": 0, "reads": 0}
    valid = [r for r in reads if r["shape"]]
    votes = {}
    for r in valid or reads:
        n, conf_sum = votes.get(r["text"], (0, 0.0))
        votes[r["text"]] = (n + 1, conf_sum + r["conf"])
    text = max(votes, key=lambda t: votes[t])           # 표 수, 같으면 신뢰도 합
    support = votes[text][0]
    if not valid:
        status = "형식 불일치"
    else:
        best_conf = max(r["conf"] for r in valid if r["text"] == text)
        status = "확정" if ((support >= 2 and support / float(len(valid)) >= 0.6)
                          or (len(valid) == 1 and best_conf >= 0.9)) else "불확실"
    return {"text": text, "status": status, "support": support, "valid_reads": len(valid), "reads": len(reads),
            "rule_reads": sum(1 for r in reads if r["source"] == "rule"),
            "candidates": sorted(((t, v[0]) for t, v in votes.items()), key=lambda kv: -kv[1])[:5]}


class PlateRecognizer:
    """번호판 검출(plate.dxnn, 사진 번호판 가리기와 같은 엔진), 펴기(PlateFlattener), OCR(SVTR_LCNet CTC, CPU ONNX).
    OCR 모델은 편 번호판으로 학습한 것이라 읽기 전에 폅니다(못 편 장만 크롭 그대로, _plr_on_fullres).

    OCR 입력: BGR 64x320(높이 64 비율 유지, 폭 <= 320, 오른쪽 128 패딩 = 정규화 후 0)을 /255, (x-0.5)/0.5, CHW로 넣습니다.
    """
    OCR_H, OCR_W = 64, 320

    def __init__(self, cfg, det):
        self.cfg = cfg
        self.det = det
        with open(resolve_model_path(cfg["ocr_dict"]), encoding="utf-8") as f:
            self.chars = ["blank"] + [line.rstrip("\n") for line in f]
        cpu_path = resolve_model_path(cfg.get("ocr_cpu_model"))
        if not cpu_path or not os.path.exists(cpu_path):
            raise RuntimeError(f"번호판 OCR 모델(ocr_cpu_model)이 없습니다: {cpu_path}")
        import onnxruntime as ort
        options = ort.SessionOptions()
        options.intra_op_num_threads = max(1, int(cfg.get("ocr_cpu_threads", 2)))
        options.inter_op_num_threads = 1
        self.ocr_cpu = ort.InferenceSession(cpu_path, options, providers=["CPUExecutionProvider"])
        self._cpu_input = self.ocr_cpu.get_inputs()[0].name
        pose_path = resolve_model_path(cfg.get("pose_model"))
        if not pose_path or not os.path.exists(pose_path):
            raise RuntimeError(f"번호판 모서리 모델(pose_model)이 없습니다: {pose_path}")
        self.flattener = PlateFlattener(pose_path, cfg.get("ocr_cpu_threads", 2))
        logger.info(f"[PLR] 모델 로드: det={os.path.basename(det.engine_path)} pose={os.path.basename(pose_path)} "
                    f"ocr_cpu={os.path.basename(cpu_path)}")

    def detect(self, image):
        t0 = time.perf_counter()
        # 사진 가리기와 같은 엔진(model_confidences.PLATE)으로 찾고, 번호판 인식에는 plr.det_conf 이상만 씁니다.
        dets = self.det.infer(image)
        dets = dets[dets[:, 4] >= float(self.cfg.get("det_conf", 0.25))]
        return dets, (time.perf_counter() - t0) * 1000.0

    def ocr_input(self, plate):
        h, w = plate.shape[:2]
        resized_w = min(self.OCR_W, int(math.ceil(self.OCR_H * w / float(h))))
        canvas = np.full((self.OCR_H, self.OCR_W, 3), 128, np.uint8)
        canvas[:, :resized_w] = cv2.resize(plate, (resized_w, self.OCR_H))
        return canvas

    def _ctc_decode(self, prob):
        prob = np.asarray(prob, np.float32).reshape(-1, len(self.chars))
        idx, conf = prob.argmax(1), prob.max(1)
        keep = [i for i in range(len(idx)) if idx[i] != 0 and (i == 0 or idx[i] != idx[i - 1])]
        text = "".join(self.chars[idx[i]] for i in keep)
        return text, float(np.mean(conf[keep])) if keep else 0.0

    def _ctc_decode_plate(self, prob, beam=12, topk=8, min_p=1e-3):
        """번호판 형식에 맞는 문자열 중 확률이 가장 높은 것(형식 제한 CTC 빔 탐색).
        가장 확률 높은 글자만 이으면 형식이 깨질 때(자리 누락·용도 글자 오인식) 2·3등 후보로 형식을 채웁니다.
        반환 (text, conf): conf는 그 문자열 전체 확률의 글자당 기하평균. 형식에 맞는 후보가 없으면 ("", 0.0)."""
        prob = np.asarray(prob, np.float64).reshape(-1, len(self.chars))
        beams = {"": (1.0, 0.0)}  # 접두어 -> (공백으로 끝난 확률, 글자로 끝난 확률)
        for row in prob:
            cand = [int(c) for c in np.argsort(row)[::-1][:topk] if c != 0 and row[c] >= min_p]
            nxt = {}

            def add(key, pb, pn):
                ob, on = nxt.get(key, (0.0, 0.0))
                nxt[key] = (ob + pb, on + pn)
            for prefix, (pb, pn) in beams.items():
                add(prefix, (pb + pn) * row[0], 0.0)  # 공백
                last = prefix[-1] if prefix else None
                for c in cand:
                    ch, p = self.chars[c], row[c]
                    if ch == last:
                        add(prefix, 0.0, pn * p)          # 같은 글자 반복(합쳐짐)
                        new_p = pb * p                     # 공백을 사이에 둔 같은 글자 = 새 글자
                    else:
                        new_p = (pb + pn) * p
                    if new_p > 0 and plate_prefix_ok(prefix + ch):
                        add(prefix + ch, 0.0, new_p)
            beams = dict(sorted(nxt.items(), key=lambda kv: -(kv[1][0] + kv[1][1]))[:beam])
        done = [(k, v[0] + v[1]) for k, v in beams.items() if plate_shape(k)]
        if not done:
            return "", 0.0
        text, p = max(done, key=lambda kv: kv[1])
        return text, float(p ** (1.0 / max(1, len(text))))

    def read_plate(self, plate):
        """번호판 사진(편 것, 못 폈으면 크롭) → {"cpu": {"text", "conf", "ms"[, "rule"]}}."""
        x = np.ascontiguousarray(self.ocr_input(plate))
        t0 = time.perf_counter()
        xf = ((x.astype(np.float32) / 255.0 - 0.5) / 0.5).transpose(2, 0, 1)[None]
        prob = self.ocr_cpu.run(None, {self._cpu_input: xf})[0]
        text, conf = self._ctc_decode(prob)
        r = {"text": text, "conf": round(conf, 4), "ms": round((time.perf_counter() - t0) * 1000.0, 2)}
        if not plate_shape(re.sub(r"[^0-9가-힣]", "", text)):
            fixed, fconf = self._ctc_decode_plate(prob)
            r["rule"] = {"text": fixed, "conf": round(fconf, 4)}  # 형식 제한 디코딩 결과(형식이 깨졌을 때만)
        return {"cpu": r}


PLATE_RECOGNIZER = None
PLATE_RECOGNIZER_ERROR = None
PLATE_DETECTOR = None  # main이 올린 번호판 모델(models.PLATE). 사진 번호판 가리기와 PLR이 엔진 하나를 같이 씁니다.


def get_plate_recognizer():
    global PLATE_RECOGNIZER, PLATE_RECOGNIZER_ERROR
    if PLATE_RECOGNIZER is None and PLATE_RECOGNIZER_ERROR is None:
        try:
            if PLATE_DETECTOR is None:
                raise RuntimeError("번호판 모델(models.PLATE)이 올라가지 않았습니다.")
            PLATE_RECOGNIZER = PlateRecognizer(SYS_CFG["plr"], PLATE_DETECTOR)
        except Exception as e:
            PLATE_RECOGNIZER_ERROR = str(e)
            logger.error(f"[PLR] 초기화 실패 → 번호판 인식을 끕니다: {e}")
    return PLATE_RECOGNIZER


# ==========================================
# 과속 증거 보강: 영상 속도 재검증 · 번호판 읽을 장 고르기 · 증거 3장 묶음
# ==========================================
def ground_from_box(box, shape, rc=None):
    """차량 박스 하단 중앙 → 레이더 기준 지면 위치 (x 정면 m, y 왼쪽+ m).
    같은 정면 기하 투영(radar_camera.colocated)의 역변환이며, 박스 하단은 지면(타이어 접지, 높이 0)으로 봅니다.
    호모그래피를 쓰거나 투영값이 없으면, 또는 박스 하단이 수평선 근처면 None. rc: 레이더별 보정값(없으면 radar_camera)."""
    rc = SYS_CFG["radar_camera"] if rc is None else rc
    col = rc.get("colocated") or {}
    if rc.get("homography") or not col.get("enabled") or not col.get("f_px") or shape is None:
        return None
    h, w = shape[:2]
    size = col.get("image_size") or [w, h]
    f = float(col["f_px"]) * w / float(size[0])
    cx, cy = w / 2.0, h / 2.0
    u, v = (float(box[0]) + float(box[2])) / 2.0, float(box[3])
    el = math.atan2(v - cy, f) + math.radians(float(col.get("pitch_deg", 0.0)))
    if el <= math.radians(0.5):
        return None
    x = float(col.get("cam_height_m", 4.0)) / math.tan(el)
    az = math.radians(float(col.get("yaw_deg", 0.0))) + math.atan2(cx - u, f)
    return x, x * math.tan(az)


def video_speed_check(boxes, shape, event_pts, radar_kmh, rc=None):
    """영상 기반 속도 재검증: 판정 시점 전 2초(span) 동안 그 차량 박스의 지면 위치를 시간에 대해 직선 맞춤.
    boxes: [[pts, 박스], ...] (추론 프레임 좌표). 레이더 속도 대비 비율이 0.8~1.25 안이면 "ok",
    밖이면 "mismatch"(다른 차 연결·추적 끊김·보정 오차 의심), 프레임이 모자라면 "unavailable"."""
    span, lo, hi = 2.0, 0.8, 1.25
    pts = []
    for p, b in boxes or []:
        if event_pts is not None and event_pts - span <= float(p) <= event_pts + 0.05:
            g = ground_from_box(b, shape, rc)
            if g is not None:
                pts.append((float(p), g[0], g[1]))
    res = {"status": "unavailable", "video_kmh": None, "radar_kmh": round(float(radar_kmh), 1), "ratio": None,
           "frames": len(pts), "window_sec": span}
    if len(pts) < 4 or pts[-1][0] - pts[0][0] < 0.5:
        return res
    t = np.array([q[0] for q in pts])
    vx = np.polyfit(t, [q[1] for q in pts], 1)[0]
    vy = np.polyfit(t, [q[2] for q in pts], 1)[0]
    v = math.hypot(vx, vy) * 3.6
    ratio = v / max(0.1, float(radar_kmh))
    res.update(video_kmh=round(v, 1), ratio=round(ratio, 2), status="ok" if lo <= ratio <= hi else "mismatch")
    return res


# 번호판 읽을 장 고르기(번호판 기준): 뽑은 원본 프레임을 가까운 장부터 보며 번호판을 찾고, 화면 끝에 닿지 않은 번호판이
# PLR_ENOUGH_PLATES장 모이면 멈춥니다. 그중 흐린 장(가장 또렷한 것의 PLR_SHARP_MIN_FRAC 미만)을 빼고 가장 가까운
# PLR_OCR_TOP_K장만 OCR합니다.
PLR_MAX_FRAMES = 60        # 번호판을 찾아볼 원본 프레임 수 상한(번호판이 없는 이벤트가 오래 걸리지 않게)
PLR_ENOUGH_PLATES = 8      # 화면 끝에 닿지 않은 번호판이 이만큼 모이면 더 먼 장은 찾지 않음
PLR_SKIP_STEP = 3          # 번호판이 처음 나올 때까지는 이 장수마다 1장만 봄(번호판이 화면 밖으로 나간 끝부분을 빨리 지나감)
PLR_OCR_TOP_K = 5          # OCR할 장수(가까운 순)
PLR_RETRY_BAD_READS = 2    # 읽은 장 중 번호판 형식에 맞지 않게 읽힌 장이 이만큼 이상이면 더 먼 장을 다시 찾음
PLR_RETRY_MORE_PLATES = 8  # 다시 찾을 때 더 모을 번호판 수(화면 끝에 닿지 않은 것)
PLR_SHARP_MIN_FRAC = 0.35  # 가장 또렷한 번호판 선명도의 이 비율보다 흐린 장은 뺌
PLR_EDGE_FRAC = 0.005      # 번호판이 원본 화면 끝에서 가로의 이 비율 안에 닿으면 잘린 것으로 봄
PLR_REATTACH_MIN_AREA_FRAC = 0.5  # 놓친 뒤 다시 붙을 박스는 이미 따라가던 가장 큰 박스의 이 비율 이상이어야 함
PLR_RADAR_NEAR_PLATES = 12.0  # 차 박스 없는 프레임: 레이더 점에서 번호판 크기(max(폭, 높이×3))의 이 배수 안 번호판만 그 차로 봄
PLR_RADAR_MAX_DT = 0.25    # 그 프레임 시각과 이 안(초)의 레이더 점만 씀


def box_area(box):
    """박스 [x1, y1, x2, y2, ...] 넓이(px²)."""
    return max(0.0, float(box[2]) - float(box[0])) * max(0.0, float(box[3]) - float(box[1]))


PLR_TILE_PX = 800          # 번호판 찾기 조각 크기(px). 640 입력에서 번호판이 잘 찾히는 크기(100px 이상)가 되게
PLR_TILE_STRIDE = 600      # 조각 간격(겹침 200px: 폭 200px 이하 번호판은 한 조각에 온전히 들어감)


def _box_iou(a, b):
    ix = max(0.0, min(a[2], b[2]) - max(a[0], b[0])); iy = max(0.0, min(a[3], b[3]) - max(a[1], b[1]))
    inter = ix * iy
    union = (a[2] - a[0]) * (a[3] - a[1]) + (b[2] - b[0]) * (b[3] - b[1]) - inter
    return inter / union if union > 0 else 0.0


def tile_origins(length, tile=PLR_TILE_PX, stride=PLR_TILE_STRIDE):
    """길이 length를 덮는 조각 시작점들(마지막 조각은 끝에 맞춤)."""
    if length <= tile:
        return [0]
    starts = list(range(0, length - tile, stride))
    return starts + [length - tile]


def detect_plate_tiled(detect, crop, tile=PLR_TILE_PX, stride=PLR_TILE_STRIDE, edge=4, iou=0.5):
    """crop 전체와 tile px 조각들에서 번호판을 찾아 합칩니다(crop 좌표). detect(img) -> (dets [x1,y1,x2,y2,score,...], ms).
    조각 안쪽 경계(crop 끝이 아닌 곳)에서 edge px 안에 닿은 상자는 조각에 잘린 번호판이라 버립니다.
    반환 (dets 배열, 걸린 ms 합)."""
    h, w = crop.shape[:2]
    found, total_ms = [], 0.0
    dets, ms = detect(crop)
    total_ms += ms
    found += [list(map(float, d[:5])) for d in dets]
    if max(w, h) > tile * 1.15:
        for y0 in tile_origins(h, tile, stride):
            for x0 in tile_origins(w, tile, stride):
                x1e, y1e = min(w, x0 + tile), min(h, y0 + tile)
                dets, ms = detect(crop[y0:y1e, x0:x1e])
                total_ms += ms
                for d in dets:
                    bx1, by1, bx2, by2, sc = (float(v) for v in d[:5])
                    if ((x0 > 0 and bx1 <= edge) or (y0 > 0 and by1 <= edge)
                            or (x1e < w and bx2 >= (x1e - x0) - edge) or (y1e < h and by2 >= (y1e - y0) - edge)):
                        continue
                    found.append([bx1 + x0, by1 + y0, bx2 + x0, by2 + y0, sc])
    found.sort(key=lambda d: -d[4])
    keep = []
    for d in found:
        if all(_box_iou(d, k) < iou for k in keep):
            keep.append(d)
    return np.array(keep, dtype=float).reshape(-1, 5), total_ms


def plate_sharpness(plate):
    """번호판 크롭 선명도: 가로 160px로 맞춘 회색조의 라플라시안 분산(클수록 또렷)."""
    if plate is None or not plate.size:
        return 0.0
    gray = cv2.cvtColor(plate, cv2.COLOR_BGR2GRAY) if plate.ndim == 3 else plate
    gray = cv2.resize(gray, (160, max(1, int(round(160.0 * gray.shape[0] / max(1, gray.shape[1]))))))
    return float(cv2.Laplacian(gray, cv2.CV_64F).var())


def plate_touches_edge(box_full, full_shape, frac=PLR_EDGE_FRAC):
    """번호판 상자(원본 px)가 원본 화면 끝에 닿았는지(잘렸을 수 있음)."""
    h, w = float(full_shape[0]), float(full_shape[1])
    e = frac * w
    x1, y1, x2, y2 = (float(v) for v in box_full[:4])
    return x1 <= e or y1 <= e or x2 >= w - e or y2 >= h - e


PLR_PLATE_MIN_WIDTH_FRAC = 0.6  # 가장 큰 번호판 폭의 이 비율보다 작으면 OCR하지 않습니다(pick_plates_for_ocr).


def pick_plates_for_ocr(cands, k=PLR_OCR_TOP_K):
    """cands: [{"key", "width", "edge", "sharp"}](key는 프레임 순서) → OCR할 key 목록(최신 순).
    화면 끝에 닿지 않은 번호판만(모두 닿았으면 전부), 그중 가장 또렷한 것의 PLR_SHARP_MIN_FRAC보다 흐린 것과
    가장 큰 번호판 폭의 PLR_PLATE_MIN_WIDTH_FRAC보다 작은 것(차가 나간 뒤 뒤차 번호판)은 빼고 최신 k장.
    상자 크기 순으로 고르면 상자가 실제보다 크게 잡힌 먼 장이 끼어듭니다."""
    pool = [c for c in cands if not c["edge"]] or list(cands)
    if not pool:
        return []
    top = max(c["sharp"] for c in pool)
    pool = [c for c in pool if c["sharp"] >= PLR_SHARP_MIN_FRAC * top] or pool
    widest = max(c["width"] for c in pool)
    pool = [c for c in pool if c["width"] >= PLR_PLATE_MIN_WIDTH_FRAC * widest] or pool
    return [c["key"] for c in sorted(pool, key=lambda c: -c["key"])[:k]]


def roi_search_box(cam, inference_shape):
    """번호판을 찾을 ROI(단속 차로) 영역(추론 프레임 px, 아래는 화면 바닥까지). ROI가 없으면 None."""
    roi = getattr(cam, "roi_poly", None)
    if roi is None or len(roi) < 3 or not inference_shape:
        return None
    xs, ys = [float(q[0]) for q in roi], [float(q[1]) for q in roi]
    return [int(min(xs)), int(min(ys)), int(max(xs)), int(inference_shape[0]) - 1]


def tail_search_box(box, inference_shape, grow=0.25):
    """따라가기가 끝난 뒤(차가 더 다가와 박스가 커지고 내려옴) 번호판을 찾을 영역(추론 프레임 px):
    마지막 박스를 양옆으로 grow만큼 넓히고 아래는 화면 바닥까지."""
    x1, y1, x2, y2 = (float(v) for v in box[:4])
    h, w = float(inference_shape[0]), float(inference_shape[1])
    bw = x2 - x1
    return [max(0.0, x1 - grow * bw), y1, min(w - 1, x2 + grow * bw), h - 1]


def write_api_scene(out_dir, full, inference_shape, plate_boxes, vehicle_box):
    """관제로 보낼 과속 사진(api_scene.jpg): 증거 사진과 같은 원본 프레임을 관제 사진 크기(추론 프레임)로 줄인 것.
    번호판(plate_boxes, 원본 좌표)은 event_config.speeding.blur_plate가 true일 때만 모자이크(apply_plate_blur와 같은
    방식, 기본 false라 안 함), 차량(vehicle_box, 원본 좌표)은 빨간 상자와 이벤트 이름(_draw_event_api_image).
    읽은 번호판(plate_boxes의 첫 번째)에는 노란 테두리를 그립니다(번호판을 찾았다는 표시, 증거 사진과 같은 색).
    반환 {"path", "box": 차량 상자(관제 사진 좌표), "size": [가로, 세로]}."""
    H, W = full.shape[:2]
    img = full.copy()
    blur_plate = bool(SYS_CFG["event_config"][SPEEDING_EVENT].get("blur_plate", False))
    for x1, y1, x2, y2 in (plate_boxes if blur_plate else ()):
        pw, ph = x2 - x1, y2 - y1
        x1, y1 = max(0, int(x1 - pw * 0.1)), max(0, int(y1 - ph * 0.1))
        x2, y2 = min(W, int(x2 + pw * 0.1)), min(H, int(y2 + ph * 0.1))
        if x2 <= x1 or y2 <= y1:
            continue
        small = cv2.resize(img[y1:y2, x1:x2], (max(1, (x2 - x1) // 12), max(1, (y2 - y1) // 12)), interpolation=cv2.INTER_LINEAR)
        img[y1:y2, x1:x2] = cv2.resize(small, (x2 - x1, y2 - y1), interpolation=cv2.INTER_NEAREST)
    w, h = int(inference_shape[1]), int(inference_shape[0])
    img = cv2.resize(img, (w, h), interpolation=cv2.INTER_AREA)
    box = [max(0, int(vehicle_box[0] * w / W)), max(0, int(vehicle_box[1] * h / H)),
           min(w - 1, int(vehicle_box[2] * w / W)), min(h - 1, int(vehicle_box[3] * h / H))]
    img = _draw_event_api_image(img, SPEEDING_EVENT, box, 0, [{"box": box, "tid": 0}])
    if len(plate_boxes):
        # 줄인 사진에서는 번호판이 작아(가로 30px 안팎) 글자를 가리지 않게 2px 바깥에 1px 선으로 그립니다.
        px1, py1, px2, py2 = plate_boxes[0]
        cv2.rectangle(img, (int(px1 * w / W) - 2, int(py1 * h / H) - 2),
                      (int(math.ceil(px2 * w / W)) + 2, int(math.ceil(py2 * h / H)) + 2), (0, 255, 255), 1)
    path = str(Path(out_dir) / "api_scene.jpg")
    if not cv2.imwrite(path, img):
        raise OSError(f"cv2.imwrite 실패: {path}")
    return {"path": path, "box": box, "size": [w, h]}


def evidence_fit(img, w, h):
    """증거 사진 칸(w x h, 어두운 바탕)에 비율을 지켜 맞춘 그림."""
    c = np.full((h, w, 3), 30, np.uint8)
    if img is None or not img.size:
        return c
    s = min(w / img.shape[1], h / img.shape[0])
    r = cv2.resize(img, (max(1, int(img.shape[1] * s)), max(1, int(img.shape[0] * s))))
    y, x = (h - r.shape[0]) // 2, (w - r.shape[1]) // 2
    c[y:y + r.shape[0], x:x + r.shape[1]] = r
    return c


def evidence_text(canvas, lines):
    """증거 사진에 한글 글자를 씁니다. lines: [((x, y), 글, 크기, 색 RGB), ...]. 글꼴을 못 쓰면 그림만 돌려줍니다."""
    try:
        from PIL import Image, ImageDraw, ImageFont
        font_path = "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc"  # index 1 = 한국어
        img = Image.fromarray(cv2.cvtColor(canvas, cv2.COLOR_BGR2RGB))
        d = ImageDraw.Draw(img)
        for xy, text, size, color in lines:
            try:
                font = ImageFont.truetype(font_path, size, index=1)
            except Exception:
                font = ImageFont.load_default()
            d.text(xy, text, font=font, fill=color)
        return cv2.cvtColor(np.asarray(img), cv2.COLOR_RGB2BGR)
    except Exception:
        return canvas  # 글자 없이 이미지만 저장


UNSENT_EVIDENCE_MAX_DT = 0.2        # 판정 순간과 이 안(초)의 원본 프레임이어야 판정 순간의 상자·레이더 점을 그 위에 그립니다


def make_unsent_evidence_image(out_dir, meta, result, kind, reason):
    """관제로 보내지 않은 과속(kind: ghost·excluded)의 증거 사진(evidence.jpg). 왜 안 보냈는지 사진으로 보려는 것입니다.
    ① 판정 순간에 가장 가까운 원본 프레임에 과속을 낸 레이더 점(빨강)과 지나온 경로, 그 점이 붙은 상자(굵게)와 종류 이름,
    같은 상자에 걸린 다른 레이더 점과 속도(노랑), 더 가까운 느린 점(하늘색, 허상 규칙), 그 밖의 상자·점(회색). 노랑·하늘색
    점이 화면 밖이면 가장자리에 화살표로 그립니다. ② 그 점 둘레 확대 ③ 찾은 번호판(있으면),
    안 보낸 까닭(reason: 로그에 찍는 문장)을 적습니다. 상자·점은 evidence.scene(speeding_scene)에서 옵니다.
    번호판을 읽어 만든 evidence.jpg(make_evidence_image)가 있으면 이것으로 바뀝니다. 관제로 가는 사진과는 무관합니다.
    만들면 파일 이름, 못 만들면 None."""
    out_dir = Path(out_dir)
    ev = meta.get("evidence") or {}
    frames = [f for f in meta.get("frames") or [] if f.get("dt_from_event") is not None and (out_dir / f["file"]).exists()]
    if not frames:
        return None
    frame = min(frames, key=lambda f: abs(float(f["dt_from_event"])))
    full = cv2.imread(str(out_dir / frame["file"]))
    if full is None:
        return None
    H, W = full.shape[:2]
    inf = meta.get("inference_shape") or [H, W]
    sx, sy = W / float(inf[1]), H / float(inf[0])
    at_event = abs(float(frame["dt_from_event"])) <= UNSENT_EVIDENCE_MAX_DT
    recorded = ev.get("scene") or {}
    scene = recorded if at_event else {}        # 판정 순간 프레임이 아니면 상자·다른 점은 자리가 달라 그리지 않습니다
    radar_id, box_tid, same_box = ev.get("radar_id"), recorded.get("box_tid"), set(scene.get("same_box") or [])
    img = full.copy()

    def label(text, x, y, color, scale=2.0):
        cv2.putText(img, text, (int(x), int(y)), cv2.FONT_HERSHEY_SIMPLEX, scale, (0, 0, 0), 12, cv2.LINE_AA)
        cv2.putText(img, text, (int(x), int(y)), cv2.FONT_HERSHEY_SIMPLEX, scale, color, 4, cv2.LINE_AA)

    held = None
    held_name = next((b[4] for b in recorded.get("boxes") or [] if box_tid is not None and b[5] == box_tid), None)
    for x1, y1, x2, y2, name, tid in scene.get("boxes") or []:
        box = [int(x1 * sx), int(y1 * sy), int(x2 * sx), int(y2 * sy)]
        mine = box_tid is not None and tid == box_tid
        if mine:
            held = box
        cv2.rectangle(img, (box[0], box[1]), (box[2], box[3]), (0, 140, 255) if mine else (200, 200, 200), 10 if mine else 4)
        label(name, box[0] + 8, max(60, box[1] - 16), (0, 140, 255) if mine else (200, 200, 200))
    path = [(int(float(q[3]) * sx), int(float(q[4]) * sy)) for q in meta.get("radar_path") or []
            if len(q) >= 5 and q[3] is not None and q[4] is not None]
    if len(path) >= 2:
        cv2.polylines(img, [np.array(path, np.int32)], False, (0, 0, 255), 4, cv2.LINE_AA)
    spot, others = None, []
    for rid, u, v, kmh, _ in scene.get("points") or []:
        x, y = int(float(u) * sx), int(float(v) * sy)
        if rid == radar_id:
            spot = (x, y, float(kmh))
            continue
        same, near = rid in same_box, rid == ev.get("nearer_slower_id")
        if same:
            others.append(f"R{rid} {float(kmh):.1f}km/h")
        color = (0, 255, 255) if same else (255, 200, 0) if near else (200, 200, 200)
        if not (0 <= x < W and 0 <= y < H):
            # 화면 밖 점: 이 과속과 얽힌 점(같은 상자·더 가까운 느린 점)만 가장자리에 그쪽을 가리키는 화살표로 그립니다.
            if not (same or near):
                continue
            cx, cy = min(max(x, 60), W - 60), min(max(y, 60), H - 60)
            gap = max(1.0, math.hypot(x - cx, y - cy))
            sx0, sy0 = int(cx - (x - cx) / gap * 160), int(cy - (y - cy) / gap * 160)
            cv2.arrowedLine(img, (sx0, sy0), (cx, cy), (0, 0, 0), 20, cv2.LINE_AA, tipLength=0.45)
            cv2.arrowedLine(img, (sx0, sy0), (cx, cy), color, 10, cv2.LINE_AA, tipLength=0.45)
            label(f"R{rid} {float(kmh):.0f}km/h", min(max(cx + 40, 10), W - 520), min(max((sy0 + cy) // 2 + 20, 70), H - 20),
                  color, 1.8)
            continue
        big = same or near
        cv2.circle(img, (x, y), 22 if big else 14, color, -1, cv2.LINE_AA)
        cv2.circle(img, (x, y), 22 if big else 14, (0, 0, 0), 3, cv2.LINE_AA)
        label(f"R{rid} {float(kmh):.0f}", x + 30, y + 16, color, 1.6)
    if spot is None:
        # 판정 순간 기록에 이 점이 없거나 판정 순간 프레임이 아님: 이 프레임 시각의 레이더 경로 위치를 씁니다.
        uv = radar_point_at(meta.get("radar_path"), frame.get("pts"), inf)
        if uv:
            spot = (int(uv[0] * sx), int(uv[1] * sy), float(ev.get("speed_kmh") or 0.0))
    if spot is not None:
        cv2.circle(img, spot[:2], 30, (0, 0, 255), -1, cv2.LINE_AA)
        cv2.circle(img, spot[:2], 30, (255, 255, 255), 5, cv2.LINE_AA)
        label(f"R{radar_id} {spot[2]:.0f}km/h", spot[0] + 40, spot[1] - 24, (0, 0, 255), 2.2)
    # ② 확대: 붙은 상자와 레이더 점을 함께 담는 칸(둘레 10%, 너무 좁지 않게), 상자가 없으면 레이더 점 둘레
    zoom = None
    if held is not None:
        xs, ys = [held[0], held[2]] + ([spot[0]] if spot else []), [held[1], held[3]] + ([spot[1]] if spot else [])
        cx, cy = (min(xs) + max(xs)) // 2, (min(ys) + max(ys)) // 2
        hw, hh = max(int((max(xs) - min(xs)) * 0.6), W // 8), max(int((max(ys) - min(ys)) * 0.6), H // 8)
        zoom = img[max(0, cy - hh):min(H, cy + hh), max(0, cx - hw):min(W, cx + hw)]
    elif spot is not None:
        zoom = img[max(0, spot[1] - H // 4):min(H, spot[1] + H // 8), max(0, spot[0] - W // 6):min(W, spot[0] + W // 6)]
    # ③ 찾은 번호판 가운데 검출 점수가 가장 높은 장
    final = (result or {}).get("final") or {}
    best = max((r for r in (result or {}).get("frames") or [] if r.get("plate")),
               key=lambda r: r["plate"].get("det_conf") or 0.0, default=None)
    plate = cv2.imread(str(out_dir / best["plate"]["file"])) if best is not None else None
    canvas = np.full((900, 1600, 3), 30, np.uint8)
    canvas[120:900, 0:1000] = evidence_fit(img, 1000, 780)
    canvas[120:520, 1010:1600] = evidence_fit(zoom, 590, 400)
    canvas[535:665, 1010:1600] = evidence_fit(plate, 590, 130)
    plate_line = ("번호판  찾지 않음" if result is None and speeding_plate_skipped(meta) else
                  f"번호판  {final.get('no_box_text') or final.get('away_text') or final.get('text') or '-'}  "
                  f"[{final.get('status') or '없음'}]")
    shared = int(ev.get("shared_box_frames") or 0)
    lines = [
        ((10, 12), f"안 보낸 과속 {NO_VEHICLE_LOG_TAG.get(kind, '')}  {str(ev.get('ts', ''))[:19].replace('T', ' ')}  "
                   f"CAM{meta.get('cam_id', '')}", 30, (255, 200, 80)),
        ((1010, 84), "① 판정 순간 장면   ② 레이더 점 둘레   ③ 번호판", 22, (180, 180, 180)),
        ((1010, 680), f"레이더 R{radar_id}  {float(ev.get('speed_kmh') or 0):.1f} km/h  "
                      f"(기준 {float(ev.get('threshold_kmh') or 0):.0f})", 26, (255, 120, 120)),
        ((1010, 718), f"붙은 상자  {held_name or '없음'} · 판정 구간 차량 상자 {ev.get('vehicle_box_frames')}프레임",
         22, (255, 170, 60)),
        ((1010, 752), (f"더 가까운 느린 점 R{ev.get('nearer_slower_id')} {ev.get('nearer_slower_kmh')}km/h "
                       f"({ev.get('nearer_slower_frames')}프레임, {ev.get('nearer_faster_kmh')}km/h 빠름)"
                       if speeding_point_nearer_ghost(ev) else
                       "같은 상자의 다른 점 " + (", ".join(others) if others else "없음")
                       + (f" ({shared}프레임 함께, {ev.get('shared_faster_kmh')}km/h 빠름)" if shared else "")), 20, (240, 240, 100)),
        ((1010, 786), plate_line, 22, (120, 240, 120)),
        ((1010, 820), f"판정 {float(frame['dt_from_event']):+.2f}초 원본 프레임"
                      + ("" if at_event else " (판정 순간이 아니라 상자는 안 그림)"), 20, (180, 180, 180)),
    ]
    reason = str(reason or "")
    for i in range(0, min(len(reason), 124), 62):   # 까닭은 화면 폭에 맞춰 두 줄까지
        lines.append(((10, 52 + (i // 62) * 32), reason[i:i + 62], 24, (230, 230, 230)))
    canvas = evidence_text(canvas, lines)
    name = "evidence.jpg"
    cv2.imwrite(str(out_dir / name), canvas, [cv2.IMWRITE_JPEG_QUALITY, 90])
    return name


def follow_box_at(follow_boxes, pts, max_gap=0.15):
    """따라간 차량 박스([[pts, 박스], ...])에서 그 시각(pts)의 박스(사진에 그리는 용도). 가장 가까운 박스가 max_gap초 안일 때만
    돌려주고 없으면 None.
    AI는 영상 15장 중 10장만 보므로 사진으로 고른 장에는 박스가 없을 수 있습니다. 그때 옆 장 박스를 그대로 그리면 차보다
    한 장 늦거나 빠른 자리에 그려지므로, 앞뒤 박스가 다 있으면 시간 비율로 이어 그 시각 자리를 구합니다.
    앞이나 뒤 한쪽에만 있으면 가장 가까운 박스 그대로입니다."""
    boxes = sorted(follow_boxes or [], key=lambda b: b[0])
    if not boxes or pts is None:
        return None
    near = min(boxes, key=lambda b: abs(b[0] - pts))
    if abs(near[0] - pts) > max_gap:
        return None
    if abs(near[0] - pts) < 0.005:      # 그 장의 박스가 있음(저장된 박스 시각은 소수 4자리로 반올림돼 있어 조금 다름)
        return list(near[1])
    before = [b for b in boxes if b[0] <= pts]
    after = [b for b in boxes if b[0] >= pts]
    if not before or not after or after[0][0] - before[-1][0] <= 1e-6:
        return list(near[1])
    (t0, b0), (t1, b1) = before[-1], after[0]
    k = (pts - t0) / (t1 - t0)
    return [round(a + (b - a) * k, 2) for a, b in zip(b0, b1)]


def make_evidence_image(out_dir, meta, rows, final, api_scene=None):
    """증거 3장 묶음(evidence.jpg): ① 전체 장면(차량·번호판 표시) ② 차량 ③ 번호판 확대 + 시각·레이더 속도·영상 재검증·확정 번호.
    확정 번호와 같은 번호로 읽힌 장 중 가장 늦은(차가 가장 가까운) 원본 프레임 하나로 만듭니다(카메라 1대로 영국식 3장 촬영을 대신). 만들면 파일 이름, 못 만들면 None.
    api_scene(dict)을 주면 같은 프레임으로 관제 사진(write_api_scene)도 만들어 그 정보를 채웁니다."""
    out_dir = Path(out_dir)
    # OCR한 장 중 확정 번호와 같은 번호로 읽힌 장만 봅니다. 가장 늦은 장을 그냥 쓰면 번호판이 화면 밖으로 나간 뒤
    # 번호판 모델이 다른 곳(유리창 등)을 잡은 장이 증거 사진이 됩니다. 그중 가장 늦은 장,
    # 같은 번호로 읽힌 장이 없으면 검출 점수가 가장 높은 장.
    read = [r for r in rows if r.get("plate") and r["plate"].get("ocr")]
    want = (final or {}).get("text")
    same = [r for r in read if want and any(plate_read_text(o)[0] == want for o in r["plate"]["ocr"].values())]
    best = same[-1] if same else max(read, key=lambda r: r["plate"].get("det_conf") or 0.0, default=None)
    if best is None:
        return None
    full = cv2.imread(str(out_dir / best["frame"]))
    if full is None:
        return None
    H, W = full.shape[:2]
    px1, py1, px2, py2 = best["plate"]["box_full"]
    inf = meta.get("inference_shape") or [H, W]
    sx, sy = W / float(inf[1]), H / float(inf[0])
    fb = follow_box_at(meta.get("follow_boxes"), best.get("pts"))
    # 따라간 박스가 없으면 이벤트 시점 박스는 그 프레임이 이벤트 시점 근처(0.3초 이내)일 때만 씀(그 뒤엔 차가 이동함)
    # 차 박스 없이 레이더로 고른 장(mode radar)은 이벤트 박스가 화면 전체일 수 있어 번호판 둘레로 차량 칸을 만듭니다.
    vb = fb or (meta.get("event_bbox") if abs(float(best.get("dt") or 0.0)) <= 0.3 and best.get("mode") != "radar" else None)
    if vb:
        vx1, vy1, vx2, vy2 = int(vb[0] * sx), int(vb[1] * sy), int(vb[2] * sx), int(vb[3] * sy)
    else:
        pw0, ph0 = px2 - px1, py2 - py1
        vx1, vy1, vx2, vy2 = px1 - 2 * pw0, py1 - 6 * ph0, px2 + 2 * pw0, py2 + 2 * ph0
    vx1, vy1, vx2, vy2 = max(0, vx1), max(0, vy1), min(W, vx2), min(H, vy2)
    if api_scene is not None:
        try:
            api_scene.update(write_api_scene(out_dir, full, inf, [best["plate"]["box_full"]] + list(best.get("plates_all") or []),
                                             (vx1, vy1, vx2, vy2)))
        except Exception as e:
            logger.warning(f"[PLR] 관제 사진(원본 장면) 생성 실패 event_id={meta.get('event_id')}: {e}")
    scene = full.copy()
    cv2.rectangle(scene, (vx1, vy1), (vx2, vy2), (0, 0, 255), 8)
    cv2.rectangle(scene, (px1, py1), (px2, py2), (0, 255, 255), 6)
    cw, ch = vx2 - vx1, vy2 - vy1
    veh = full[max(0, int(vy1 - ch * 0.15)):min(H, int(vy2 + ch * 0.15)), max(0, int(vx1 - cw * 0.15)):min(W, int(vx2 + cw * 0.15))]
    pw, ph = px2 - px1, py2 - py1
    plate = full[max(0, py1 - ph // 2):min(H, py2 + ph // 2), max(0, px1 - pw // 4):min(W, px2 + pw // 4)]
    canvas = np.full((900, 1600, 3), 30, np.uint8)
    canvas[60:900, 0:1000] = evidence_fit(scene, 1000, 840)
    canvas[60:520, 1010:1600] = evidence_fit(veh, 590, 460)
    canvas[540:700, 1010:1600] = evidence_fit(plate, 590, 160)
    ev = meta.get("evidence") or {}
    vc = ev.get("video_check") or {}
    vc_text = {"ok": "일치", "mismatch": "불일치", "unavailable": "확인 불가"}.get(vc.get("status"), "-")
    lines = [
        ((10, 12), f"과속 증거  {str(ev.get('ts', ''))[:19].replace('T', ' ')}  CAM{meta.get('cam_id', '')}", 30, (230, 230, 230)),
        ((1010, 26), "① 전체 장면   ② 차량   ③ 번호판 확대", 24, (180, 180, 180)),
        ((1010, 712), f"번호판  {final.get('text') or '-'}  [{final.get('status', '-')}]", 30, (120, 240, 120)),
        ((1010, 760), f"레이더 속도 {float(ev.get('speed_kmh') or 0):.1f} km/h  (기준 {float(ev.get('threshold_kmh') or 0):.0f})",
         24, (255, 120, 120)),
        ((1010, 795), f"영상 재검증 {vc.get('video_kmh') if vc.get('video_kmh') is not None else '-'} km/h  "
                      f"({vc_text}, 비율 {vc.get('ratio') if vc.get('ratio') is not None else '-'})", 24, (230, 230, 230)),
        ((1010, 830), f"레이더 R{ev.get('radar_id', '-')} · 원본 {W}x{H} · 번호판 {pw}px", 24, (180, 180, 180)),
    ]
    canvas = evidence_text(canvas, lines)
    name = "evidence.jpg"
    cv2.imwrite(str(out_dir / name), canvas, [cv2.IMWRITE_JPEG_QUALITY, 90])
    return name


# 과속 관제 사진: 이벤트 → 번호판 결과(run_plr_on_fullres)를 이어 주는 Future. 사진 저장 일꾼이 결과를 받은 뒤 보냅니다.
PLATE_FUTURES = {}
PLATE_FUTURES_LOCK = threading.Lock()
# 관제로 보내지 않기로 한 과속 이벤트(차량번호 없음, 같은 번호 중복). 녹화가 끝난 영상도 보내지 않습니다.
# 과속 로직은 모델이 완벽하다는 전제라, 번호판을 못 찾은 차는 번호판이 안 보이는 차로 보고 로그만 남깁니다.
RECEIVER_SKIPPED_EVENTS = deque(maxlen=2000)
# 관제로 보낸 과속 차량번호: (cctv_id, 차량번호) -> 그 이벤트 시각(epoch 초). 같은 번호 중복 전송을 막는 데 씁니다.
SENT_PLATES = {}
SENT_PLATES_LOCK = threading.Lock()


def duplicate_plate_event(cctv_id, text, event_ts, guard_sec):
    """같은 카메라에서 같은 차량번호를 guard_sec 안(이벤트 시각 차이)에 이미 보냈으면 그 차이(초)를 돌려줍니다.
    아니면 이번 이벤트를 보낸 것으로 적고 None. event_ts: 이벤트 시각(ISO 문자열)."""
    t = datetime.datetime.fromisoformat(str(event_ts)).timestamp()
    key = (str(cctv_id), str(text))
    with SENT_PLATES_LOCK:
        for old in [k for k, v in SENT_PLATES.items() if abs(t - v) > max(600.0, guard_sec)]:
            del SENT_PLATES[old]
        prev = SENT_PLATES.get(key)
        if prev is not None and abs(t - prev) <= guard_sec:
            return abs(t - prev)
        SENT_PLATES[key] = t
        return None


def plate_number_missing_reason(final):
    """관제로 보낼 차량번호가 없으면 그 까닭(미인식: 번호판 모델이 못 찾음, 멀어지는 차: 읽힌 번호판이 멀어지는 차 것,
    차량 상자 없음: 차량 박스를 못 따라가 레이더 점 근처에서 고른 번호판(drop_boxless_plate),
    확인 필요·과속 대상 아님: 차량 상자가 없는 과속(NO_VEHICLE_STATUS), 시간초과: 번호판 읽기가 api_wait_sec 안에 안 끝남),
    있으면 None."""
    if (final or {}).get("text"):
        return None
    return (final or {}).get("status") or "시간초과"


def plate_future_for(event_id):
    """과속 이벤트의 번호판 결과를 받을 Future(이미 있으면 그것)."""
    with PLATE_FUTURES_LOCK:
        return PLATE_FUTURES.setdefault(str(event_id), concurrent.futures.Future())


def resolve_plate_future(event_id, final):
    """번호판 결과(finalize_plate의 final, 못 읽었거나 기다리다 시간이 지나면 None)를 넘기고 목록에서 뺍니다."""
    with PLATE_FUTURES_LOCK:
        fut = PLATE_FUTURES.pop(str(event_id), None)
    if fut is not None and not fut.done():
        try:
            fut.set_result(final)
        except concurrent.futures.InvalidStateError:
            pass


def speeding_api_objects(objects, final):
    """과속 관제 사진의 detectedObjects(관제 요청 형식):
    [{"box", "label": "speedviolation", "score", "regNo", "plateStatus", "speed"}] (관제가 TOS로 넘김).
    regNo: 차량번호. 여러 장 다수결 번호를 상태와 상관없이 넣습니다(못 읽었으면 "").
    plateStatus: 확정 / 불확실 / 형식 불일치 / 미인식(finalize_plate), 번호판 없음(기다리다 시간이 지났거나 못 읽음).
    speed: 레이더 판정 속도(측정 구간 중앙값, km/h)."""
    text, status = str((final or {}).get("text") or ""), str((final or {}).get("status") or "번호판 없음")
    return [{"box": o["box"], "label": "speedviolation", "score": o["score"], "regNo": text,
             "plateStatus": status, "speed": o.get("speed_kmh")} for o in objects]


# 관제로 보내지 않는 과속: event_id -> 종류(최근 NO_VEHICLE_EVENTS_MAX건). 보낸 과속만 일반 과속 폴더에 남고,
# 안 보낸 과속은 사진·원본·영상을 events/<ip>/<종류>/<event_id>/로 옮깁니다(no_vehicle_event_dir).
#   "excluded": 우리 규칙이 의도한 대로 걸러낸 것. 과속 대상이 아닌 물체(SPEEDING_EXCLUDED_CLASSES) 상자에 붙음,
#               관제 전송 꺼짐 시간대(밤, 단속하지 않기로 함), 판정 구간에 차량 상자가 GHOST_MIN_BOX_FRAMES 이상 안 붙음
#               (같은 차의 다른 레이더 점 = 차량 상자에 붙은 점과 속도가 같은 점, 대상 아닌 물체 옆의 점도 여기.
#               어느 상자에도 안 걸린 점은 레이더 점 근처에서 번호판이 안 잡혔을 때만: 레이더 노이즈로 봄),
#               다른 레이더 점과 한 차량 박스에 GHOST_MIN_BOX_FRAMES 프레임 이상 함께 걸렸고(붙었든 옆에 있었든)
#               그 박스의 가장 느린 점보다 GHOST_FASTER_KMH 넘게 빨랐음, 붙은 박스보다 GHOST_RANGE_RATIO배 넘게 멀리 찍힘
#               같은 방향으로 더 가까운 곳에 GHOST_FASTER_KMH 넘게 느린 레이더 점이 있었음(그 차의 허상, GHOST_SAME_DIR_DEG)
#               (셋 다 이 점에 차량 박스가 붙었어도 안 보냅니다, SpeedingDetector),
#               같은 차량번호를 방금 보냄(same_plate_guard_sec), 차량 상자가 있어도 관제 전송 꺼짐 시간대(밤)에 남.
#   "ghost": 그 밖에 안 보낸 것 전부(살펴봐야 할 것, 11/25). 차량 상자는 있었는데 차량번호가 없음: 번호판을 못 찾음(미인식,
#            번호판이 없는 야드트럭 포함)·멀어지는 차·차량 상자 없음(drop_boxless_plate)·읽기 실패나 시간초과·원본 추출 실패.
#            판정 구간에 차량 상자가 안 붙었는데 레이더 점 근처에서 번호판이 잡힘(차량 모델이 차를 놓쳤을 수 있음, 11/26).
NO_VEHICLE_EVENTS = {}
NO_VEHICLE_EVENTS_MAX = 2000


def mark_unsent_speeding(event_id, kind):
    """관제로 보내지 않는 과속을 종류(ghost·excluded)와 함께 적어 둡니다(사진·원본·영상을 그 폴더로 옮길 때 봄)."""
    NO_VEHICLE_EVENTS[str(event_id)] = kind
    while len(NO_VEHICLE_EVENTS) > NO_VEHICLE_EVENTS_MAX:
        NO_VEHICLE_EVENTS.pop(next(iter(NO_VEHICLE_EVENTS)), None)
NO_VEHICLE_STATUS = {"ghost": "확인 필요", "excluded": "과속 대상 아님"}   # 번호판 결과 자리에 넣는 상태(안 보낸 까닭)
NO_VEHICLE_LOG_TAG = {"ghost": "[GHOST]", "excluded": "[EXCLUDED]"}
PLATE_SKIPPED_STATUS = "번호판 찾지 않음"                                # 번호판을 찾지 않은 과속의 번호판 상태(speeding_plate_skipped)
GHOST_MIN_BOX_FRAMES = 5            # 판정 구간 동안 그 레이더 점에 차량 박스가 이만큼(프레임) 이상 붙어야 차가 있었던 것.
                                    # 다른 점과 한 박스에 이만큼 함께 걸렸는지도 이 값으로 봅니다(no_vehicle_kind)
GHOST_FASTER_KMH = 5.0              # 같은 박스의 가장 느린 점보다 이만큼(km/h) 넘게 빠른 점이면 안 보냄(같은 차의 다른 점은 속도가 같음)
GHOST_RANGE_RATIO = 1.3             # 레이더 점 거리가 붙은 박스의 지면 거리의 이 배수를 넘으면 안 보냄
                                    # (11/20~23 현장 기록: 진짜 차 94건 1.02~1.17, 허상 1.63)
GHOST_SAME_DIR_DEG = 5.0            # 레이더에서 본 방위 차가 이 안(도)이면 같은 방향. 같은 방향으로 더 가까운 곳(거리
                                    # GHOST_RANGE_RATIO배 초과 차이)에 GHOST_FASTER_KMH 넘게 느린 점이 GHOST_MIN_BOX_FRAMES
                                    # 프레임 이상 있었으면 허상(안 보냄). 11/20~26 현장 기록: 보낸 121건 중 알려진 허상 2건만
                                    # 18~22프레임이고 나머지는 0프레임
GHOST_SLOW_APPROACH_KMH = 10.0      # 허상을 가를 때 '진짜 차'로 치는 느린 점: 거리 변화로 잰 다가오는 속도가 이 값(km/h) 이상.
                                    # 거의 멈춘 점(도로 위 잡음)·멀어지는 점은 기준에서 뺍니다(11/30: 5km/h로 떠 있던 점 때문에
                                    # 트럭을 추월하던 승합차의 진짜 과속이 허상으로 걸러짐). 허상은 진짜 차의 약 2배 속도라,
                                    # 과속 기준을 넘는 허상을 만드는 진짜 차는 17km/h 이상입니다(11/16 녹화: 14~28km/h)
GHOST_APPROACH_SEC = 1.0            # 다가오는 속도를 재는 구간(초). 기록이 이 절반도 안 되면 아직 모르는 것으로 보고 기준에서 뺍니다


def plates_at_radar_point(result):
    """번호판 읽기 결과(_plr_on_fullres)에서, 그 시각 레이더 점 근처(plate_near_radar)에서 번호판이 잡힌 프레임 수."""
    return sum(1 for r in (result or {}).get("frames") or [] if r.get("plate") and r.get("radar_uv"))


def no_vehicle_kind(meta, result=None):
    """관제로 보내지 않을 과속이면 그 종류, 아니면 None. 판정 구간 동안 그 레이더 점에 과속 대상 차량(승용차·트럭·야드트럭) 박스가
    붙지 않은 과속입니다(evidence.vehicle_box False, speeding_box_verdict). result: 번호판 읽기 결과(없으면 None).
    - "excluded": 규칙이 의도한 대로 걸러낸 것. 컨테이너·리치스태커에 붙음(evidence.excluded_class에 이름),
      관제 전송 꺼짐 시간대(cameras.json receiver_event_off_hours, 밤), 차량 박스가 모자람(같은 차의 다른 레이더 점,
      대상 아닌 물체 옆의 점, 박스가 띄엄띄엄 잡힌 차 등), 이 레이더 점이 다른 레이더 점과 한 차량 박스에
      GHOST_MIN_BOX_FRAMES 프레임 이상 함께 걸렸고(evidence.shared_box_frames·shared_box_vehicle) 그 박스의 가장 느린
      점보다 GHOST_FASTER_KMH 넘게 빨랐음(evidence.shared_faster_kmh), 이 점이 붙은 박스보다 GHOST_RANGE_RATIO배 넘게
      멀리 찍혔음(evidence.box_range_frames·box_range_ratio), 같은 방향으로 더 가까운 곳에 GHOST_FASTER_KMH 넘게 느린
      점이 있었음(그 차의 허상, evidence.nearer_slower_frames). 뒤의 세 가지는 박스가 붙었어도 SpeedingDetector가
      vehicle_box를 False로 둡니다.
    - "ghost": 위 어디에도 안 걸리고(대상 아닌 물체·밤·다른 레이더 점과 한 박스에 걸림·박스보다 멀리 찍힘·허상이 아님)
      레이더 점 근처에서 번호판이 잡힌 것(plates_at_radar_point). 차가 실제로 있었는데 차량 모델이 놓쳤을 수 있어
      살펴봐야 합니다.
      번호판도 안 잡혔으면 레이더 노이즈로 보고 excluded입니다.
    차량 상자는 있었는데 차량번호가 없어 안 보내는 과속은 여기서 가르지 않습니다("ghost", run_plr_on_fullres)."""
    evidence = meta.get("evidence") or {}
    if meta.get("event_name") != SPEEDING_EVENT or evidence.get("vehicle_box") is not False:
        return None
    beside = int(evidence.get("shared_box_frames") or 0) >= GHOST_MIN_BOX_FRAMES
    if (evidence.get("excluded_class") or beside or speeding_point_far(evidence) or speeding_point_nearer_ghost(evidence)
            or speeding_in_off_hours(meta) or not plates_at_radar_point(result)):
        return "excluded"
    return "ghost"


def speeding_plate_skipped(meta):
    """번호판과 상관없이 판정 순간에 안 보내기로(excluded) 정해진 과속이면 True. 번호판을 찾지 않습니다(run_plr_on_fullres).
    - 관제 전송 꺼짐 시간대(밤)에 난 과속(차량 상자가 있든 없든)
    - 차량 상자가 안 붙은 과속(evidence.vehicle_box False) 가운데 대상 아닌 물체(컨테이너·리치스태커) 상자에 붙음,
      다른 레이더 점과 한 박스에 걸림, 박스보다 멀리 찍힘, 가까운 느린 점의 허상
    어느 상자에도 안 걸린 낮의 과속은 번호판 유무로 ghost·excluded를 가르므로 번호판을 찾습니다(no_vehicle_kind)."""
    if meta.get("event_name") != SPEEDING_EVENT:
        return False
    if speeding_in_off_hours(meta):
        return True
    evidence = meta.get("evidence") or {}
    if evidence.get("vehicle_box") is not False:
        return False
    beside = int(evidence.get("shared_box_frames") or 0) >= GHOST_MIN_BOX_FRAMES
    return bool(evidence.get("excluded_class") or beside or speeding_point_far(evidence) or speeding_point_nearer_ghost(evidence))


def speeding_point_nearer_ghost(evidence):
    """과속을 낸 레이더 점이, 같은 방향으로 더 가까운 곳의 점보다 GHOST_FASTER_KMH 넘게 빨랐는지(GHOST_MIN_BOX_FRAMES 프레임
    이상). 그러면 그 느린 점이 진짜 차이고 이 점은 그 차의 허상입니다."""
    return int(evidence.get("nearer_slower_frames") or 0) >= GHOST_MIN_BOX_FRAMES


def speeding_point_far(evidence):
    """과속을 낸 레이더 점이 붙은 박스보다 GHOST_RANGE_RATIO배 넘게 멀리 찍혔는지(GHOST_MIN_BOX_FRAMES 프레임 이상)."""
    return (int(evidence.get("box_range_frames") or 0) >= GHOST_MIN_BOX_FRAMES
            and float(evidence.get("box_range_ratio") or 0.0) > GHOST_RANGE_RATIO)


def speeding_in_off_hours(meta):
    """과속 이벤트가 그 카메라의 관제 전송 꺼짐 시간대(밤)에 났으면 True. meta: cam_id와 evidence.ts(이벤트 시각)."""
    ts = (meta.get("evidence") or {}).get("ts")
    if not ts:
        return False
    try:
        when = datetime.datetime.fromisoformat(str(ts))
    except ValueError:
        return False
    return receiver_event_off_hours(meta.get("cam_id"), SPEEDING_EVENT, when)


def no_vehicle_event_dir(ip, event_id, kind):
    return os.path.join(EVENT_ROOT_DIR, "events", str(ip), kind, str(event_id))


def move_no_vehicle_event(meta, out_dir, kind):
    """관제로 보내지 않는 과속 이벤트의 사진(images·images_api)과 원본 추출 폴더를 events/<ip>/<종류>/<event_id>/로
    옮깁니다(kind: "ghost" 또는 "excluded")."""
    gdir = no_vehicle_event_dir(meta.get("ip"), meta.get("event_id"), kind)
    os.makedirs(gdir, exist_ok=True)
    for sub in ("images", "images_api"):
        src = os.path.join(EVENT_ROOT_DIR, "events", str(meta.get("ip")), sub, SPEEDING_EVENT, f"{meta.get('event_id')}.jpg")
        if os.path.exists(src):
            shutil.move(src, os.path.join(gdir, f"{sub}.jpg"))
    if out_dir and os.path.isdir(str(out_dir)):
        shutil.move(str(out_dir), os.path.join(gdir, "fullres"))
    return gdir


def run_plr_on_fullres(out_dir, meta):
    """원본 프레임에서 번호판을 읽습니다(_plr_on_fullres). 과속이면 관제 사진이 기다리는 번호판 결과를 넘깁니다
    (못 읽었으면 None). 차량 상자가 안 붙은 과속(no_vehicle_kind: excluded, 레이더 점 근처에서 번호판이 잡혔으면 ghost)이면
    결과를 NO_VEHICLE_STATUS로 넘겨 관제로 보내지 않습니다. 차량번호가 없어 안 보내는 과속은 ghost, 같은 차량번호를 방금
    보내 안 보내는 과속은 excluded로 적습니다. 밤 시간대 과속과 판정 순간에 excluded로 정해진 과속(speeding_plate_skipped)은
    번호판을 찾지 않고 바로 excluded로 적습니다(plr_meta.json 없음, 뽑은 원본 프레임은 모두 남음).
    안 보내는 과속은 모두 까닭을 그린 증거 사진을 남깁니다(make_unsent_evidence_image)
    (사진·원본은 FullResExtractor._process가 안 쓴 원본을 지운 뒤 ghost·excluded 폴더로 옮김)."""
    result = None
    try:
        if speeding_plate_skipped(meta):
            return None
        result = _plr_on_fullres(out_dir, meta)
        return result
    finally:
        if meta.get("event_name") == SPEEDING_EVENT:
            final = (result or {}).get("final")
            event_id = str(meta.get("event_id"))
            reason = None       # 관제로 안 보내는 과속이면 그 까닭(로그 문장). 증거 사진에 적습니다
            plate_note = (PLATE_SKIPPED_STATUS if speeding_plate_skipped(meta)
                          else f"번호판 {(final or {}).get('text') or '-'} {(final or {}).get('status') or '-'}")
            kind = no_vehicle_kind(meta, result)
            if kind:
                mark_unsent_speeding(event_id, kind)
                excluded_class = (meta.get("evidence") or {}).get("excluded_class")
                evidence = meta.get("evidence") or {}
                beside = int(evidence.get("shared_box_frames") or 0) >= GHOST_MIN_BOX_FRAMES
                faster_point = (beside and evidence.get("shared_box_vehicle") is True
                                and float(evidence.get("shared_faster_kmh") or 0.0) > GHOST_FASTER_KMH)
                why = (f"같은 차량 박스의 가장 느린 레이더 점보다 {evidence.get('shared_faster_kmh')}km/h 빠른 점입니다"
                       f"({evidence.get('shared_box_frames')}프레임 동안 그 박스에 함께 걸림)"
                       if faster_point and not excluded_class
                       else f"레이더 점이 붙은 박스보다 {evidence.get('box_range_ratio')}배 멀리 찍혔습니다"
                            f"({evidence.get('box_range_frames')}프레임)" if speeding_point_far(evidence) and not excluded_class
                       else f"같은 방향으로 더 가까운 곳의 느린 레이더 점(R{evidence.get('nearer_slower_id')} "
                            f"{evidence.get('nearer_slower_kmh')}km/h)보다 {evidence.get('nearer_faster_kmh')}km/h 빠른 점이라 "
                            f"그 차의 허상으로 봅니다({evidence.get('nearer_slower_frames')}프레임)"
                       if speeding_point_nearer_ghost(evidence) and not excluded_class
                       else f"레이더 점이 과속 대상이 아닌 {excluded_class} 상자에 붙었습니다" if excluded_class
                       else "관제 전송 꺼짐 시간대(밤)입니다" if speeding_in_off_hours(meta)
                       else "과속 대상이 아닌 물체의 박스 옆에 있던 점입니다" if beside and not evidence.get("shared_box_vehicle")
                       else f"차량 박스에 붙은 다른 레이더 점과 속도가 같아(차 {evidence.get('shared_faster_kmh')}km/h) "
                            f"같은 차의 다른 점으로 봅니다" if beside
                       else f"판정 구간에 차량 박스가 {GHOST_MIN_BOX_FRAMES}프레임 이상 붙지 않았습니다"
                            f"({evidence.get('vehicle_box_frames')}프레임)")
                if kind == "ghost":
                    why += (f". 레이더 점 근처에서 번호판이 {plates_at_radar_point(result)}장 잡혔습니다. "
                            f"차량 모델이 차를 놓쳤는지 확인이 필요합니다")
                reason = why
                logger.warning(f"{NO_VEHICLE_LOG_TAG[kind]} {why}({plate_note}). "
                               f"관제로 보내지 않습니다. event_id={meta.get('event_id')}")
                final = {"text": "", "status": NO_VEHICLE_STATUS[kind]}
            elif speeding_in_off_hours(meta):
                # 차량 상자가 있는 과속이 관제 전송 꺼짐 시간대(밤)에 남: 단속하지 않기로 한 시간이라 excluded 폴더로 갑니다
                # (전송은 send_event_*_to_receiver가 event_off_hours로 건너뜀).
                mark_unsent_speeding(event_id, "excluded")
                reason = "관제 전송 꺼짐 시간대(밤)에 난 과속입니다"
                logger.info(f"[EXCLUDED] {reason}({plate_note}). 관제로 보내지 않습니다. event_id={event_id}")
                final = {"text": "", "status": PLATE_SKIPPED_STATUS}
            elif not (final or {}).get("text") or event_id in RECEIVER_SKIPPED_EVENTS:
                # 차량 상자는 있었는데 차량번호가 없어 안 보내는 과속(번호판 못 찾음·멀어지는 차·차량 상자 없음·읽기 실패, 또는
                # 기다리다 시간이 지나 이미 안 보내기로 함): 규칙이 거른 것이 아니라 살펴봐야 할 것이라 ghost 폴더로 갑니다.
                mark_unsent_speeding(event_id, "ghost")
                reason = f"차량번호가 없어({plate_number_missing_reason(final) or '시간초과'}) 관제로 보내지 않는 과속입니다"
                logger.warning(f"[GHOST] {reason}(번호판 {(final or {}).get('text') or '-'}). event_id={event_id}")
            if final and final.get("text") and (result or {}).get("api_scene"):
                final = dict(final, api_scene=result["api_scene"])     # 관제 사진을 원본 장면으로(_save_and_send_task)
            resolve_plate_future(event_id, dict(final) if final else None)
            if event_id not in NO_VEHICLE_EVENTS and event_id in RECEIVER_SKIPPED_EVENTS:
                # 번호는 읽었는데 같은 차량번호를 방금 보내 안 보내는 과속(위 resolve에서 _save_and_send_task의 send가 정함):
                # 규칙이 의도대로 거른 것이라 excluded 폴더로 갑니다.
                mark_unsent_speeding(event_id, "excluded")
                reason = f"같은 차량번호({(final or {}).get('text')})를 방금 보낸 과속입니다"
                logger.info(f"[EXCLUDED] {reason}. event_id={event_id}")
            if reason:
                # 안 보낸 과속의 증거 사진: 레이더 점·붙은 상자·같은 상자의 다른 점·까닭을 그립니다(단말기에만 남음)
                try:
                    make_unsent_evidence_image(out_dir, meta, result, NO_VEHICLE_EVENTS.get(event_id), reason)
                except Exception as e:
                    logger.warning(f"[PLR] 안 보낸 과속 증거 사진 생성 실패 event_id={event_id}: {e}")


def radar_point_at(radar_path, pts, frame_shape, max_dt=PLR_RADAR_MAX_DT):
    """그 프레임 시각(max_dt 안) 레이더 점의 화면 투영 (u, v)(추론 프레임 px).
    그 시각 점이 없거나 점이 화면에서 많이 벗어나면(가로 -15~115%, 세로 0~130% 밖) False(이 프레임은 찾지 않음),
    경로에 투영이 아예 없으면 None(거르지 않음)."""
    seen = [q for q in radar_path or [] if len(q) >= 5 and q[3] is not None and q[4] is not None]
    if pts is None or not seen or frame_shape is None:
        return None
    first = min(float(q[0]) for q in seen)
    if float(pts) < first - max_dt:
        # 레이더 기록 시작 전 프레임: 처음 1초 경로를 직선으로 뒤로 이어 위치를 추정합니다.
        head = [q for q in seen if float(q[0]) <= first + 1.0]
        ts = [float(q[0]) - first for q in head]
        if len(head) < 3 or max(ts) - min(ts) < 0.3:
            return False
        u = float(np.polyval(np.polyfit(ts, [float(q[3]) for q in head], 1), float(pts) - first))
        v = float(np.polyval(np.polyfit(ts, [float(q[4]) for q in head], 1), float(pts) - first))
    else:
        q = min(seen, key=lambda r: abs(float(r[0]) - float(pts)))
        if abs(float(q[0]) - float(pts)) > max_dt:
            return False
        u, v = float(q[3]), float(q[4])
    h, w = float(frame_shape[0]), float(frame_shape[1])
    if not (-0.15 * w <= u <= 1.15 * w and 0.0 <= v <= 1.3 * h):
        return False
    return u, v


PLR_PLATE_ZONE_MIN_Y = 0.6  # 앞번호판은 차 아래쪽에 붙습니다. 번호판 가운데가 박스 높이의 이 비율보다 아래여야 그 차 번호판으로 봅니다.


def vehicle_plate_zone(box, x_from=None):
    """그 차 번호판이 있을 곳 (왼쪽, 오른쪽, 위쪽 한계)(추론 프레임 px). x_from: 가로 범위를 따로 쓸 영역(따라가기 끝난 뒤)."""
    x1, y1, x2, y2 = (float(v) for v in box[:4])
    xs = x_from if x_from is not None else box
    return float(xs[0]), float(xs[2]), y1 + PLR_PLATE_ZONE_MIN_Y * (y2 - y1)


def plate_in_zone(box, zone):
    """번호판 상자(추론 프레임 px) 가운데가 zone 안인지."""
    cx, cy = (float(box[0]) + float(box[2])) / 2.0, (float(box[1]) + float(box[3])) / 2.0
    return zone[0] <= cx <= zone[1] and cy >= zone[2]


def plate_near_radar(box, point, k=PLR_RADAR_NEAR_PLATES):
    """번호판 상자(추론 프레임 px) 가운데가 레이더 점(point)에서 번호판 크기 max(폭, 높이×3)의 k배 안인지.
    큰 트럭은 레이더 점이 컨테이너 쪽에 찍혀 번호판과 꽤 떨어지지만, 다른 차 번호판은 그보다 훨씬 멀리 있습니다."""
    x1, y1, x2, y2 = (float(c) for c in box[:4])
    size = max(x2 - x1, 3.0 * (y2 - y1), 1.0)
    return math.hypot((x1 + x2) / 2.0 - point[0], (y1 + y2) / 2.0 - point[1]) <= k * size


PLR_AWAY_NEAR_PLATES = 3.0    # 번호판이 멀어지는 레이더 물체 점에서 번호판 크기(max(폭, 높이×3))의 이 배수 안이고
PLR_AWAY_CLOSER_RATIO = 3.0   # 단속 대상 차의 레이더 점보다 이 배수 이상 가까우면 멀어지는 차 번호판으로 봄


def plate_on_receding(box, away_points, own_point, k=PLR_AWAY_NEAR_PLATES, ratio=PLR_AWAY_CLOSER_RATIO):
    """번호판 상자(추론 프레임 px)가 레이더에서 멀어지는 물체 자리에 있는지(다가오는 차만 단속하므로 그 번호판은 다른 차 것).
    가운데가 멀어지는 물체 점(away_points [(u, v), ...]) 중 가장 가까운 것에서 번호판 크기의 k배 안이고, 단속 대상 차의
    레이더 점(own_point (u, v), 그 시각 점이 없으면 None)보다 ratio배 이상 가까우면 True.
    같은 트럭을 레이더가 둘로 잡아 한쪽이 멀어지는 것으로 보일 때는 자기 점도 가까워 걸리지 않습니다."""
    x1, y1, x2, y2 = (float(c) for c in box[:4])
    size = max(x2 - x1, 3.0 * (y2 - y1), 1.0)
    cx, cy = (x1 + x2) / 2.0, (y1 + y2) / 2.0
    d_away = min((math.hypot(cx - u, cy - v) for u, v in away_points), default=None)
    if d_away is None or d_away > k * size:
        return False
    d_own = math.hypot(cx - own_point[0], cy - own_point[1]) if own_point is not None else float("inf")
    return ratio * d_away <= d_own


PLR_AWAY_UP_HEIGHTS = 0.3     # 고른 번호로 읽힌 장들에서 번호판이 화면 위로 번호판 높이의 이 배수 넘게 올라가면 멀어지는 차
PLATE_AWAY_STATUS = "멀어지는 차"


def plate_vertical_drift(rows, text):
    """같은 번호판(text)으로 읽힌 장들에서 번호판 가운데가 시간에 따라 세로로 움직인 양(번호판 높이의 배수, +는 화면 아래로).
    차로를 내려다보는 카메라에서 다가오는 차의 번호판은 아래로 내려가고 멀어지는 차는 위로 올라갑니다.
    같은 번호판 = 읽힌 번호가 같거나 뒤 숫자 4자리가 같은 장(지역·용도 글자는 장마다 다르게 읽히기 쉬움).
    그런 장이 3장 미만이거나 0.1초 미만이면(판단할 수 없음) None."""
    def tail(t):
        m = re.search(r"(\d{4})$", t or "")
        return m.group(1) if m else None
    pts = []
    for r in rows:
        pl = r.get("plate") or {}
        if not text or r.get("pts") is None:
            continue
        reads = [plate_read_text(o)[0] for o in (pl.get("ocr") or {}).values()]
        if any(t == text or (tail(text) and tail(t) == tail(text)) for t in reads):
            box = pl["box_full"]
            pts.append((float(r["pts"]), (float(box[1]) + float(box[3])) / 2.0, max(1.0, float(box[3]) - float(box[1]))))
    pts.sort()
    if len(pts) < 3 or pts[-1][0] - pts[0][0] < 0.1:
        return None
    slope = float(np.polyfit([p[0] for p in pts], [p[1] for p in pts], 1)[0])
    return slope * (pts[-1][0] - pts[0][0]) / float(np.mean([p[2] for p in pts]))


def drop_receding_plate(final, rows):
    """고른 번호(final)가 멀어지는 차 번호판이면(plate_vertical_drift가 PLR_AWAY_UP_HEIGHTS 넘게 위로) 번호를 비웁니다.
    상태는 PLATE_AWAY_STATUS, 읽힌 번호는 away_text에 남깁니다. 다가오는 차만 단속하므로 관제로 보내지 않습니다."""
    drift = plate_vertical_drift(rows, final.get("text"))
    if drift is None or drift > -PLR_AWAY_UP_HEIGHTS:
        return final
    return dict(final, text="", status=PLATE_AWAY_STATUS, away_text=final["text"], away_drift=round(drift, 2))


PLATE_NO_BOX_STATUS = "차량 상자 없음"


def drop_boxless_plate(final, rows, meta):
    """과속에서 차량 박스를 한 번도 따라가지 못해(follow_boxes 없음) 레이더 점 근처(mode radar)에서만, 또는 이벤트 박스가
    화면 전체여서 화면 전체(mode event)에서 고른 번호판이면 번호를 비웁니다. 그 차 번호판인지 알 수 없습니다
    (레이더 점 근처 범위에 옆 차 번호판이 들어옴). 상태는 PLATE_NO_BOX_STATUS, 읽힌 번호는 no_box_text에 남깁니다.
    관제로 보내지 않습니다(오탐보다 미탐)."""
    if meta.get("event_name") != SPEEDING_EVENT or meta.get("follow_boxes") or not final.get("text"):
        return final
    shape, bbox = meta.get("inference_shape") or [0, 0], meta.get("event_bbox") or [0, 0, 0, 0]
    whole = bbox[0] <= 0 and bbox[1] <= 0 and bbox[2] >= shape[1] - 1 and bbox[3] >= shape[0] - 1
    modes = {r.get("mode") for r in rows if r.get("plate")}
    if modes and modes <= ({"radar", "event"} if whole else {"radar"}):
        return dict(final, text="", status=PLATE_NO_BOX_STATUS, no_box_text=final["text"])
    return final


def _plr_on_fullres(out_dir, meta):
    """원본 프레임에서 그 차의 번호판을 찾고, 잘림·선명도·시각으로 고른 장(pick_plates_for_ocr)만 펴서(PlateFlattener)
    OCR해 결과를 남깁니다."""
    cfg = SYS_CFG["plr"]
    if not cfg["enabled"]:
        return None
    bbox, inference_shape, full_shape = meta.get("event_bbox"), meta.get("inference_shape"), meta.get("full_shape")
    if not bbox or not inference_shape or not full_shape:
        logger.warning(f"[PLR] 차량 박스/크기 정보가 없어 건너뜁니다. event_id={meta.get('event_id')}")
        return None
    recognizer = get_plate_recognizer()
    if recognizer is None:
        return None

    out_dir = Path(out_dir)
    plate_dir = out_dir / "plr"
    plate_dir.mkdir(exist_ok=True)
    full_h, full_w = full_shape
    sx, sy = full_w / float(inference_shape[1]), full_h / float(inference_shape[0])
    margin = float(cfg["vehicle_margin"])

    def crop_of(box):
        vx1, vy1, vx2, vy2 = box[0] * sx, box[1] * sy, box[2] * sx, box[3] * sy
        mw, mh = (vx2 - vx1) * margin, (vy2 - vy1) * margin
        return (max(0, int(vx1 - mw)), max(0, int(vy1 - mh)), min(full_w, int(vx2 + mw)), min(full_h, int(vy2 + mh)))
    cx1, cy1, cx2, cy2 = crop_of(bbox)
    event_crop = (cx1, cy1, cx2, cy2)
    pad = float(cfg["plate_padding"])
    max_dt = float(cfg["max_dt_sec"])

    # 번호판 찾을 영역(프레임마다): 그 시각(0.15초 안)에 따라간 차 박스가 있으면 그 박스(mode follow, 번호판은 박스
    # 아래쪽 vehicle_plate_zone), 없으면 ROI(search_box)에서 그 시각 레이더 점 근처 번호판만(mode radar, plate_near_radar).
    # ROI에서 가장 확실한 번호판을 그냥 고르면 다른 차 번호판을 읽습니다. 박스도 레이더 점도 없는
    # 프레임은 마지막 박스 뒤일 때만 그 박스를 넓힌 영역(mode follow_tail, tail_search_box)에서 찾고, 그 밖에는 찾지 않습니다.
    # 레이더 경로도 박스도 없는 이벤트는 이벤트 박스(이벤트 시점 ±max_dt).
    frames = [f for f in meta.get("frames", []) if f.get("dt_from_event") is not None]
    follow = sorted(meta.get("follow_boxes") or [], key=lambda b: b[0])
    region, mode = {}, {}
    radar_point = {}
    plate_zone = {}  # 박스로 찾는 프레임: 그 차 번호판이 있을 곳. 뒤차·옆차 번호판을 거릅니다.
    if follow or meta.get("search_box"):
        for f in frames:
            if f.get("pts") is None:
                continue
            near = min(follow, key=lambda b: abs(b[0] - f["pts"])) if follow else None
            if near is not None and abs(near[0] - f["pts"]) <= 0.15:
                region[f["file"]], mode[f["file"]] = near[1], "follow"
                plate_zone[f["file"]] = vehicle_plate_zone(near[1])
                continue
            point = radar_point_at(meta.get("radar_path"), f.get("pts"), inference_shape) if meta.get("search_box") else False
            if point is not False and (point is not None or not follow):
                region[f["file"]], mode[f["file"]] = meta["search_box"], "radar"
                if point is not None:
                    radar_point[f["file"]] = point
            elif follow and f["pts"] > follow[-1][0]:
                region[f["file"]], mode[f["file"]] = tail_search_box(follow[-1][1], inference_shape), "follow_tail"
                plate_zone[f["file"]] = vehicle_plate_zone(follow[-1][1], x_from=region[f["file"]])
        frames = [f for f in frames if f["file"] in region]
        if meta.get("search_box"):
            event_crop = crop_of(meta["search_box"])
    else:
        frames = [f for f in frames if abs(f["dt_from_event"]) <= max_dt]
        for f in frames:
            region[f["file"]], mode[f["file"]] = bbox, "event"
    frames = frames[::max(1, int(math.ceil(len(frames) / float(PLR_MAX_FRAMES))))]

    # 그 프레임 시각(PLR_RADAR_MAX_DT 안)에 레이더에서 멀어지던 물체들의 화면 점과, 단속 대상 차의 레이더 점
    away = meta.get("radar_away") or []
    path_uv = [q for q in meta.get("radar_path") or [] if len(q) >= 5 and q[3] is not None and q[4] is not None]

    def points_at(pts):
        if pts is None or not away:
            return [], None
        t_away = min(away, key=lambda a: abs(float(a[0]) - float(pts)))[0]
        if abs(float(t_away) - float(pts)) > PLR_RADAR_MAX_DT:
            return [], None
        q = min(path_uv, key=lambda r: abs(float(r[0]) - float(pts)), default=None)
        own = (float(q[3]), float(q[4])) if q is not None and abs(float(q[0]) - float(pts)) <= PLR_RADAR_MAX_DT else None
        return [(float(a[1]), float(a[2])) for a in away if a[0] == t_away], own

    started = time.monotonic()
    rows, plates = [], {}
    found = 0

    def examine(frame):
        """원본 한 장에서 그 차의 번호판을 찾아 rows에 남기고 그 장의 기록을 돌려줍니다(읽지 못한 장은 None)."""
        nonlocal found
        cx1, cy1, cx2, cy2 = crop_of(region[frame["file"]])
        image = cv2.imread(str(out_dir / frame["file"]))
        if image is None or cx2 <= cx1 or cy2 <= cy1:
            return None
        # 크롭 전체 + 800px 조각에서 찾음(번호판 모델이 중간 크기를 놓치는 문제, detect_plate_tiled)
        dets, det_ms = detect_plate_tiled(recognizer.detect, image[cy1:cy2, cx1:cx2])
        row = {"frame": frame["file"], "pts": frame.get("pts"), "dt": frame.get("dt_from_event"),
               "det_ms": round(det_ms, 2), "plate": None, "mode": mode[frame["file"]],
               "vehicle_crop_full": [cx1, cy1, cx2, cy2],
               # 이 프레임에서 찾은 번호판 전부(원본 좌표): blur_plate가 true면 관제 사진(api_scene)에서 다른 차 번호판도 모자이크합니다.
               "plates_all": [[int(cx1 + d[0]), int(cy1 + d[1]), int(cx1 + d[2]), int(cy1 + d[3])] for d in dets]}
        def in_view(d):
            return [(cx1 + d[0]) / sx, (cy1 + d[1]) / sy, (cx1 + d[2]) / sx, (cy1 + d[3]) / sy]
        away_points, own_point = points_at(frame.get("pts"))
        if away_points and len(dets):
            # 멀어지는 차 자리의 번호판은 뺍니다(plate_on_receding). 뺀 개수는 분석용으로 남깁니다.
            kept = [d for d in dets if not plate_on_receding(in_view(d), away_points, own_point)]
            if len(kept) != len(dets):
                row["plates_on_receding"] = len(dets) - len(kept)
                dets = kept
        zone = plate_zone.get(frame["file"])
        if zone is not None and len(dets):
            on_vehicle = [d for d in dets if plate_in_zone(in_view(d), zone)]
            row["plates_off_vehicle"] = len(dets) - len(on_vehicle)
            dets = on_vehicle
        point = radar_point.get(frame["file"])
        if point is not None and len(dets):
            # 레이더 점 근처 번호판만(plate_near_radar). 거른 개수는 분석용으로 남깁니다.
            near = [d for d in dets if plate_near_radar(in_view(d), point)]
            row["radar_uv"] = [round(float(point[0]), 1), round(float(point[1]), 1)]
            row["plates_off_radar"] = len(dets) - len(near)
            dets = near
        if len(dets):
            # 영역 안에서 가장 확실한 번호판 1개를 씁니다.
            px1, py1, px2, py2, score = [float(v) for v in max(dets, key=lambda d: d[4])[:5]]
            pw, ph = px2 - px1, py2 - py1
            gx1, gy1 = max(0, int(cx1 + px1 - pw * pad)), max(0, int(cy1 + py1 - ph * pad))
            gx2, gy2 = min(full_w, int(cx1 + px2 + pw * pad)), min(full_h, int(cy1 + py2 + ph * pad))
            plate = image[gy1:gy2, gx1:gx2]
            if plate.size:
                name = f"plate_{Path(frame['file']).stem}.jpg"
                cv2.imwrite(str(plate_dir / name), plate, [cv2.IMWRITE_JPEG_QUALITY, 95])
                box_full = [int(cx1 + px1), int(cy1 + py1), int(cx1 + px2), int(cy1 + py2)]
                row["plate"] = {"file": f"plr/{name}", "det_conf": round(score, 4), "box_full": box_full,
                                "size": [int(pw), int(ph)], "sharp": round(plate_sharpness(plate), 1),
                                "edge": plate_touches_edge(box_full, full_shape)}
                plates[row["frame"]] = (plate, (gx1, gy1))     # 크롭과, 원본에서 그 크롭이 시작하는 곳
                found += 0 if row["plate"]["edge"] else 1
        rows.append(row)
        return row

    # 가까운 장(늦은 장)부터 찾습니다. 온전한 번호판이 충분히 모이면 멈춥니다.
    # 가장 가까운 쪽은 번호판이 이미 화면 밖으로 나간 장이라, 번호판이 처음 나올 때까지는 PLR_SKIP_STEP장마다 1장만 봅니다.
    # 처음 나오면 그 앞에서 건너뛴 장(더 가까운 쪽)으로 되돌아간 뒤 매 장을 봅니다. 끝까지 안 나오면 건너뛴 장도 전부 봅니다.
    # (초당 15장이라 끝부분을 다 보면 한 건에 2~3초 더 걸려 판독이 밀립니다)
    order = frames[::-1]
    first = None
    for i in range(0, len(order), PLR_SKIP_STEP):
        row = examine(order[i])
        if row is not None and row["plate"]:
            first = i
            break
    if first is None:
        rest = [i for i in range(len(order)) if i % PLR_SKIP_STEP]
    else:
        rest = list(range(max(0, first - PLR_SKIP_STEP + 1), first)) + list(range(first + 1, len(order)))
    for i in rest:
        if found >= PLR_ENOUGH_PLATES:
            break
        examine(order[i])
    flat_dir = out_dir / "plr_flat"

    def read_plates(cands):
        """번호판이 잡힌 장(cands) 가운데 고른 장(pick_plates_for_ocr)을 펴서 읽고, 읽은 장들을 돌려줍니다."""
        cands = sorted(cands, key=lambda r: r["frame"])      # 시간순(고르기는 최신 순 기준)
        keys = pick_plates_for_ocr([{"key": i, "width": r["plate"]["size"][0], "edge": r["plate"]["edge"],
                                     "sharp": r["plate"]["sharp"]} for i, r in enumerate(cands)])
        for i in keys:
            # 번호판을 펴서 읽습니다(OCR은 편 번호판으로 학습). 못 편 장은 학습 사진과 같이 크롭을 그대로 읽습니다.
            plate, origin = plates[cands[i]["frame"]]
            info = cands[i]["plate"]
            t0 = time.perf_counter()
            flat = recognizer.flattener.flatten(plate, info["box_full"], origin, full_shape)
            # 분석용: 폈는지, 못 편 이유, 번호판 종류(long·short), 점수, 4점(원본 좌표), 걸린 시간, 편 사진 파일
            info["flat"] = {"ok": flat["ok"], "reason": flat["reason"], "kind": flat["kind"],
                            "box_conf": round(flat["box_conf"], 4), "kpt_conf": round(flat["kpt_conf"], 4),
                            "quad": ([[round(float(x), 1), round(float(y), 1)] for x, y in flat["quad"]]
                                     if flat["quad"] is not None else None),
                            "ms": round((time.perf_counter() - t0) * 1000.0, 2)}
            if flat["ok"]:
                flat_dir.mkdir(exist_ok=True)
                name = f"flat_{Path(cands[i]['frame']).stem}.jpg"
                cv2.imwrite(str(flat_dir / name), flat["image"], [cv2.IMWRITE_JPEG_QUALITY, 95])
                info["flat"]["file"] = f"plr_flat/{name}"
            info["ocr"] = recognizer.read_plate(flat["image"] if flat["ok"] else plate)
        return [cands[i] for i in keys]

    read_rows = read_plates([r for r in rows if r["frame"] in plates])
    # 읽은 장 중 번호판 형식에 맞지 않게 읽힌 장이 PLR_RETRY_BAD_READS장 이상이면, 멈춘 곳보다 더 먼 장에서 번호판을
    # PLR_RETRY_MORE_PLATES장 더 찾아 그중 고른 장을 읽습니다(다수결은 먼저 읽은 것과 합쳐서, finalize_plate).
    # 번호판처럼 생긴 표지판(트레일러 앞 노란 표지판)이 가까운 장을 다 채우면 진짜 번호판이 있는 장까지 가지 못합니다.
    retry = None
    bad = sum(1 for r in read_rows
              if not any(plate_shape(plate_read_text(o)[0]) for o in (r["plate"].get("ocr") or {}).values()))
    seen = {r["frame"] for r in rows}
    deepest = max((i for i, f in enumerate(order) if f["file"] in seen), default=len(order))
    if bad >= PLR_RETRY_BAD_READS and order[deepest + 1:]:
        goal, before = found + PLR_RETRY_MORE_PLATES, len(rows)
        for f in order[deepest + 1:]:
            if found >= goal:
                break
            examine(f)
        more = [r for r in rows[before:] if r["frame"] in plates]
        more_read = read_plates(more)
        read_rows = read_rows + more_read
        retry = {"bad_reads": bad, "frames": len(rows) - before, "plates": len(more), "ocr": len(more_read)}
    # 찾은 순서(가까운 장부터)를 시간순으로 되돌립니다(증거 사진은 시간순 기준).
    rows.sort(key=lambda r: r["frame"])

    summary = {}
    reads = [r["plate"]["ocr"]["cpu"] for r in rows if r["plate"] and "cpu" in (r["plate"].get("ocr") or {})]
    if reads:
        best = max(reads, key=lambda r: r["conf"])
        texts = [r["text"] for r in reads if r["text"]]
        summary["cpu"] = {"text": best["text"], "conf": best["conf"],
                          "vote": max(set(texts), key=texts.count) if texts else "",
                          "ms_avg": round(float(np.mean([r["ms"] for r in reads])), 2), "reads": len(reads)}
    det_ms = [r["det_ms"] for r in rows]
    result = {
        "event_id": meta.get("event_id"), "cam_id": meta.get("cam_id"), "ip": meta.get("ip"),
        "event_name": meta.get("event_name"), "created_at": now_kst().isoformat(),
        "models": {"det_model": os.path.basename(recognizer.det.engine_path), "pose_model": cfg["pose_model"],
                   "ocr_cpu_model": cfg["ocr_cpu_model"]},
        "vehicle_crop_full": list(event_crop), "frames_used": len(rows),
        "final": drop_boxless_plate(drop_receding_plate(finalize_plate(rows), rows), rows, meta), "ocr_frames": len(read_rows),
        "ocr_retry": retry,     # 다시 찾았으면 {형식이 깨진 장수, 더 본 장수, 더 찾은 번호판, 더 읽은 장수}, 아니면 None
        "follow_boxes": meta.get("follow_boxes"),
        "plates_found": sum(1 for r in rows if r["plate"]),
        "det_ms_avg": round(float(np.mean(det_ms)), 2) if det_ms else None,
        "summary": summary, "frames": rows,
        "elapsed_sec": round(time.monotonic() - started, 3),
    }
    if meta.get("evidence") is not None:  # 과속(차량을 따라간 이벤트)만 증거 3장 묶음
        try:
            api_scene = {}
            result["evidence_file"] = make_evidence_image(out_dir, meta, rows, result["final"], api_scene)
            if api_scene:
                result["api_scene"] = api_scene
        except Exception as e:
            logger.warning(f"[PLR] 증거 이미지 생성 실패 event_id={meta.get('event_id')}: {e}")
    tmp = out_dir / ".plr_meta.tmp"
    tmp.write_text(json.dumps(to_json_safe(result), ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(out_dir / "plr_meta.json")

    # 이벤트 단위 누적표 (엑셀에서 바로 열도록 UTF-8 BOM)
    csv_path = Path(LOG_DIR) / str(cfg["compare_csv"])
    new_file = not csv_path.exists()
    cpu = summary.get("cpu", {})
    final = result["final"]
    with open(csv_path, "a", encoding="utf-8-sig" if new_file else "utf-8", newline="") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["created_at", "event_id", "cam_id", "ip", "event_name", "frames_used", "plates_found",
                             "det_ms_avg", "cpu_text", "cpu_conf", "cpu_vote", "cpu_ms_avg", "final_text", "final_status",
                             "final_support", "dir"])
        writer.writerow([result["created_at"], result["event_id"], result["cam_id"], result["ip"], result["event_name"],
                         result["frames_used"], result["plates_found"], result["det_ms_avg"],
                         cpu.get("text", ""), cpu.get("conf", ""), cpu.get("vote", ""), cpu.get("ms_avg", ""),
                         final["text"], final["status"], final["support"], str(out_dir)])
    logger.info(
        f"[PLR] event_id={result['event_id']} frames={result['frames_used']} plates={result['plates_found']} "
        f"ocr={result['ocr_frames']} "
        f"OCR='{cpu.get('text', '')}'({cpu.get('conf', '-')}, {cpu.get('ms_avg', '-')}ms) "
        f"det_avg={result['det_ms_avg']}ms elapsed={result['elapsed_sec']}s "
        f"FINAL='{final['text']}'({final['status']}, {final['support']}/{final['valid_reads']}개 일치)"
    )
    return result


class FrameReader:
    """모든 카메라 공통 영상 수신기. 이벤트가 stream_reader를 바꾸지 않으면 이 수신기로 받습니다(BaseEventDetector.stream_spec).

    카메라마다 같은 방식이고, 다른 것은 숫자 두 개(max_fps 초당 장수, source_max_width 그림 가로 상한)뿐입니다.
    카메라가 자기 이벤트들이 적어 둔 값을 모아 정합니다(Camera._reader_spec).
    - GStreamer(기본): GPU 디코딩 → GPU 메모리에 있을 때 초당 max_fps장만 남김(버리기만 하고 같은 그림을 복제하지 않음)
      → GPU에서 크기 조절·NV12 → 남긴 장만 내려받기 → 1장짜리 대기 칸(파이썬이 늦게 읽으면 다 만든 오래된 그림을
      통째로 버려 디코더·네트워크 수신이 멈추지 않음) → 파이프 → 파이썬(1MB 파이프, 미리 잡아 둔 버퍼에 바로 읽기)
    - 대체 경로(GStreamer가 안 될 때): FFmpeg VAAPI 파이프 → OpenCV. 대체 경로도 초당 max_fps장만 넘깁니다.
    - 읽는 쪽: read(include_source)는 (추론용 프레임, fid, 연결 여부[, 원본 프레임]), get_frame_meta(fid)는 받은 시각 등입니다.
    자기 수신 방식이 있는 이벤트는 이 클래스를 물려받은 수신기를 씁니다(과속: SpeedFrameReader, 프레임별 PTS)."""
    # OpenCV 대체 경로에서 프레임 PTS(CAP_PROP_POS_MSEC)도 기록할지. 과속 수신기만 켭니다.
    _OPENCV_PTS = False

    def __init__(self, url, ip, max_fps=None, source_max_width=720, inference_size=None, start=True):
        self.url = apply_camera_password(sanitize_camera_url(url))
        self.ip = ip
        # 초당 받는 장수 상한(None = 전부)과 디코더 출력(원본 프레임) 가로 상한. Camera._reader_spec이 정합니다.
        self.max_fps = max_fps
        self.source_max_width = source_max_width
        # 추론용 프레임 크기 상한 (w, h). None이면 원본 프레임을 그대로 추론에 씁니다.
        self.inference_size = inference_size
        # 추론용 프레임 축소 보간.
        self.inference_interp = cv2.INTER_AREA
        self.frame = None
        self.source_frame = None
        self.source_shape = None
        self.fid = 0
        # 최신 프레임 1개만 들고, 받은 시각 같은 정보는 fid별 메타로 따로 둡니다.
        self.frame_meta = None
        self._frame_meta_history = deque(maxlen=256)
        self._seq = 0
        self._last_read_seq = 0
        self.running = True
        self.connected = False
        self.last_t = time.time()
        self.lock = threading.Lock()
        self.decode_cfg = SYS_CFG["video_decode"]
        self._decode_mode = "init"
        self._decode_restarts = 0
        self._pipeline_started_mono = time.monotonic()
        # GStreamer에서 첫 프레임을 연속으로 못 받으면 그 시각까지 GStreamer를 건너뜁니다(_run_gstreamer_pipe).
        self._gst_skip_until = 0.0
        self._gst_no_frame_count = 0
        # 끄는 중(종료 신호로 ffprobe가 끝남) 표시. _stopping이 한 번 읽고 지웁니다.
        self._probe_stopped_by_signal = False
        self._stream_warn_startup = 0
        self._stream_warn_runtime = 0
        self._stats_window_start = time.monotonic()
        self._stats_frames = 0
        self._stats_reads = 0
        self._stats_dropped = 0
        self._stats_dropped_total = 0

        if start:
            threading.Thread(target=self._run, daemon=True).start()

    def _publish_frame(self, fr, source_fr, pts=None, is_key=None):
        """디코딩된 최신 프레임으로 바꿉니다. 이전 프레임을 아무도 읽지 않았다면 드롭으로 셉니다(read).
        공통 수신기는 PTS 대신 받은 시각(recv_monotonic)을 남깁니다. 과속 수신기는 PTS를 더 기록합니다(_pts_meta)."""
        recv_mono = time.monotonic()
        with self.lock:
            self._seq += 1
            pts_meta = self._pts_meta(pts, recv_mono)
            self.fid += 1
            meta = {
                "fid": self.fid,
                "seq": self._seq,
                "pts": pts_meta["pts"],
                "pts_smoothed": pts_meta["pts_smoothed"],
                "frame_interval": pts_meta["frame_interval"],
                "pts_lag": pts_meta["pts_lag"],
                "is_key": is_key,
                "recv_monotonic": recv_mono,
                "recv_time": time.time(),
                "ring_dir": pts_meta["ring_dir"],
            }
            self.frame = fr
            self.source_frame = source_fr
            self.frame_meta = meta
            self._frame_meta_history.append(meta)
            self.last_t = time.time()
            self._stats_frames += 1
        self._maybe_log_stream_stats()

    def _pts_meta(self, pts, recv_mono):
        """프레임 메타의 PTS 칸. 공통 수신기는 PTS를 남기지 않습니다(과속 수신기가 바꿈)."""
        return {"pts": None, "pts_smoothed": None, "frame_interval": None, "pts_lag": None, "ring_dir": None}

    def _maybe_log_stream_stats(self):
        now = time.monotonic()
        elapsed = now - self._stats_window_start
        if elapsed < max(5.0, float(self.decode_cfg["stats_log_interval_sec"])):
            return
        with self.lock:
            frames, reads, dropped = self._stats_frames, self._stats_reads, self._stats_dropped
            pending = 1 if self._seq > self._last_read_seq else 0
            meta = self.frame_meta or {}
            self._stats_frames = self._stats_reads = self._stats_dropped = 0
            self._stats_window_start = now
        interval = meta.get("frame_interval")
        lag = meta.get("pts_lag")
        # 값이 있을 때만 붙입니다: PTS(GStreamer 경로는 없음), HEVC 경고(H.264면 늘 0).
        # reconnects는 처음 연결을 빼고 다시 연결한 횟수입니다(_decode_restarts는 연결할 때마다 셈).
        extra = ""
        if interval:
            extra += f" pts_interval_ms={interval * 1000:.2f}"
        if lag is not None:
            extra += f" pts_lag_ms={lag * 1000:.0f}"
        if self._stream_warn_startup or self._stream_warn_runtime:
            extra += f" hevc_warn_startup={self._stream_warn_startup} hevc_warn_runtime={self._stream_warn_runtime}"
        logger.info(
            "[STREAM STATS] CAM:%s mode=%s decode_fps=%.1f read_fps=%.1f dropped=%d dropped_total=%d "
            "pending=%d reconnects=%d%s",
            self.ip, self._decode_mode, frames / elapsed, reads / elapsed, dropped, self._stats_dropped_total,
            pending, max(0, self._decode_restarts - 1), extra
        )
    def get_frame_meta(self, fid):
        """fid에 해당하는 수신 PTS/드롭 정보를 돌려줍니다. 오래되어 밀려났으면 None입니다."""
        with self.lock:
            for meta in reversed(self._frame_meta_history):
                if meta["fid"] == fid:
                    return dict(meta)
        return None
    def _inference_frame(self, source_fr):
        """원본 프레임을 모델 입력(inference_size) 안에 비율 유지로 줄인 추론용 프레임. 이미 작거나 크기가 없으면 원본 그대로."""
        if not self.inference_size:
            return source_fr
        h, w = source_fr.shape[:2]
        in_w, in_h = self.inference_size
        ratio = min(in_w / float(w), in_h / float(h))
        if ratio >= 1.0:
            return source_fr
        size = (max(1, int(round(w * ratio))), max(1, int(round(h * ratio))))
        return cv2.resize(source_fr, size, interpolation=self.inference_interp)
    def read(self, include_source=False):
        with self.lock:
            if self._seq > self._last_read_seq:
                # 읽기 전에 덮어쓴 프레임은 최신 프레임 유지 정책으로 버려진 것입니다.
                if self._last_read_seq > 0:
                    skipped = self._seq - self._last_read_seq - 1
                    self._stats_dropped += skipped
                    self._stats_dropped_total += skipped
                self._last_read_seq = self._seq
                self._stats_reads += 1
            if include_source:
                return self.frame, self.fid, self.connected, self.source_frame
            return self.frame, self.fid, self.connected

    def _mask_pipeline_text(self, text):
        return re.sub(r"(?i)(rtsp://)([^/@\s]+)@", r"\1***@", str(text))

    def _short_external_output(self, text, limit=800):
        if isinstance(text, bytes):
            text = text.decode("utf-8", "replace")
        text = self._mask_pipeline_text(str(text or "").strip())
        text = re.sub(r"\s+", " ", text)
        if len(text) > limit:
            return text[:limit] + "..."
        return text

    def _ensure_clean_url(self, context):
        clean_url = sanitize_camera_url(self.url)
        if clean_url != self.url:
            logger.warning(
                f"[CAM:{self.ip}] {context} sanitized runtime stream URL: "
                f"{self._mask_pipeline_text(repr(self.url))} -> "
                f"{self._mask_pipeline_text(repr(clean_url))}"
            )
            self.url = clean_url
        return self.url

    def _drain_binary_log_pipe(self, pipe, line_buffer):
        try:
            for raw_line in iter(pipe.readline, b""):
                line = self._short_external_output(raw_line)
                if line:
                    line_buffer.append(line)
        except Exception:
            pass
        finally:
            try:
                pipe.close()
            except Exception:
                pass

    def _set_decode_pipeline(self, mode):
        """수신 경로가 (다시) 시작될 때: 경로 이름(통계 로그), 연결 횟수, 시작 시각(과속 PTS 변환 기준)."""
        self._decode_mode = mode
        self._decode_restarts += 1
        self._pipeline_started_mono = time.monotonic()

    def _open_capture(self):
        cap = cv2.VideoCapture()
        cap.open(self.url, cv2.CAP_FFMPEG, [
            cv2.CAP_PROP_HW_ACCELERATION, cv2.VIDEO_ACCELERATION_NONE,
            cv2.CAP_PROP_OPEN_TIMEOUT_MSEC, 5000,
            cv2.CAP_PROP_READ_TIMEOUT_MSEC, 5000,
        ])
        if cap.isOpened():
            self._set_decode_pipeline("opencv_ffmpeg_cpu")
        return cap

    def _should_use_ffmpeg_vaapi_pipe(self):
        backend = str(self.decode_cfg["backend"]).strip().lower()
        if backend in ("opencv", "cv2", "ffmpeg_opencv", "gstreamer", "gst", "gst_vaapi"):
            return False

        mode = str(self.decode_cfg["hw_acceleration"]).strip().lower()
        if mode in ("", "none", "off", "cpu", "false", "0"):
            return False

        if not sys.platform.startswith("linux"):
            return False

        hw_device = str(self.decode_cfg["hw_device"]).strip()
        if mode not in ("auto", "vaapi") or not hw_device or not os.path.exists(hw_device):
            return False

        return bool(shutil.which("ffmpeg") and shutil.which("ffprobe"))

    def _should_use_gstreamer_pipe(self):
        backend = str(self.decode_cfg["backend"]).strip().lower()
        if backend in ("opencv", "cv2", "ffmpeg_opencv", "ffmpeg", "ffmpeg_vaapi", "vaapi"):
            return False

        # 첫 프레임이 연속으로 안 나오면 5분 동안 GStreamer를 건너뜁니다.
        if time.time() < self._gst_skip_until:
            return False

        if backend not in ("auto", "gstreamer", "gst", "gst_vaapi"):
            return False

        if not sys.platform.startswith("linux"):
            return False

        gst_launch = shutil.which("gst-launch-1.0")
        gst_inspect = shutil.which("gst-inspect-1.0")
        if not gst_launch or not gst_inspect:
            return False

        return bool(shutil.which("ffprobe"))

    def _probe_stream_info(self):
        probe_url = self._ensure_clean_url("ffprobe")
        cmd = ["ffprobe", "-v", "error"]
        if probe_url.lower().startswith("rtsp://"):
            cmd.extend(["-rtsp_transport", "tcp", "-allowed_media_types", "video", "-stimeout", "5000000"])
        cmd.extend([
            "-select_streams", "v:0",
            "-show_entries", "stream=width,height,codec_name",
            "-of", "json",
            probe_url,
        ])

        try:
            result = subprocess.run(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=8,
                text=True
            )
            out = (result.stdout or "").strip()
            err = (result.stderr or "").strip()
        except Exception as e:
            if not self.running:
                return None
            logger.warning(f"[CAM:{self.ip}] ffprobe stream info failed: {e}")
            return None

        if result.returncode != 0:
            if result.returncode in (-signal.SIGINT, -signal.SIGTERM) or not self.running:
                # 프로그램을 끌 때(Ctrl+C 신호로 ffprobe가 같이 끝남, rc=-2)는 실패가 아니므로 경고하지 않고,
                # 다른 수신 방법으로 넘어가지 않게 표시합니다(_stopping).
                self._probe_stopped_by_signal = True
                logger.debug(f"[CAM:{self.ip}] ffprobe stopped rc={result.returncode}")
                return None
            logger.warning(
                f"[CAM:{self.ip}] ffprobe stream info failed: rc={result.returncode} "
                f"stderr={self._short_external_output(err)} stdout={self._short_external_output(out)}"
            )
            return None

        try:
            data = json.loads(out)
            streams = data.get("streams", [])
            if not streams:
                raise ValueError("no video stream")
            stream = streams[0]
            width, height = int(stream.get("width") or 0), int(stream.get("height") or 0)
            codec = str(stream.get("codec_name") or "").strip().lower()
            if width > 0 and height > 0:
                return width, height, codec
        except Exception as e:
            logger.warning(
                f"[CAM:{self.ip}] ffprobe stream info parse failed: {e} "
                f"stdout={self._short_external_output(out)} stderr={self._short_external_output(err)}"
            )

        logger.warning(
            f"[CAM:{self.ip}] ffprobe returned no usable video info: "
            f"stdout={self._short_external_output(out)} stderr={self._short_external_output(err)}"
        )
        return None

    def _probe_stream_shape(self):
        info = self._probe_stream_info()
        if info is None:
            return None
        width, height, _ = info
        return width, height

    def _scaled_output_shape(self, width, height):
        """디코더 출력(원본 프레임) 크기. 가로 source_max_width(기본 720) 이하로 비율 유지 축소하고 확대는 하지 않습니다.
        1280x720 출력은 30fps 카메라에서 VAAPI 다운로드가 실시간을 못 따라가 지연이 누적됩니다."""
        max_w = int(self.source_max_width)
        if width <= max_w:
            return width, height
        ratio = max_w / float(width)
        out_height = max(2, int(round((height * ratio) / 2.0) * 2))
        return max_w, out_height

    def _ffmpeg_keep_filter(self):
        """FFmpeg에서 초당 max_fps장만 남기는 select 필터(제한이 없으면 ""). 1/max_fps초 칸마다 첫 프레임 하나만 남겨
        버리기만 하고 원래 PTS는 그대로 둡니다. 15fps → 10장처럼 나눠떨어지지 않아도 초당 max_fps장이 남습니다."""
        if not self.max_fps:
            return ""
        rate = f"{float(self.max_fps):g}"
        return f"select=isnan(prev_selected_t)+gt(floor(t*{rate})\\,floor(prev_selected_t*{rate}))"

    def _gst_element_exists(self, element_name):
        try:
            subprocess.run(
                ["gst-inspect-1.0", element_name],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=3,
                check=True
            )
            return True
        except Exception:
            return False

    def _first_gst_element(self, candidates):
        for element_name in candidates:
            if self._gst_element_exists(element_name):
                return element_name
        return None

    def _select_gstreamer_decoder(self, codec):
        codec = str(codec or "").strip().lower()
        mode = str(self.decode_cfg["hw_acceleration"]).strip().lower()
        allow_hw = mode not in ("", "none", "off", "cpu", "false", "0")

        if codec in ("h264", "avc1"):
            depay, parser = "rtph264depay", "h264parse"
            # VA 플러그인(vah*)을 먼저 씁니다. 단말기(GStreamer 1.20)에서 vaapih*dec는 첫 프레임을 받지 못해 CPU로 넘어갔습니다.
            hw_candidates = ["vah264dec", "vaapih264dec"]
            cpu_candidates = ["avdec_h264", "openh264dec"]
        elif codec in ("hevc", "h265"):
            depay, parser = "rtph265depay", "h265parse"
            hw_candidates = ["vah265dec", "vaapih265dec"]
            cpu_candidates = ["avdec_h265"]
        else:
            return None

        decoder = None
        decoder_kind = "cpu"
        if allow_hw:
            decoder = self._first_gst_element(hw_candidates)
            decoder_kind = "vaapi" if decoder else "cpu"
        if decoder is None:
            decoder = self._first_gst_element(cpu_candidates)
        if decoder is None:
            return None

        return depay, parser, decoder, decoder_kind

    def _gstreamer_cmd(self, codec, out_w, out_h):
        """공통 GStreamer 수신 명령(모든 카메라 같은 순서). 이 코덱을 풀 디코더가 없으면 (None, None)."""
        decoder_info = self._select_gstreamer_decoder(codec)
        if decoder_info is None:
            return None, None
        depay, parser, decoder, decoder_kind = decoder_info
        latency_ms = int(self.decode_cfg["gstreamer_latency_ms"] or 50)
        protocols = str(self.decode_cfg["gstreamer_protocols"] or "tcp").strip().lower()

        cmd = [
            "gst-launch-1.0", "-q",
            "rtspsrc", f"location={self.url}", f"protocols={protocols}",
            f"latency={latency_ms}", "drop-on-latency=true", "tcp-timeout=3000000",
            "!", depay,
            "!", parser,
            "!", decoder
        ]
        # 1) 디코딩 직후 초당 max_fps장만 남깁니다. 버린 장은 크기 조절·변환을 하지 않습니다.
        #    drop-only·max-rate는 GStreamer 1.20에서 프레임 속도 정보가 없는 카메라(Hanwha, framerate 0/1)면
        #    assertion으로 죽어 고정 속도로 맞춥니다. 카메라가 이보다 느리면 같은 그림을 복제합니다.
        if self.max_fps:
            cmd.extend(["!", "videorate", "!", f"video/x-raw,framerate={max(1, int(round(float(self.max_fps))))}/1"])
        # 2) 크기 조절·NV12(CPU). vah264dec 출력을 vaapipostproc로 줄이면 1.20에서 0장이라 쓰지 않습니다.
        #    videoconvert는 디코더 출력을 파이썬이 읽기 좋은 촘촘한(Dense) NV12로 폅니다(스트라이드 찌그러짐 방지).
        cmd.extend([
            "!", "videoconvert",
            "!", "videoscale",
            "!", f"video/x-raw,format=NV12,width={out_w},height={out_h}"
        ])
        # 3) 1장짜리 대기 칸: 파이썬이 늦게 읽으면 다 만든 오래된 그림 한 장을 통째로 버립니다. 대기 칸이 없으면
        #    파이프에 막힌 동안 디코더·네트워크 수신까지 멈추고, 그 사이 패킷이 버려져 그림이 깨집니다.
        cmd.extend([
            "!", "queue", "max-size-buffers=1", "max-size-bytes=0", "max-size-time=0", "leaky=downstream",
            "!", "fdsink", "fd=1", "sync=false"
        ])
        return cmd, decoder_kind

    def _grow_pipe(self, pipe):
        """리눅스 파이프(기본 64KB)를 1MB로 키웁니다. 1920 프레임(약 3MB)을 약 48번이 아니라 3~4번에 읽어,
        읽을 때마다 파이썬 잠금(GIL)을 놓았다 다시 잡는 횟수를 줄입니다. 키우지 못하면(커널 상한 등) 그대로 둡니다."""
        if fcntl is None:
            return
        try:
            fcntl.fcntl(pipe.fileno(), getattr(fcntl, "F_SETPIPE_SZ", 1031), 1 << 20)
        except (OSError, ValueError, TypeError, AttributeError):
            pass

    @staticmethod
    def _read_frame_into(pipe, view):
        """프레임 한 장(view 크기)을 파이프에서 미리 잡아 둔 버퍼에 바로 채웁니다. 다 채우기 전에 끝나면(EOF) False."""
        size, got = len(view), 0
        while got < size:
            n = pipe.readinto(view[got:])
            if not n:
                return False
            got += n
        return True

    def _run_gstreamer_pipe(self):
        info = self._probe_stream_info()
        if info is None:
            return False

        in_w, in_h, codec = info
        out_w, out_h = self._scaled_output_shape(in_w, in_h)
        self.source_shape = (in_w, in_h)

        # 파이프 전송량 50% 감축 (BGR: 3 bytes -> NV12: 1.5 bytes)
        frame_size = out_w * out_h * 3 // 2
        cmd, _ = self._gstreamer_cmd(codec, out_w, out_h)
        if cmd is None:
            return False

        proc = None
        # GStreamer 오류 출력은 파이프가 차서 멈추지 않게 따로 계속 읽어 둡니다(최근 30줄).
        gst_stderr_lines = deque(maxlen=30)
        gst_stderr_thread = None
        first_frame_timer = None

        try:
            # bufsize=0: 파이썬 버퍼를 거치지 않고 아래에서 미리 잡아 둔 버퍼에 바로 읽습니다(_read_frame_into).
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    bufsize=0)
            if proc.stderr is not None:
                gst_stderr_thread = threading.Thread(target=self._drain_binary_log_pipe, args=(proc.stderr, gst_stderr_lines), daemon=True)
                gst_stderr_thread.start()
            if proc.stdout is None:
                return False
            self._grow_pipe(proc.stdout)

            self.connected = True
            self._set_decode_pipeline("gstreamer_pipe_nv12")
            self.last_t = time.time()
            first_frame_logged = False
            # 파이프는 떴는데 첫 프레임이 안 나오면 읽기가 계속 멈춰 있으므로,
            # 10초 안에 첫 프레임이 없으면 프로세스를 끝내고 실패로 돌려줍니다(→ VAAPI/OpenCV 대체).
            first_frame_seen, no_first_frame = threading.Event(), threading.Event()

            def _no_first_frame(p=proc):
                if not first_frame_seen.is_set():
                    no_first_frame.set()
                    try:
                        p.kill()
                    except Exception:
                        pass
            first_frame_timer = threading.Timer(10.0, _no_first_frame)
            first_frame_timer.daemon = True
            first_frame_timer.start()

            # 프레임 한 장 크기의 버퍼를 한 번만 잡고 매 프레임 다시 씁니다(BGR 변환 결과는 새 배열이라 덮어써도 됨).
            buf = bytearray(frame_size)
            view = memoryview(buf)
            yuv_img = np.frombuffer(buf, dtype=np.uint8).reshape((out_h * 3 // 2, out_w))
            while self.running:
                if time.time() - self.last_t > WATCHDOG_TIMEOUT:
                    break

                if not self._read_frame_into(proc.stdout, view):
                    break

                # NV12 → BGR 변환
                source_fr = cv2.cvtColor(yuv_img, cv2.COLOR_YUV2BGR_NV12)
                self._publish_frame(self._inference_frame(source_fr), source_fr)
                if not first_frame_logged:
                    first_frame_logged = True
                    first_frame_seen.set()
                    self._gst_no_frame_count = 0

            if not first_frame_logged:
                # 프레임을 하나도 못 받았으면 성공이 아니라 실패: 다음 방식(VAAPI/OpenCV)으로 넘어가게 함
                # 연속 2번이면 5분 동안 GStreamer를 건너뜁니다(_should_use_gstreamer_pipe).
                count = self._gst_no_frame_count + 1
                self._gst_no_frame_count = count
                if count >= 2:
                    self._gst_skip_until = time.time() + 300.0
                reason = "first_frame_timeout" if no_first_frame.is_set() else "no_frame_before_exit"
                if gst_stderr_thread is not None:
                    gst_stderr_thread.join(timeout=0.5)
                logger.warning(f"[CAM:{self.ip}] GStreamer에서 영상 프레임을 받지 못했습니다({reason}, 연속 {count}회). "
                               f"다른 수신 방식으로 넘어갑니다. GStreamer 출력: {' | '.join(list(gst_stderr_lines)[-2:]) or '-'}")
                return False
            return True
        except Exception as e:
            logger.warning(f"[CAM:{self.ip}] GStreamer pipe failed: {e}")
            return False
        finally:
            if first_frame_timer is not None:
                first_frame_timer.cancel()
            self.connected = False
            if proc is not None:
                try:
                    proc.terminate()
                    proc.wait(timeout=2)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass

            if gst_stderr_thread is not None:
                try:
                    gst_stderr_thread.join(timeout=0.2)
                except Exception:
                    pass

    def _run_ffmpeg_vaapi_pipe(self):
        """대체 경로 1: FFmpeg VAAPI 디코딩. 초당 max_fps장만 먼저 남기고(버리기만, 복제 없음) 남은 장만 크기를 줄입니다."""
        shape = self._probe_stream_shape()
        if shape is None:
            return False

        in_w, in_h = shape
        out_w, out_h = self._scaled_output_shape(in_w, in_h)
        self.source_shape = (in_w, in_h)
        frame_size = out_w * out_h * 3
        hw_device = str(self.decode_cfg["hw_device"]).strip()

        cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error"]
        if self.url.lower().startswith("rtsp://"):
            cmd.extend(["-rtsp_transport", "tcp", "-stimeout", "3000000", "-fflags", "nobuffer", "-flags", "low_delay"])
        cmd.extend(["-hwaccel", "vaapi", "-hwaccel_device", hw_device, "-i", self.url, "-an"])

        vf_chain = []
        keep = self._ffmpeg_keep_filter()
        if keep:
            vf_chain.append(keep)
        if (out_w, out_h) != (in_w, in_h):
            vf_chain.append(f"scale={out_w}:{out_h}")
        if vf_chain:
            cmd.extend(["-vf", ",".join(vf_chain)])

        # passthrough: 고른 프레임만 내보냅니다(빈 시간을 같은 프레임 복제로 채우지 않음).
        cmd.extend(["-vsync", "passthrough", "-pix_fmt", "bgr24", "-f", "rawvideo", "pipe:1"])

        proc = None
        try:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                    bufsize=0)
            if proc.stdout is None:
                return False
            self._grow_pipe(proc.stdout)

            self.connected = True
            self._set_decode_pipeline("ffmpeg_vaapi_pipe")
            self.last_t = time.time()

            buf = bytearray(frame_size)
            view = memoryview(buf)
            while self.running:
                if time.time() - self.last_t > WATCHDOG_TIMEOUT:
                    break

                if not self._read_frame_into(proc.stdout, view):
                    break

                # 버퍼는 다음 프레임에 다시 쓰므로 프레임은 복사해 넘깁니다.
                fr = np.frombuffer(buf, dtype=np.uint8).reshape((out_h, out_w, 3)).copy()
                self._publish_frame(self._inference_frame(fr), fr)

            return True
        except Exception as e:
            logger.warning(f"[CAM:{self.ip}] FFmpeg VAAPI pipe failed: {e}")
            return False
        finally:
            self.connected = False
            if proc is not None:
                try:
                    proc.terminate()
                    proc.wait(timeout=2)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass

    def _stopping(self):
        """프로그램을 끄는 중인지(running False, 또는 종료 신호로 ffprobe가 끝남). 끄는 중에는 수신 경로가 끝나도
        경고하지 않고 다른 수신 방법(FFmpeg·OpenCV)으로 넘어가지 않습니다."""
        stopped = self._probe_stopped_by_signal
        self._probe_stopped_by_signal = False
        return stopped or not self.running

    def _run(self):
        while self.running:
            if self._should_use_gstreamer_pipe():
                used_gstreamer_pipe = self._run_gstreamer_pipe()
                if used_gstreamer_pipe:
                    continue
                if self._stopping():
                    time.sleep(0.2)
                    continue
                if not self.decode_cfg["fallback_to_cpu"]:
                    time.sleep(5)
                    continue
                logger.warning(f"[CAM:{self.ip}] GStreamer pipe unavailable; trying FFmpeg/OpenCV fallback")

            if self._should_use_ffmpeg_vaapi_pipe():
                used_vaapi_pipe = self._run_ffmpeg_vaapi_pipe()
                if used_vaapi_pipe:
                    continue
                if self._stopping():
                    time.sleep(0.2)
                    continue
                if not self.decode_cfg["fallback_to_cpu"]:
                    time.sleep(5)
                    continue
                logger.warning(f"[CAM:{self.ip}] VAAPI pipe unavailable; trying OpenCV FFmpeg reader")

            if self._stopping():
                continue
            self._run_opencv()

    def _run_opencv(self):
        """마지막 대체 경로: OpenCV(FFmpeg, CPU 디코딩). 프레임은 모두 디코딩(grab)하지만, 초당 max_fps장만
        BGR로 꺼내(retrieve) 줄인 뒤 넘깁니다(나머지는 BGR 변환·축소 없이 버림)."""
        cap = self._open_capture()
        if not cap.isOpened():
            logger.error(f" [CAM:{self.ip}] RTSP 연결 실패. 5초 후 재시도합니다.")
            time.sleep(5)
            return

        self.connected = True
        logger.info(f"[CAM:{self.ip}] 카메라 스트림 연결 성공.")
        self.last_t = time.time()
        last_slot = None

        try:
            while self.running and cap.isOpened():
                if time.time() - self.last_t > WATCHDOG_TIMEOUT:
                    logger.error(f" [CAM:{self.ip}] 카메라 수신 타임아웃({WATCHDOG_TIMEOUT}s). 재연결을 시도합니다.")
                    break

                if not cap.grab():
                    break
                if self.max_fps:
                    # 1/max_fps초 칸마다 첫 프레임 하나만 꺼냅니다.
                    slot = int(time.monotonic() * float(self.max_fps))
                    if slot == last_slot:
                        continue
                    last_slot = slot
                ret, fr = cap.retrieve()
                if not ret or fr is None:
                    continue

                disp_w, disp_h = self._scaled_output_shape(fr.shape[1], fr.shape[0])
                if (disp_w, disp_h) != (fr.shape[1], fr.shape[0]):
                    fr = cv2.resize(fr, (disp_w, disp_h), interpolation=cv2.INTER_AREA)
                pts = None
                if self._OPENCV_PTS:
                    pos_msec = cap.get(cv2.CAP_PROP_POS_MSEC)
                    pts = pos_msec / 1000.0 if pos_msec and pos_msec > 0 else None
                self._publish_frame(self._inference_frame(fr), fr, pts=pts)
        finally:
            self.connected = False
            try: cap.release()
            except Exception as e: logger.error(f"카메라 리소스 해제 중 예외: {e}")


class SpeedFrameReader(FrameReader):
    """과속 카메라 전용 수신기(SpeedingDetector.stream_reader). 공통 수신기 FrameReader를 물려받아 과속에 필요한 것만 더합니다.

    - FFmpeg 파이프 수신(VAAPI 또는 CPU, TCP, 첫 키프레임부터, low_delay)으로 프레임마다 PTS를 받습니다.
    - 프레임마다 PTS·드롭 정보(get_frame_meta), PTS↔PC 시각 변환(pts_at, camera_time_of): 레이더 시각 맞춤
    - 원본 링버퍼(번호판용), PTS 지연이 커지면 재접속, 수신 통계 로그
    FFmpeg가 안 되면 공통 수신기의 GStreamer → OpenCV 경로로 받습니다(이때는 PTS·링버퍼 없음).
    """
    _SHOWINFO_RE = re.compile(r"Parsed_showinfo.*?\bn:\s*(\d+)\s+pts:\s*(-?\d+)\s+pts_time:\s*(-?[\d.]+).*?\biskey:(\d)")
    _HEVC_PARAM_SET_RE = re.compile(r"VPS \d+ does not exist|PPS id out of range|Error parsing NAL unit|Invalid data found when processing input")
    _VAAPI_FAIL_RE = re.compile(r"(?i)vaapi|hwaccel|hardware device|Device creation failed|Failed to (initialise|create|map|transfer)|scale_vaapi|hwdownload")
    _OPENCV_PTS = True

    def __init__(self, url, ip, max_fps=None, source_max_width=720, inference_size=None):
        # 과속은 레이더 연결에 모든 프레임의 PTS가 필요해 보통 max_fps=None입니다(SpeedingDetector.stream_all_frames).
        super().__init__(url, ip, max_fps=max_fps, source_max_width=source_max_width,
                         inference_size=inference_size or (640, 640), start=False)
        fullres_cfg = SYS_CFG["fullres_capture"]
        self.packet_ring = PacketRing(ip, fullres_cfg) if fullres_cfg["enabled"] else None
        self._ring_gen_dir = None
        self._pts_window = deque(maxlen=PTS_SMOOTH_WINDOW)
        self._pts_offset_min = None
        self._vaapi_disabled_reason = None

        threading.Thread(target=self._run, daemon=True).start()
    def _set_decode_pipeline(self, mode):
        super()._set_decode_pipeline(mode)
        with self.lock:
            self._pts_window.clear()
            self._pts_offset_min = None
    def _smooth_pts(self, seq, pts):
        """수 프레임 구간의 PTS로 등간격 직선을 맞춰 흔들림을 평균한 PTS와 프레임 간격을 돌려줍니다."""
        window = self._pts_window
        if window and (pts <= window[-1][1] or pts - window[-1][1] > 5.0):
            # 카메라 PTS 역행/점프(재시작, 랩어라운드)는 새 구간으로 봅니다.
            window.clear()
            self._pts_offset_min = None
        window.append((seq, pts))
        if len(window) < 2:
            return pts, None
        (s0, p0), (s1, p1) = window[0], window[-1]
        interval = (p1 - p0) / float(s1 - s0)
        smoothed = sum(p + (seq - s) * interval for s, p in window) / len(window)
        return smoothed, interval
    def _pts_meta(self, pts, recv_mono):
        """프레임 PTS·평활 PTS·간격·누적 지연과 이 프레임 원본이 든 링버퍼 디렉터리(같은 ffmpeg 실행 = 같은 PTS 기준).
        _publish_frame이 잠금 안에서 부릅니다."""
        pts_smoothed, interval, pts_lag = None, None, None
        if pts is not None:
            pts_smoothed, interval = self._smooth_pts(self._seq, pts)
            # 수신 시각과 PTS의 차이가 처음보다 커지면 그만큼 지연이 누적된 것입니다.
            offset = recv_mono - pts
            if self._pts_offset_min is None or offset < self._pts_offset_min:
                self._pts_offset_min = offset
            pts_lag = offset - self._pts_offset_min
        return {"pts": pts, "pts_smoothed": pts_smoothed, "frame_interval": interval, "pts_lag": pts_lag,
                "ring_dir": str(self._ring_gen_dir) if self._ring_gen_dir else None}
    def pts_at(self, t_mono):
        """PC monotonic 시각에 촬영돼 도착했을 프레임의 PTS와 그 링버퍼 디렉터리. 변환할 수 없으면 (None, None).
        _pts_offset_min = min(수신 시각 - PTS)는 지연이 가장 적었던 프레임 기준의 오프셋입니다."""
        with self.lock:
            if self._pts_offset_min is None or t_mono < self._pipeline_started_mono:
                return None, None
            return float(t_mono - self._pts_offset_min), (str(self._ring_gen_dir) if self._ring_gen_dir else None)
    def camera_time_of(self, pts):
        """프레임 PTS를 PC monotonic 기준 시각으로 바꿉니다(pts_at의 역변환)."""
        with self.lock:
            if pts is None or self._pts_offset_min is None:
                return None
            return float(pts + self._pts_offset_min)
    def _should_use_ffmpeg_pipe(self):
        # 과속 카메라는 PTS·원본 링버퍼가 FFmpeg 파이프에서만 나오므로 전역 backend와 상관없이 FFmpeg를 먼저 씁니다.
        # 다른 카메라는 공통 수신기 FrameReader가 backend를 그대로 따릅니다.
        return bool(shutil.which("ffmpeg") and shutil.which("ffprobe"))
    def _ffmpeg_vaapi_enabled(self):
        if self._vaapi_disabled_reason is not None:
            return False
        mode = str(self.decode_cfg["hw_acceleration"]).strip().lower()
        if mode not in ("auto", "vaapi") or not sys.platform.startswith("linux"):
            return False
        hw_device = str(self.decode_cfg["hw_device"]).strip()
        return bool(hw_device) and os.path.exists(hw_device)
    def _should_use_gstreamer_pipe(self):
        backend = str(self.decode_cfg["backend"]).strip().lower()
        if backend in ("opencv", "cv2", "ffmpeg_opencv"):
            return False

        if backend not in ("auto", "gstreamer", "gst", "gst_vaapi", "ffmpeg", "ffmpeg_vaapi", "vaapi"):
            return False

        if not sys.platform.startswith("linux"):
            return False

        gst_launch = shutil.which("gst-launch-1.0")
        gst_inspect = shutil.which("gst-inspect-1.0")
        if not gst_launch or not gst_inspect:
            return False

        return bool(shutil.which("ffprobe"))
    def _build_ffmpeg_cmd(self, in_w, in_h, out_w, out_h, use_vaapi, ring_dir=None):
        hw_device = str(self.decode_cfg["hw_device"]).strip()
        # -nostdin: 서비스가 `yes n | python3 ...`으로 실행되므로 stdin을 ffmpeg가 가져가지 않게 합니다.
        cmd = ["ffmpeg", "-hide_banner", "-nostdin", "-nostats", "-loglevel", "info"]
        if self.url.lower().startswith("rtsp://"):
            cmd.extend([
                "-rtsp_transport", "tcp",
                "-allowed_media_types", "video",  # 카메라 메타데이터(Data) 트랙 제외
                "-stimeout", "5000000",           # FFmpeg 4.4 기준. 5.x 이상은 -timeout
                "-fflags", "nobuffer",
            ])
        if use_vaapi:
            # low_delay는 SW 디코더의 프레임 스레딩을 꺼서 5MP H.265가 실시간을 못 따라가므로 VAAPI에만 씁니다.
            cmd.extend(["-flags", "low_delay",
                        "-hwaccel", "vaapi", "-hwaccel_device", hw_device, "-hwaccel_output_format", "vaapi"])
        cmd.extend(["-i", self.url, "-an"])

        # max_fps가 있으면 디코딩 직후 초당 max_fps장만 남깁니다(_ffmpeg_keep_filter, 버리기만 함).
        # select는 원래 PTS를 그대로 두므로 아래 showinfo PTS와 출력 프레임의 1:1 대응이 유지됩니다.
        keep = self._ffmpeg_keep_filter()
        keep = keep + "," if keep else ""
        if use_vaapi:
            # GPU에서 추론 크기로 축소한 뒤 NV12로 내려받아 파이프 전송량과 CPU 사용을 줄입니다.
            vf = keep + f"scale_vaapi=w={out_w}:h={out_h}:format=nv12,hwdownload,format=nv12"
        elif (out_w, out_h) != (in_w, in_h):
            vf = keep + f"scale={out_w}:{out_h},format=nv12"
        else:
            vf = keep + "format=nv12"
        # showinfo가 프레임마다 PTS를 stderr에 남기므로 n번째 출력 프레임과 1:1로 맞춥니다.
        # fps 필터/프레임 복제를 쓰지 않고(passthrough) 모든 프레임의 원래 PTS를 유지합니다.
        cmd.extend(["-vf", vf + "," + showinfo_filter(), "-vsync", "passthrough",
                    "-f", "rawvideo", "-pix_fmt", "nv12", "pipe:1"])
        if ring_dir is not None:
            # 같은 RTSP 입력의 원본 패킷을 재인코딩 없이 링버퍼로 씁니다(두 번째 출력).
            cmd.extend(self.packet_ring.segment_args(ring_dir))
        return cmd
    def _drain_ffmpeg_stderr(self, pipe, frame_info, cond, state, error_lines):
        """showinfo PTS를 프레임 순번별로 모으고, HEVC 파라미터셋 경고를 시작/운영 중으로 나눠 집계합니다."""
        try:
            for raw_line in iter(pipe.readline, b""):
                line = raw_line.decode("utf-8", "replace").strip()
                if not line:
                    continue
                m = self._SHOWINFO_RE.search(line)
                if m:
                    with cond:
                        frame_info[int(m.group(1))] = (showinfo_seconds(m.group(2), m.group(3), state.get("time_base")),
                                                       m.group(4) == "1")
                        cond.notify_all()
                    continue
                if "Parsed_showinfo" in line:
                    state["time_base"] = showinfo_time_base(line) or state.get("time_base")
                    continue
                if self._HEVC_PARAM_SET_RE.search(line):
                    if state["frames"] == 0:
                        # 첫 IDR 전 경고는 sprop-vps 누락에 따른 예상 동작입니다.
                        self._stream_warn_startup += 1
                    else:
                        self._stream_warn_runtime += 1
                        now = time.monotonic()
                        if now - state["last_runtime_warn_log"] >= 10.0:
                            state["last_runtime_warn_log"] = now
                            logger.warning(
                                f"[CAM:{self.ip}] 첫 키프레임 이후 HEVC 디코딩 경고 "
                                f"(누적 {self._stream_warn_runtime}회): {self._short_external_output(line, 200)}"
                            )
                    continue
                if state["use_vaapi"] and self._VAAPI_FAIL_RE.search(line) and re.search(r"(?i)error|fail|cannot|unable|invalid", line):
                    # iHD 드라이버의 "Failed to query surface attributes"는 무해한 경고입니다.
                    if "query surface attributes" not in line:
                        state["vaapi_error"] = self._short_external_output(line, 300)
                if re.search(r"(?i)error|fail|refused|timed out|unauthorized|not found", line):
                    error_lines.append(self._short_external_output(line, 300))
        except Exception:
            pass
        finally:
            try:
                pipe.close()
            except Exception:
                pass
    def _run_ffmpeg_pipe(self):
        shape = self._probe_stream_shape()
        if shape is None:
            return False

        in_w, in_h = shape
        out_w, out_h = self._scaled_output_shape(in_w, in_h)
        frame_size = out_w * out_h * 3 // 2
        use_vaapi = self._ffmpeg_vaapi_enabled()
        self.source_shape = (in_w, in_h)
        ring_dir = None
        if self.packet_ring is not None:
            try:
                ring_dir = self.packet_ring.new_generation()
            except Exception as e:
                logger.warning(f"[CAM:{self.ip}] 원본 링버퍼 디렉터리 준비 실패 → 이번 연결은 링버퍼 없이 진행합니다: {e}")
        cmd = self._build_ffmpeg_cmd(in_w, in_h, out_w, out_h, use_vaapi, ring_dir=ring_dir)
        self._ring_gen_dir = ring_dir
        max_lag_sec = max(1.0, float(self.decode_cfg["max_pts_lag_sec"]))
        frame_info = {}
        cond = threading.Condition()
        state = {"frames": 0, "use_vaapi": use_vaapi, "vaapi_error": None, "last_runtime_warn_log": 0.0}
        error_lines = deque(maxlen=20)
        proc = None
        stderr_thread = None
        try:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    bufsize=frame_size * 2)
            stderr_thread = threading.Thread(
                target=self._drain_ffmpeg_stderr, args=(proc.stderr, frame_info, cond, state, error_lines), daemon=True
            )
            stderr_thread.start()

            self.connected = True
            mode = "ffmpeg_vaapi_pipe" if use_vaapi else "ffmpeg_cpu_pipe"
            self._set_decode_pipeline(mode)
            self.last_t = time.time()

            while self.running:
                if time.time() - self.last_t > WATCHDOG_TIMEOUT:
                    break

                raw = proc.stdout.read(frame_size)
                if len(raw) != frame_size:
                    break

                index = state["frames"]
                with cond:
                    cond.wait_for(lambda: index in frame_info or proc.poll() is not None, timeout=0.2)
                    pts, is_key = frame_info.pop(index, (None, None))
                    for stale in [k for k in frame_info if k < index]:
                        del frame_info[stale]
                state["frames"] += 1

                yuv_img = np.frombuffer(raw, dtype=np.uint8).reshape((out_h * 3 // 2, out_w))
                source_fr = cv2.cvtColor(yuv_img, cv2.COLOR_YUV2BGR_NV12)
                self._publish_frame(self._inference_frame(source_fr), source_fr, pts=pts, is_key=is_key)

                lag = (self.frame_meta or {}).get("pts_lag")
                if lag is not None and lag > max_lag_sec:
                    # 디코딩이 실시간을 못 따라가면(주로 SW 폴백) 재접속해 지연 누적을 끊습니다.
                    logger.warning(f"[CAM:{self.ip}] 수신 지연 {lag:.1f}s 누적 ({mode}) → 재접속합니다.")
                    break

            if state["frames"] == 0 and use_vaapi and state["vaapi_error"] and self.running:
                # VAAPI 초기화 실패: 같은 FFmpeg 경로의 SW 디코딩으로 전환합니다.
                self._vaapi_disabled_reason = state["vaapi_error"]
                logger.warning(
                    f"[CAM:{self.ip}] VAAPI 디코딩 초기화 실패 → FFmpeg SW 디코딩으로 폴백합니다. "
                    f"reason={self._vaapi_disabled_reason}"
                )
                return True
            if state["frames"] == 0 and error_lines:
                logger.warning(f"[CAM:{self.ip}] FFmpeg 수신 실패: {' | '.join(error_lines)}")
            return state["frames"] > 0
        except Exception as e:
            logger.warning(f"[CAM:{self.ip}] FFmpeg pipe failed: {e}")
            return False
        finally:
            self.connected = False
            self._ring_gen_dir = None
            if proc is not None:
                # stdout을 먼저 닫아야 파이프 쓰기에 막힌 ffmpeg가 SIGTERM에 바로 종료됩니다.
                try:
                    proc.stdout.close()
                except Exception:
                    pass
                try:
                    proc.terminate()
                    proc.wait(timeout=2)
                except Exception:
                    try:
                        proc.kill()
                        proc.wait(timeout=2)
                    except Exception:
                        pass
            if stderr_thread is not None:
                stderr_thread.join(timeout=0.5)
    def _run(self):
        while self.running:
            # FFmpeg VAAPI 파이프가 기본입니다. 실측: 2880x1620 H.265 30fps 실시간, 프레임별 PTS 제공.
            if self._should_use_ffmpeg_pipe():
                used_ffmpeg_pipe = self._run_ffmpeg_pipe()
                if used_ffmpeg_pipe:
                    continue
                if self._stopping():
                    time.sleep(0.2)
                    continue
                if not self.decode_cfg["fallback_to_cpu"]:
                    time.sleep(5)
                    continue
                logger.warning(f"[CAM:{self.ip}] FFmpeg pipe unavailable; trying GStreamer/OpenCV fallback")

            # 공통 수신기의 GStreamer 경로(PTS 없음)
            if self._should_use_gstreamer_pipe():
                used_gstreamer_pipe = self._run_gstreamer_pipe()
                if used_gstreamer_pipe:
                    continue
                if self._stopping():
                    time.sleep(0.2)
                    continue
                if not self.decode_cfg["fallback_to_cpu"]:
                    time.sleep(5)
                    continue
                logger.warning(f"[CAM:{self.ip}] GStreamer pipe unavailable; trying FFmpeg/OpenCV fallback")

            if self._stopping():
                continue
            self._run_opencv()


class FramePacer:
    """AI 처리 간격 맞추기(초당 target_fps번 이하, CameraWorker).

    직전 처리 뒤 1/target_fps초가 안 돼 도착한 프레임을 버리면, 도착 간격이 조금만 흔들려도 10장 중 3~4장이
    버려집니다. 그래서 버리지 않고 처리할 시각까지 기다렸다가 그때의 최신 프레임을 처리합니다.
    늦게 온 만큼은 다음 한 번에서만 당겨 써서 평균은 target_fps를 넘지 않습니다."""

    def __init__(self):
        self.next_due = None

    def delay(self, now):
        """지금 처리하려면 기다려야 할 초(0이면 바로 처리)."""
        return 0.0 if self.next_due is None else max(0.0, self.next_due - now)

    def processed(self, now, interval):
        """처리를 시작했다고 기록합니다. 다음 처리 시각 = max(예정 시각, 지금 - 간격) + 간격."""
        start = now if self.next_due is None else max(self.next_due, now - interval)
        self.next_due = start + interval


class Camera:
    # 과속 차량을 판정 뒤 레이더로 따라갈 때: 레이더가 이만큼(초) 놓치면 놓친 것으로 봅니다(재검출 redetect_guard_sec
    # 3초를 기다림).
    PLR_FOLLOW_LOST_SEC = 3.5
    PLR_FOLLOW_BOX_LOST_SEC = 0.7     # 레이더가 끝난 뒤, 그 차 박스가 이만큼(초) 안 보이면 따라가기 끝
    PLR_FOLLOW_REATTACH_SEC = 0.3     # 따라가던 박스가 이만큼 안 보이면 레이더 위치로 다시 붙을 박스를 찾음
    # 따라가는 최대 시간(초). 기어오는 차도 화면 밖으로 나갈 때까지 따라갑니다(원본 구간 상한 PLR_WINDOW_MAX_SEC와 같음).
    # 판정 전 박스도 이만큼 앞까지 씁니다.
    PLR_FOLLOW_MAX_SEC = 30.0
    # 알람 낸 객체 기록(alerted)은 이 시간(초) 동안 이벤트 후보가 되지 않은 객체만 지웁니다. 추적기 ID는 새 번호로만 주므로
    # 지운 ID가 다시 오지 않고, 화면에 남아 계속 후보인 객체는 지우지 않아 같은 객체에 알람이 두 번 나지 않습니다.
    ALERTED_KEEP_SEC = 600.0

    def __init__(self, ip, conf, det_main_v2, det_face, det_plate, cam_id,
                 det_topdown=None, radar_provider=None):
        self.ip = ip
        self.camera_key = ip
        self.conf = conf
        self.cam_id = cam_id
        self.events = conf.get('events', [])
        # 설정 반영(cameras.json 다시 읽기, 헬스체크 ROI)이 처리 중인 프레임과 겹치지 않게 잠급니다.
        self.lock = threading.RLock()
        self.receiver_event_status = dict(conf.get('receiver_event_status') or {})
        RECEIVER_EVENT_STATUS_BY_CAM[str(self.cam_id)] = self.receiver_event_status
        RECEIVER_OFF_HOURS_BY_CAM[str(self.cam_id)] = parse_receiver_off_hours(conf, f"CAM:{cam_id}({ip})")
        SITE_SOUND_BY_CAM[str(self.cam_id)] = site_sound_conf(conf)
        SITE_SOUND_EVENT_BY_CAM[str(self.cam_id)] = site_sound_event_conf(conf)
        # 과속 이벤트는 실제 레이더(MSE)를 수신합니다. 수신 워커는 모든 카메라가 함께 쓰고(MseRadarHub),
        # 카메라마다 cameras.json의 radar_client_id 레이더를 씁니다(없으면 routing_table의 첫 레이더).
        self.radar_provider = radar_provider
        if self.radar_provider is None and SPEEDING_EVENT in self.events:
            self.radar_provider = MseRadarHub.shared().input(conf.get('radar_client_id'))

        # 과속은 메인 모델 V2(speeding.dxnn: 승용차·트럭·컨테이너·리치스태커·야드트럭), Backreach·YT는 topdown을 씁니다.
        # 추론은 메인 루프(run_camera_inference)에서 하고, 여기서는 수신기 크기를 정하는 데만 씁니다.
        self.det_main_v2 = det_main_v2
        self.det_face = det_face
        self.det_plate = det_plate
        # Backreach 감시 ON·OFF(스프레더, BackreachSpreaderGate). Backreach가 설정된 카메라만 있습니다.
        self.backreach_gate = None
        self._last_backreach_state = None

        # 추적기는 이벤트가 아니라 카메라 한 대 × 모델(검출 묶음)마다 하나입니다. 같은 모델을 쓰는 이벤트는 추적기를 같이 써서
        # 같은 물체가 이벤트마다 다른 번호를 받지 않습니다. 추적 방식이 달라야 하는 이벤트만 자기 추적기를 둡니다(과속 trk_speed).
        self.trk_main = SimpleTracker()
        # 과속 탐지 전용 추적기(같은 검출을 받음). 과속은 레이더 점을 박스에 붙이고 판정 구간 동안 다수결하므로,
        # ID가 바뀌지 않는 MotionTracker가 필요합니다.
        self.trk_speed = MotionTracker()
        # topdown 추적기. topdown을 쓰는 이벤트(Backreach·YT)가 같이 씁니다.
        self.trk_topdown = SimpleTracker()

        # 영상 수신기는 이벤트들의 수신 이름표(stream_spec)를 모아 카메라마다 하나 만듭니다(_reader_spec).
        # 추론용 프레임은 이 카메라 모델 중 가장 큰 입력 크기 안으로 줄이고, 원본 프레임도 함께 받습니다.
        self._reader_inference_size = None
        input_sizes = [(int(d.input_width), int(d.input_height))
                       for d in (det_main_v2, det_topdown)
                       if d is not None and getattr(d, 'input_width', None) and getattr(d, 'input_height', None)]
        if input_sizes:
            # 여러 모델 중 가장 큰 입력에 맞춰 축소합니다(작은 모델은 letter_box에서 한 번 더 줄입니다).
            self._reader_inference_size = (max(w for w, _ in input_sizes), max(h for _, h in input_sizes))
        self.reader = self._make_reader()
        self.recorder = VideoRecorder(ip)
        self.current_frame_meta = None
        self.speed_track_hist = {}                 # 과속: 움직이는 차량 판정 이력(moving_tracks)
        self.assoc_votes = deque(maxlen=4000)      # 과속: (카메라 시각, 레이더 id, 박스 tid, 박스 클래스) 프레임별 연결 → 이벤트 차량 다수결
        # 과속: (카메라 시각, 레이더 id, 박스 tid, 박스 클래스, 그 박스의 가장 느린 점보다 빠른 정도 km/h).
        # 레이더 점이 둘 이상 걸린 박스(붙은 점 + 옆 점)의 점마다 적습니다.
        self.assoc_shared = deque(maxlen=4000)
        # 과속: (카메라 시각, 레이더 id, 레이더 점 거리 ÷ 그 점이 붙은 박스의 지면 거리). 허상 거르기(box_range_ratio)
        self.assoc_range = deque(maxlen=4000)
        # 과속: (카메라 시각, 레이더 id, 같은 방향으로 더 가까운 가장 느린 점보다 빠른 정도 km/h, 그 점 id, 그 점 속도).
        # 허상 거르기(nearer_slower_frames)
        self.assoc_nearer = deque(maxlen=4000)
        self.radar_range_hist = {}                 # 과속: 레이더 id -> deque[(레이더 도착 시각, 거리 m)] 다가오는 속도(radar_approach_kmh)
        self.track_boxes = {}                      # 과속: tid -> deque[[pts, 박스]] 번호판 촬영 시점 고르기용
        self.plr_follow = {}                       # 과속: event_id -> 판정 후 차량 박스를 따라가며 원본 추출 대기
        self._radar_zone_key = None                # 과속: 레이더 판정 구역으로 넘긴 (ROI, 보정값) — 바뀔 때만 다시 계산
        self._last_logic_seq = None
        self.radar_display = None
        self.radar_log = None                      # 과속: 이 프레임 레이더 점(분석용 .infer.jsonl "radar")

        self.alerted = {}           # tid -> 이 객체로 이미 알람을 낸 이벤트(같은 객체에 같은 이벤트를 다시 내지 않음,
                                    # alarm_once_per_object가 False인 이벤트는 쿨다운마다 다시 냄)
        self._alerted_seen = {}     # tid -> 마지막으로 이벤트 후보가 된 시각. ALERTED_KEEP_SEC 지나면 alerted에서 지웁니다.
        self._alerted_pruned_t = 0.0
        self.last_evt_t = {}
        self.visual_alarms = {}
        self._suppress_logged = {}  # (이벤트, tid) -> 마지막으로 남긴 억제 이유. EVENT SUPPRESSED를 객체마다 한 번만 남깁니다.
        # Backreach 추론 줄이기(감시 OFF인 동안, backreach_inference_due): 마지막 추론 시각과 그 결과, 최근 추론 시각들
        self._last_backreach_infer = None
        self.last_topdown_res = None
        self._backreach_infer_times = deque(maxlen=30)

        self.fps_queue = deque(maxlen=30)
        self.current_fps = 0.0

        self._load_roi_conf(conf)
        self._rebuild_handlers()
        self._attach_backreach_gate()

    def _rebuild_handlers(self):
        self.handlers = {}

        for ename in self.events:
            if ename in EVENT_REGISTRY:
                # 카메라별 event_config가 있으면 공통 설정 위에 덮어씁니다(예: Backreach 카메라별 cooldown).
                config = deep_merge_dict(
                    SYS_CFG["event_config"].get(ename, {}),
                    (self.conf.get("event_config") or {}).get(ename, {}),
                )
                self.handlers[ename] = EVENT_REGISTRY[ename](config, self.roi_poly, self.roi_lines)
        # YT 두 이벤트는 카메라의 양하 감시 상태 하나를 같이 봅니다. 둘 중 하나만 켜도 감시 상태는 돌고,
        # 판단 설정은 헤드압착(yt_head_crush) 설정을 우선합니다(사람 진입만 켜면 그 설정).
        yt_handlers = [self.handlers[name] for name in YT_EVENTS if name in self.handlers]
        self.yt_monitor = YTDischargeMonitor(yt_handlers[0].config, f"CAM:{self.cam_id}({self.ip})") \
            if yt_handlers else None

    def update_config(self, new_conf):
        with self.lock:
            send_keys = ("receiver_event_status", "receiver_event_off_hours", "speaker_enable", "ip_speaker", "sound", "sound_by_event")
            old_base = {k: v for k, v in (self.conf or {}).items() if k not in send_keys}
            new_base = {k: v for k, v in (new_conf or {}).items() if k not in send_keys}
            self.receiver_event_status = dict(new_conf.get("receiver_event_status") or {})
            RECEIVER_EVENT_STATUS_BY_CAM[str(self.cam_id)] = self.receiver_event_status
            RECEIVER_OFF_HOURS_BY_CAM[str(self.cam_id)] = parse_receiver_off_hours(new_conf, f"CAM:{self.cam_id}({self.ip})")
            SITE_SOUND_BY_CAM[str(self.cam_id)] = site_sound_conf(new_conf)
            SITE_SOUND_EVENT_BY_CAM[str(self.cam_id)] = site_sound_event_conf(new_conf)
            if old_base == new_base:
                # 관제 전송 켜짐·꺼짐과 꺼짐 시간대(receiver_event_status, receiver_event_off_hours), 현장 스피커 방송
                # (speaker_enable, ip_speaker, sound)만 바뀌었으면 추적 ID, 처리한 객체, 쿨다운을 그대로 둡니다.
                self.conf = new_conf
                return

            old_events = list(self.events)
            self.conf = new_conf
            self.events = new_conf.get('events', [])
            reader_cls, max_fps, max_width = self._reader_spec()
            if (type(self.reader) is not reader_cls or self.reader.max_fps != max_fps
                    or self.reader.source_max_width != max_width):
                # 이벤트가 바뀌어 수신 방식(수신기 종류, 초당 장수, 원본 폭)이 달라지면 수신기를 다시 만듭니다.
                # 예: 카메라에 과속이 더해지면 과속 수신기(SpeedFrameReader)로 모든 프레임을 받습니다.
                self.reader.running = False
                self.reader = self._make_reader()
                logger.info(f"[CAM:{self.ip}] 수신기 교체 → {type(self.reader).__name__} "
                            f"max_fps={self.reader.max_fps or '-'} width={self.reader.source_max_width}")
            # 핫 리로드된 이벤트와 이벤트 전용 기본 레이더의 수명을 함께 맞춥니다.
            if SPEEDING_EVENT in self.events:
                radar = MseRadarHub.shared().input(new_conf.get('radar_client_id'))
                if self.radar_provider is None or (isinstance(self.radar_provider, MseRadarInput)
                                                   and self.radar_provider is not radar):
                    self.radar_provider = radar
            else:
                self.radar_provider = None
            self._load_roi_conf(new_conf)
            self._rebuild_handlers()
            self._attach_backreach_gate()

            logger.info(
                f" [CAM:{self.ip}] 무중단 설정 리로드 완료: "
                f"{old_events} -> {self.events}"
            )

    def _load_roi_conf(self, conf):
        """설정의 정규화 ROI를 읽고, 픽셀 ROI는 비워 두어 다음 프레임 크기로 다시 계산하게 합니다(_ensure_roi)."""
        self.roi_poly_norm = conf.get('roi_poly_norm', [])
        self.roi_lines_norm = conf.get('roi_lines_norm', [])
        self.roi_poly = []
        self.roi_lines = []
        self.roi_frame_shape = None

    def _ensure_roi(self, frame):
        """프레임 크기에 맞춰 정규화 ROI를 픽셀 좌표로 바꾸고 이벤트에 넣습니다."""
        if frame is None or self.roi_frame_shape == frame.shape[:2]:
            return
        h, w = frame.shape[:2]
        self.roi_poly = denormalize_roi_points(self.roi_poly_norm, w, h) if self.roi_poly_norm else []
        self.roi_lines = denormalize_roi_points(self.roi_lines_norm, w, h) if self.roi_lines_norm else []
        self.roi_frame_shape = frame.shape[:2]
        self._inject_roi_to_handlers(self.roi_poly, self.roi_lines)

    def _inject_roi_to_handlers(self, roi_poly, roi_lines):
        for handler in self.handlers.values():
            if roi_poly and len(roi_poly) >= 3:
                handler.roi_poly = np.array(roi_poly, dtype=np.int32)
            else:
                handler.roi_poly = np.empty((0, 2), dtype=np.int32)
            handler.roi_lines = roi_lines or []

    # ------------------------------------------------------------------
    # Backreach 감시 ON·OFF(스프레더)
    # ------------------------------------------------------------------
    def _attach_backreach_gate(self):
        handler = self.handlers.get(BACKREACH_EVENT)
        self.backreach_gate = BackreachSpreaderGate(handler.config, f"CAM:{self.cam_id}({self.ip})") \
            if handler is not None else None

    def update_backreach_gate(self, d_topdown, now=None):
        """topdown을 새로 추론한 프레임마다 부릅니다(run_camera_inference). 스프레더로 감시 ON·OFF를 정합니다."""
        if self.backreach_gate is not None:
            self.backreach_gate.update(d_topdown, now)

    def _read_backreach_state(self):
        """(감시 ON 1·OFF 0, 변경번호). Backreach가 없는 카메라는 (None, None)입니다."""
        if BACKREACH_EVENT not in self.handlers:
            return None, None
        return self.backreach_gate.read_state() if self.backreach_gate is not None else (0, 0)

    def _clear_backreach_alarms(self):
        self.visual_alarms = {tid: info for tid, info in self.visual_alarms.items() if info['evt'] != BACKREACH_EVENT}

    def _sync_backreach_state(self):
        state = self._read_backreach_state()
        if self._last_backreach_state is not None and state != self._last_backreach_state:
            # 감시 구간이 바뀌면 Backreach 화면 경고만 지웁니다. 추적 ID, 처리한 ID, 쿨다운은 유지해
            # OFF→ON 전환으로 중복 제한을 우회하지 못하게 합니다.
            self._clear_backreach_alarms()
        self._last_backreach_state = state
        return state

    def _reader_spec(self):
        """이 카메라 이벤트들의 수신 이름표(BaseEventDetector.stream_spec)를 합쳐 수신기 하나를 정합니다.
        반환 (수신기 클래스, 초당 장수 상한(None = 전부), 원본 가로 상한).
        - 수신기: 자기 수신기를 적은 이벤트가 있으면 그것(과속: SpeedFrameReader), 없으면 공통 수신기 FrameReader
        - 초당 장수: 하나라도 전부(None)를 원하면 전부, 아니면 가장 큰 값
        - 원본 가로: 가장 큰 값(Backreach 1280, 그 밖 720)"""
        specs = [EVENT_REGISTRY[e].stream_spec() for e in self.events if e in EVENT_REGISTRY] or [BaseEventDetector.stream_spec()]
        own = [name for name, _, _ in specs if name != "FrameReader"]
        if len(set(own)) > 1:
            logger.warning(f"[CAM:{self.ip}] 이벤트마다 다른 전용 수신기를 원합니다({sorted(set(own))}) → {own[0]}을 씁니다.")
        rates = [fps for _, fps, _ in specs]
        max_fps = None if any(fps is None for fps in rates) else max(rates)
        return globals()[own[0] if own else "FrameReader"], max_fps, max(width for _, _, width in specs)

    def backreach_inference_due(self, now=None):
        """topdown(Backreach·YT)을 이번 프레임에 추론할지. Backreach 감시가 ON이거나 YT 양하 감시 중이면
        매 프레임, 아니면(이벤트를 낼 수 없는 동안) backreach.idle_infer_fps(기본 3, 0 = 줄이지 않음)장만 추론하고
        그 사이는 직전 검출을 다시 씁니다(화면·추적은 계속). Backreach OFF·YT가 멈춰 5초를 기다리는 동안은 초당 3장으로
        스프레더·YT를 충분히 찾고, 감시가 시작되면 객체·5초 이탈·사람 진입을 놓치지 않게 매 프레임 추론합니다.
        """
        now = time.monotonic() if now is None else now
        handler = self.handlers.get(BACKREACH_EVENT)
        idle_fps = float((handler.config if handler is not None else {}).get("idle_infer_fps", 3.0) or 0.0)
        yt_armed = self.yt_monitor is not None and self.yt_monitor.armed()
        due = (self._read_backreach_state()[0] == 1 or yt_armed or idle_fps <= 0
               or self._last_backreach_infer is None or now - self._last_backreach_infer >= 1.0 / idle_fps)
        if due:
            self._last_backreach_infer = now
            self._backreach_infer_times.append(now)
        return due

    def backreach_infer_fps(self):
        """최근 topdown 모델 실제 추론 횟수(초당, Backreach·YT 공용). AI FPS 로그에 infer_fps=값(돌린 모델)로 남깁니다."""
        times = self._backreach_infer_times
        if len(times) < 2 or times[-1] <= times[0]:
            return 0.0
        return (len(times) - 1) / (times[-1] - times[0])

    def _make_reader(self):
        url = self.conf.get('url', '')
        reader_cls, max_fps, max_width = self._reader_spec()
        reader = reader_cls(url, self.ip, max_fps=max_fps, source_max_width=max_width,
                            inference_size=self._reader_inference_size)
        return reader

    def process_frame(self, include_source=False):
        # 모든 수신기가 (추론용 프레임, fid, 연결 여부[, 원본 프레임])을 돌려줍니다(FrameReader.read).
        return self.reader.read(include_source=include_source)

    def apply_face_blur(self, frame, person_boxes):
        if frame is None or self.det_face is None:
            return frame, []

        blur_img = frame.copy()
        blurred_faces = []

        try:
            f_dets = self.det_face.infer(blur_img)  # 점수 기준 model_confidences.FACE

            for f in f_dets:
                fx1, fy1, fx2, fy2 = map(int, f[:4])
                fw, fh = fx2 - fx1, fy2 - fy1

                if fw > blur_img.shape[1] * 0.4:
                    continue

                fcx = fx1 + (fw / 2.0)
                fcy = fy1 + (fh / 2.0)
                is_valid_face = False

                matched_person_tid = -1
                for p in person_boxes:
                    px1, py1, px2, py2 = map(int, p[:4])
                    pw, ph = px2 - px1, py2 - py1

                    pad_x = pw * 0.15
                    pad_y_top = ph * 0.25
                    pad_y_bottom = ph * 0.05

                    if (px1 - pad_x) <= fcx <= (px2 + pad_x) and (py1 - pad_y_top) <= fcy <= (py2 + pad_y_bottom):
                        is_valid_face = True
                        matched_person_tid = int(p[4])
                        break

                if is_valid_face:
                    roi = blur_img[fy1:fy2, fx1:fx2]
                    if roi.size > 0:
                        small = cv2.resize(roi, (max(1, fw//15), max(1, fh//15)), interpolation=cv2.INTER_LINEAR)
                        blur_img[fy1:fy2, fx1:fx2] = cv2.resize(small, (fw, fh), interpolation=cv2.INTER_NEAREST)
                        blurred_faces.append({
                            "box": [fx1, fy1, fx2, fy2],
                            "score": round(float(f[4]), 4),
                            "class_id": int(f[5]),
                            "matched_person_tid": matched_person_tid
                        })

        except Exception as e:
            logger.error(f"모자이크 처리 실패: {e}")

        return blur_img, blurred_faces

    def apply_plate_blur(self, frame, vehicle_boxes):
        if frame is None or self.det_plate is None:
            return frame, []

        blur_img = frame.copy()
        blurred_plates = []

        try:
            p_dets = self.det_plate.infer(blur_img)  # 점수 기준 model_confidences.PLATE
            h_img, w_img = blur_img.shape[:2]

            for p in p_dets:
                px1, py1, px2, py2 = map(int, p[:4])
                px1 = max(0, min(px1, w_img - 1))
                py1 = max(0, min(py1, h_img - 1))
                px2 = max(0, min(px2, w_img))
                py2 = max(0, min(py2, h_img))
                pw = px2 - px1
                ph = py2 - py1

                if pw <= 0 or ph <= 0:
                    continue
                if pw > w_img * 0.6 or ph > h_img * 0.3:
                    continue

                pcx = px1 + pw / 2.0
                pcy = py1 + ph / 2.0

                matched_vehicle_tid = -1
                for v in vehicle_boxes:
                    vx1, vy1, vx2, vy2 = map(int, v[:4])
                    vw = vx2 - vx1
                    vh = vy2 - vy1
                    pad_x = vw * 0.10
                    pad_y = vh * 0.10
                    if (vx1 - pad_x) <= pcx <= (vx2 + pad_x) and (vy1 - pad_y) <= pcy <= (vy2 + pad_y):
                        matched_vehicle_tid = int(v[4])
                        break

                roi = blur_img[py1:py2, px1:px2]
                if roi.size > 0:
                    small_w = max(1, pw // 12)
                    small_h = max(1, ph // 12)
                    small = cv2.resize(roi, (small_w, small_h), interpolation=cv2.INTER_LINEAR)
                    blur_img[py1:py2, px1:px2] = cv2.resize(small, (pw, ph), interpolation=cv2.INTER_NEAREST)
                    blurred_plates.append({
                        "box": [px1, py1, px2, py2],
                        "score": round(float(p[4]), 4),
                        "class_id": int(p[5]),
                        "matched_vehicle_tid": matched_vehicle_tid
                    })

        except Exception as e:
            logger.error(f"번호판 모자이크 처리 실패: {e}")

        return blur_img, blurred_plates

    def apply_privacy_blur(self, frame, t_main, blur_face=True, blur_plate=True):
        privacy_meta = {
            "blur_face": bool(blur_face),
            "blur_plate": bool(blur_plate),
            "face": [],
            "plate": []
        }

        if frame is None:
            return frame, privacy_meta

        blurred_img = frame.copy()
        person_boxes = [t for t in t_main if int(t[6]) in [ID_G_PERSON, ID_PERSON_LOW]]
        vehicle_boxes = [t for t in t_main if int(t[6]) in TARGET_VEHICLES]

        if blur_face:
            blurred_img, face_blurs = self.apply_face_blur(blurred_img, person_boxes)
            privacy_meta["face"] = face_blurs

        if blur_plate:
            blurred_img, plate_blurs = self.apply_plate_blur(blurred_img, vehicle_boxes)
            privacy_meta["plate"] = plate_blurs

        privacy_meta["applied"] = bool(privacy_meta["face"] or privacy_meta["plate"])
        return blurred_img, privacy_meta

    def _serialize_detection(self, det):
        return {
            "box": [int(round(float(v))) for v in det[:4]],
            "score": round(float(det[4]), 4),
            "class_id": int(det[5])
        }

    def _serialize_track(self, track):
        return {
            "box": [int(round(float(v))) for v in track[:4]],
            "tid": int(track[4]),
            "score": round(float(track[5]), 4),
            "class_id": int(track[6])
        }

    def _serialize_event_objects(self, objects):
        safe_objects = []
        for obj in objects or []:
            safe_objects.append({
                "label": str(obj.get("label", "")),
                "box": [int(round(float(v))) for v in obj.get("box", [])],
                "score": round(float(obj.get("score", 0.0)), 4),
                "tid": int(obj.get("tid", -1)),
                "class_id": int(obj.get("class_id", -1))
            })
        return safe_objects

    def build_inference_log(self, fid, frame, d_main_res, d_topdown, t_main, t_topdown, alarms, new_events):
        h, w = frame.shape[:2] if frame is not None else (0, 0)
        backreach_on, signal_generation = self._last_backreach_state or (None, None)
        return {
            "ts": now_kst().isoformat(),
            "fid": int(fid),
            "cam_id": int(self.cam_id),
            "ip": str(self.ip),
            "frame_shape": [int(h), int(w)],
            "events": list(self.events),
            "roi_poly": [[int(p[0]), int(p[1])] for p in (self.roi_poly or [])],
            "roi_lines": [[int(p[0]), int(p[1])] for p in (self.roi_lines or [])],
            # Backreach 카메라의 감시 ON(1)·OFF(0, 스프레더로 정함)와 구간 변경 번호입니다. 그 외 카메라는 null입니다.
            "backreach_on": backreach_on,
            "signal_generation": signal_generation,
            "detections": {
                "main": [self._serialize_detection(d) for d in d_main_res],
                **({TOPDOWN_MODEL: [self._serialize_detection(d) for d in d_topdown]} if d_topdown is not None else {}),
            },
            "tracks": {
                "main": [self._serialize_track(t) for t in t_main],
                **({TOPDOWN_MODEL: [self._serialize_track(t) for t in t_topdown]} if t_topdown is not None else {}),
            },
            "alarms": {str(int(tid)): evt for tid, evt in (alarms or {}).items()},
            "new_events": [
                {
                    "event_id": str(ev.get("event_id", "")),
                    "ts": str(ev.get("ts", "")),
                    "event_name": str(ev.get("event_name", "")),
                    "objects": self._serialize_event_objects(ev.get("objects", [])),
                    "privacy_blur": to_json_safe(ev.get("privacy_blur", {})),
                    "decision_trace": to_json_safe(ev.get("decision_trace", {}))
                }
                for ev in (new_events or [])
            ],
            # YT 양하 감시 상태(정차 초·감시 여부·적재영역·하락 예측·이탈 시간)를 프레임마다 남겨 이벤트 앞뒤 1분을 숫자로
            # 다시 볼 수 있게 합니다(그 이벤트가 없는 카메라는 없음).
            **({"yt": to_json_safe(self.yt_monitor.snapshot)} if self.yt_monitor is not None else {}),
            # 과속: 이 프레임에 맞춘 레이더 점 [id, 거리, x, y, 속도, 차로 안, 화면 u, v, 붙은 박스 tid](radar_log_points)
            **({"radar": to_json_safe(self.radar_log)} if self.radar_log is not None else {}),
        }

    def _radar_judge_kwargs(self, fr, t_main, track_map_main):
        """실제 MSE 레이더면 트랙 기준 판정기를 연결하고, 화면 표시용 레이더↔박스 연결과 보정 데이터 수집을 합니다.

        규칙:
        - 투영: 호모그래피가 있으면 그것, 없으면 radar_camera.colocated(같은 정면 기하 모델)와 그 지연값
        - 레이더 프레임: 카메라 시각 - 지연값에 맞는 프레임(MseRadarInput.frame_at), 표시·연결이 같은 프레임 사용
        - 연결 후보: 움직이는 차량 박스 중 하단 띠가 ROI(단속 차로)에 걸친 것만(moving_tracks, box_band_in_roi),
          박스 하단 띠 + 레이더 거리-박스 크기 검사, 화면 밖 점 제외
        - 프레임마다 연결을 assoc_votes에 기록 → 과속 이벤트 차량은 판정 구간 다수결(SpeedingDetector)"""
        self.radar_display = None
        self.radar_log = None
        if not isinstance(self.radar_provider, MseRadarInput):
            return {}
        # 레이더 프로세스가 죽었거나 시작에 실패했으면 다시 띄웁니다(실패 후 5초 간격).
        self.radar_provider.start()
        judge = RadarSpeedJudge.for_radar(self.radar_provider)
        judge.register(self.camera_key)
        rc = radar_camera_cfg(self.radar_provider.client_id)
        col = rc.get("colocated") or {}
        use_col = not rc.get("homography") and col.get("enabled")
        offset = float(col.get("latency_offset_sec", 0.0)) if use_col else float(rc.get("latency_offset_sec", 0.0) or 0.0)
        # 추정 보정값(colocated.estimated)이면 박스 하단 띠 검사 대신 거의 모든 점을 후보로 둡니다(5000px).
        gate = 5000.0 if use_col and col.get("estimated") else float(rc.get("assoc_gate_px", 80))
        project = radar_camera_projector(fr.shape if fr is not None else None, rc)
        self._update_radar_zone(judge, rc)
        meta = self.current_frame_meta or {}
        camera_time = self.reader.camera_time_of(meta.get("pts"))
        now_t = camera_time if camera_time is not None else time.monotonic()
        moving = moving_tracks(self.speed_track_hist, t_main, now_t)
        # 박스 연결은 ROI(단속 차로)에 걸친 차량만(옆 차로·방벽 너머 차에 붙지 않게)
        roi = self.roi_poly if self.roi_poly is not None and len(self.roi_poly) >= 3 else None
        self._update_plr_follow(t_main, meta, {
            'judge': judge, 'project': project, 'offset': offset, 'camera_time': camera_time, 'moving': moving,
            'track_map': track_map_main, 'gate': gate, 'frame_shape': fr.shape if fr is not None else None,
            'focal_px': projection_focal_px(fr.shape if fr is not None else None, rc), 'roi_poly': roi})

        if project is not None and fr is not None:
            radar_t = camera_time - offset if camera_time is not None else None
            radar_frame = self.radar_provider.frame_at(radar_t)
            all_rows = judge.rows_for_frame(radar_frame) if radar_frame is not None else []
            rows = [r for r in all_rows if r['in_zone']]
            matched, projected = associate_radar_tracks(moving, track_map_main, rows, project, gate, frame_shape=fr.shape,
                                                        focal_px=projection_focal_px(fr.shape, rc), roi_poly=roi,
                                                        classes=RADAR_BOX_CLASSES)
            self.radar_log = {"radar_arrival": round(float(radar_frame['arrival']), 3) if radar_frame is not None else None,
                              "points": radar_log_points(all_rows, project, matched), **radar_log_dropped(radar_frame)}
            if camera_time is not None:
                boxes_now = {int(x[4]): x for x in moving}
                for tid, (row, _) in matched.items():
                    self.assoc_votes.append((camera_time, int(row['radar_id']), int(tid), int(track_map_main[int(tid)])))
                    box_range = box_ground_range(boxes_now[int(tid)], fr.shape, rc) if int(tid) in boxes_now else None
                    if box_range:
                        self.assoc_range.append((camera_time, int(row['radar_id']),
                                                 math.hypot(row['x_m'], row['y_m']) / max(1.0, box_range)))
                # 한 박스에 걸린 점들(붙은 점 1개 + 옆 점들): 실제로 다가오는 점 가운데 가장 느린 점이 그 차의 속도입니다. 점마다 그보다 얼마나
                # 빠른지 적습니다(SpeedingDetector가 판정 구간 기록으로 허상을 거름, shared_box_frames).
                on_box = {}
                for row, tid, holder in shared_box_points(moving, matched, projected, gate):
                    on_box.setdefault(int(tid), [holder]).append(row)
                # 한 박스에 걸린 레이더 점 id들 [[박스 tid, [레이더 id, ...]], ...](분석용, 안 보낸 과속의 증거 사진)
                self.radar_log["on_box"] = [[tid, [int(r['radar_id']) for r in box_rows]] for tid, box_rows in on_box.items()]
                # 같은 방향으로 더 가까운 곳에 더 느린 점이 있는 점: 허상은 진짜 점과 같은 방향에 더 멀리·더 빠르게 찍힙니다
                # (진짜 점이 화면 밖으로 나가 박스에 안 붙어 있어도 레이더 점끼리 비교해 가릅니다).
                # 느린 점이 진짜 차인지: 거리 변화로 잰 다가오는 속도(멈춘 점·멀어지는 점은 허상을 가르는 기준에서 뺌)
                approach = (radar_approach_kmh(self.radar_range_hist, all_rows, float(radar_frame['arrival']))
                            if radar_frame is not None else {})
                # 레이더 점마다 다가오는 속도 [[레이더 id, km/h], ...](분석용)
                self.radar_log["approach"] = [[rid, round(v, 1)] for rid, v in approach.items() if v is not None]
                for row, faster, near in nearer_slower_points(all_rows, approach):
                    self.assoc_nearer.append((camera_time, int(row['radar_id']), faster, int(near['radar_id']),
                                              float(near['speed_kmh'])))
                for tid, box_rows in on_box.items():
                    # 그 박스의 차 속도 = 실제로 다가오는 점(GHOST_SLOW_APPROACH_KMH 이상) 가운데 가장 느린 점. 거의 멈춘 점
                    # (도로 위 잡음 등)은 차가 아니라서 기준으로 삼지 않습니다. 다가오는 점이 없으면 빠른 정도는 0으로 적습니다.
                    real = [float(r['speed_kmh']) for r in box_rows
                            if (approach.get(int(r['radar_id'])) or 0.0) >= GHOST_SLOW_APPROACH_KMH]
                    for r in box_rows:
                        self.assoc_shared.append((camera_time, int(r['radar_id']), tid, int(track_map_main[tid]),
                                                  float(r['speed_kmh']) - min(real) if real else 0.0))
            if rc.get("display_speed", True):
                speed_boxes = {int(x[4]): [float(c) for c in x[:4]] for x in moving}
                # 컨테이너 등 과속 대상이 아닌 상자에 붙은 점도 그립니다(그런 과속은 excluded 폴더로 가고, 영상으로 살펴봄).
                self.radar_display = {
                    'by_tid': {tid: row for tid, (row, _) in matched.items()},   # 과속 추적기(trk_speed) tid 기준
                    'by_box': [(speed_boxes[tid], row) for tid, (row, _) in matched.items() if tid in speed_boxes],
                    'points': [(uv, row) for row, uv in projected],
                }

        if rc.get("calibration_collect", False):
            recorder = RadarCameraCalibrationRecorder.get()
            judge.add_frame_hook(recorder.radar_hook)
            # 서 있는 차(주차 트럭 등)는 레이더에 잡히지 않아 엉뚱한 레이더 기록과 짝지어지므로, 움직이는 차량 박스만 기록합니다.
            vehicles = [t for t in moving if track_map_main.get(int(t[4])) in TARGET_VEHICLES]
            if len(vehicles) == 1 and camera_time is not None and fr is not None:
                recorder.camera_obs(self.camera_key, camera_time, meta.get("pts"), vehicles[0], fr.shape)

        return {
            'radar_judge': judge,
            'radar_camera_cfg': rc,
            'radar_projector': project,
            'radar_latency_offset': offset,
            'radar_assoc_gate_px': gate,
            'camera_time': camera_time,
            'pts_at': self.reader.pts_at,
            'radar_moving_tracks': moving,
            'radar_votes': self.assoc_votes,
            'radar_shared_votes': self.assoc_shared,
            'radar_range_votes': self.assoc_range,
            'radar_nearer_votes': self.assoc_nearer,
            'radar_log': self.radar_log,
        }

    def _update_radar_zone(self, judge, rc):
        """카메라 ROI(단속 차로)와 이 카메라의 과속 측정 구간(cameras.json event_config.speeding)을 레이더 판정기
        차로로 넘깁니다. ROI·보정값·설정이 바뀔 때만 다시 계산합니다."""
        settings = speeding_lane_settings(deep_merge_dict(radar_speeding_cfg(self.radar_provider.client_id),
                                                          (self.conf.get("event_config") or {}).get(SPEEDING_EVENT) or {}))
        key = json.dumps([self.roi_poly_norm, rc.get("homography"), rc.get("image_size"), settings])
        if key == self._radar_zone_key:
            return
        self._radar_zone_key = key
        poly = roi_radar_polygon(self.roi_poly_norm, rc)
        judge.set_camera_zone(self.camera_key, poly, settings)
        lo, hi = settings["measure"]
        logger.info(f"[RADAR ZONE] CAM:{self.cam_id}({self.camera_key}) 레이더 {self.radar_provider.client_id} 과속: "
                    f"다가오는 차, 측정 {lo:g}~{hi:g}m")
        if poly:
            logger.info(f"[RADAR ZONE] CAM:{self.cam_id}({self.camera_key}) ROI를 지나간 차만 판정합니다"
                        f"(ROI 레이더 좌표, x 앞 m, y 왼쪽+ m): {poly}")
        elif self.roi_poly_norm:
            logger.warning(f"[RADAR ZONE] CAM:{self.cam_id}({self.camera_key}) 보정값(호모그래피)이 없거나 망가졌거나 ROI가 "
                           f"수평선 너머까지 있어 ROI를 레이더 구역으로 못 바꿉니다. 설정 구역(event_config.speeding.zone)으로 판정합니다.")

    @staticmethod
    def _radar_follow_tid(fl, radar):
        """판정 순간 박스를 못 찾은 과속 차량: 지금 레이더 위치를 화면에 투영해 붙는 차량 박스를 찾습니다.
        반환 (지금 레이더 위치 (x, y, speed_kmh), 붙은 박스 tid 또는 None). 레이더가 그 차를 더 못 보면 (None, None)."""
        if not radar or radar.get('project') is None or radar.get('camera_time') is None or fl.get("radar_seq") is None:
            return None, None
        pos = radar['judge'].position_at(fl["radar_seq"], radar['camera_time'] - radar['offset'], max_dt=0.3)
        if pos is None:
            return None, None
        row = {'radar_id': fl.get("radar_id"), 'x_m': pos[0], 'y_m': pos[1], 'speed_kmh': pos[2]}
        matched, _ = associate_radar_tracks(radar['moving'], radar['track_map'], [row], radar['project'], radar['gate'],
                                            frame_shape=radar['frame_shape'], focal_px=radar['focal_px'],
                                            roi_poly=radar.get('roi_poly'))
        return pos, next(iter(matched), None)

    def _update_plr_follow(self, t_main, meta, radar=None):
        """차량 박스 이력을 남기고, 과속 차량을 레이더로 따라가다 끝나면 원본 추출을 요청합니다.
        따라가는 동안 레이더 위치를 계속 남기고(radar_path), 그 위치에 차량 박스가 붙으면 박스도 남깁니다(boxes: 번호판이
        그 차 것인지 가리고, 레이더 점이 화면 끝을 벗어난 뒤에도 차가 보이는 동안을 아는 데 씀).
        끝나는 때는 한 가지 규칙입니다: 그 차가 화면에서 사라졌을 때 = 레이더 점이 화면 밖으로 나갔거나(left_screen)
        레이더가 PLR_FOLLOW_LOST_SEC 넘게 놓쳤고(radar_lost), 그 차 박스도 PLR_FOLLOW_BOX_LOST_SEC 넘게 안 보일 때.
        그 전에 PLR_FOLLOW_MAX_SEC가 지나면 거기서 끝냅니다(max_sec).
        원본은 그 차가 화면에 보인 동안 전부를 뽑습니다(request_fullres_capture).
        radar: _radar_judge_kwargs가 넘기는 판정기·투영·지연·움직이는 박스·ROI."""
        now_m, pts = time.monotonic(), meta.get("pts")
        by_tid = {int(t[4]): t for t in t_main}
        if pts is not None:
            for tid, t in by_tid.items():
                self.track_boxes.setdefault(tid, deque(maxlen=160)).append([round(float(pts), 4), int_box(t[:4])])
            for tid in [k for k in self.track_boxes if k not in by_tid and pts - self.track_boxes[k][-1][0] > 2.0]:
                del self.track_boxes[tid]
        # 이 프레임에 레이더에서 멀어지던 물체들의 화면 위치. 그 자리의 번호판은 다가오는 단속 대상 차 것이 아닙니다
        # (원본에서 번호판을 찾을 때 뺌, plate_on_receding).
        away_uv = []
        if (self.plr_follow and pts is not None and radar and radar.get('project') is not None
                and radar.get('camera_time') is not None):
            for x, y in radar['judge'].receding_at(radar['camera_time'] - radar['offset']):
                uv = radar['project'](x, y)
                if uv is not None:
                    away_uv.append([round(float(pts), 4), round(float(uv[0]), 1), round(float(uv[1]), 1)])
        for event_id in list(self.plr_follow):
            fl = self.plr_follow[event_id]
            if away_uv:
                fl.setdefault("radar_away", []).extend(away_uv)
            # 레이더가 그 차를 보는 동안 위치를 계속 남깁니다(박스가 붙었든 아니든). [pts, 거리 m, 속도 km/h, (화면 투영 u, v)]
            pos, radar_tid = self._radar_follow_tid(fl, radar)
            on_screen = None
            if pos is not None:
                fl["radar_seen"] = now_m
                uv = radar['project'](pos[0], pos[1]) if radar.get('project') is not None else None
                if pts is not None:
                    fl.setdefault("radar_path", []).append(
                        [round(float(pts), 4), round(math.hypot(pos[0], pos[1]), 2), round(float(pos[2]), 1)]
                        + ([round(float(uv[0]), 1), round(float(uv[1]), 1)] if uv is not None else []))
                if uv is not None:
                    on_screen = bool(radar_seen_points([[0.0, 0.0, 0.0, uv[0], uv[1]]], fl["inference_shape"]))
                    fl["was_on_screen"] = bool(fl.get("was_on_screen")) or on_screen
            if fl["tid"] is None:
                tid = radar_tid
                if (tid is not None and fl["boxes"] and int(tid) in by_tid and box_area(by_tid[int(tid)])
                        < PLR_REATTACH_MIN_AREA_FRAC * max(box_area(b) for _, b in fl["boxes"])):
                    # 따라가던 차보다 훨씬 작은 박스는 멀리 있거나 멀어지는 다른 차입니다(레이더가 차를 놓친 뒤 옮겨 붙는 것 방지).
                    logger.info(f"[PLR FOLLOW] event_id={event_id} 레이더 위치의 박스 tid={tid}가 따라가던 차보다 훨씬 작아 붙지 않습니다.")
                    tid = None
                if tid is not None:
                    fl["tid"] = int(tid)
                    logger.info(f"[PLR FOLLOW] event_id={event_id} 레이더 위치에 차량 박스가 붙어 따라갑니다. tid={tid}")
            t = by_tid.get(fl["tid"]) if fl["tid"] is not None else None
            if t is not None and pts is not None:
                fl["boxes"].append([round(float(pts), 4), int_box(t[:4])])
            if t is not None:
                fl["box_seen"] = now_m
            elif (fl["tid"] is not None and fl.get("radar_seq") is not None
                  and now_m - fl.get("box_seen", fl["started"]) > self.PLR_FOLLOW_REATTACH_SEC):
                # 따라가던 차 박스를 놓침(추적기가 차를 잃거나 번호가 바뀜): 레이더 위치로 다시 붙을 박스를 찾습니다.
                logger.info(f"[PLR FOLLOW] event_id={event_id} 따라가던 박스 tid={fl['tid']}를 놓쳐 레이더 위치로 다시 찾습니다.")
                fl["tid"] = None
            # 끝: 그 차가 화면에서 사라짐(레이더 점이 화면 밖으로 나갔거나 레이더가 놓쳤고, 박스도 안 보임) / 너무 오래 걸림
            if on_screen is False and fl.get("was_on_screen"):
                fl["radar_end"] = "left_screen"
            elif pos is not None:
                fl.pop("radar_end", None)            # 레이더가 다시 화면 안에서 봄
            elif fl.get("radar_seq") is None or now_m - fl.get("radar_seen", fl["started"]) > self.PLR_FOLLOW_LOST_SEC:
                fl.setdefault("radar_end", "radar_lost")
            box_gone = now_m - fl.get("box_seen", fl["started"]) > self.PLR_FOLLOW_BOX_LOST_SEC
            if fl.get("radar_end") and box_gone:
                end = fl["radar_end"]
            elif now_m - fl["started"] > self.PLR_FOLLOW_MAX_SEC:
                end = "max_sec"
            else:
                continue
            fl = self.plr_follow.pop(event_id)
            request_fullres_capture(self, fl["event_name"], event_id, fl["event_fid"], fl["bbox"], fl["inference_shape"],
                                    pts_window=fl["pts_window"], follow_boxes=fl["boxes"], evidence=fl.get("evidence"),
                                    radar_path=fl.get("radar_path"), follow_end=end, radar_away=fl.get("radar_away"))

    def _frame_meta_for_logic(self, fid):
        """과속 측정용 수신 PTS와 직전 처리 프레임 이후 건너뛴 프레임 수를 돌려줍니다."""
        meta = self.reader.get_frame_meta(fid)
        if meta is None:
            return None
        seq = meta.get("seq")
        last_seq = self._last_logic_seq
        skipped = seq - last_seq - 1 if last_seq is not None and seq > last_seq else 0
        self._last_logic_seq = seq
        meta["skipped_since_prev"] = max(0, skipped)
        return meta

    def run_logic(self, fr, fid, d_main_res, d_topdown=None):
        # 설정 반영(헬스체크 ROI 포함)이 프레임 처리와 겹치지 않게 잠급니다.
        with self.lock:
            return self._run_logic(fr, fid, d_main_res, d_topdown)

    def _run_logic(self, fr, fid, d_main_res, d_topdown):
        """d_topdown: topdown 검출(topdown 이벤트가 없는 카메라는 None)."""
        if fr is None:
            return [], None, {}, []

        now_t = time.time()
        self.fps_queue.append(now_t)
        if len(self.fps_queue) > 1:
            time_diff = self.fps_queue[-1] - self.fps_queue[0]
            self.current_fps = len(self.fps_queue) / time_diff if time_diff > 0 else 0.0
        self.current_frame_meta = self._frame_meta_for_logic(fid)
        br_state = self._sync_backreach_state()
        if br_state[0] != 1:
            # 감시 OFF면 Backreach 경고를 다음 처리 프레임에서 지웁니다(검출·추적·표시는 계속).
            self._clear_backreach_alarms()

        self._ensure_roi(fr)

        d_main_res = d_main_res if d_main_res is not None and len(d_main_res) else np.empty((0, 6))
        t_main = self.trk_main.update(d_main_res)
        t_main = t_main if len(t_main) else np.empty((0, 7))
        t_speed = self.trk_speed.update(d_main_res) if SPEEDING_EVENT in self.handlers else np.empty((0, 7))
        t_speed = t_speed if len(t_speed) else np.empty((0, 7))
        # topdown 추적은 프레임마다 한 번만 하고, topdown을 쓰는 이벤트가 이 결과(t_topdown)를 같이 받습니다.
        t_topdown = None
        if d_topdown is not None:
            tracks = self.trk_topdown.update(d_topdown)
            t_topdown = tracks if len(tracks) else np.empty((0, 7))
        # YT 양하 감시 상태는 프레임마다 한 번 갱신하고, YT 두 이벤트가 그 결과(yt_snapshot)를 같이 받습니다.
        # 관제에서 YT 이벤트를 꺼도 화면 표시와 추론 빈도 판단을 위해 상태는 계속 갱신합니다.
        yt_snapshot = None
        if self.yt_monitor is not None:
            yt_snapshot = self.yt_monitor.update(fid, now_t, t_topdown, self.roi_poly,
                                                 self.roi_frame_shape[::-1] if self.roi_frame_shape else None)

        now = time.time()
        current_alarms = {}
        track_map_main = {int(t[4]): int(t[6]) for t in t_main}
        track_map_speed = {int(t[4]): int(t[6]) for t in t_speed}
        newly_triggered_events = []

        for ename, handler in self.handlers.items():
            # 설정에서 관제 전송을 끈 이벤트(receiver_event_status false)도 판정·녹화·번호판 읽기는 그대로 합니다.
            # 관제 전송(사진·영상)만 _send_receiver_file이 막습니다.
            # 1. 이벤트 핸들러에 전달할 인자 세팅(과속만 전용 추적기 trk_speed의 트랙을 받음)
            handler_tracks, handler_track_map = t_main, track_map_main
            if ename == SPEEDING_EVENT:
                kwargs = {
                    'privacy_tracks': t_main,
                    'camera_key': self.camera_key,
                }
                # 과속은 전용 추적기(trk_speed) 박스로 레이더를 연결합니다. 개인정보 블러는 trk_main 기준 그대로.
                kwargs.update(self._radar_judge_kwargs(fr, t_speed, track_map_speed))
                handler_tracks, handler_track_map = t_speed, track_map_speed
            elif ename == BACKREACH_EVENT:
                # topdown의 모든 클래스를 감시 ON·OFF와 함께 넘깁니다. 블러는 topdown 트랙을 메인 모델 번호로 바꿔 씁니다.
                kwargs = {
                    'privacy_tracks': topdown_privacy_tracks(t_topdown),
                    'topdown_tracks': t_topdown,
                    'backreach_on': br_state[0],
                    'signal_generation': br_state[1],
                }
            elif ename in YT_EVENTS:
                # YT: Backreach와 같은 topdown 추적 결과와 이번 프레임의 양하 감시 상태를 받습니다. 블러도 Backreach와 같습니다.
                kwargs = {
                    'privacy_tracks': topdown_privacy_tracks(t_topdown),
                    'topdown_tracks': t_topdown,
                    'yt_snapshot': yt_snapshot,
                    'camera_key': self.camera_key,
                }

            try:
                # 핸들러 실행 (내부에서 과거 시점의 privacy_tracks를 저장하고 ev에 담아 반환해야 함)
                triggered = handler.process(handler_tracks, handler_track_map, fr, fid, **kwargs)
            except Exception as e:
                logger.error(f"🚨 [CAM:{self.ip}] {ename} 핸들러 처리 중 예외 발생: {e}\n{traceback.format_exc()}")
                continue

            for ev in triggered:
                tid = ev['tid']
                bbox = ev['bbox']
                ev_frame = ev.get('frame') if ev.get('frame') is not None else fr
                cooldown = handler.config.get("cooldown_sec", 600)
                objects_meta = ev['objects']

                # ---------------------------------------------------------
                # 과거 프레임의 모든 객체(privacy_tracks) 복원
                # ---------------------------------------------------------
                event_frame_privacy_tracks = ev['privacy_tracks']
                privacy_reference_fid = ev['privacy_fid']

                # 타임캡슐(privacy_tracks)이 온전히 반환되었다면 그것을 사용 (과거의 전체 객체)
                if event_frame_privacy_tracks is not None and len(event_frame_privacy_tracks) > 0:
                    privacy_reference_tracks = event_frame_privacy_tracks
                    privacy_reference_tracks_label = "event_frame_tracks"
                else:
                    # 타임캡슐이 없을 경우 위반 객체로 축소하지 않고 현재 프레임의 전체 객체(t_main)를 마스킹 대상으로 삼음
                    privacy_reference_tracks = t_main
                    privacy_reference_tracks_label = "current_tracks"

                decision_trace = to_json_safe(ev['decision_trace'])

                if tid in self.alerted:
                    self._alerted_seen[tid] = now
                already = handler.alarm_once_per_object and ename in self.alerted.get(tid, ())
                cool_key = (ename, tid) if handler.cooldown_per_object else ename
                if not already and (now - self.last_evt_t.get(cool_key, 0) >= cooldown):
                    if ename == BACKREACH_EVENT and self._read_backreach_state() != br_state:
                        # 추론 중 감시 구간(ON·OFF)이 바뀌었으면 이전 구간의 결과로 이벤트를 만들지 않습니다.
                        break
                    event_ts_dt = now_kst()
                    event_ts = event_ts_dt.isoformat()
                    event_fid = int(ev.get('fid', fid))
                    event_id = make_event_id(self.cam_id, self.ip, ename, tid, event_fid, event_ts_dt)

                    objs_log_str = " | ".join([f"{o['label']}({o['score']:.2f}): {o['box']}" for o in objects_meta])
                    log_msg = (
                        f"🔥 [EVENT TRIGGERED] event_id={event_id} CAM:{self.cam_id}({self.ip}) | Event:{ename} | "
                        f"CraneID:{SYS_CFG['crane_id']} | TID:{tid} | FID:{event_fid} | FPS:{self.current_fps:.1f} | "
                        f"Reason:{decision_trace.get('reason', '-')} | "
                        f"Objects -> {objs_log_str}"
                    )
                    logger.warning(log_msg)

                    blur_face_option = handler.config.get("blur_face", True)
                    blur_plate_option = handler.config.get("blur_plate", True)

                    # 완벽하게 동기화된 트랙(privacy_reference_tracks)으로 다단계 블러 적용
                    saved_img, privacy_blur_meta = self.apply_privacy_blur(
                        ev_frame,
                        privacy_reference_tracks,
                        blur_face=blur_face_option,
                        blur_plate=blur_plate_option
                    )
                    if ename == BACKREACH_EVENT and self._read_backreach_state() != br_state:
                        # 블러 처리 중 감시 구간이 바뀌어도 이전 구간 결과는 저장하지 않습니다.
                        break
                    api_event_type = receiver_event_type(ename, handler.config.get("api_event_type"))
                    if receiver_alarm_off(api_event_type):
                        logger.info(f"[ALARM OFF] 관제 activeSettings false라 현장 알람(스피커)은 안 냄(관제 전송은 함). "
                                    f"event_id={event_id} event={ename}")
                        append_event_audit_record({"event_id": event_id, "cctv_id": self.cam_id, "event_name": ename},
                                                  stage="alarm", status="skipped", extra={"reason": "control_alarm_off"})
                    else:
                        if ename in SITE_SOUND_DETECT_EVENTS:
                            play_site_sound(self.cam_id, event_id, ename)   # 현장 스피커(카메라별 speaker_enable·ip_speaker·sound), 판정 순간

                    # 블러 처리 메타데이터 로깅 (추적용)
                    privacy_blur_meta["scope"] = "event_snapshot"
                    privacy_blur_meta["reference_tracks"] = privacy_reference_tracks_label
                    privacy_blur_meta["reference_fid"] = int(privacy_reference_fid)

                    logger.info(
                        f"[PRIVACY BLUR] event_id={event_id} cam={self.cam_id} event={ename} "
                        f"face_enabled={blur_face_option} plate_enabled={blur_plate_option} "
                        f"face_count={len(privacy_blur_meta['face'])} "
                        f"plate_count={len(privacy_blur_meta['plate'])} "
                        f"reference_tracks={privacy_blur_meta['reference_tracks']}"
                    )

                    event_trajectories = {}
                    for obj in objects_meta:
                        obj_tid = obj.get('tid')
                        if obj.get('raw_tid') in self.trk_topdown.tracks:  # topdown 객체(Backreach·YT)
                            event_trajectories[obj_tid] = list(self.trk_topdown.tracks[obj['raw_tid']]['history'])
                        elif ename == SPEEDING_EVENT and obj_tid in self.trk_speed.tracks:
                            event_trajectories[obj_tid] = list(self.trk_speed.tracks[obj_tid]['history'])
                        elif obj_tid in self.trk_main.tracks:
                            event_trajectories[obj_tid] = list(self.trk_main.tracks[obj_tid]['history'])

                    event_meta = {
                        'event_id': event_id,
                        'ts': event_ts,
                        'event_name': ename,
                        # 새 receiver API 필드. 녹화 영상도 사진과 같은 collectedAt으로 보냅니다.
                        'crane_id': str(SYS_CFG["crane_id"]),
                        'cctv_server_id': str(SYS_CFG["cctv_server_id"]),
                        'collected_at': receiver_collected_at(event_ts),
                        'api_event_type': api_event_type,
                        'cctv_id': int(self.cam_id),
                        'ip': str(self.ip),
                        'tid': int(tid),
                        'bbox': int_box(bbox),
                        'fid': event_fid,
                        'objects': self._serialize_event_objects(objects_meta),
                        'trajectories': to_json_safe(event_trajectories),
                        'privacy_blur': to_json_safe(privacy_blur_meta),
                        'decision_trace': decision_trace
                    }

                    evidence_paths = save_event_image_with_mark(
                        saved_img, self.ip, ename, bbox, tid,
                        crane_id=SYS_CFG["crane_id"], cctv_id=self.cam_id,
                        objects_meta=objects_meta,
                        event_id=event_id, event_ts=event_ts, api_event_type=api_event_type,
                        # 과속: 관제 사진은 번호판(원본 추출 뒤 PLR)을 읽은 뒤 regNo를 넣어 보냅니다.
                        plate_future=plate_future_for(event_id) if ename == SPEEDING_EVENT and fullres_enabled(ename) else None,
                        # 보정(cameras.json rectify): 증거를 보정본으로 한 벌 더 남깁니다(판정·검출은 원본 그대로).
                        rectify=self.conf.get("rectify"),
                    )
                    if evidence_paths:
                        event_meta.update(evidence_paths)

                    follow_obj = next((o for o in objects_meta if o.get('class_id', -1) != -1 and o.get('tid') is not None), None) \
                        if ename == SPEEDING_EVENT else None
                    evidence = None
                    if ename == SPEEDING_EVENT:
                        # 영상 속도 재검증: 판정 전 2초 동안 그 차량 박스(trk_speed)의 지면 위치로 속도를 다시 재서 레이더 값과 비교
                        vc_boxes = list(self.track_boxes.get(int(follow_obj['tid']), [])) if follow_obj is not None else []
                        vc_pts = float(ev['fullres_window']['event_pts']) if ev.get('fullres_window') else None
                        radar_client_id = decision_trace.get('radar_client_id')
                        video_check = video_speed_check(vc_boxes, ev_frame.shape, vc_pts, decision_trace.get('speed_kmh', 0.0),
                                                        radar_camera_cfg(radar_client_id))
                        decision_trace['video_check'] = video_check
                        evidence = {"ts": event_ts, "speed_kmh": decision_trace.get('speed_kmh'),
                                    "threshold_kmh": decision_trace.get('threshold_kmh'),
                                    "radar_id": decision_trace.get('radar_id'), "radar_client_id": radar_client_id,
                                    "video_check": video_check, "vehicle_box": decision_trace.get('vehicle_box'),
                                    "excluded_class": decision_trace.get('excluded_class'),
                                    "vehicle_box_frames": decision_trace.get('vehicle_box_frames'),
                                    "shared_box_frames": decision_trace.get('shared_box_frames'),
                                    "shared_box_vehicle": decision_trace.get('shared_box_vehicle'),
                                    "shared_faster_kmh": decision_trace.get('shared_faster_kmh'),
                                    "box_range_frames": decision_trace.get('box_range_frames'),
                                    "box_range_ratio": decision_trace.get('box_range_ratio'),
                                    "nearer_slower_frames": decision_trace.get('nearer_slower_frames'),
                                    "nearer_faster_kmh": decision_trace.get('nearer_faster_kmh'),
                                    "nearer_slower_id": decision_trace.get('nearer_slower_id'),
                                    "nearer_slower_kmh": decision_trace.get('nearer_slower_kmh'),
                                    "scene": decision_trace.get('scene')}
                    if ename == SPEEDING_EVENT and ev.get('fullres_window') and fullres_enabled(ename):
                        # 과속 판정은 레이더가 멀리서 먼저 내리므로, 그 차량을 레이더로 따라가 화면 안에 있던 동안의 원본으로
                        # 번호판을 읽습니다(_update_plr_follow가 레이더 점이 화면 밖으로 나가거나 레이더가 놓치면 추출 요청).
                        # 레이더 위치에 차량 박스가 붙으면 그 박스도 같이 남깁니다(ftid None이면 붙는 순간부터).
                        ftid = int(follow_obj['tid']) if follow_obj is not None else None
                        ev_pts = float(ev['fullres_window']['event_pts'])
                        past = [b for b in self.track_boxes.get(ftid, []) if b[0] >= ev_pts - self.PLR_FOLLOW_MAX_SEC] \
                            if ftid is not None else []
                        now_m = time.monotonic()
                        self.plr_follow[event_id] = {
                            "tid": ftid, "boxes": past, "started": now_m,
                            "radar_seq": decision_trace.get('radar_track_seq'), "radar_id": decision_trace.get('radar_id'),
                            "event_name": ename, "event_fid": event_fid, "bbox": bbox,
                            "inference_shape": ev_frame.shape, "pts_window": ev.get('fullres_window'), "evidence": evidence,
                            # 판정 전 레이더 경로(원본 구간: 레이더 점이 화면 안에 있던 동안)
                            "radar_path": list(ev.get('radar_path') or []),
                            "was_on_screen": bool(radar_seen_points(ev.get('radar_path'), ev_frame.shape))}
                        fullres_dir = fullres_out_dir(self, ename, event_id)
                    else:
                        fullres_dir = request_fullres_capture(
                            self, ename, event_id, event_fid, bbox, ev_frame.shape,
                            pts_window=ev.get('fullres_window'), evidence=evidence
                        )
                    if fullres_dir:
                        event_meta['fullres_dir'] = fullres_dir

                    self.recorder.trigger(ename, event_meta=event_meta)
                    self.alerted.setdefault(tid, set()).add(ename)
                    self._alerted_seen[tid] = now
                    self.last_evt_t[cool_key] = now

                    newly_triggered_events.append({
                        'event_id': event_id,
                        'ts': event_ts,
                        'event_name': ename,
                        'objects': objects_meta,
                        'privacy_blur': privacy_blur_meta,
                        'decision_trace': decision_trace
                    })

                else:
                    cooldown_remaining = max(0.0, cooldown - (now - self.last_evt_t.get(cool_key, 0)))
                    reason = "alerted" if already else "cooldown"
                    # 같은 객체가 ROI에 머무는 동안 프레임마다 같은 줄이 반복되므로, 객체마다 이유가 바뀔 때만 남깁니다.
                    if self._suppress_logged.get((ename, tid)) != reason:
                        if len(self._suppress_logged) > 2000:
                            self._suppress_logged.clear()
                        self._suppress_logged[(ename, tid)] = reason
                        logger.debug(
                            f"[EVENT SUPPRESSED] cam={self.cam_id} ip={self.ip} event={ename} tid={tid} "
                            f"fid={int(ev.get('fid', fid))} reason={reason} alerted={ename in self.alerted.get(tid, ())} "
                            f"cooldown_remaining={cooldown_remaining:.1f}s"
                        )

                current_alarms[tid] = ename

        alarm_duration = SYS_CFG["VISUAL_ALARM_DURATION"]
        for tid, ename in current_alarms.items():
            self.visual_alarms[tid] = {'evt': ename, 'expire': now + alarm_duration}

        for tid in list(self.visual_alarms.keys()):
            if now > self.visual_alarms[tid]['expire']:
                del self.visual_alarms[tid]

        if now - self._alerted_pruned_t >= 60.0:
            # 1분마다: ALERTED_KEEP_SEC 동안 이벤트 후보가 되지 않은 객체를 알람 기록에서 지웁니다(오래 켜 둬도 쌓이지 않게).
            self._alerted_pruned_t = now
            for tid in [t for t, seen in self._alerted_seen.items() if now - seen > self.ALERTED_KEEP_SEC]:
                self.alerted.pop(tid, None)
                del self._alerted_seen[tid]
                for key in [k for k in self.last_evt_t if isinstance(k, tuple) and k[1] == tid]:
                    del self.last_evt_t[key]   # 객체별 쿨다운 기록도 같이 지움

        return t_main, t_topdown, {t: info['evt'] for t, info in self.visual_alarms.items()}, newly_triggered_events

    def draw(self, fr, t_main, t_topdown, alarms, connected=True, inference_shape=None, for_record=False):
        """카메라 한 대의 화면(박스·ROI·상태 글자)을 그립니다.

        과속 카메라는 GUI에서 받은 원본(화면용) 프레임에 추론 좌표를 변환해 그리고 레이더 속도·투영점을 표시합니다.
        그 외 카메라는 추론 프레임에 그대로 그립니다(inference_shape 없음 = 배율 1).
        for_record=True는 관제 영상용 녹화 그림입니다. 관제 요청으로 AI FPS와 객체 점수(conf)를 적지 않습니다."""
        if fr is None or not connected:
            blank = np.zeros((360, 640, 3), dtype=np.uint8)
            cv2.putText(blank, f"CAM {self.cam_id} NO SIGNAL", (50, 180), cv2.FONT_HERSHEY_SIMPLEX, 1, (0,0,255), 1)
            cv2.putText(blank, self.ip, (50, 220), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255,255,255), 1)
            return blank

        h_frame, w_frame = fr.shape[:2]
        infer_h, infer_w = inference_shape[:2] if inference_shape is not None else (h_frame, w_frame)
        scale = np.array([w_frame / infer_w, h_frame / infer_h])

        def display_point(x, y):
            return int(x * scale[0]), int(y * scale[1])

        # 글자·선 크기는 그리는 화면 폭에 비례합니다(가로 720 = 1배). 모자이크가 화면마다 다른 비율로 줄여도
        # 칸 안에서 같은 크기로 보이게 합니다.
        ui = max(1.0, w_frame / 720.0)

        def fs(v):
            return v * ui

        def th(v):
            return max(1, int(round(v * ui)))

        def px(v):
            return int(round(v * ui))

        def hud_text(text, org, color, size, align_right=False):
            """검은 바탕 위에 상태 글자를 씁니다(영상 밝기와 상관없이 읽히게)."""
            (tw, tht), base = cv2.getTextSize(text, cv2.FONT_HERSHEY_SIMPLEX, fs(size), th(1))
            x, y = (org[0] - tw, org[1]) if align_right else org
            cv2.rectangle(fr, (x - px(4), y - tht - px(4)), (x + tw + px(4), y + base + px(2)), (0, 0, 0), -1)
            cv2.putText(fr, text, (x, y), cv2.FONT_HERSHEY_SIMPLEX, fs(size), color, th(1), cv2.LINE_AA)

        if len(alarms) > 0:
            cv2.rectangle(fr, (0, 0), (w_frame, h_frame), (0, 0, 255), th(20))

        if len(self.roi_poly) > 2:
            # YT 작업 차선 ROI(4번)는 초록입니다(노랑은 5번 위험구역). Backreach가 있으면 Backreach 감시 영역이라 노랑 그대로입니다.
            roi_color = (0, 255, 0) if self.yt_monitor is not None and BACKREACH_EVENT not in self.handlers else (0, 255, 255)
            cv2.polylines(fr, [(np.asarray(self.roi_poly) * scale).astype(np.int32)], True, roi_color, th(2))
        zone_handler = self.handlers.get(YT_ZONE_PERSON_EVENT)
        if zone_handler is not None and self.yt_monitor is not None:
            # YT 위험구역(5번, 노랑, 차선과 나란한 사변형)과 운전자 하차 구역(주황): 반투명으로 칠하고 테두리를 그립니다.
            shapes = [((0, 140, 255) if where.get("hds_kind") == "driver" else (0, 255, 255),
                       (np.asarray(zone) * scale).astype(np.int32)) for where, zone in
                      zone_handler.zone_shapes(self.yt_monitor.snapshot)]
            if shapes:
                layer = fr.copy()
                for color, poly in shapes:
                    cv2.fillPoly(layer, [poly], color)
                fr[:] = cv2.addWeighted(fr, 0.7, layer, 0.3, 0)
                for color, poly in shapes:
                    cv2.polylines(fr, [poly], True, color, th(2))
        for p1, p2 in zip(self.roi_lines[0::2], self.roi_lines[1::2]):
            cv2.line(fr, display_point(*p1), display_point(*p2), (0, 0, 255), th(2))

        radar_display = (self.radar_display or {}) if SPEEDING_EVENT in self.events else {}
        radar_by_box = radar_display.get('by_box', [])
        radar_points = radar_display.get('points', [])

        def radar_row_for(box):
            # 레이더 연결은 과속 전용 추적기 박스 기준이므로, 화면의 trk_main 박스와 가장 많이 겹치는 것을 씁니다.
            best = max(((calculate_iou(box, b), row) for b, row in radar_by_box), key=lambda x: x[0], default=(0.0, None))
            return best[1] if best[0] >= 0.5 else None

        # 메인 모델 트랙은 과속 카메라에만 있고, 차량(승용차·트럭·야드트럭)과 과속 대상이 아닌 물체(컨테이너·리치스태커)를
        # 표시합니다.
        allowed_classes = set(RADAR_BOX_CLASSES)

        for t in t_main:
            tid = int(t[4])
            cls_id = int(t[6])
            is_alarmed = tid in alarms

            if not is_alarmed and cls_id not in allowed_classes:
                continue

            color = (0, 0, 255) if is_alarmed else (0, 255, 0)
            thickness = th(1)

            if tid in self.trk_main.tracks:
                hist = list(self.trk_main.tracks[tid]['history'])
                if len(hist) > 1:
                    cv2.polylines(fr, [(np.asarray(hist) * scale).astype(np.int32)], False, color, th(1), cv2.LINE_AA)

            if cls_id == ID_G_PERSON: label = f"Person [{tid}]"
            elif cls_id == ID_PERSON_LOW: label, color = f"LowBody [{tid}]", (0, 150, 0)
            elif cls_id == ID_G_CAR: label, color = f"Car [{tid}]", (255, 100, 0)
            elif cls_id == ID_G_TRUCK: label, color = f"LineTruck [{tid}]", (255, 100, 0)
            elif cls_id == ID_CONTAINER: label, color = f"Container [{tid}]", (160, 160, 160)
            elif cls_id == ID_REACHSTACKER: label, color = f"ReachStacker [{tid}]", (160, 160, 160)
            elif cls_id == ID_YARDTRUCK: label, color = f"YardTruck [{tid}]", (255, 100, 0)
            else: label = f"OBJ [{tid}]"
            # 객체 점수(conf): 추적이 마지막으로 맞춘 검출의 점수입니다(관제 영상에는 적지 않음).
            if not for_record:
                label = f"{label} {float(t[5]):.2f}"

            if is_alarmed:
                color = (0, 0, 255)
                label = f"ALARM: {label}"

            p1, p2 = display_point(t[0], t[1]), display_point(t[2], t[3])
            cv2.rectangle(fr, p1, p2, color, thickness)
            cv2.putText(fr, label, (p1[0], p1[1] - px(5)), cv2.FONT_HERSHEY_SIMPLEX, fs(0.6), color, th(1))
            radar_row = radar_row_for([float(c) for c in t[:4]]) if radar_by_box else None
            if radar_row is not None:
                # 레이더와 연결된 차량: 박스 위에 레이더 속도(최근 0.5초 중앙값). 기준 초과면 빨간색.
                speed_color = (0, 0, 255) if radar_row['over'] else (0, 255, 255)
                cv2.putText(fr, f"{radar_row['speed_kmh']:.0f} km/h", (p1[0], max(px(15), p1[1] - px(28))),
                            cv2.FONT_HERSHEY_SIMPLEX, fs(0.8), speed_color, th(2))

        for uv, row in radar_points:
            # 투영된 레이더 점(보정 확인용). 연결되지 않은 점도 표시합니다.
            pt = display_point(*uv)
            cv2.circle(fr, pt, px(5), (255, 0, 255), -1)
            cv2.putText(fr, f"R{row['radar_id']}", (pt[0] + px(6), pt[1] - px(4)), cv2.FONT_HERSHEY_SIMPLEX, fs(0.4),
                        (255, 0, 255), th(1))

        # topdown의 모든 객체를 같은 형식(클래스 [ID] 점수)으로 표시합니다. 경고 객체는 빨간색.
        for t in (t_topdown if t_topdown is not None else []):
            tid, cls_id = int(t[4]), int(t[6])
            is_alarmed = (TOPDOWN_TID_BASE + tid) in alarms
            name = TOPDOWN_CLASS_NAMES[cls_id] if 0 <= cls_id < len(TOPDOWN_CLASS_NAMES) else "OBJ"
            if name == "PERSON": label, color = f"Person [{tid}]", (0, 255, 0)
            elif name == "VEHICLE": label, color = f"Car [{tid}]", (255, 100, 0)
            else: label, color = f"{name} [{tid}]", (0, 255, 0)
            if not for_record:
                label = f"{label} {float(t[5]):.2f}"
            if is_alarmed:
                color = (0, 0, 255)
                label = f"ALARM: {label}"
            if tid in self.trk_topdown.tracks:
                hist = list(self.trk_topdown.tracks[tid]['history'])
                if len(hist) > 1:
                    cv2.polylines(fr, [(np.asarray(hist) * scale).astype(np.int32)], False, color, th(1), cv2.LINE_AA)
            p1, p2 = display_point(t[0], t[1]), display_point(t[2], t[3])
            cv2.rectangle(fr, p1, p2, color, th(1))
            cv2.putText(fr, label, (p1[0], p1[1] - px(5)), cv2.FONT_HERSHEY_SIMPLEX, fs(0.6), color, th(1))

        if self.yt_monitor is not None:
            # YT 양하 감시: 적재영역(빨강)·하락 예측 바닥면(정상 초록, 이탈 자홍)·대기 시간(위험구역 노랑은 위에서 그림)
            yt_draw_overlay(fr, self.yt_monitor.snapshot, scale=scale, ui=ui)

        hud_y = px(20)
        hud_text(f"CAM {self.cam_id}", (px(10), hud_y), (0, 255, 255), 0.55)
        hud_y += px(24)
        if not for_record:
            # AI FPS가 목표(10) 이상이면 초록, 미만이면 빨강
            fps_color = (0, 255, 0) if self.current_fps >= 10.0 else (0, 0, 255)
            hud_text(f"AI FPS: {self.current_fps:.1f}", (px(10), hud_y), fps_color, 0.55)
            hud_y += px(24)

        if BACKREACH_EVENT in self.handlers:
            backreach_on = (self._last_backreach_state or (None, None))[0]
            monitoring = backreach_on == 1 and self.receiver_event_status.get(BACKREACH_EVENT, True) is not False
            # Backreach 감시 ON·OFF(ON = 스프레더로 감시 ON이고 관제 전송 켜짐)
            hud_text(f"BACKREACH {'ON' if monitoring else 'OFF'}", (px(10), hud_y),
                     (0, 255, 0) if monitoring else (0, 200, 255), 0.5)
            hud_y += px(24)

        if self.yt_monitor is not None:
            # 보이는 YT 수와 그중 양하 감시 중인 수
            units = self.yt_monitor.snapshot.get("units", [])
            armed = sum(1 for unit in units if unit["armed"])
            hud_text(f"YT DISCHARGE: {armed} / {len(units)}", (px(10), hud_y),
                     (0, 255, 0) if armed else (0, 200, 255), 0.5)
            hud_y += px(24)

        # 센서 객체 ID/속도는 별도 상태로 표시합니다. RGB 박스에 임의로 연결하지 않습니다.
        radar_status_lines = getattr(self.radar_provider, 'get_status_lines', None) if SPEEDING_EVENT in self.events else None
        if callable(radar_status_lines):
            for text in radar_status_lines():
                hud_text(text, (px(10), hud_y), (0, 215, 255), 0.45)
                hud_y += px(20)

        if not for_record:
            # 이 카메라의 스피커(SIP) 알람 상태: 요청(노랑) → 성공(초록)/실패(빨강), SPEAKER_HUD_SEC 동안
            site = SITE_SOUND_BY_CAM.get(str(self.cam_id))
            now = time.monotonic()
            for key in ([("sip", site[0])] if site else []):
                text, state, at = SPEAKER_HUD.get(key, (None, None, 0.0))
                if text and now - at <= SPEAKER_HUD_SEC:
                    hud_text(text, (px(10), hud_y), {"wait": (0, 255, 255), "ok": (0, 255, 0)}.get(state, (0, 0, 255)), 0.45)
                    hud_y += px(20)

        active_alarms = set(alarms.values())

        y_pos = px(20)
        for evt in self.events:
            display_name = EVENT_REGISTRY[evt].gui_name if evt in EVENT_REGISTRY else evt.upper()
            color = (0, 0, 255) if evt in active_alarms else (0, 255, 0)
            prefix = "[!] " if evt in active_alarms else " -  "
            api_type = receiver_event_type(evt, ((self.conf.get("event_config") or {}).get(evt) or {}).get("api_event_type"))
            if (self.receiver_event_status.get(evt, True) is False or not receiver_send_enabled(self.cam_id)
                    or receiver_event_off_hours(self.cam_id, evt, datetime.datetime.now(pytz.timezone("Asia/Seoul")))):
                # 설정에서 관제 전송을 끈 이벤트(cameras.json receiver_event_status false·지금이 receiver_event_off_hours
                # 시간대, system_config.json receiver.enabled false·cctv_ids에 없는 카메라): 관제 전송만 꺼짐(판정은 계속).
                color, prefix = (160, 160, 160), "[API OFF] "
            elif receiver_alarm_off(api_type):
                # 관제 activeSettings false: 현장 알람(스피커)만 꺼짐(판정·관제 전송은 계속).
                color, prefix = (0, 165, 255), "[ALARM OFF] "
            hud_text(f"{prefix}{display_name}", (w_frame - px(10), y_pos), color, 0.5, align_right=True)
            y_pos += px(24)

        return fr
# ==========================================
# [11]  Platform 송수신 모듈
# ==========================================
def get_system_temperature():
    """OS 환경(Linux, Edge Device 등)에 맞게 시스템 온도를 안전하게 수집합니다."""
    try:
        # 1차 시도: psutil 센서. CPU 센서(coretemp 등)를 먼저 읽습니다. 메인보드 ACPI 센서(acpitz)는 값이 고정인
        # 장비가 있어(단말기 .54는 늘 27.8°C, 실제 CPU는 약 58°C) CPU 센서가 없을 때만 씁니다.
        if hasattr(psutil, "sensors_temperatures"):
            temps = psutil.sensors_temperatures() or {}
            for name in ("coretemp", "k10temp", "zenpower", "cpu_thermal", "cpu-thermal", "soc_thermal"):
                entries = temps.get(name) or []
                package = [e for e in entries if str(e.label or "").lower().startswith(("package", "tctl", "tdie"))]
                if package or entries:
                    return float((package or entries)[0].current)
            for name, entries in temps.items():
                for entry in entries:
                    return float(entry.current)

        # 2차 시도: 리눅스/엣지 단말(Jetson, Raspberry Pi 등)의 하드웨어 파일 직접 참조
        temp_path = "/sys/class/thermal/thermal_zone0/temp"
        if os.path.exists(temp_path):
            with open(temp_path, "r") as f:
                return float(f.read().strip()) / 1000.0
    except Exception as e:
        logger.debug(f"온도 센서 읽기 실패 (해당 OS 미지원): {e}")

    return 0.0 # 센서가 없는 PC 환경 등의 폴백(Fallback)

def get_npu_temperature():
    """dxrt-cli 명령어를 통해 DeepX NPU의 최대 온도를 파싱하여 반환합니다."""
    if not HAS_DX_ENGINE:
        return 0.0
    try:
        # 터미널 명령어 실행 (응답 지연 방지를 위해 2초 타임아웃)
        output = subprocess.check_output(["dxrt-cli", "-s"], stderr=subprocess.DEVNULL, text=True, timeout=2)
        # 정규식으로 "temperature XX'C" 패턴을 모두 검색
        temps = re.findall(r"temperature\s+(\d+)'C", output)
        if temps:
            return float(max(int(t) for t in temps))
    except Exception:
        pass
    return 0.0

def get_npu_usage():
    """NPU 코어별 사용률(%) 목록과 NPU 메모리(사용 GiB, 전체 GiB, 사용 %)를 돌려줍니다. 못 읽으면 ([], None).
    dxrt-cli와 파이썬 API에는 이 값이 없어서, dxtop을 가상 터미널(script)로 2초 띄워 받은 화면에서 읽습니다(약 4초)."""
    if not HAS_DX_ENGINE or shutil.which("dxtop") is None or shutil.which("script") is None:
        return [], None
    path = f"/tmp/dxtop_status_{os.getpid()}.txt"
    try:
        subprocess.run(["timeout", "2", "script", "-qfc", "dxtop", path], stdin=subprocess.DEVNULL,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       env=dict(os.environ, TERM="xterm"), timeout=10)
        with open(path, "rb") as f:
            text = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b[()][A-Z0-9]|\x1b[=>]", "", f.read().decode("utf-8", "ignore"))
    except Exception:
        return [], None
    finally:
        try:
            os.remove(path)
        except OSError:
            pass
    util = [float(v) for v in re.findall(r"Util:\s*([0-9.]+)%", text)[-3:]]  # 마지막 화면의 코어 3개
    mem = re.findall(r"([0-9.]+) ([KMG]iB) / ([0-9.]+) GiB \(([0-9.]+)%\)", text)
    if not mem:
        return util, None
    used, unit, total, pct = mem[-1]
    used_gib = float(used) * {"KiB": 1 / 1048576, "MiB": 1 / 1024, "GiB": 1.0}[unit]
    return util, (used_gib, float(total), float(pct))


class HealthCheckDaemon:
    def __init__(self, crane_id, version, interval_sec, cams, config_file=CONFIG_CAMERAS_FILE):
        self.crane_id = crane_id
        self.version = version
        self.interval = max(1, int(interval_sec))
        self.running = True
        self.url = receiver_url("health_check")
        self.cams = list(cams)
        self.config_file = config_file
        self._config_lock = threading.Lock()
        self._roi_snapshot_refresh_cctv_ids = set()
        self._roi_snapshot_refresh_lock = threading.Lock()
        self._consecutive_failures = 0
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    @staticmethod
    def _clean_cctv_ids(cctv_ids):
        return {str(cctv_id).strip() for cctv_id in (cctv_ids or []) if str(cctv_id or "").strip()}

    def request_roi_snapshot_refresh(self, cctv_ids=None, reason=""):
        ids = self._clean_cctv_ids(cctv_ids)
        if not ids:
            return False

        with self._roi_snapshot_refresh_lock:
            before = set(self._roi_snapshot_refresh_cctv_ids)
            self._roi_snapshot_refresh_cctv_ids.update(ids)
            pending = set(self._roi_snapshot_refresh_cctv_ids)

        logger.info(
            f"[Health Check] ROI snapshot refresh requested | "
            f"craneId={self.crane_id} cctvIds={','.join(sorted(ids))} "
            f"pending={','.join(sorted(pending))} reason={reason or 'unspecified'}"
        )
        return pending != before

    def get_roi_snapshot_refresh_cctv_ids(self):
        with self._roi_snapshot_refresh_lock:
            return set(self._roi_snapshot_refresh_cctv_ids)

    def clear_roi_snapshot_refresh(self, cctv_ids=None, reason=""):
        ids = self._clean_cctv_ids(cctv_ids)
        if not ids:
            return False

        with self._roi_snapshot_refresh_lock:
            before = set(self._roi_snapshot_refresh_cctv_ids)
            self._roi_snapshot_refresh_cctv_ids.difference_update(ids)
            cleared = before - set(self._roi_snapshot_refresh_cctv_ids)
            pending = set(self._roi_snapshot_refresh_cctv_ids)

        if cleared:
            logger.info(
                f"[Health Check] ROI snapshot refresh cleared | "
                f"craneId={self.crane_id} cctvIds={','.join(sorted(cleared))} "
                f"pending={','.join(sorted(pending)) or '-'} reason={reason or 'unspecified'}"
            )
            return True
        return False

    @staticmethod
    def _decode_jsonish(value):
        if isinstance(value, dict):
            return value
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return {}
            return json.loads(text)
        return value

    @staticmethod
    def _coerce_roi_norm_points(value):
        value = HealthCheckDaemon._decode_jsonish(value)
        if value is None:
            return []
        if not isinstance(value, list):
            raise ValueError(f"ROI norm value must be a list, got {type(value).__name__}")

        points = []
        for point in value:
            if isinstance(point, dict):
                x = point.get("x")
                y = point.get("y")
            elif isinstance(point, (list, tuple)) and len(point) >= 2:
                x, y = point[0], point[1]
            else:
                raise ValueError(f"Invalid ROI point: {point!r}")
            points.append([round(float(x), 6), round(float(y), 6)])
        return points

    @classmethod
    def _extract_roi_norm_updates(cls, roi_json):
        payload = cls._decode_jsonish(roi_json)
        if not isinstance(payload, dict):
            return None

        candidates = [payload]
        for nested_key in ("roiInfo", "roi_info"):
            if nested_key not in payload:
                continue
            nested = cls._decode_jsonish(payload.get(nested_key))
            if isinstance(nested, dict):
                candidates.append(nested)

        for candidate in candidates:
            updates = {}
            if "roi_poly_norm" in candidate:
                updates["roi_poly_norm"] = cls._coerce_roi_norm_points(candidate.get("roi_poly_norm"))
            if "roi_lines_norm" in candidate:
                updates["roi_lines_norm"] = cls._coerce_roi_norm_points(candidate.get("roi_lines_norm"))
            if updates:
                return updates
        return None

    def _find_camera_by_cctv_id(self, cctv_id):
        cctv_text = str(cctv_id or "").strip()
        if not cctv_text:
            return None

        for cam in self.cams:
            if cctv_text in (str(cam.cam_id), str(cam.ip)):
                return cam
        return None

    def _apply_roi_settings_from_response(self, response_payload):
        if not isinstance(response_payload, dict):
            return []

        data = response_payload.get("data")
        if not isinstance(data, dict):
            return []

        # 보정(rectify)을 켠 카메라도 roiSettings는 원본 화면 좌표로 받습니다(create_roi_snapshot 주석).
        roi_settings = data.get("roiSettings")
        if not roi_settings:
            return []
        if not isinstance(roi_settings, list):
            logger.warning(f"[Health Check] roiSettings ignored because it is not a list: {type(roi_settings).__name__}")
            return []

        handled_cctv_ids = []
        changed = False
        runtime_updates = []

        with self._config_lock:
            try:
                if os.path.exists(self.config_file):
                    with open(self.config_file, "r", encoding="utf-8") as f:
                        camera_configs = json.load(f)
                else:
                    camera_configs = {}
            except Exception as e:
                logger.error(f"[Health Check] failed to load cameras config for ROI update: {e}")
                return []

            if not isinstance(camera_configs, dict):
                logger.error("[Health Check] cameras config is not an object; ROI update skipped")
                return []

            for item in roi_settings:
                if not isinstance(item, dict):
                    logger.warning(f"[Health Check] invalid roiSettings item ignored: {item!r}")
                    continue

                cam = self._find_camera_by_cctv_id(item.get("cctvId"))
                if cam is None or not receiver_camera_allowed(cam.cam_id):
                    logger.warning(f"[Health Check] ROI settings camera not found or excluded: cctvId={item.get('cctvId')!r}")
                    continue

                try:
                    roi_updates = self._extract_roi_norm_updates(item.get("roiJson"))
                except Exception as e:
                    logger.warning(
                        f"[Health Check] ROI settings parse failed: "
                        f"cctvId={item.get('cctvId')!r} error={e}"
                    )
                    continue

                if not roi_updates:
                    logger.info(
                        f"[Health Check] ROI settings has no norm keys; treated as initial setup: "
                        f"cctvId={item.get('cctvId')!r}"
                    )
                    continue

                disk_conf = camera_configs.get(cam.ip)
                new_conf = dict(cam.conf)
                if isinstance(disk_conf, dict):
                    new_conf.update(disk_conf)

                item_changed = False
                for key, value in roi_updates.items():
                    key_was_present = key in new_conf
                    old_value = new_conf.get(key)
                    try:
                        old_norm = self._coerce_roi_norm_points(old_value) if key_was_present else None
                    except Exception:
                        old_norm = old_value

                    if (not key_was_present) or old_norm != value:
                        new_conf[key] = value
                        item_changed = True

                if item_changed:
                    camera_configs[cam.ip] = new_conf
                    runtime_updates.append((cam, new_conf, roi_updates))
                    handled_cctv_ids.append(str(cam.cam_id))
                    changed = True
                else:
                    logger.info(
                        f"[Health Check] ROI settings unchanged; pending kept: "
                        f"cctvId={item.get('cctvId')!r} keys={','.join(sorted(roi_updates.keys()))}"
                    )

            if changed:
                try:
                    temp_path = f"{self.config_file}.tmp"
                    with open(temp_path, "w", encoding="utf-8") as f:
                        json.dump(camera_configs, f, indent=4, ensure_ascii=False)
                    os.replace(temp_path, self.config_file)
                except Exception as e:
                    logger.error(f"[Health Check] failed to write cameras config for ROI update: {e}")
                    return []

        for cam, new_conf, roi_updates in runtime_updates:
            try:
                cam.update_config(new_conf)
                logger.info(
                    f"[Health Check] ROI settings applied: "
                    f"cctvId={cam.cam_id} camera={cam.ip} keys={','.join(sorted(roi_updates.keys()))} "
                    f"poly={len(control_roi_poly_norm(new_conf))} "
                    f"lines={len(new_conf.get('roi_lines_norm', []) or [])}"
                )
            except Exception as e:
                logger.error(f"[Health Check] runtime ROI update failed: cctvId={cam.cam_id} error={e}")

        return handled_cctv_ids

    def build_event_status(self):
        statuses = {}
        for cam in self.cams:
            if not receiver_camera_allowed(cam.cam_id):
                continue
            with cam.lock:
                for name in cam.events:
                    config = deep_merge_dict(SYS_CFG["event_config"].get(name, {}),
                                             cam.conf.get("event_config", {}).get(name, {}))
                    try:
                        event_type = receiver_event_type(name, config.get("api_event_type"))
                    except (TypeError, ValueError):
                        continue
                    remote_name = RECEIVER_EVENT_NAMES.get(event_type)
                    if remote_name:
                        # 이벤트 설정 상태입니다. Backreach 감시 ON·OFF(스프레더)나 현재 검출 유무와는 별개입니다.
                        enabled = name in cam.handlers and cam.receiver_event_status.get(name, True) is not False
                        statuses[remote_name] = statuses.get(remote_name, False) or enabled
        return [{"event_type": name, "event_status": enabled} for name, enabled in sorted(statuses.items())]

    @staticmethod
    def _apply_active_settings(payload):
        """응답의 activeSettings(이벤트별 관제 전송 켜짐)와 activeStreaming(이벤트 영상 전송)을 기억합니다.
        없거나 형식이 틀린 값은 건너뛰고 전 값을 둡니다. 바뀔 때만 로그를 남깁니다."""
        global RECEIVER_ACTIVE_STREAMING
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return
        active = {item["eventType"]: item["eventStatus"] for item in (data.get("activeSettings") or [])
                  if isinstance(item, dict) and isinstance(item.get("eventType"), str)
                  and isinstance(item.get("eventStatus"), bool)}
        if any(RECEIVER_ACTIVE_SETTINGS.get(name) is not value for name, value in active.items()):
            RECEIVER_ACTIVE_SETTINGS.update(active)
            logger.info(f"[Health Check] 관제 이벤트 설정(activeSettings, false면 현장 알람만 끄고 관제 전송은 함): {active}")
        streaming = data.get("activeStreaming")
        if isinstance(streaming, bool) and streaming is not RECEIVER_ACTIVE_STREAMING:
            RECEIVER_ACTIVE_STREAMING = streaming
            logger.info(f"[Health Check] 관제 이벤트 영상 전송(activeStreaming): {streaming}")

    def post_health(self, data):
        if not self.url or not receiver_send_enabled():
            return None
        return requests.post(self.url, headers={"accept": "application/json"}, data=data, timeout=10,
                             verify=SYS_CFG["health_check"]["verify_tls"])

    def _run(self):
        while self.running:
            try:
                # 1. 시스템 자원 및 하드웨어 정보 수집
                cpu = psutil.cpu_percent(interval=1.0)
                mem = psutil.virtual_memory().percent
                sys_temp = get_system_temperature()
                npu_temp = get_npu_temperature()
                npu_util, npu_mem = get_npu_usage()

                # 디스크 용량 수집
                disk_usage = shutil.disk_usage(PROJECT_ROOT)
                disk_free_gb = disk_usage.free / (1024 ** 3)
                disk_total_gb = disk_usage.total / (1024 ** 3)

                # 카메라 연결 상태 확인
                total_cams = len(self.cams)
                active_cams = 0
                zombie_cams = 0
                current_time_for_check = time.time()

                for cam in self.cams:
                    if cam.reader.connected:
                        last_t = cam.reader.last_t
                        # 마지막 프레임 수신 시간이 WATCHDOG_TIMEOUT(기본 30초)을 초과했다면 데드락(좀비)으로 간주
                        if current_time_for_check - last_t > WATCHDOG_TIMEOUT:
                            zombie_cams += 1
                        else:
                            active_cams += 1

                # ISO 8601 포맷 타임스탬프
                reported_at = now_kst().strftime('%Y-%m-%dT%H:%M:%S')

                # API 데이터 (API 서버가 NPU 온도를 모를 수 있으므로, 둘 중 가장 높은 위험 온도를 대표로 보냅니다)
                data = {
                    "craneId": str(self.crane_id),
                    "reportedAt": reported_at,
                    "cpuUsage": round(cpu, 1),
                    "memoryUsage": round(mem, 1),
                    "temperature": round(max(sys_temp, npu_temp), 1),
                    "softwareVersion": self.version,
                    "isRoiSetupRequired": False,
                    "eventStatus": json.dumps(self.build_event_status(), ensure_ascii=False),
                }

                response = self.post_health(data)
                api_status = "DISABLED"

                # 2. 결과 종합 및 로깅
                if response is not None:
                    comm_stat("health", "ok" if receiver_response_ok(response) else "failed")
                if response is not None and receiver_response_ok(response):
                    api_status = "OK"
                    if self._consecutive_failures > 0:
                        api_status = f"RECOVERED({self._consecutive_failures})"
                    self._consecutive_failures = 0

                    try:
                        payload = response.json()
                        logger.debug("[Health Check] response=%s", json.dumps(to_json_safe(payload), ensure_ascii=False)[:2000])
                        self._apply_active_settings(payload)
                        updated_ids = self._apply_roi_settings_from_response(payload)
                        if updated_ids:
                            self.request_roi_snapshot_refresh(updated_ids, reason="roi_settings_applied_from_health_response")
                    except Exception:
                        logger.exception("[Health Check] response settings could not be applied")
                elif response is not None:
                    self._consecutive_failures += 1
                    api_status = f"FAIL({response.status_code})"
                    logger.error("[Health Check] HTTP=%s response=%s", response.status_code, response.text[:1000])

                # 좀비 스레드(Deadlock) 상태를 명시적으로 모니터링 로그에 추가
                # NPU: 코어 3개 사용률, NPU_MEM: NPU 메모리 사용/전체(못 읽으면 -)
                npu_util_text = "/".join(f"{u:.0f}%" for u in npu_util) or "-"
                npu_mem_text = f"{npu_mem[0]:.2f}/{npu_mem[1]:.2f}GiB({npu_mem[2]:.0f}%)" if npu_mem else "-"
                logger.info(
                    f"📊 [SYSTEM STATUS] API:{api_status} | CAM:{active_cams}/{total_cams} (Zombie:{zombie_cams}) | "
                    f"CPU:{cpu:.1f}% | MEM:{mem:.1f}% | DISK:{disk_free_gb:.1f}/{disk_total_gb:.1f}GB | "
                    f"TEMP(Sys/NPU):{sys_temp:.1f}'C/{npu_temp:.1f}'C | NPU:{npu_util_text} | NPU_MEM:{npu_mem_text}"
                )

            except Exception as e:
                comm_stat("health", "failed")
                self._consecutive_failures += 1
                logger.error(f"🚨 [Health Check] 네트워크/데이터 수집 실패 (누적:{self._consecutive_failures}): {e}")

            # interval(기본 60초) 대기하되, 프로세스 종료 신호(running)를 1초마다 감시
            for _ in range(self.interval):
                if not self.running:
                    break
                time.sleep(1)

    def stop(self):
        self.running = False
        if self.thread.is_alive():
            self.thread.join(timeout=2.0)


def resolve_gui_mode(cli_gui):
    """--gui이거나 system_config.json gui.display(예 ":0") 화면에 붙을 수 있으면 GUI 모드(11/29).
    붙을 수 있을 때만 DISPLAY·XAUTHORITY를 넣고, 못 붙으면 경고하고 화면 없이 돕니다(로그아웃 등으로 판정이 멈추지 않게)."""
    if cli_gui:
        return True
    cfg = SYS_CFG.get("gui") or {}
    disp = str(cfg.get("display") or "").strip()
    if not disp:
        return False
    env = dict(os.environ, DISPLAY=disp, XAUTHORITY=str(cfg.get("xauthority") or os.path.expanduser("~/.Xauthority")))
    try:
        ok = subprocess.run(["xset", "-q"], env=env, capture_output=True, timeout=5).returncode == 0
    except Exception:   # xset이 없으면 X 소켓이 있는지만 봅니다
        ok = os.path.exists(f"/tmp/.X11-unix/X{disp.lstrip(':').split('.')[0]}")
    if ok:
        os.environ.update(DISPLAY=env["DISPLAY"], XAUTHORITY=env["XAUTHORITY"])
    else:
        logger.warning(f"[시스템 모드] system_config.json gui.display {disp} 화면에 못 붙어 화면 없이 켭니다")
    return ok


def main():
    parser = argparse.ArgumentParser(description="Edge AI CCTV Event Detection (DeepX NPU)")
    parser.add_argument('--gui', action='store_true', help="GUI 모드를 활성화하여 모니터에 영상을 렌더링합니다.")
    args = parser.parse_args()

    is_gui_mode = resolve_gui_mode(args.gui)

    if not is_gui_mode:
        logger.info("[시스템 모드] CLI (Headless) 모드로 동작합니다. (렌더링 생략으로 CPU 부하 최소화)")
    else:
        logger.info(f"[시스템 모드] GUI 모드로 동작합니다. ({'--gui 플래그' if args.gui else 'system_config.json gui.display ' + os.environ.get('DISPLAY', '')})")

    rtsp_list = load_rtsp_list_from_csv(CAMERA_LIST_FILE)
    if not rtsp_list:
        logger.error(f"카메라 목록 파일({CAMERA_LIST_FILE})을 확인하십시오.")
        return

    config_file = CONFIG_CAMERAS_FILE
    camera_configs = {}

    # 파일 로그는 늘 DEBUG까지 남기고, 콘솔 출력만 사용자 선택에 따릅니다.
    if guarded_input(">> CLI 디버그 출력을 활성화하시겠습니까? (파일 로그는 항상 상세히 기록됩니다) [y/N]: ").strip().lower() == 'y':
        stream_handler.setLevel(logging.DEBUG)
        logger.debug("디버그 모드가 활성화되었습니다. 콘솔 상세 로깅이 시작됩니다.")

    run_wizard = not os.path.exists(config_file)
    if run_wizard:
        logger.warning("설정 파일(cameras.json)이 없어 터미널 마법사를 실행합니다.")
    else:
        try:
            with open(config_file, 'r', encoding='utf-8') as f:
                camera_configs = json.load(f)
        except Exception as e:
            logger.error(f"cameras.json 로드 실패: {e}")
        if guarded_input(">> 기존 설정(cameras.json)을 무시하고 ROI 및 이벤트를 재설정하시겠습니까? [y/N]: ").strip().lower() == 'y':
            logger.info("기존 설정을 무시하고 터미널 마법사를 실행합니다.")
            run_wizard = True
    if run_wizard:
        wizard_receiver_site()
        camera_configs = run_wizard_batch_mode(rtsp_list, camera_configs)
        try:
            with open(config_file, 'w', encoding='utf-8') as f:
                json.dump(camera_configs, f, indent=4)
        except Exception as e:
            logger.error(f"cameras.json 저장 실패: {e}")

    models_cfg = SYS_CFG["models"]
    # 설정된 이벤트가 쓰는 모델만 올립니다(event_model_keys). 과속: 메인 모델 V2(speeding.dxnn: 승용차·트럭·컨테이너·리치스태커·야드트럭),
    # Backreach·YT: topdown(같은 엔진을 같이 씀).
    # 실행 중 cameras.json에 이벤트가 추가되면 load_event_models가 그때 모델을 올립니다.
    event_models = {}

    def load_event_models(events):
        for key in event_model_keys(events):
            if key in event_models:
                continue
            topdown = key == TOPDOWN_MODEL
            event_models[key] = YoLoDeepX(
                resolve_model_path(models_cfg[key]),
                output_format=get_model_output_format(key),
                pool_size=get_model_engine_pool_size(key),
                use_ort=SYS_CFG["model_use_ort"].get(key) if topdown else None,
                match_input_shape=topdown,
                max_det=1000 if topdown else None,
            )
            if key == TOPDOWN_MODEL:
                # 올린 topdown이 9클래스(이름표)인지 봅니다. 다르면 클래스 번호가 어긋나 경고합니다.
                check_topdown_class_count(event_models[key].raw_yolo_num_classes())
            apply_class_confidences(event_models[key], key)

    configured_events = {evt for conf in camera_configs.values() if isinstance(conf, dict) for evt in conf.get('events', [])}
    try:
        logger.info(f"DeepX 모델을 NPU 메모리로 할당 중... (설정된 이벤트: {sorted(configured_events)})")
        load_event_models(configured_events)

        # 얼굴(face.dxnn, PPU)과 번호판(plate.dxnn, raw YOLO: 앞 4칸이 중심 x·y·폭·높이) 모델.
        # 번호판 엔진은 과속 번호판 인식(PLR)도 같이 씁니다(PLATE_DETECTOR).
        global PLATE_DETECTOR
        d_face = YoLoDeepX(
            resolve_model_path(models_cfg["FACE"]),
            output_format=get_model_output_format("FACE"),
            pool_size=get_model_engine_pool_size("FACE")
        )
        d_plate = PLATE_DETECTOR = YoLoDeepX(
            resolve_model_path(models_cfg["PLATE"]),
            output_format=get_model_output_format("PLATE"),
            pool_size=get_model_engine_pool_size("PLATE")
        )
        apply_class_confidences(d_face, "FACE")
        apply_class_confidences(d_plate, "PLATE")
    except Exception as e:
        logger.error(f"모델 로드 실패. 경로를 확인하십시오: {e}")
        return

    def make_camera(ip, conf, cam_id):
        events = conf.get('events', [])
        return Camera(
            ip, conf,
            event_models.get("MAIN_V2") if "MAIN_V2" in event_model_keys(events) else None,
            d_face, d_plate, cam_id=cam_id,
            det_topdown=event_models.get(person_pass_model(events)) if person_pass_model(events) else None,
        )

    cams = []
    for i, rtsp in enumerate(rtsp_list):
        ip = extract_ip(rtsp)
        conf = camera_configs.get(ip)

        if not conf or not conf.get('events'):
            continue
        conf['url'] = rtsp
        cams.append(make_camera(ip, conf, i + 1))
        # 카메라 이름(변수 ip)은 IP가 아니라 RTSP 주소로 만든 이름(예: 173_cam1)입니다.
        logger.info(
            f"[CAMERA LOADED] cam={i+1} name={ip} events={','.join(conf.get('events', [])) or '-'} "
            f"roi_poly_points={len(conf.get('roi_poly_norm', []) or [])} "
            f"roi_line_points={len(conf.get('roi_lines_norm', []) or [])}"
        )

    if not cams:
        logger.error("[SYSTEM STARTUP] no active cameras loaded; check cameras.csv and cameras.json events.")
        return

    if any(SPEEDING_EVENT in c.events for c in cams):
        logger.info('[Radar] input=real MSE sensors=%s | %s', MseRadarHub.shared().client_ids, ', '.join(
            f"CAM:{c.cam_id}→{c.radar_provider.client_id}" for c in cams if isinstance(c.radar_provider, MseRadarInput)))

    perf_cfg = SYS_CFG["system_performance"]
    sys_target_fps = float(perf_cfg["target_fps"])
    dynamic_cpu_adjust = bool(perf_cfg["dynamic_cpu_adjust_enabled"])

    loop_count = 0
    fps_calc_interval = 30

    current_fps_log_interval_sec = max(1.0, float(SYS_CFG["CURRENT_FPS_LOG_INTERVAL_SEC"]))
    current_fps_last_print = {}

    crane_id = str(SYS_CFG["crane_id"])
    software_version = "v1.1.0"

    log_disk_health([("event_root", EVENT_ROOT_DIR), ("log_dir", LOG_DIR)])
    logger.info(f"[RECEIVER] site={receiver_site()} enabled={receiver_send_enabled()} craneId={crane_id} "
                f"cctvIds={SYS_CFG['receiver']['cctv_ids']}")
    health_daemon = HealthCheckDaemon(
        crane_id,
        version=software_version,
        interval_sec=SYS_CFG["health_check"]["interval_sec"],
        cams=cams,
        config_file=config_file
    )

    last_config_mtime = 0
    if os.path.exists(config_file):
        last_config_mtime = os.path.getmtime(config_file)

    RAM_DISK_DIR = "/dev/shm/cctv_frames"
    if not os.path.exists(RAM_DISK_DIR):
        try: os.makedirs(RAM_DISK_DIR, exist_ok=True)
        except OSError: RAM_DISK_DIR = "./web_frames"

    output_retention_days = float(SYS_CFG["OUTPUT_RETENTION_DAYS"])
    output_cleanup_interval_sec = float(SYS_CFG["OUTPUT_CLEANUP_INTERVAL_SEC"])
    last_output_cleanup_time = time.time()
    run_output_retention_cleanup(output_retention_days)


    def run_camera_inference(cam, fr, source_fr=None):
        """카메라에 설정된 이벤트가 쓰는 모델만 추론합니다. 과속: 메인 모델 V2, Backreach·YT: topdown.
        topdown 검출은 topdown 이벤트가 없는 카메라(또는 모델을 못 올렸을 때) None입니다."""
        d_main_res = np.empty((0, 6))
        d_topdown = None
        h, w = fr.shape[:2]
        if SPEEDING_EVENT in cam.events and "MAIN_V2" in event_models:
            # 과속은 메인 V2(speeding.dxnn) 하나에서 승용차·트럭·컨테이너·리치스태커·야드트럭을 모두 가져옵니다.
            # 점수 기준은 model_confidences.MAIN_V2(클래스별)이고 infer가 클래스마다 거릅니다.
            d_main_res = filter_speed_main_detections(event_models["MAIN_V2"].infer(fr),
                                                      max_area_threshold=(h * w) * SPEEDING_MAX_BOX_AREA_FRAC)
        if any(name in cam.events for name in PERSON_TOPDOWN_EVENTS):
            # Backreach 감시 OFF이고 YT 양하 감시 중도 아닌 동안은 초당 idle_infer_fps장만 추론하고,
            # 그 사이 프레임은 직전 검출을 다시 씁니다(Camera.backreach_inference_due).
            if cam.backreach_inference_due():
                key = person_pass_model(cam.events)
                model = event_models.get(key)
                if model is None:
                    cam.last_topdown_res = None
                else:
                    cam.last_topdown_res = detection_array(model.infer(fr))
                # 새로 추론한 검출의 스프레더로 Backreach 감시 ON·OFF를 정합니다(다시 쓰는 검출은 세지 않음).
                cam.update_backreach_gate(cam.last_topdown_res)
            d_topdown = cam.last_topdown_res
        return d_main_res, d_topdown

    # 메인 스레드와 워커 스레드 간 목표 FPS를 안전하게 공유하기 위한 상태 객체
    system_runtime_state = {"target_fps": sys_target_fps}

    class LatestItemBuffer:
        def __init__(self):
            self.item = None
            self.has_new = False
            self.lock = threading.Lock()

        def put(self, item):
            with self.lock:
                self.item = item
                self.has_new = True

        def get(self):
            with self.lock:
                if not self.has_new:
                    return None
                self.has_new = False
                return self.item

    class CameraWorker(threading.Thread):
        def __init__(self, cam):
            super().__init__(daemon=True)
            self.cam = cam
            self.frame_buffer = LatestItemBuffer()
            self.result_buffer = LatestItemBuffer()
            self.running = True
            self.pacer = FramePacer()  # AI 처리 간격 맞추기(일찍 온 프레임은 버리지 않고 기다림)

        def run(self):
            while self.running:
                item = self.frame_buffer.get()

                # 새로운 프레임이 없다면 즉시 GIL을 해제(Release)하여 다른 스레드에 양보
                if item is None:
                    time.sleep(0.005)
                    continue

                # 초당 target_fps번 이하로 처리합니다. 일찍 온 프레임은 버리지 않고 처리 시각까지 기다렸다가,
                # 그 사이 더 새 프레임이 왔으면 그것을 처리합니다(FramePacer).
                interval = 1.0 / max(1.0, system_runtime_state.get("target_fps", 10.0))
                wait = self.pacer.delay(time.monotonic())
                if wait > 0:
                    time.sleep(wait)
                    item = self.frame_buffer.get() or item
                self.pacer.processed(time.monotonic(), interval)
                fr, fid, connected, source_fr = item

                if not connected or fr is None or not self.cam.events:
                    self.result_buffer.put((fr, fid, connected, [], None, {}, [], None, source_fr))
                    continue

                try:
                    # 추론과 로직을 한 워커에서 순차 처리하여 스레드 통신 오버헤드 제거
                    d_main_res, d_topdown = run_camera_inference(self.cam, fr, source_fr)
                    t_main, t_topdown, alarms, new_events = self.cam.run_logic(fr, fid, d_main_res, d_topdown)
                    infer_meta = self.cam.build_inference_log(fid, fr, d_main_res, d_topdown, t_main, t_topdown, alarms, new_events)
                    # 수신기의 프레임 메타(받은 시각, 과속 수신기는 PTS)를 덧붙입니다.
                    infer_meta["frame_timing"] = to_json_safe(self.cam.current_frame_meta)

                    self.result_buffer.put((fr, fid, connected, t_main, t_topdown, alarms, new_events, infer_meta, source_fr))
                except Exception as e:
                    logger.error(f"[Worker Error] CAM {self.cam.cam_id}: {e}\n{traceback.format_exc()}")
                    self.result_buffer.put((fr, fid, connected, [], None, {}, [], None, source_fr))

    camera_workers = []
    last_rendered_frames = {}

    for c in cams:
        worker = CameraWorker(c)
        worker.start()
        camera_workers.append(worker)

        blank = np.zeros((360, 640, 3), dtype=np.uint8)
        cv2.putText(blank, "WAITING...", (50, 180), cv2.FONT_HERSHEY_SIMPLEX, 1, (150, 150, 150), 2)
        last_rendered_frames[c.ip] = blank

    # 카메라마다 마지막 ROI 사진 시각(roi_snapshot.interval_sec마다 보냄. 처음은 켠 뒤 약 10초)
    roi_snapshot_interval = float(SYS_CFG["roi_snapshot"]["interval_sec"])
    last_roi_snapshot_times = {c.ip: time.time() - roi_snapshot_interval + 10.0 for c in cams}
    # 켠 뒤 아직 ROI 사진을 한 번도 안 보낸 카메라(첫 사진은 로그에 '시작 ROI 스냅샷'으로 적음).
    startup_roi_snapshot_pending = {c.ip for c in cams}
    last_worker_active_times = {c.ip: time.time() for c in cams}

    target_fps = sys_target_fps
    last_processed_fids = {}
    trigger_checked = 0.0   # YT 신고 파일(ythead·ythds)을 마지막으로 확인한 시각
    if is_gui_mode and any(SPEEDING_EVENT in c.events for c in cams):
        # 과속 카메라가 있을 때만 고해상도 표시용 창 크기 지정(그 외는 리모트와 같이 imshow 기본 창)
        cv2.namedWindow("Monitor", cv2.WINDOW_NORMAL)
        cv2.resizeWindow("Monitor", SCREEN_WIDTH, SCREEN_HEIGHT)

    try:
        psutil.cpu_percent(interval=None)

        while True:
            start_time = time.time()

            if output_cleanup_interval_sec > 0 and (start_time - last_output_cleanup_time) >= output_cleanup_interval_sec:
                run_output_retention_cleanup(output_retention_days)
                last_output_cleanup_time = start_time

            if loop_count > 0 and loop_count % 45 == 0 and os.path.exists(config_file):
                current_mtime = os.path.getmtime(config_file)
                if current_mtime > last_config_mtime:
                    try:
                        with open(config_file, 'r', encoding='utf-8') as f:
                            new_configs = json.load(f)
                        # 새로 추가된 이벤트(과속·Backreach·YT)가 쓰는 모델을 먼저 올립니다.
                        load_event_models({evt for conf in new_configs.values() if isinstance(conf, dict)
                                           for evt in conf.get('events', [])})
                        for c in cams:
                            if c.ip in new_configs:
                                c.update_config(new_configs[c.ip])
                                if c.det_main_v2 is None and "MAIN_V2" in event_model_keys(c.events):
                                    c.det_main_v2 = event_models.get("MAIN_V2")
                        last_config_mtime = current_mtime
                    except Exception as e:
                        logger.error(f"cameras.json 다시 읽기 실패: {e}")

            loop_count += 1
            if start_time - trigger_checked >= 1.0:
                trigger_checked = start_time
                report_yt_event(cams)        # YT 신고(ythead·ythds 파일)

            if loop_count % fps_calc_interval == 0:
                cpu_usage = psutil.cpu_percent(interval=None)

                if dynamic_cpu_adjust:
                    if cpu_usage < 75:
                        target_fps = min(sys_target_fps, target_fps + 1.0)
                    elif cpu_usage > 90:
                        target_fps = max(8.0, target_fps - 1.0)
                else:
                    target_fps = sys_target_fps

                # 계산된 타겟 FPS를 상태 객체에 담아 워커 스레드들과 동기화
                system_runtime_state["target_fps"] = target_fps

            if loop_count % 300 == 0:
                gc.collect()
                log_disk_health([("event_root", EVENT_ROOT_DIR), ("log_dir", LOG_DIR)])

            # ---------------------------------------------------------
            # Stage 1 (Producer): 프레임 캡처 및 버퍼 공급
            # ---------------------------------------------------------
            for worker in camera_workers:
                fr, fid, connected, source_fr = worker.cam.process_frame(include_source=True)
                last_fid = last_processed_fids.get(worker.cam.ip, -1)
                if fid != last_fid:
                    # 원본은 GUI 화면용입니다.
                    worker.frame_buffer.put((fr, fid, connected, source_fr if is_gui_mode else None))
                    last_processed_fids[worker.cam.ip] = fid

            # ---------------------------------------------------------
            # Stage 2 (Consumer): 최신 결과 회수, 마스킹 스냅샷, 및 최적화 렌더링
            # ---------------------------------------------------------
            final_imgs = []
            gui_updated = False
            now_time = time.time()

            roi_snapshot_refresh_cctv_ids = health_daemon.get_roi_snapshot_refresh_cctv_ids()
            refreshed_cctv_ids = set()

            for idx, worker in enumerate(camera_workers):
                c = worker.cam
                res = worker.result_buffer.get()

                if res is None:
                    # 좀비 스레드(Deadlock) 감지 및 핫스왑 복구
                    if (now_time - last_worker_active_times.get(c.ip, now_time)) > WATCHDOG_TIMEOUT:
                        logger.error(f"🚨 [WATCHDOG] CAM:{c.cam_id}({c.ip}) 스레드 데드락(Zombie) 감지! 핫스왑(Hot-Swap) 복구를 진행합니다.")

                        worker.running = False
                        c.reader.running = False
                        c.recorder.running = False
                        worker.join(timeout=1.0)

                        conf = camera_configs.get(c.ip, c.conf)
                        new_cam = make_camera(c.ip, conf, c.cam_id)
                        new_worker = CameraWorker(new_cam)
                        new_worker.start()

                        camera_workers[idx] = new_worker
                        for i_cam, old_cam in enumerate(cams):
                            if old_cam.ip == c.ip:
                                cams[i_cam] = new_cam
                                break

                        health_daemon.cams = cams

                        last_worker_active_times[c.ip] = time.time()
                        last_processed_fids[c.ip] = -1
                        logger.info(f"✅ [WATCHDOG] CAM:{c.cam_id}({c.ip}) 핫스왑 복구 완료. 모니터링을 재개합니다.")

                    if is_gui_mode: final_imgs.append(last_rendered_frames[c.ip])
                    continue

                # 정상 수신 시 활성 시간 갱신
                last_worker_active_times[c.ip] = now_time
                fr, fid, connected, t_main, t_topdown, alarms, new_events, infer_meta, source_fr = res

                # 개별 카메라 1시간 타이머 검사
                cctv_id_text = str(c.cam_id)
                force_camera_snapshot = cctv_id_text in roi_snapshot_refresh_cctv_ids
                periodic_roi_snapshot_due = (now_time - last_roi_snapshot_times.get(c.ip, 0.0)) >= roi_snapshot_interval

                if connected and fr is not None and (periodic_roi_snapshot_due or force_camera_snapshot):
                    # 과속 카메라는 메인 모델 트랙, Backreach·YT 카메라는 topdown 트랙(사람·차량 포함)으로 얼굴·번호판을 가립니다.
                    snapshot_tracks = np.concatenate([np.asarray(t_main, dtype=float).reshape(-1, 7),
                                                      topdown_privacy_tracks(t_topdown)])
                    blurred_snap, _ = c.apply_privacy_blur(fr.copy(), snapshot_tracks, blur_face=True, blur_plate=True)
                    c._ensure_roi(blurred_snap)
                    snap_img = create_roi_snapshot(c, blurred_snap)
                    h, w = snap_img.shape[:2]
                    roi_info = {"roi_poly_norm": control_roi_poly_norm(c.conf), "roi_lines_norm": c.roi_lines_norm}

                    # 켠 뒤 카메라마다 처음 보내는 사진은 1시간 정기 전송이 아니라 시작 사진입니다(로그 이름만 다름).
                    snapshot_send_type = ("roi_refresh" if force_camera_snapshot
                                          else "startup" if c.ip in startup_roi_snapshot_pending else "hourly")
                    submit_event_send(_send_roi_snapshot_task, c.cam_id, crane_id, snap_img,
                                      json.dumps(roi_info), w, h, snapshot_send_type)

                    # 큐에 넣은 즉시 이 카메라 타이머만 갱신
                    last_roi_snapshot_times[c.ip] = now_time
                    startup_roi_snapshot_pending.discard(c.ip)

                    if force_camera_snapshot: refreshed_cctv_ids.add(cctv_id_text)

                if connected and fr is not None and loop_count % 100 == 0:
                    try:
                        small_fr = cv2.resize(fr, (640, 360))
                        save_path = os.path.join(RAM_DISK_DIR, f"{c.ip}.jpg")
                        cv2.imwrite(save_path, small_fr, [cv2.IMWRITE_JPEG_QUALITY, 70])
                    except Exception: pass

                if not connected or fr is None or not c.events:
                    if is_gui_mode:
                        display_fr = c.draw(None, [], None, {}, False)
                        last_rendered_frames[c.ip] = display_fr
                        final_imgs.append(display_fr)
                        gui_updated = True
                    continue

                # 켜자마자는 화면 1~2장으로 계산한 값(수천 또는 0)이라, 카메라마다 첫 로그는 한 간격 뒤에 남깁니다.
                current_fps_last_print.setdefault(c.ip, now_time)
                if now_time - current_fps_last_print[c.ip] >= current_fps_log_interval_sec:
                    current_fps_last_print[c.ip] = now_time
                    # 카메라마다 AI FPS(초당 추론·이벤트 판정 횟수)를 CURRENT_FPS_LOG_INTERVAL_SEC(기본 60초)마다 남깁니다.
                    logger.info(format_ai_fps_log(c))

                # 녹화 영상은 GUI 화면과 같은 그림입니다(상자·이름, 알람 빨간 테두리, ROI·YT 구역, 상태 글자).
                # 관제 요청으로 녹화에는 AI FPS·객체 점수(conf)를 빼고 따로 그립니다(GUI 화면은 그대로).
                # GUI를 켜지 않고 돌려도 녹화할 화면(infer_meta 있음)은 같은 방법으로 그립니다.
                if is_gui_mode or infer_meta:
                    inference_shape = None
                    if SPEEDING_EVENT in c.events:
                        # 과속 카메라: 고해상도 원본에 그림(번호판·레이더 점 확인용)
                        display_source = source_fr if source_fr is not None else fr
                        inference_shape = fr.shape
                    else:
                        display_source = fr
                    if is_gui_mode:
                        display_fr = c.draw(display_source.copy(), t_main, t_topdown, alarms, True, inference_shape=inference_shape)
                    if infer_meta:
                        record_fr = c.draw(display_source.copy(), t_main, t_topdown, alarms, True,
                                           inference_shape=inference_shape, for_record=True)
                        c.recorder.update(record_frame_from_display(record_fr, (fr.shape[1], fr.shape[0])),
                                          infer_meta, timestamp=now_time)

                if is_gui_mode:
                    last_rendered_frames[c.ip] = display_fr
                    final_imgs.append(display_fr)
                    gui_updated = True

            if refreshed_cctv_ids:
                health_daemon.clear_roi_snapshot_refresh(cctv_ids=refreshed_cctv_ids, reason="roi_snapshot_sent")

            if is_gui_mode:
                if any(SPEEDING_EVENT in c.events for c in cams):
                    # 과속 카메라가 있으면 새 프레임이 있을 때만 갱신하고, 1대면 원본 크기 그대로(모자이크 축소 없이) 표시
                    if final_imgs and gui_updated:
                        display_image = final_imgs[0] if len(final_imgs) == 1 else create_mosaic_image(final_imgs)
                        cv2.imshow("Monitor", display_image)
                elif final_imgs: cv2.imshow("Monitor", create_mosaic_image(final_imgs))
                if cv2.waitKey(1) == ord('q'): break

            time.sleep(0.001)

    except KeyboardInterrupt:
        logger.info("[종료] 사용자에 의해 시스템이 중단되었습니다.")
    except Exception as e:
        logger.error(f"[치명적 오류] {e}\n{traceback.format_exc()}")
    finally:
        health_daemon.stop()

        for c in cams:
            c.reader.running = False
            c.recorder.running = False

        for w in camera_workers:
            w.running = False

        if not MseRadarHub.close_shared():
            logger.error('[Radar] MSE receiver shutdown did not finish')

        for model in [*event_models.values(), d_face, d_plate]:
            try:
                model.release()
            except Exception:
                pass

        if is_gui_mode:
            cv2.destroyAllWindows()

if __name__ == "__main__":
    main()
