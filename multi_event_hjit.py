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


def mse_routing_clients(smart_access_config_path):
    """SDK 설정(smart_access_config.json)의 config_path에 있는 routing_table.json의 MSE 레이더 client 목록(못 읽으면 [])."""
    import json
    try:
        with open(smart_access_config_path, encoding='utf-8') as f:
            cfg_dir = json.load(f).get('config_path') or os.path.dirname(os.path.abspath(smart_access_config_path))
        with open(os.path.join(cfg_dir, 'routing_table.json'), encoding='utf-8') as f:
            clients = json.load(f).get('clients') or []
        return [c for c in clients
                if c.get('user_interface_name', MSE_INTERFACE_NAME) == MSE_INTERFACE_NAME and 'client_id' in c]
    except (OSError, ValueError, TypeError, AttributeError):
        return []


def mse_client_ids(smart_access_config_path):
    """routing_table.json의 MSE 레이더 client_id 목록. 못 읽거나 없으면 [MSE_CLIENT_ID]."""
    try:
        ids = [int(c['client_id']) for c in mse_routing_clients(smart_access_config_path)]
    except (ValueError, TypeError):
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
from collections import Counter, defaultdict, deque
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
# 5번(plate)은 원본 영상 전용 모델에서 별도로 검출하므로 비워 둡니다.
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
APRON_BACKREACH_EVENT = "apron_backreach"
SPEEDING_EVENT = "speeding"
# YT 헤드압착(협의안 v2 02): 헤드압착 알람과 양하 중 위험구역 사람 진입 알람을 이벤트 둘로 나눴습니다.
# 쿨다운이 이벤트 이름 단위라서, 하나로 묶으면 사람 알람 때문에 헤드압착 알람이 쿨다운에 막힙니다.
YT_HEAD_CRUSH_EVENT = "yt_head_crush"
YT_ZONE_PERSON_EVENT = "yt_zone_person"
YT_EVENTS = (YT_HEAD_CRUSH_EVENT, YT_ZONE_PERSON_EVENT)
# 사람 자리(엔진 결과 last_topdown_res·추적기 trk_topdown)를 쓰는 이벤트입니다.
PERSON_TOPDOWN_EVENTS = (BACKREACH_EVENT, APRON_BACKREACH_EVENT, *YT_EVENTS)
# topdown_hjit.dxnn(인천 topdown) 모델 키(system_config.json models 등의 키)입니다. 이 모델을 쓰는 이벤트(YT)는 모두
# 엔진 하나와 추적기 하나(Camera.trk_topdown)를 같이 씁니다. 사람·차량도 9클래스 topdown이 찾습니다.
TOPDOWN_MODEL = "TOPDOWN"
# backreach.dxnn 모델 키. 옆에서 비스듬히 보는 2·3번 카메라의 Backreach가 이 모델 하나만 씁니다(12/26 사용자: side 대신 backreach).
# 인천 2·3번 화면으로 학습한 모델이라 사람·YT·샤시와 차량(승용차·트럭·리치스태커)을 모두 찾습니다.
# YT 이벤트를 같이 켠 카메라는 위에서 보는 화면이라 Backreach도 topdown을 씁니다(person_pass_model).
BACKREACH_MODEL = "BACKREACH"
BACKREACH_CLASS_NAMES = ("person", "YT_HEADER", "chassis", "normalvehicle", "trunklinetruck", "reachstacker", "spreader")
# topdown_hjit.dxnn 클래스(1280x736). 0~8은 9클래스 모델과 같고, 13클래스 모델(12/10 train_v1)은 9~12를 더 냅니다.
# 13번 EXTRA는 사용하지 않습니다. 해치 감시는 15클래스 모델의 14번 HATCH만 사용합니다.
TOPDOWN_CLASS_NAMES = ("YT_HEADER", "CONTAINER_40FT", "CONTAINER_20FT", "YT_CHASSIS_EMPTY", "YT_CHASSIS_HALF",
                       "TANK_20FT", "SPREADER", "PERSON", "VEHICLE",
                       "GRAB_SPREADER_20FT", "GRAB_SPREADER_40FT", "FLOOR_CONE_GROUP", "GRAB_SPREADER_TWIN", "EXTRA", "HATCH")
TOPDOWN_HATCH_ID = TOPDOWN_CLASS_NAMES.index("HATCH")

# backreach 클래스 번호 → topdown 클래스 번호. 감시 대상만 추적·판정·블러·화면에 전달합니다(스프레더는 알람 대상이 아니라
# 여기서 버리고, 해치 감시를 켜고 끄는 데만 씁니다(backreach_spreader).
BACKREACH_SPREADER_ID = BACKREACH_CLASS_NAMES.index("spreader")
BACKREACH_SPREADER_SCORE = 0.85   # 진짜는 대부분 0.9 이상이고, 그림자 진 컨테이너 더미를 0.6~0.8로 잘못 본 적이 있습니다(12-26).
BACKREACH_TO_TOPDOWN = {BACKREACH_CLASS_NAMES.index(name): TOPDOWN_CLASS_NAMES.index(top) for name, top in (
    ("person", "PERSON"), ("YT_HEADER", "YT_HEADER"), ("chassis", "YT_CHASSIS_EMPTY"),
    ("normalvehicle", "VEHICLE"), ("trunklinetruck", "VEHICLE"), ("reachstacker", "VEHICLE"))}


def backreach_rows(rows):
    """backreach 모델의 검출(행: x1, y1, x2, y2, 점수, 클래스)을 topdown 클래스 번호로 바꿉니다."""
    out = [[*row[:5], BACKREACH_TO_TOPDOWN[int(row[5])]]
           for row in (rows if rows is not None else []) if int(row[5]) in BACKREACH_TO_TOPDOWN]
    return np.array(out, dtype=float) if out else np.empty((0, 6))


def backreach_spreader(rows, width, height):
    """2·3번 화면에서 이 크레인 스프레더의 (밑면 높이 비율, 점수). 없으면 None.
    녹화 2,336개로 잰 값(12-26): 이 크레인 것은 폭이 화면의 16.5% 이상이고 중심이 가운데(20~70%)입니다. 옆 크레인 스프레더(폭 3~5%)와
    야드 크레인 노란 구조물(폭 16% 이하, 가로로 납작함)은 여기서 빠집니다."""
    best = None
    for x1, y1, x2, y2, score, cls in (rows if rows is not None else []):
        if int(cls) != BACKREACH_SPREADER_ID or score < BACKREACH_SPREADER_SCORE or not np.isfinite((x1, y1, x2, y2)).all():
            continue
        if (x2 - x1 >= 0.165 * width and 0.2 <= (x1 + x2) / 2 / width <= 0.7 and y2 - y1 >= 0.5 * (x2 - x1)
                and (best is None or score > best[1])):
            best = (float(y2) / height, float(score))
    return best


def topdown_label(class_id, model=TOPDOWN_MODEL):
    """topdown 번호의 이름. backreach 모델로 찾은 샤시는 빈·반 샤시를 나누지 않으므로 CHASSIS로 적습니다."""
    name = TOPDOWN_CLASS_NAMES[class_id] if 0 <= class_id < len(TOPDOWN_CLASS_NAMES) else f"class_{class_id}"
    return "CHASSIS" if model == BACKREACH_MODEL and name == "YT_CHASSIS_EMPTY" else name


# 컨테이너를 집은 스프레더(13클래스): 이름 → 짐 크기(vision_map 착지 키). 트윈(20ft 둘)은 40ft 자리. 상자는 스프레더 상자 그대로.
TOPDOWN_GRAB = {"GRAB_SPREADER_20FT": "20", "GRAB_SPREADER_40FT": "40", "GRAB_SPREADER_TWIN": "40"}

# 바닥 콘 무더기는 사람 오검출을 막는 네거티브 클래스(12/10 사용자): 점수 기준에 안 넣어 추론에서 버립니다.
TOPDOWN_NEGATIVE = ("FLOOR_CONE_GROUP", "EXTRA")

# 올린 topdown이 13·14·15클래스이고 짐 집은 스프레더 점수 기준이 있으면 True(check_topdown_class_count가 정함): 영상 크레인 상태가
# 첫 사이클부터 빈 SPREADER를 빈 스프레더로 봅니다. 9클래스면 False(짐 집은 스프레더를 한 번 보기 전까지 짐 상태 모름).
TOPDOWN_HAS_GRAB = False
TOPDOWN_HAS_HATCH = False

# Backreach·YT 이벤트 tid = 이 값 + topdown 추적 번호(과속 1,000,000+와 겹치지 않게).
TOPDOWN_TID_BASE = 3_000_000
# 개인정보 블러용으로 topdown 클래스 번호를 메인 모델 번호로 바꿉니다(사람=얼굴 블러, 차량·YT=번호판 블러).
TOPDOWN_PRIVACY_CLASS = {TOPDOWN_CLASS_NAMES.index(name): main_id for name, main_id in (
    ("YT_HEADER", ID_G_TRUCK), ("YT_CHASSIS_EMPTY", ID_G_TRUCK), ("YT_CHASSIS_HALF", ID_G_TRUCK),
    ("PERSON", ID_G_PERSON), ("VEHICLE", ID_G_CAR))}


def check_topdown_class_count(count, class_conf):
    """해치 감시에는 15클래스 출력과 HATCH 점수 설정이 모두 필요합니다."""
    global TOPDOWN_HAS_GRAB, TOPDOWN_HAS_HATCH
    TOPDOWN_HAS_GRAB = False
    class_conf.pop(TOPDOWN_CLASS_NAMES.index("EXTRA"), None)
    if count != 15:
        class_conf.pop(TOPDOWN_HATCH_ID, None)
    TOPDOWN_HAS_HATCH = TOPDOWN_HATCH_ID in class_conf
    if not TOPDOWN_HAS_HATCH:
        logger.info(f"[APRON_BACKREACH] 감시 OFF (TOPDOWN {count}클래스, 15클래스 모델과 model_confidences.TOPDOWN.HATCH 필요)")
    if count not in (9, 13, 14, 15):
        logger.warning(f"[MODEL] topdown 클래스 수({count})를 확인하세요. 9·13·14·15클래스 topdown을 지원합니다.")
        return
    logger.info(f"[MODEL] topdown 클래스 {count}개: {', '.join(TOPDOWN_CLASS_NAMES[:count])}")
    if count >= 13:   # 컨테이너를 든 스프레더(9·10·12)는 동일
        table = {str(k).lower() for k in (SYS_CFG["model_confidences"].get(TOPDOWN_MODEL) or {})}
        miss = [n for n in TOPDOWN_GRAB if n.lower() not in table]
        if miss:
            logger.warning(f"[MODEL] {count}클래스 topdown인데 model_confidences.TOPDOWN에 {', '.join(miss)}가 없어 짐 집은 "
                           f"스프레더를 버립니다. 영상 크레인 상태가 짐 상태를 쓰려면 넣으세요(SPREADER와 같은 값).")
        TOPDOWN_HAS_GRAB = not miss


# 모델의 클래스 이름(model_confidences에 이름으로 적음). 이름이 빈 칸은 아직 없는 클래스입니다(번호로는 적을 수 있음).
MODEL_CLASS_NAMES = {"MAIN_V2": SPEEDING_CLASS_NAMES, TOPDOWN_MODEL: TOPDOWN_CLASS_NAMES,
                     BACKREACH_MODEL: BACKREACH_CLASS_NAMES,
                     "FACE": ("face",),
                     "PLATE": ("plate",)}


def model_class_names(model_key):
    """모델의 {클래스 번호: 이름}(이름이 빈 칸은 뺌)."""
    return {index: name for index, name in enumerate(MODEL_CLASS_NAMES.get(model_key, ())) if name}


def model_class_ids(model_key):
    """model_confidences에 쓰는 클래스 이름(소문자) → 번호."""
    return {name.lower(): index for index, name in model_class_names(model_key).items()}


def class_confidences(model_key):
    """model_confidences.<모델>의 클래스별 값을 {클래스 번호: 기준}으로 바꿉니다. 적지 않은 클래스는 버립니다(infer)."""
    table = class_conf_table(model_key, SYS_CFG["model_confidences"].get(model_key), model_key)
    if model_key == BACKREACH_MODEL and table:
        table.setdefault(BACKREACH_SPREADER_ID, BACKREACH_SPREADER_SCORE)   # 해치 감시에 꼭 필요해, 설정 파일에 없어도 찾습니다.
    return table


def event_class_conf(event_name, model_key, entry):
    """event_config.<이벤트>.class_conf를 {클래스 번호: 기준}으로 바꿉니다. 모델 기준(model_confidences)을 지난 상자를 그 이벤트만 한 번 더
    거르는 값이라, 적지 않은 클래스는 모델 기준 그대로이고 모델 기준보다 낮은 값은 효과가 없습니다(경고만 남김)."""
    table = class_conf_table(model_key, entry, f"{event_name}.class_conf")
    names, base = model_class_names(model_key), class_confidences(model_key)
    for class_id, value in table.items():
        if value < base.get(class_id, float("inf")):
            logger.warning(f"[EVENT] {event_name}.class_conf {names.get(class_id, class_id)}={value:g}: {model_key} 모델 기준"
                           f"({base.get(class_id, '없음')})보다 낮아 효과가 없습니다. 모델 기준을 먼저 낮추세요")
    if event_name == YT_ZONE_PERSON_EVENT and any(names.get(class_id) != "PERSON" for class_id in table):
        logger.warning(f"[EVENT] {event_name}.class_conf는 PERSON만 씁니다. YT·스프레더·컨테이너는 {YT_HEAD_CRUSH_EVENT}에 적으세요")
    return table


def keep_class_conf(rows, table):
    """클래스별 기준(event_class_conf) 이상인 행만 남깁니다. 표에 없는 클래스는 그대로 둡니다. 검출과 트랙 모두 마지막 두 열이 점수, 클래스입니다."""
    if rows is None or not len(rows) or not table:
        return rows
    rows = np.asarray(rows)
    return rows[[float(row[-2]) >= table.get(int(row[-1]), 0.0) for row in rows]]


def class_conf_table(model_key, entry, where):
    """{"클래스 이름·번호": 기준}을 {클래스 번호: 기준}으로 바꿉니다. where는 로그에 적을 설정 자리입니다.
    모르는 클래스 이름이나 숫자가 아닌 값은 경고하고 뺍니다."""
    if not isinstance(entry, dict):
        return {}
    ids = model_class_ids(model_key)
    table = {}
    for key, value in entry.items():
        name = str(key).strip()
        if name.isdigit():
            class_id = int(name)
            if model_key == TOPDOWN_MODEL and class_id == TOPDOWN_HATCH_ID:
                logger.warning("[MODEL] TOPDOWN 14번은 숫자 설정을 무시합니다. 해치 모델은 HATCH로 지정하세요.")
                continue
        elif name.lower() in ids:
            class_id = ids[name.lower()]
        else:
            logger.warning(f"[MODEL] {where} 점수 기준: 모르는 클래스 '{key}'를 뺍니다"
                           f"(이름: {', '.join(ids) or '없음, 번호로 적기'})")
            continue
        try:
            threshold = float(value)
            if model_key == TOPDOWN_MODEL and class_id == TOPDOWN_HATCH_ID and not 0 < threshold <= 1:
                logger.warning("[MODEL] HATCH 점수 기준은 0 초과 1 이하로 지정하세요.")
                continue
            table[class_id] = threshold
        except (TypeError, ValueError):
            logger.warning(f"[MODEL] {where} 점수 기준: '{key}' 값 {value!r}을 숫자로 읽지 못해 뺍니다")
    return table


def apply_class_confidences(model, model_key):
    """모델에 클래스별 기준(YoLoDeepX.class_conf)을 붙이고, 클래스별 기준을 로그 한 줄로 남깁니다."""
    model.class_conf = class_confidences(model_key)
    if model_key == TOPDOWN_MODEL:
        check_topdown_class_count(model.raw_yolo_num_classes(), model.class_conf)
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
# 기본 주소는 인천 서버의 현장 내부망 주소입니다(1~5호기는 인터넷·Tailscale이 없음, 12/16).
RECEIVER_SITES = {"hjit": ("HJIT(인천)", "http://172.16.41.46/hjit/receiver/api/v1/cctv")}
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
        # PLC·CPS 인터페이스 서버의 GET 주소. 주소가 비어 있으면 수신 스레드를 띄우지 않고 영상만 씁니다.
        # 주소가 있으면 평택과 같이 주기적으로 조회합니다. use_for_events가 false이면 수신만 합니다.
        "plc_cps": {"url": "", "interval_sec": 1.0, "timeout_sec": 3.0,
                    "use_for_events": True, "stale_sec": 5.0, "air_lock_land_sec": 3.0},
        # 크레인 상태 기록용 평택 기본값. 실제 작업 차선과 화면 매칭은 카메라별 plc_lanes에서 정합니다.
        "crane_state": {"lanes": [["A", 3100, 3300], ["B", 3900, 4100]], "ship_t": 4500, "low_h": 2000,
                        "descend_min": 30, "descend_win_sec": 2.0, "descend_hold_sec": 3.0, "gantry_hold_sec": 5.0},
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
                "zone": {"min_range_m": 0.0, "max_range_m": 200.0, "max_abs_lateral_m": 50.0},
                "class_conf": {}
            },
            # class_conf(이벤트마다): 그 이벤트가 쓰는 모델의 클래스별 점수 기준 {"클래스": 기준}. 모델 기준(model_confidences)을 지난
            # 상자를 그 이벤트만 한 번 더 거릅니다. 적지 않은 클래스는 모델 기준 그대로이고, 모델 기준보다 낮은 값은 효과가 없습니다.
            # 클래스 이름은 모델 것입니다: 과속 MAIN_V2, 2·3번 backreach BACKREACH, 1번 이벤트들 TOPDOWN.
            # Backreach와 Apron Backreach는 카메라·이벤트별로 사람과 차량(YT 헤드·샤시 포함)의 쿨다운을 따로 셉니다.
            # 스프레더·컨테이너·탱크는 알람하지 않습니다(BackreachDetector.ALARM_CLASSES).
            # 2·3번 감시는 1번 TOPDOWN의 해치 운반 상태와 2·3번에 보이는 스프레더로 켜고 끕니다(HatchBackreachGate).
            # idle_infer_fps: 감시 OFF인 동안(이벤트를 낼 수 없음) backreach 모델 추론 횟수(초당, 0 = 줄이지 않음).
            "backreach": {"enabled": True, "cooldown_sec": 600, "api_event_type": 12, "blur_face": True, "blur_plate": True,
                          "idle_infer_fps": 3.0, "class_conf": {}},
            # 1번 TOPDOWN에서 해치 운반 중 초록 Apron ROI를 감시합니다. 2·3번 Backreach와 감시 구간을 공유합니다.
            # 안전콘 같은 낮은 점수의 사람으로 오알람이 나지 않게 사람은 0.5부터 봅니다(2026-12-25).
            APRON_BACKREACH_EVENT: {"enabled": True, "cooldown_sec": 600, "api_event_type": 12,
                                    "blur_face": True, "blur_plate": True, "class_conf": {"PERSON": 0.5}},
            # YT 헤드압착(관제 11)과 양하 중 위험구역 사람 진입(관제 10 QC_APRON_HDS). Backreach와 같은 topdown을 씁니다.
            # 판단 기준값(정지 5초, 이탈 5초 등)은 YT_DEFAULT_CONFIG이고, 바꿀 값만 yt_head_crush에 적습니다(두 이벤트가 같이 씀).
            # 사람 진입만 쓰는 값(person_hold_sec, 끊김 허용 프레임 person_miss_frames, 위험구역 가로 비율
            # danger_zone_width_ratio)은 yt_zone_person에 적습니다.
            # 헤드압착은 목숨과 연결되어 쿨다운이 5초이고(12/10 사용자 결정 50 → 5), 위험이 이어지면 같은 컨테이너에도 다시 알람합니다
            # (YTHeadCrushDetector.alarm_once_per_object).
            # class_conf의 YT·스프레더·컨테이너 값은 두 YT 이벤트가 같이 보는 양하 감시 상태에 쓰입니다(사람 진입에는 사람 값만 적음).
            YT_HEAD_CRUSH_EVENT: {"enabled": True, "cooldown_sec": 5, "api_event_type": 11,
                                  "blur_face": True, "blur_plate": True, "class_conf": {"PERSON": 0.5}},
            # 사람 진입은 사람(추적 번호)마다 쿨다운 60초(12/16 사용자 결정 30 → 60, 12/10에 600 → 30).
            # 사람 기준 0.5 → 0.4(12/26): 2호기 20:43:41 하차 구역에 선 작업자가 0.33~0.49로 잡혀 알람이 12초 늦었습니다.
            YT_ZONE_PERSON_EVENT: {"enabled": True, "cooldown_sec": 60, "api_event_type": 10,
                                   "blur_face": True, "blur_plate": True, "class_conf": {"PERSON": 0.4}},
        },
        # NPU 모델. 키는 model_confidences·model_output_formats·model_engine_pool_sizes와 같습니다.
        # - MAIN_V2(speeding 640x384, SPEEDING_CLASS_NAMES): 과속 카메라의 차량·컨테이너·리치스태커·야드트럭.
        #   FACE(face): 사진 얼굴 가리기. PLATE(plate): 사진 번호판 가리기·과속 번호판 인식
        # - TOPDOWN(topdown 1280x736, 9·13·14·15클래스): YT 헤드압착·사람 진입, 1번 HATCH로 Backreach 공통 감시
        # - BACKREACH(backreach 640x384, 7클래스): 2·3번 카메라 Backreach의 사람·YT 헤드·샤시·차량
        "models": {
            "MAIN_V2": "speeding.dxnn",
            "FACE": "face.dxnn",
            "PLATE": "plate.dxnn",
            "TOPDOWN": "topdown_hjit.dxnn",
            "BACKREACH": "backreach.dxnn",
        },
        # 모델별·클래스별 점수 기준. 모델마다 {"클래스": 기준}이고, 적지 않은 클래스는 버립니다(모델이 찾아도 쓰지 않음).
        # 클래스는 이름(대소문자 무관, model_class_names) 또는 번호("7")로 적습니다.
        # - 메인 V2(speeding): 승용차·트럭·야드트럭 0.6, 컨테이너·리치스태커 0.5. plate는 적지 않아 버립니다(번호판은
        #   plate.dxnn). 사람·하반신(6·7번)은 모델에 들어오면 이름을 채우고 여기에 적습니다.
        # - TOPDOWN 사람 기본값 0.25(이벤트마다의 사람 기준은 event_config.<이벤트>.class_conf), BACKREACH 기본값 0.5.
        # - PPU 출력 모델(얼굴)은 장치가 약 0.25 아래를 먼저 버려서 그보다 낮은 값은 효과가 없습니다.
        # 검출한 뒤의 판정 기준은 이벤트 설정에 따로 있습니다(event_config.<이벤트>.class_conf, 번호판 인식 plr.det_conf).
        "model_confidences": {
            "MAIN_V2": {"trunklinetruck": 0.6, "normalvehicle": 0.6, "container": 0.5, "reachstacker": 0.5,
                        "yardtruck": 0.6},
            "FACE": {"face": 0.35},
            "PLATE": {"plate": 0.1},
            # 15클래스(14번 HATCH) 모델로 바꿀 때만 여기에 "HATCH" 점수 기준을 추가합니다.
            "TOPDOWN": {name: 0.25 for name in TOPDOWN_CLASS_NAMES if name not in TOPDOWN_NEGATIVE and name != "HATCH"},
            "BACKREACH": {name: BACKREACH_SPREADER_SCORE if name == "spreader" else 0.5 for name in BACKREACH_CLASS_NAMES},
        },
        "model_output_formats": {
            "MAIN_V2": "yolo",
            "FACE": "ppu",
            "PLATE": "yolo",
            "TOPDOWN": "yolo",
            "BACKREACH": "yolo",
        },
        # NPU 엔진 수. 엔진 하나는 한 번에 한 장만 처리해(코어 하나), 여러 카메라가 같은 모델을 쓰면 엔진이 많아야 코어
        # 3개를 나눠 씁니다. 엔진마다 NPU 메모리를 따로 씁니다. 메인 V2(과속)·topdown(YT·Backreach 카메라 여러 대)은
        # 2개입니다. 엔진이 많을수록 NPU 메모리가 늘고 온도가 빨리 오릅니다.
        "model_engine_pool_sizes": {
            "MAIN_V2": 2,
            "FACE": 1,
            "PLATE": 1,
            "TOPDOWN": 2,
            "BACKREACH": 2,
        },
        # topdown(1280x736 NHWC 입력)은 DXRT ORT 후처리를 씁니다.
        "model_use_ort": {"TOPDOWN": True},
        "video_decode": {
            "backend": "ffmpeg",
            "hw_acceleration": "auto",
            "hw_device": "/dev/dri/renderD128",
            "fallback_to_cpu": True,
            "fps_limit": 10.0,
            "gstreamer_latency_ms": 50,
            "gstreamer_protocols": "tcp",
            "stats_log_interval_sec": 60.0,
            "max_pts_lag_sec": 5.0
        },
        # 원본 영상 임시 저장소. events와 enabled는 번호판용 프레임 추출 설정입니다.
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
        # 과속 외 이벤트의 표시 없는 원본(save_original)과 .infer.jsonl은 앞 analysis_pre_sec부터 남깁니다.
        # 관제 MP4는 앞 REC_PRE_SEC만 사용하고, 뒤 구간은 양쪽 모두 REC_POST_SEC입니다.
        "video_record": {"codec": "h264", "preset": "ultrafast", "crf": 26, "max_parallel": 1, "max_kbps": 2000,
                         "save_original": True, "analysis_pre_sec": 120},
        # 화면(GUI) 모드를 설정으로 켭니다(--gui와 같음). display ":0"(12/10 사용자: 기본 GUI)이면 서비스(ExecStart, 고치려면
        # sudo)를 그대로 두고 그 화면에 Monitor 창을 띄웁니다. 그 화면에 못 붙으면 화면 없이 돕니다. 비우면 꺼짐(11/29).
        # xauthority가 비면 ~/.Xauthority.
        "gui": {"display": ":0", "xauthority": ""},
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


def box_ratio_in_polygon(box, contour):
    """박스 넓이 중 ROI 안에 든 비율(0~1). 다각형을 박스의 네 변으로 차례로 잘라 남은 넓이를 잽니다. 오목한 ROI도 됩니다."""
    x1, y1, x2, y2 = map(float, box)
    if not np.isfinite([x1, y1, x2, y2]).all() or x2 <= x1 or y2 <= y1:
        return 0.0
    points = [(float(x), float(y)) for x, y in contour]
    for axis, limit, sign in ((0, x1, 1), (0, x2, -1), (1, y1, 1), (1, y2, -1)):
        kept = []
        for index, end in enumerate(points):
            start = points[index - 1]
            a, b = (start[axis] - limit) * sign, (end[axis] - limit) * sign
            if (a >= 0) != (b >= 0):
                rate = a / (a - b)
                kept.append((start[0] + (end[0] - start[0]) * rate, start[1] + (end[1] - start[1]) * rate))
            if b >= 0:
                kept.append(end)
        points = kept
    area = abs(sum(points[i - 1][0] * p[1] - p[0] * points[i - 1][1] for i, p in enumerate(points))) / 2
    return min(1.0, area / ((x2 - x1) * (y2 - y1)))


# 과속 카메라 메인 검출에서 화면 넓이의 이 비율을 넘는 박스는 비·적외선 노이즈로 보고 버립니다.
# 가까이 온 트럭은 화면 절반을 넘으므로(번호판이 가장 커질 때) 0.9로 둡니다.
SPEEDING_MAX_BOX_AREA_FRAC = 0.9
# 화면 위아래를 꽉 채운 큰 container 상자는 가짜로 보고 버립니다(2026-12-08). 비·안개 낀 날 빈 야드와 젖은 바닥을
# 통째로 container(점수 0.50~0.84)로 잡았고, 레이더 점이 이 상자에 붙으면 과속이 관제로 안 갑니다.
# 진짜 컨테이너는 카메라 바로 앞을 지나도 화면 아래쪽에만 걸려 위 끝까지 닿지 않습니다(cam107 11/24~12/8 기록 기준).
# 넓이가 화면의 이 비율 이상이고, 위·아래 끝이 화면 끝에서 화면 높이의 EDGE 비율 안이면 버립니다.
SPEEDING_FAKE_CONTAINER_AREA_FRAC = 0.4
SPEEDING_FAKE_CONTAINER_EDGE_FRAC = 0.03


def is_fake_full_height_container(d, frame_h, frame_w):
    """화면 위아래를 꽉 채운 큰 container 상자(가짜)인지 봅니다. d = [x1, y1, x2, y2, score, class_id]."""
    if int(d[5]) != ID_CONTAINER:
        return False
    x1, y1, x2, y2 = (float(v) for v in d[:4])
    edge = frame_h * SPEEDING_FAKE_CONTAINER_EDGE_FRAC
    return ((x2 - x1) * (y2 - y1) >= frame_h * frame_w * SPEEDING_FAKE_CONTAINER_AREA_FRAC
            and y1 <= edge and y2 >= frame_h - edge)


def filter_speed_main_detections(raw_dets, max_area_threshold, frame_h=None, frame_w=None):
    """과속 카메라 메인 모델 검출에서 승용차·트럭·야드트럭, 컨테이너·리치스태커, 사람·하반신만 남깁니다(plate는 버림).
    점수 기준(model_confidences.MAIN_V2
    클래스별)은 infer가 이미 걸렀습니다."""
    rows = []
    for d in raw_dets:
        # BBox 면적이 max_area_threshold(화면의 SPEEDING_MAX_BOX_AREA_FRAC)를 넘는 거대 객체(비/IR 노이즈 등) 차단
        if (float(d[2]) - float(d[0])) * (float(d[3]) - float(d[1])) > max_area_threshold:
            continue
        if frame_h and frame_w and is_fake_full_height_container(d, frame_h, frame_w):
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

# 레이더 전용 로그 폴더(CCTV_EVENT_ALERT/radar_logs). 보관 정리는 이벤트 산출물과 같이 됩니다.
RADAR_LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(LOG_DIR)), "radar_logs")


class RadarLogFile:
    """radar_logs/<prefix>_YYYYMMDD.log에 한 줄씩 덧붙입니다(날짜가 바뀌면 새 파일).
    쓰기 실패는 호출한 쪽으로 올리지 않고(레이더 수신·로깅이 멈추면 안 됨) 표준 오류에 한 번만 알립니다."""

    def __init__(self, prefix):
        self.prefix = prefix
        self._lock = threading.Lock()
        self._day = None
        self._file = None
        self._failed = False

    def write(self, line, now=None):
        now = now or datetime.datetime.now()
        try:
            with self._lock:
                day = now.strftime("%Y%m%d")
                if self._file is None or day != self._day:
                    if self._file is not None:
                        self._file.close()
                        self._file = None
                    os.makedirs(RADAR_LOG_DIR, exist_ok=True)
                    self._file = open(os.path.join(RADAR_LOG_DIR, f"{self.prefix}_{day}.log"), "a",
                                      encoding="utf-8", buffering=1)
                    self._day = day
                self._file.write(line + "\n")
                self._failed = False
        except Exception as error:
            if not self._failed:
                self._failed = True
                print(f"[RadarLog] {self.prefix} 로그 쓰기 실패: {error}", file=sys.stderr)


class RadarLogHandler(logging.Handler):
    """레이더 관련 로그 줄([Radar]·[RADAR ...])을 radar_logs/radar_events_YYYYMMDD.log에도 남깁니다.
    cctv 로그에는 그대로 남습니다."""

    def __init__(self):
        super().__init__(logging.DEBUG)
        self._out = RadarLogFile("radar_events")

    def emit(self, record):
        try:
            message = record.getMessage()
            if "[Radar]" in message or "[RADAR" in message:
                self._out.write(self.format(record))
        except Exception:
            pass


radar_log_handler = RadarLogHandler()
radar_log_handler.setFormatter(formatter)

LOG_LISTENER = QueueListener(log_queue, file_handler, stream_handler, radar_log_handler, respect_handler_level=True)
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
    if not os.path.abspath(RADAR_LOG_DIR).startswith(os.path.abspath(EVENT_ROOT_DIR) + os.sep):
        cleanup_old_files(RADAR_LOG_DIR, retention_days, "레이더 로그")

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


def wizard_event_config(events, old_conf):
    """마법사로 다시 정해도 그대로 두는 카메라별 판정 설정(cameras.json event_config, 사람이 적은 값): 과속과 YT 두 이벤트
    (격자 vision_grid 등, 12/23 ROI를 다시 그리면 격자가 지워지던 것) 가운데 새로 고른 이벤트 것만."""
    old = (old_conf or {}).get("event_config") or {}
    return {name: old[name] for name in (SPEEDING_EVENT, APRON_BACKREACH_EVENT, *YT_EVENTS) if name in events and old.get(name)}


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
                bad_format = reason == PLATE_BAD_FORMAT_STATUS
                logger.info(f"[SPEEDING API] {'차량 상자가 없어' if no_vehicle else '차량번호 형식이 안 맞아' if bad_format else '차량번호가 없어'}"
                            f"({reason}) 관제로 보내지 "
                            f"않습니다(사진·영상). event_id={event_id}")
                append_event_audit_record(audit_base, stage="api_send", status="skipped",
                                          extra={"reason": ("no_vehicle_box" if no_vehicle else "plate_bad_format" if bad_format
                                                            else "no_plate_number"),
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
                               api_event_type, plate_future=None, rectify=None, api_overlay=None):
    """원본 프레임 이미지를 로컬에 저장하고 탐지 메타데이터를 API 큐에 등록합니다.
    plate_future(과속)가 있으면 번호판을 읽은 뒤 regNo를 넣어 보냅니다(speeding_api_objects).
    rectify(카메라 설정)가 있으면 보정 좌표(rect_bboxes)·보정 행렬을 돌려주는 meta에 넣고, 보정 사진은 저장 일꾼이 만듭니다.
    api_overlay(사진 → 사진)가 있으면 관제 사진에만 상자 전에 그려 넣습니다(YT 격자·위험구역). 증거 원본 사진은 그대로."""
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

        api_base = img if api_overlay is None else api_overlay(img.copy())
        api_img = _draw_event_api_image(api_base, event_type, [x1, y1, x2, y2], tid, objects_meta)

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


def analysis_pre_sec():
    """분석 구간은 관제 영상 전체를 포함합니다. 과속 원본은 기존 레이더·번호판 전용 구간을 씁니다."""
    return max(float(SYS_CFG["REC_PRE_SEC"]), float(SYS_CFG["video_record"]["analysis_pre_sec"]))


# 1번 카메라(해치 운반을 보고 Backreach 감시를 켜고 끄는 카메라)의 녹화기. 2·3번 Backreach 영상에 그 시각의 1번 화면을 작게 넣습니다.
CAM1_RECORDER = {"rec": None}


class VideoRecorder:
    """이벤트 영상 녹화기(카메라마다 하나).

    관제 영상은 이벤트마다 이벤트 순간 앞 REC_PRE_SEC(30초)·뒤 REC_POST_SEC(30초), 총 1분입니다(API 담당자 요청).
    이벤트가 겹쳐도 이벤트마다 따로 1분 영상을 만듭니다(겹친 시간의 화면은 두 영상에 같이 들어감).
    녹화되는 화면은 메인 루프가 처리한 장수라 초당 10장보다 적고 고르지 않아, 재생 시간은 화면 시각으로 맞춥니다(_finish_closed_clip).
    """
    # 녹화 스레드에 쌓아 둘 화면 수 상한(초당 10장 30초 분량). 정상일 때는 바로 비워져 닿지 않고, 저장이 밀릴 때 메모리를 지킵니다.
    MAX_QUEUED_FRAMES = 300
    # 2·3번 Backreach 영상 오른쪽 위에 넣는 1번 카메라 화면(12/26 사용자 요청): 가로·세로 1/3, 이벤트 이름 글자 아래(화면 높이 비율).
    # 그 시각과 CAM1_MAX_GAP초 넘게 차이 나는 화면(1번 카메라 끊김)은 넣지 않습니다. 2·3번 녹화 화면은 가로 640이라 그대로 넣으면
    # 1번 화면이 뭉개져, 이 영상만 가로 CAM1_VIDEO_WIDTH로 키워 저장합니다.
    CAM1_SCALE, CAM1_TOP, CAM1_MAX_GAP, CAM1_VIDEO_WIDTH = 1 / 3, 0.075, 1.5, 1280

    def __init__(self, ip):
        self.ip = ip
        self.cam1_error_logged = False
        self.pre_sec = float(SYS_CFG["REC_PRE_SEC"])
        self.post_sec = float(SYS_CFG["REC_POST_SEC"])
        # 최근 화면은 앞 pre_sec(+2초 여유)만큼만 시각 기준으로 남깁니다. 초당 15장으로 쳐도 넘지 않게 개수 상한도 둡니다.
        self.buffer = deque(maxlen=int(15 * (self.pre_sec + 2.0)))
        # 원본은 PacketRing에 압축된 채 남습니다. 추가 90초는 화면을 복사하지 않고 추론 기록만 보관합니다.
        self.analysis_pre = analysis_pre_sec()
        self.infer_history = deque(maxlen=math.ceil(max(15, float(SYS_CFG["system_performance"]["target_fps"]))
                                                   * (self.analysis_pre + 2.0)))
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
        ts = time.time() if timestamp is None else timestamp
        # 추론 기록은 화면이 올 때마다 한 줄씩 미리 글자로 바꿔 둡니다. 이벤트 순간에 앞 120초치(약 36MB)를 한꺼번에 바꾸면
        # 그동안(2초 남짓) 파이썬이 묶여 화면 처리와 감지가 초당 1~2장으로 떨어지고 관제 영상도 그만큼 비었습니다(12/25).
        infer_line = self._encode_inference(infer_meta)
        item = (frame.copy(), infer_line, ts)
        with self.lock:
            self.buffer.append(item)
            while self.buffer and self.buffer[0][2] < ts - self.pre_sec - 2.0:
                self.buffer.popleft()
            if self.analysis_pre > self.pre_sec and infer_line is not None and infer_meta.get("events") != [SPEEDING_EVENT]:
                self.infer_history.append((ts, infer_line))
            while self.infer_history and self.infer_history[0][0] < ts - self.analysis_pre - 2.0:
                self.infer_history.popleft()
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
        cam1 = CAM1_RECORDER["rec"]
        if event_name == BACKREACH_EVENT and cam1 is not None and cam1 is not self:
            # 앞 구간의 1번 화면은 저장하는 동안 1번 버퍼에서 지워질 수 있어 지금 잡아 둡니다(화면 복사 없음).
            with cam1.lock:
                clip["cam1_pre"] = deque(item for item in cam1.buffer if item[2] >= clip["start"] - self.CAM1_MAX_GAP)
        with self.lock:
            pre_frames = [item for item in self.buffer if item[2] >= clip["start"]]
            if event_name != SPEEDING_EVENT and self.infer_history:
                # 관제 화면과 짝이 있는 행은 _write_entry에서 한 번만 씁니다. 겹치는 이벤트도 각자 자릅니다.
                first_video_ts = pre_frames[0][2] if pre_frames else now
                clip["past_infer"] = [(ts, line) for ts, line in self.infer_history
                                      if now - self.analysis_pre <= ts < first_video_ts]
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
                 "infer_frames": 0, "infer_first": None, "infer_last": None,
                 "writer": cv2.VideoWriter(stem + ".mp4v.mp4", cv2.VideoWriter_fourcc(*'mp4v'), fps, (w, h))}
        try:
            state["infer_log"] = open(state["infer_log_path"], 'wb')
        except OSError as e:
            logger.error(f"[VIDEO] 추론 기록 열기 실패 {state['infer_log_path']}: {e}")
        for ts, line in clip.pop("past_infer", ()):
            self._write_inference(state, line, ts, None)
        return state

    @staticmethod
    def _encode_inference(infer_meta):
        """추론 기록 한 화면을 JSON 한 줄(UTF-8, 끝의 } 뺌)로 바꿉니다. 영상 순번·이벤트 시각은 _write_inference가 이어 붙입니다."""
        if not infer_meta:
            return None
        try:
            return json.dumps(to_json_safe(infer_meta), ensure_ascii=False).encode("utf-8")[:-1]
        except (TypeError, ValueError, RecursionError) as e:
            logger.error(f"[VIDEO] 추론 기록 변환 실패 fid={infer_meta.get('fid')}: {e}")
            return None

    @staticmethod
    def _write_inference(state, infer_line, ts, video_index):
        """관제 영상보다 앞선 행의 video_frame_index는 null. 원본 대조에는 frame_timing의 PTS를 씁니다."""
        if not state["infer_log"] or infer_line is None:
            return
        extra = {"video_frame_index": video_index}
        if state["clip"]["event"] != SPEEDING_EVENT:
            extra.update(infer_frame_index=state["infer_frames"],
                         event_offset_sec=round(ts - state["clip"]["time"], 4))
        try:
            state["infer_log"].write(b"%b, %b\n" % (infer_line, json.dumps(extra)[1:].encode("ascii")))
        except (OSError, ValueError) as e:
            logger.error(f"[VIDEO] 추론 기록 저장 실패 {state['infer_log_path']} 행={state['infer_frames']}: {e}")
            return
        if not state["infer_frames"]:
            state["infer_first"] = ts
        state["infer_last"] = ts
        state["infer_frames"] += 1

    def _cam1_frame(self, clip, ts):
        """ts 순간의 1번 카메라 녹화 화면. CAM1_MAX_GAP초 안에 없으면 None."""
        found = None
        if ts <= clip["time"]:
            pre = clip["cam1_pre"]
            while len(pre) > 1 and pre[1][2] <= ts:
                pre.popleft()
            found = pre[0] if pre else None
        else:
            clip["cam1_pre"].clear()
            cam1 = CAM1_RECORDER["rec"]   # 1번 카메라가 핫스왑되면 새 녹화기
            if cam1 is not None:
                with cam1.lock:
                    found = next((item for item in reversed(cam1.buffer) if item[2] <= ts), None)
        return found[0] if found is not None and abs(ts - found[2]) <= self.CAM1_MAX_GAP else None

    def _with_cam1(self, clip, frame, ts):
        """2·3번 Backreach 영상 화면을 키우고 오른쪽 위에 같은 시각의 1번 카메라 화면을 넣은 그림. 1번 화면이 없으면 키우기만 합니다."""
        k = self.CAM1_VIDEO_WIDTH / frame.shape[1]
        w, h = self.CAM1_VIDEO_WIDTH, round(frame.shape[0] * k / 2) * 2
        out = cv2.resize(frame, (w, h), interpolation=cv2.INTER_LINEAR) if k != 1 else frame.copy()   # 받은 화면은 버퍼와 같이 써서 안 고침
        try:
            small = self._cam1_frame(clip, ts)
            if small is None:
                return out
            sw, sh = round(w * self.CAM1_SCALE), round(h * self.CAM1_SCALE)
            small = cv2.resize(small, (sw, sh), interpolation=cv2.INTER_AREA)
            # 오른쪽 위가 알람 난 사람·차를 가리면 오른쪽 아래와 견줘 덜 가리는 쪽에 넣습니다.
            box = [v * k for v in (clip["meta"] or {}).get("bbox") or (0, 0, 0, 0)]
            top = min((round(h * self.CAM1_TOP), h - sh), key=lambda y: max(0, box[2] - max(box[0], w - sw))
                      * max(0, min(box[3], y + sh) - max(box[1], y)))
            out[top:top + sh, w - sw:w] = small
            cv2.rectangle(out, (w - sw, top), (w - 1, top + sh - 1), (255, 255, 255), 2)
        except Exception as e:
            if not self.cam1_error_logged:
                self.cam1_error_logged = True
                logger.error(f"[VIDEO] {self.ip} 1번 카메라 화면 넣기 실패(영상은 1번 화면 없이 저장): {e}")
        return out

    def _write_entry(self, entry, item):
        """구간에 화면 한 장을 씁니다. 파일은 첫 화면이 올 때 엽니다."""
        frame, infer_line, ts = item
        if "cam1_pre" in entry["clip"]:
            frame = self._with_cam1(entry["clip"], frame, ts)
        if entry["state"] is None:
            entry["state"] = self._open_clip(entry["clip"], frame, entry["fps"])
        state = entry["state"]
        self._write_inference(state, infer_line, ts, state["frames"])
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
                if state["infer_frames"] and clip["event"] != SPEEDING_EVENT:
                    meta.update(infer_frames=state["infer_frames"],
                                infer_pre_sec=round(max(0., clip["time"] - state["infer_first"]), 3),
                                infer_post_sec=round(max(0., state["infer_last"] - clip["time"]), 3))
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

    class_conf = {}   # 이 이벤트의 클래스별 점수 기준 {클래스 번호: 기준}(Camera._rebuild_handlers가 event_class_conf로 채움)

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
RADAR_WATCH_SEC = 5.0             # 레이더별 끊김 확인 주기(초)
RADAR_SILENT_SEC = 10.0           # 이만큼 프레임이 없으면 끊김(레이더는 초당 약 8번 보냄)
RADAR_SILENT_REPEAT_SEC = 600.0   # 끊긴 동안 경고 로그를 다시 남기는 간격(초)
RADAR_LOG_EMPTY_REPEAT_SEC = 60.0  # 물체가 없는 동안 "객체없음"을 다시 남기는 간격(초)
RADAR_VALUE_LOG = RadarLogFile("radar_values")


def radar_value_line(client_id, text):
    """radar_logs/radar_values_YYYYMMDD.log 한 줄: 시각 | 레이더 번호 | 내용."""
    now = datetime.datetime.now()
    RADAR_VALUE_LOG.write("%s | %s | %s" % (now.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3], client_id, text), now)


RADAR_STATUS_PATH = '/dev/shm/hjit_radar_status.json'  # 레이더별 상태. hjit-host-monitor가 읽어 SigNoz로 보냅니다(/home은 못 읽음).


def radar_ping(ip):
    """끊김 경고에 붙일 핑 1회 결과."""
    if not ip:
        return '확인 못 함(routing_table에 IP 없음)'
    try:
        ok = subprocess.run(['ping', '-c', '1', '-W', '1', ip], stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, timeout=5).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return '확인 못 함'
    return '응답 있음(켜져 있는데 데이터를 안 보냄)' if ok else '응답 없음(전원·케이블·스위치 포트·IP 확인)'


SPEAKER_PING_SEC = 60.0  # 현장 스피커 핑 확인 주기(초). 확인할 때마다 로그 한 줄을 남깁니다.


def speaker_ping_watch():
    """cameras.json의 ip_speaker마다 SPEAKER_PING_SEC 간격으로 핑 1회를 보내 결과를 일반 로그에 한 줄씩 남깁니다.
    방송은 이벤트가 날 때만 하므로, 이벤트가 없는 동안 스피커가 꺼져도 로그로 알 수 있게 합니다.
    핑은 전원·네트워크만 봅니다(소리가 실제로 나는지는 알 수 없음). cameras.json은 매번 다시 읽습니다."""
    while True:
        try:
            with open(CONFIG_CAMERAS_FILE, 'r', encoding='utf-8') as f:
                cams = json.load(f)
            for key, conf in cams.items():
                speaker = str((conf or {}).get("ip_speaker") or "").strip()
                ip = speaker.split("@")[-1]   # "97@172.16.45.97"처럼 SIP 계정이 붙은 주소도 받습니다.
                if not ip or speaker == SITE_SOUND_NONE:
                    continue
                try:
                    ok = subprocess.run(['ping', '-c', '1', '-W', '1', ip], stdout=subprocess.DEVNULL,
                                        stderr=subprocess.DEVNULL, timeout=5).returncode == 0
                except (OSError, subprocess.TimeoutExpired):
                    ok = None
                if ok:
                    logger.info(f"[SPEAKER PING] CAM({key}) 스피커 {ip}: 핑 응답 있음")
                elif ok is None:
                    logger.warning(f"[SPEAKER PING] CAM({key}) 스피커 {ip}: 핑 확인 못 함")
                else:
                    logger.warning(f"[SPEAKER PING] CAM({key}) 스피커 {ip}: 핑 응답 없음(전원·케이블·스위치 포트·IP 확인)")
        except Exception as e:
            logger.error(f"[SPEAKER PING] 확인 실패: {e}")
        time.sleep(SPEAKER_PING_SEC)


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
        self.client_ips = {str(c['client_id']): c.get('ip') for c in mse_routing_clients(self.config_path)}
        self._lock = threading.RLock()
        self._process = None
        self._thread = None
        self._watch_thread = None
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
                if self._watch_thread is None:
                    self._watch_thread = threading.Thread(target=self._watch, name='radar-silence-watch', daemon=True)
                    self._watch_thread.start()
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

    def _watch(self):
        """카메라가 쓰는 레이더마다 끊김·복구를 로그로 남기고(check_silence), 상태를 RADAR_STATUS_PATH에 씁니다.
        워커는 다른 레이더 데이터로 살아 있으므로 한 대만 끊기면 여기서만 알 수 있습니다."""
        write_failed = False
        while not self._closed:
            time.sleep(RADAR_WATCH_SEC)
            try:
                with self._lock:
                    inputs = list(self._inputs.values())
                radars = {str(r.client_id): r.check_silence(self.client_ips.get(str(r.client_id))) for r in inputs}
                tmp = RADAR_STATUS_PATH + '.tmp'
                with open(tmp, 'w', encoding='utf-8') as f:
                    json.dump({'updated_unix': time.time(), 'radars': radars}, f)
                os.replace(tmp, RADAR_STATUS_PATH)
                write_failed = False
            except Exception as error:
                if not write_failed:  # 같은 실패를 5초마다 반복해 남기지 않습니다.
                    MSE_LOGGER.error('[Radar] 끊김 감시 실패: %s', error)
                write_failed = True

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
        # 끊김 감시(check_silence)용. reset()에서 지우지 않아 워커가 다시 떠도 마지막 실제 수신부터 잽니다.
        self._last_frame = None           # 마지막 프레임 도착(monotonic)
        self._last_frame_unix = None
        self._watch_since = time.monotonic()
        self._silent_from = None          # 끊김 경고를 남긴 동안: 끊기기 시작한 시각(monotonic)
        self._silent_logged = None
        self._empty_since = None          # 값 로그(radar_values): 물체 없는 프레임이 이어지기 시작한 시각(monotonic)
        self._empty_logged = None         # 마지막으로 "객체없음"을 남긴 시각
        self._value_log_failed = False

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
            self._last_frame, self._last_frame_unix = self._latest['arrival'], time.time()
            self._history.append(self._latest)
            self._replay_frames.append(self._latest)
            while self._replay_frames[0]['arrival'] < self._latest['arrival'] - self.REPLAY_KEEP_SEC:
                self._replay_frames.popleft()
            latest, listeners = self._latest, list(self._frame_listeners)
        try:
            self._log_values(latest, rows)
            self._value_log_failed = False
        except Exception as error:
            if not self._value_log_failed:  # 같은 실패를 프레임마다 남기지 않습니다.
                MSE_LOGGER.error('[Radar] 값 로그 실패: %s', error)
            self._value_log_failed = True
        for listener in listeners:
            try:
                listener(latest)
            except Exception as error:
                MSE_LOGGER.error('[Radar] frame listener failed: %s', error)

    def _log_values(self, frame, rows):
        """radar_logs/radar_values_*.log: 물체가 있는 프레임은 레이더가 보낸 값을 전부(status가 0이 아닌 것도) 남기고,
        물체가 없으면 "객체없음"을 처음 한 번, 이후 RADAR_LOG_EMPTY_REPEAT_SEC마다 남깁니다."""
        now = frame['arrival']
        if rows:
            self._empty_since = self._empty_logged = None
            radar_value_line(self.client_id, "객체 %d개 | ts=%d | %s" % (len(rows), frame['timestamp_us'], " | ".join(
                "R%d x=%.2f y=%.2f z=%.2f %.1fkm/h heading=%.3frad quality=%.2f status=%d" % (
                    r['id'], r['x_m'], r['y_m'], r['z_m'], r['speed_mps'] * 3.6, r['heading_rad'], r['quality'],
                    r['status']) for r in rows)))
        elif self._empty_logged is None or now - self._empty_logged >= RADAR_LOG_EMPTY_REPEAT_SEC:
            first = self._empty_since is None
            if first:
                self._empty_since = now
            self._empty_logged = now
            radar_value_line(self.client_id, "객체없음" if first else "객체없음 (%.0f초째)" % (now - self._empty_since))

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

    def check_silence(self, ip=None):
        """끊김 감시(MseRadarHub._watch): RADAR_SILENT_SEC 넘게 프레임이 없으면 경고(끊긴 동안 RADAR_SILENT_REPEAT_SEC마다),
        다시 들어오면 복구 로그. 돌려주는 값은 상태 파일(SigNoz 전송)용입니다."""
        now = time.monotonic()
        with self._lock:
            last, last_unix = self._last_frame, self._last_frame_unix
        silent = now - (self._watch_since if last is None else last)
        online = silent < RADAR_SILENT_SEC
        if online and self._silent_logged is not None:
            MSE_LOGGER.info('[Radar] 레이더 %s(%s) 데이터 다시 들어옴: 약 %.0f초 끊겼음',
                            self.client_id, ip or '?', last - self._silent_from)
            radar_value_line(self.client_id, "레이더 다시 들어옴: 약 %.0f초 끊겼음" % (last - self._silent_from))
            self._silent_from = self._silent_logged = None
        elif not online and (self._silent_logged is None or now - self._silent_logged >= RADAR_SILENT_REPEAT_SEC):
            if self._silent_logged is None:
                self._silent_from = now - silent
            self._silent_logged = now
            seen = (datetime.datetime.fromtimestamp(last_unix).strftime('%m-%d %H:%M:%S') if last_unix
                    else '이번 실행에서 받은 적 없음')
            ping = radar_ping(ip)
            MSE_LOGGER.warning('[Radar] 레이더 %s(%s) 데이터 끊김: %.0f초째 프레임 없음, 마지막 수신 %s, 핑 %s',
                               self.client_id, ip or '?', silent, seen, ping)
            radar_value_line(self.client_id, "레이더 끊김: %.0f초째 프레임 없음, 마지막 수신 %s, 핑 %s" % (silent, seen, ping))
            self._empty_since = self._empty_logged = None  # 다시 들어오면 "객체없음"을 새로 남깁니다.
        return {'ip': ip, 'online': int(online), 'silent_sec': round(silent, 1), 'last_frame_unix': last_unix}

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


def _event_window(ev, offset):
    """측정 시작 0.5초 전부터 판정 0.2초 뒤까지, 카메라 시각 기준입니다."""
    t0 = float(ev['window_arrival'][0]) + offset - 0.5
    t1 = float(ev['decision_arrival']) + offset + 0.2
    return t0, t1


def _event_votes(ev, votes, offset):
    """판정 구간에 속한 같은 레이더 ID의 기록을 고릅니다."""
    t0, t1 = _event_window(ev, offset)
    return [v for v in list(votes or []) if v[1] == ev['radar_id'] and t0 <= v[0] <= t1]


def shared_box_frames(ev, shared_votes, offset):
    """판정 구간(vote_event_track과 같은 구간) 동안 이 레이더 점이 다른 레이더 점과 한 박스에 함께 걸려 있던 기록
    (이 점이 박스에 붙었든 옆에 있었든) → (프레임 수, 가장 자주 함께 걸린 박스의 클래스,
    그 박스의 가장 느린 점보다 빨랐던 정도 km/h 중앙값).
    shared_votes: 프레임마다 적어 둔 [(카메라 시각, 레이더 id, 박스 tid, 박스 클래스, 가장 느린 점과의 속도 차 km/h), ...]
    (Camera.assoc_shared). 기록이 없으면 (0, None, None)."""
    rows = _event_votes(ev, shared_votes, offset)
    if not rows:
        return 0, None, None
    classes = [v[3] for v in rows]
    diffs = sorted(v[4] for v in rows)
    return len(rows), max(set(classes), key=classes.count), diffs[len(diffs) // 2]


def box_range_ratio(ev, range_votes, offset):
    """판정 구간(vote_event_track과 같은 구간) 동안 '이 레이더 점의 거리 ÷ 그 점이 붙은 박스의 지면 거리'
    → (프레임 수, 중앙값). 진짜 차의 점이면 1에 가깝고(현장 기록 1.02~1.17), 허상은 같은 차보다 멀리 찍혀 큽니다(1.6).
    range_votes: 프레임마다 적어 둔 [(카메라 시각, 레이더 id, 거리 비율), ...](Camera.assoc_range). 기록이 없으면 (0, None)."""
    vals = sorted(v[2] for v in _event_votes(ev, range_votes, offset))
    return (len(vals), vals[len(vals) // 2]) if vals else (0, None)


def head_box_ratio(ev, head_votes, offset):
    """판정 구간(vote_event_track과 같은 구간) 동안, 컨테이너 등 대상이 아닌 상자에 붙은 이 레이더 점 바로 옆에 있던
    차량 박스(트럭 헤드)와의 '점 거리 ÷ 그 박스의 지면 거리' → (프레임 수, 중앙값, 가장 자주 나온 그 박스 tid).
    컨테이너를 실은 트럭의 진짜 점은 헤드 바로 옆 바닥에 찍혀 1에 가깝고(12/8~10 현장 4건 1.07~1.18), 허상은 같은 차보다
    멀리(1.98~2.51) 또는 다른 가까운 차 옆에(0.47~0.89) 찍힙니다.
    head_votes: 프레임마다 적어 둔 [(카메라 시각, 레이더 id, 차량 박스 tid, 거리 비율), ...](Camera.assoc_head).
    기록이 없으면 (0, None, None)."""
    rows = _event_votes(ev, head_votes, offset)
    if not rows:
        return 0, None, None
    vals, tids = sorted(v[3] for v in rows), [v[2] for v in rows]
    return len(rows), vals[len(vals) // 2], max(set(tids), key=tids.count)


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
    rows = [v for v in _event_votes(ev, nearer_votes, offset) if v[2] > GHOST_FASTER_KMH]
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

    @staticmethod
    def _wall_time(t):
        """부팅 뒤 지난 초(monotonic) t를 사람이 읽는 시각 글자("2026-12-08 10:15:32.123")로 바꿉니다.
        보정 도구는 "t"만 쓰고, "time"은 사람이 보기 위한 것입니다."""
        wall = time.time() - (time.monotonic() - float(t))
        return datetime.datetime.fromtimestamp(wall).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

    def radar_hook(self, frame, objs):
        """objs: 설정 구역 안 레이더 객체(ROI 판정 구역 제한 없음). 한 개뿐인 프레임만 기록합니다."""
        if len(objs) == 1:
            obj = objs[0]
            self._write({"type": "radar", "time": self._wall_time(frame['arrival']),
                         "client_id": frame.get('client_id'), "t": frame['arrival'], "id": int(obj['id']),
                         "x": float(obj['x_m']),
                         "y": float(obj['y_m']), "speed_kmh": float(obj['speed_kmh'])})

    def camera_obs(self, camera_key, t_cam, pts, track, shape):
        x1, y1, x2, y2 = (float(v) for v in track[:4])
        self._write({"type": "camera", "time": self._wall_time(t_cam),
                     "cam": str(camera_key), "t": t_cam, "pts": pts, "tid": int(track[4]),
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
    t0, t1 = _event_window(ev, offset)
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
            head_frames, head_ratio, head_tid = head_box_ratio(ev, kwargs.get('radar_head_votes'), offset)
            head_rescued = False
            if (excluded_class == SPEEDING_CLASS_NAMES[ID_CONTAINER] and head_frames >= GHOST_MIN_BOX_FRAMES
                    and 1.0 / GHOST_RANGE_RATIO <= head_ratio <= HEAD_RANGE_RATIO
                    and nearer_frames < GHOST_MIN_BOX_FRAMES
                    and not (shared_frames >= GHOST_MIN_BOX_FRAMES and (shared_faster or 0.0) > GHOST_FASTER_KMH)):
                # 컨테이너 상자에 붙은 점이지만 바로 옆에 트럭 헤드 박스가 있었고, 점의 거리가 그 헤드의 지면 거리와 맞으며
                # (허상은 훨씬 멀리 찍힘), 더 가까운 느린 점(허상의 진짜 점)도 없었습니다. 컨테이너를 실은 그 트럭의 과속입니다
                # (12/8~10 현장: 점이 헤드 상자 오른쪽으로 10~40px 벗어나 실린 컨테이너 상자에 붙어 진짜 과속 4건이 빠짐).
                logger.info(f"[RADAR SPEEDING] R{ev['radar_id']} seq={ev['seq']} {ev['median_kmh']:.1f}km/h는 {excluded_class} "
                            f"상자에 붙었지만 옆 차량 박스(tid {head_tid})와 거리가 맞아({head_ratio:.2f}배, {head_frames}프레임) "
                            f"그 차의 과속으로 봅니다.")
                excluded_class, has_vehicle, head_rescued = None, True, True
                assoc_tid = head_tid if head_tid in live and track_map.get(head_tid) in TARGET_VEHICLES else None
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
                    # 대상이 아닌 상자에 붙은 점 바로 옆에 차량 박스(트럭 헤드)가 있던 프레임 수, 점 거리 ÷ 그 박스의 지면 거리
                    # (중앙값), 그래서 그 트럭의 과속으로 봤는지(head_box_ratio)
                    'head_box_frames': head_frames,
                    'head_box_ratio': round(head_ratio, 2) if head_ratio is not None else None,
                    'head_rescued': head_rescued,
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
    과속: 메인 V2(speeding.dxnn: 승용차·트럭·컨테이너·리치스태커·야드트럭). YT: topdown, Backreach: backreach.dxnn.
    매 프레임 돌리는 것은 main의 run_camera_inference입니다."""
    keys = []
    if SPEEDING_EVENT in events:
        keys.append("MAIN_V2")
    if person_pass_model(events):
        keys.append(person_pass_model(events))
    return keys


def person_pass_model(events):
    """YT·Apron Backreach는 TOPDOWN을 공유합니다. Backreach만 켠 카메라는 BACKREACH를 씁니다."""
    if APRON_BACKREACH_EVENT in events or any(name in events for name in YT_EVENTS):
        return TOPDOWN_MODEL
    return BACKREACH_MODEL if BACKREACH_EVENT in events else None


def camera_events(cam_id, conf):
    """기존 cameras.json을 바꾸지 않고 1번 TOPDOWN에만 해치 이벤트를 추가합니다."""
    events = [e for e in conf.get("events", []) if e != APRON_BACKREACH_EVENT]
    if cam_id == 1 and (APRON_BACKREACH_EVENT in conf.get("events", []) or person_pass_model(events) == TOPDOWN_MODEL):
        cfg = (conf.get("event_config") or {}).get(APRON_BACKREACH_EVENT) or {}
        if cfg.get("enabled", SYS_CFG["event_config"][APRON_BACKREACH_EVENT]["enabled"]):
            events.append(APRON_BACKREACH_EVENT)
    return events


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
        line += f" infer_fps={cam.backreach_infer_fps():.1f}({person_pass_model(cam.events).lower()})"
    if BACKREACH_EVENT in cam.events:
        # 1번 TOPDOWN 해치 운반 중에만 감시
        line += f" backreach={'ON' if cam._read_backreach_state()[0] == 1 else 'OFF'}"
    if APRON_BACKREACH_EVENT in cam.handlers:
        line += f" apron_backreach={cam.handlers[APRON_BACKREACH_EVENT].transfer.direction or 'OFF'}"
    return line


class HatchBackreachGate:
    """같은 호기 카메라가 함께 쓰는 해치 작업 감시 상태입니다. 1번 TOPDOWN과 2·3번 스프레더로 정합니다(12-26).
    - 배 → Backreach: 1번에서 해치가 들리면 켜고, 2·3번에서 스프레더가 내려갔다가 충분히 높이 올라가면(내려놓음) 끕니다.
    - Backreach → 배: 켜는 것은 2·3번만 합니다(1번 혼자서는 못 켬). 감시가 꺼져 있는데 2·3번에 스프레더가 보이면 해치를 가지러 온 것이라
      Backreach와 Apron을 동시에 켭니다(12-26 사용자 결정). 1번에서 해치가 초록 구역에 닿으면 Backreach를,
      초록 구역을 지나 배로 넘어가면 모두 끕니다. 해치를 들고 올라가지 않은 채 떠나면 15초 뒤 모두 끕니다.
    스프레더가 2·3번에 보이는 때는 해치를 내려놓거나 가지러 올 때뿐입니다. 내려놓고 끈 뒤에는 스프레더가 2·3번에서 한 번
    사라져야 다시 켭니다(배에서 다음 해치가 들리면 바로 켬). 2·3번 영상이 없으면 배 → Backreach만 1번으로 켜고 끕니다."""
    SEEN_SEC = 1.0    # 2·3번에 스프레더가 이만큼 이어서 보이면 온 것으로 봅니다.
    GONE_SEC = 3.0    # 2·3번 모두에서 이만큼 안 보이면 떠난 것으로 봅니다.
    RISE = 0.10       # 가장 낮았던 때보다 화면 높이의 이만큼 올라가면 내려놓거나 들고 올라간 것입니다(자리를 맞추느라 살짝 드는 것은 5% 이내).
    RISE_SEC = 0.5
    CARRY_SEC = 15.0  # 가지러 온 스프레더가 떠난 뒤 1번에서 해치가 확인되지 않을 때 끄기까지의 시간
    LIFT_SEC = 60.0   # 해치를 들고 올라간 뒤에는 이만큼 기다립니다(3호기는 2·3번에서 사라지고 30초 뒤에야 1번에 해치가 보임).

    def __init__(self):
        self._lock = threading.Lock()
        self._source = None
        self._last_infer = None
        self._src = (False, False, False, ApronHatchTransfer.IDLE, "시작 전", 0)   # 1번: 감시, Apron, Backreach, 상태, 이유, 운반 번호
        self._cams = {}       # 카메라 번호 → 스프레더 움직임(_new_track)
        self._mode = None     # 2·3번으로 켠 이유: "land"(내려놓으러 옴), "fetch"(가지러 옴)
        self._visit = False   # 스프레더가 2·3번에 와 있음
        self._lift_last = 0.0  # 들고 올라간 뒤 2·3번에서 스프레더를 마지막으로 본 시각
        self._lift_low = {}    # 카메라 번호 → 들고 올라가기 전 가장 낮았던 높이
        self._on = False
        self._zones = (False, False)   # (Apron, Backreach) 구역별 감시
        self._generation = 0
        self._measure = ""

    @staticmethod
    def _new_track():
        return {"since": None, "last": None, "bottom": None, "low": None, "rise": None, "down": None}

    def _apply(self, reason, cam="1"):
        """1번 상태와 2·3번 상태를 합쳐 감시를 켜고 끕니다. 바뀔 때만 로그를 남깁니다."""
        on, apron, backreach, state = self._src[:4]
        fetch = self._mode == "fetch"
        if self._source is not None:
            self._source.fetch = fetch
        backreach = backreach or self._mode is not None
        apron = apron or fetch or self._lifted()
        on, zones, state = on or backreach or apron, (apron, backreach), self._mode or state
        if on != self._on:
            self._on = on
            self._generation += int(on)
            self._zones = (on, on)
            logger.info(f"[APRON_BACKREACH] CAM:{cam} {'ON' if on else 'OFF'} state={state} "
                        f"reason={reason} {self._measure} generation={self._generation}")
        if on and zones != self._zones:
            logger.info(f"[APRON_BACKREACH] 구역 Apron={'ON' if apron else 'OFF'} Backreach={'ON' if backreach else 'OFF'} "
                        f"state={state} reason={reason} {self._measure}")
        self._zones = zones

    def _lifted(self):
        return self._source is not None and self._source.lifted

    def _lift(self, cam, reason):
        """2·3번에서 해치를 들고 올라감: 스프레더가 2·3번에서 사라져도 1번이 해치를 볼 때까지 감시를 유지합니다."""
        self._lift_last = max(t["last"] for t in self._cams.values() if t["last"] is not None)
        self._lift_low = {c: t["low"] for c, t in self._cams.items()   # 올라간 것을 본 카메라만
                          if t["low"] and t["low"] - t["bottom"] >= self.RISE}
        self._source.lifted = True
        logger.info(f"[APRON_BACKREACH] CAM:{cam} {reason}")
        self._apply(reason, cam)

    def _set_source(self, on, apron, backreach, state, reason, generation):
        old, self._src = self._src, (on, apron, backreach, state, reason, generation)
        if on and state == ApronHatchTransfer.TO_LAND and (not old[0] or old[5] != generation or old[3] != state):
            # 배에서 새 해치가 들림: 스프레더는 배에 있으므로 2·3번 기록을 새로 시작합니다.
            self._mode, self._visit, self._cams = None, False, {}
        elif on and state == ApronHatchTransfer.TO_SHIP:
            if not backreach:
                self._mode = None      # Backreach에서 온 해치가 초록 구역에 닿음
            elif self._mode == "land":
                self._mode = "fetch"   # 내려놓는 것을 못 보고 다음 해치를 들어 올림
        elif old[0] and old[3] == ApronHatchTransfer.TO_SHIP and self._source is not None and self._source.returned_to_ship:
            self._mode = None          # 초록 구역에 닿은 것을 확인 못 했어도 배로 넘어갔으면 모두 끔
        self._apply(reason)

    def bind(self, source):
        with self._lock:
            self._source = source
            self._last_infer = None
            self._mode, self._visit, self._cams = None, False, {}
            self._set_source(False, False, False, ApronHatchTransfer.IDLE, "1번 감시 설정 변경", 0)

    def publish(self, source):
        """1번 워커가 새로 판정한 상태를 넘깁니다."""
        with self._lock:
            if source is not self._source:
                return
            if source.on and self._last_infer == source.last_infer:
                return  # 타임아웃 뒤 캐시로 다시 켜지지 않음
            self._last_infer = source.last_infer
            self._measure = source.measurement()
            self._set_source(source.on, source.on and source.apron_on, source.backreach_on, source.state, source.reason, source.generation)
            if source.last_infer is not None:
                self._tick(source.last_infer)   # 2·3번 영상이 끊겨도 시간이 지나면 꺼지게 합니다.

    def _landed(self, cam, reason):
        """내려놓음 확인: 2·3번 감시를 끄고, 1번에도 알려 Apron까지 함께 끄게 합니다."""
        self._mode = None
        on, apron, _, state, why, generation = self._src
        if on and state == ApronHatchTransfer.TO_LAND:
            self._source.landed_generation = generation
            self._src = (on, apron, False, state, why, generation)
        self._apply(reason, cam)

    def observe(self, cam, spreader, now=None):
        """2·3번 워커가 새로 추론한 프레임마다 부릅니다. spreader: backreach_spreader()의 결과(안 보이면 None)."""
        with self._lock:
            now = time.monotonic() if now is None else now
            self._tick(now)
            if spreader is None:
                return
            bottom, score = spreader
            t = self._cams.setdefault(str(cam), self._new_track())
            if t["last"] is None or now - t["last"] > self.SEEN_SEC:
                t["since"] = t["rise"] = t["down"] = None
            t["since"] = now if t["since"] is None else t["since"]
            t["last"] = now
            if t["low"] is None or bottom > t["low"]:
                t["low"] = bottom
            t["bottom"] = bottom
            if self._lifted():
                self._lift_last = now
                low = self._lift_low.get(str(cam))
                down = not self._src[0] and low is not None and bottom >= low - self.RISE / 2
                t["down"] = (now if t["down"] is None else t["down"]) if down else None
                if t["down"] is not None and now - t["down"] >= self.RISE_SEC:
                    # 들었던 높이까지 다시 내려옴: 가지러 온 상태로 되돌리고, 다시 올라가는지 봅니다.
                    for other in self._cams.values():
                        other["low"] = other["bottom"] = 0.0
                        other["rise"] = other["down"] = None
                    t["low"] = t["bottom"] = bottom
                    self._source.lifted = False
                    self._visit, self._mode = True, "fetch"
                    self._apply(f"스프레더가 다시 내려옴(높이 {bottom:.2f})", cam)
            if not self._visit:
                if now - t["since"] < self.SEEN_SEC:
                    return
                on, _, backreach, state = self._src[:4]
                if on and state == ApronHatchTransfer.TO_LAND:
                    self._visit, self._mode = True, "land"
                elif not on or backreach:   # 앞 해치가 아직 초록 구역을 지나는 중이면 끝난 뒤 다시 봅니다.
                    self._visit, self._mode = True, "fetch"
                    self._apply(f"스프레더가 해치를 가지러 옴(점수 {score:.2f})", cam)
                return
            if self._mode is None or self._mode == "fetch" and (self._source is None or self._lifted()):
                return
            t["rise"] = (now if t["rise"] is None else t["rise"]) if t["low"] - bottom >= self.RISE else None
            if t["rise"] is not None and now - t["rise"] >= self.RISE_SEC:
                if self._mode == "land":
                    self._landed(cam, f"내려놓고 스프레더 상승(높이 {t['low']:.2f} → {bottom:.2f})")
                else:
                    self._lift(cam, f"해치를 들고 스프레더 상승(높이 {t['low']:.2f} → {bottom:.2f})")

    def _tick(self, now):
        """시간이 지나 바뀌는 것: 1번 수신 중단, 2·3번에서 스프레더가 떠남."""
        if self._src[0]:
            if not TOPDOWN_HAS_HATCH:
                self._set_source(False, False, False, ApronHatchTransfer.IDLE, "HATCH 모델 없음", self._src[5])
            elif self._last_infer is None or now - self._last_infer > ApronHatchTransfer.INPUT_TIMEOUT_SEC:
                self._set_source(False, False, False, ApronHatchTransfer.IDLE, "TOPDOWN 수신 중단", self._src[5])
        if self._lifted() and self._src[0]:
            self._lift_last = now   # 1번이 해치를 보고 있는 동안은 시간을 세지 않습니다.
        elif self._lifted() and now - self._lift_last >= self.LIFT_SEC:
            self._source.lifted, self._mode = False, None
            self._apply(f"해치를 든 스프레더가 떠남 {self.LIFT_SEC:.0f}초", next(iter(self._lift_low), "2"))
        seen = [(t["last"], cam) for cam, t in self._cams.items() if t["last"] is not None]
        gone, cam = (now - max(seen)[0], max(seen)[1]) if seen else (float("inf"), "2")
        if gone < self.GONE_SEC:
            return
        if self._visit:
            self._visit = False
            if self._mode == "land":
                if any(t["low"] - t["bottom"] >= self.RISE for t in self._cams.values()):
                    self._landed(cam, "내려놓고 올라간 뒤 스프레더가 안 보임")
                else:
                    self._mode = None      # 올라가는 것을 못 봤으면(가려짐·미검출) 1번 판정을 따릅니다.
                    self._apply("스프레더가 안 보여 1번 판정을 따름", cam)
            elif self._mode == "fetch":
                if self._source is not None and not self._lifted() and any(
                        t["low"] - t["bottom"] >= self.RISE for t in self._cams.values()):
                    self._lift(cam, "해치를 들고 올라간 뒤 스프레더가 안 보임")
                for t in self._cams.values():
                    t["low"] = t["bottom"] = 0.0   # 다시 오면 그때부터 새로 잽니다.
        if self._mode == "fetch":
            if gone >= self.CARRY_SEC and not self._src[0] and not self._lifted():
                self._mode = None
                self._apply(f"해치를 가지러 온 스프레더가 떠남 {self.CARRY_SEC:.0f}초", cam)
            return
        self._cams = {}

    def read_state(self, now=None):
        with self._lock:
            self._tick(time.monotonic() if now is None else now)
            return int(self._on and self._zones[1]), self._generation


class BackreachDetector(BaseEventDetector):
    """Backreach 감시. 감시 ON(해치 작업 중, HatchBackreachGate)이면 사람·차량·YT(ALARM_CLASSES) 중
    다각형 ROI에 들어온 객체를 이벤트로 냅니다(roi_match). 사람은 bbox가 조금이라도 겹치거나 경계에 닿은 채 3장 이어지면,
    샤시는 bbox 중심이 ROI 안일 때, YT 헤드·차량은 bbox 아래 절반의 30% 이상이 ROI 안일 때 3장 이어지면 냅니다.
    오목한 ROI도 그대로 판정합니다. 빈 ROI에서는 이벤트가 없습니다.
    검출은 backreach 모델(YT 이벤트를 같이 켠 카메라는 topdown)이고 클래스 번호는 topdown 것으로 맞춰
    받습니다(backreach_rows).
    사람과 차량(YT 포함)은 각각 기본 600초 동안 재경보를 제한하고, 같은 객체의 중복 경보도 막습니다."""
    gui_name = "BACKREACH"
    # topdown(1280 입력)은 1920 원본을 1280x720으로 줄여 넣는 기준으로 만들어졌습니다.
    # 가로 720으로 받으면 GPU가 줄인 그림을 CPU가 모델에 넣을 때 다시 1280으로 키워 작은 물체를 놓칠 수 있어,
    # 가로 1280으로 받습니다(GPU가 1920 → 1280으로 바로 줄이고, CPU는 위아래 빈칸만 채움).
    stream_max_width = 1280
    # 크레인이 옮기는 스프레더·컨테이너·탱크는 빼고, 구역에 들어온 사람·차량·YT만 알람합니다(2026-11-24 결정).
    # 스프레더·매단 컨테이너가 백리치에 닿아도 그 자체로는 알람하지 않습니다.
    ALARM_CLASSES = frozenset(TOPDOWN_CLASS_NAMES.index(n) for n in
                              ("PERSON", "VEHICLE", "YT_HEADER", "YT_CHASSIS_EMPTY", "YT_CHASSIS_HALF"))
    # 옆 차선을 지나가는 YT의 bbox 모서리만 ROI에 닿아도 울리던 것을 막습니다(2026-12-26, 알람 영상 119개로 비교해 정함).
    # 샤시는 길고 비스듬해서 bbox 모서리에 빈 바닥이 많이 들어가므로 중심으로, 나머지 차량은 바퀴가 있는 아래 절반으로 봅니다.
    CENTER_CLASSES = frozenset(TOPDOWN_CLASS_NAMES.index(n) for n in ("YT_CHASSIS_EMPTY", "YT_CHASSIS_HALF"))
    PERSON_ID = TOPDOWN_CLASS_NAMES.index("PERSON")
    LOWER_HALF_RATIO = 0.3
    HOLD_FRAMES = 3        # 차량은 이만큼 이어서 들어와 있어야 냅니다(감시 ON에서는 초당 약 10장 추론, 약 0.3초)
    HOLD_GAP_SEC = 0.35    # 이 시간보다 짧게 끊긴 것은 이어진 것으로 봅니다
    PERSON_FRAMES = 3      # 사람은 이만큼 이어서 들어와 있어야 냅니다(약 0.3초). 해치 고리·모서리가 한두 장만 사람으로 잡혀 울리던 것을 막습니다(12/26).

    def __init__(self, config, roi_poly=None, roi_lines=None):
        super().__init__(config, roi_poly, roi_lines)
        self.entered = {}   # 차량 추적 번호 → (들어와 있던 장수, 마지막 시각)
        self.people = {}    # 사람 추적 번호 → (들어와 있던 장수, 마지막 시각, 상자)

    def roi_match(self, box, class_id, contour):
        """ROI에 들어온 것으로 본 기준 이름. 안 들어왔으면 None."""
        if not box_overlaps_polygon(box, contour):
            return None
        if class_id == self.PERSON_ID:
            return 'bbox_overlap'
        x1, y1, x2, y2 = box
        if class_id in self.CENTER_CLASSES:
            center = ((x1 + x2) / 2, (y1 + y2) / 2)
            return 'bbox_center' if cv2.pointPolygonTest(contour, center, False) >= 0 else None
        lower = box_ratio_in_polygon((x1, (y1 + y2) / 2, x2, y2), contour)
        return 'bbox_lower_half' if lower >= self.LOWER_HALF_RATIO else None

    def _held(self, tid, now):
        """차량이 HOLD_FRAMES장 이어서 들어와 있었는지."""
        count, last = self.entered.get(tid, (0, now))
        count = count + 1 if now - last < self.HOLD_GAP_SEC else 1
        self.entered[tid] = (count, now)
        return count >= self.HOLD_FRAMES

    def _person_held(self, tid, box, now, tids):
        """사람이 PERSON_FRAMES장 이어서 들어와 있었는지. 뛰는 사람은 추적 번호가 장마다 바뀌므로, 방금 사라진 번호가 바로 옆에 있었으면 장수를 물려받습니다."""
        old = tid if tid in self.people else None
        if old is None:
            near = [(math.hypot(b[0] + b[2] - box[0] - box[2], b[1] + b[3] - box[1] - box[3]) / 2, k)
                    for k, (_, last, b) in self.people.items() if k not in tids and last < now]
            if near and min(near)[0] <= 1.5 * max(box[2] - box[0], box[3] - box[1]):
                old = min(near)[1]
        count = self.people.pop(old)[0] + 1 if old is not None else 1
        self.people[tid] = (count, now, box)
        return count >= self.PERSON_FRAMES

    def process(self, tracks, track_map, frame, fid, **kwargs):
        if kwargs.get('backreach_on') != 1:
            self.entered.clear()
            self.people.clear()
            return []
        now = kwargs.get('infer_time')
        now = time.monotonic() if now is None else now
        self.entered = {tid: v for tid, v in self.entered.items() if now - v[1] < self.HOLD_GAP_SEC}
        self.people = {tid: v for tid, v in self.people.items() if now - v[1] < self.HOLD_GAP_SEC}
        contour = polygon_contour(self.roi_poly)
        if contour is None:
            return []
        triggered = []
        frame_copy = frame.copy() if frame is not None else None
        privacy_tracks = kwargs.get('privacy_tracks', [])
        tracks = kwargs.get('topdown_tracks')
        tids = {int(t[4]) for t in tracks} if tracks is not None else set()
        for t in (tracks if tracks is not None else []):
            box = [float(v) for v in t[:4]]
            raw_tid, score, class_id = int(t[4]), float(t[5]), int(t[6])
            match = self.roi_match(box, class_id, contour) if class_id in self.ALARM_CLASSES else None
            if match is None:
                continue
            if class_id == self.PERSON_ID:
                if not self._person_held(raw_tid, box, now, tids):
                    continue
            elif match != 'bbox_overlap' and not self._held(raw_tid, now):
                continue
            tid = TOPDOWN_TID_BASE + raw_tid
            model = kwargs.get('person_model')
            label = topdown_label(class_id, model)
            triggered.append({
                'cooldown_group': 'person' if label == 'PERSON' else 'vehicle',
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
                    'reason': 'hatch_transfer_and_bbox_overlaps_roi' if match == 'bbox_overlap' else 'hatch_transfer_and_vehicle_in_roi',
                    'backreach_on': 1,
                    'signal_generation': kwargs.get('signal_generation'),
                    'model': model,
                    'raw_tid': raw_tid,
                    'class_id': class_id,
                    'score': score,
                    'roi_match': match,
                },
            })
        return triggered


class ApronHatchTransfer:
    """1번 TOPDOWN 전용. 화면 왼쪽은 Backreach, 가운데는 Apron, 오른쪽은 배입니다."""
    IDLE = "idle"
    TO_LAND = "ship_to_backreach"
    PLACED = "placed"
    TO_SHIP = "backreach_to_ship"
    SPREADER = TOPDOWN_CLASS_NAMES.index("SPREADER")
    MISS_SEC = 1.0
    INPUT_TIMEOUT_SEC = 2.0
    PUT_BACK_SEC = 3.0   # 들었던 해치를 제자리에 다시 놓았는지 확인하는 시간
    RISE_SEC = 0.5
    RISE_RATIO = 1.15
    HATCH_TOL = 0.03
    MIN_WIDTH_1280 = 30
    # 배 위 컨테이너·덮개 화물을 해치로 잘못 보는 일이 잦아(12/25), 배에서 오는 해치는 Apron에 이 시간 넘게 걸쳐 있어야 켭니다.
    ENTER_SEC = 1.0
    LOST_SEC = 15.0       # Backreach 밖에서 해치 없이 스프레더만 보이면 끄는 시간
    SHIP_LOST_SEC = 10.0  # 배 쪽 절반에서 마지막으로 본 해치가 계속 안 보이면 끄는 시간
    TO_SHIP_LOST_SEC = 5.0  # 배로 돌아가는 해치가 배 쪽 절반에서 사라지고 스프레더도 ROI 안에 없을 때 끄는 시간
    ZONE_SEC = 0.5        # 해치가 구역을 벗어난 뒤 그 구역 감시만 끄기까지의 시간(다시 켜는 것은 바로)
    ZONE_GONE_SEC = 5.0   # Backreach 쪽으로 가던 해치와 스프레더가 ROI에 걸친 채 모두 안 보일 때 Apron만 끄는 시간
    # 높이로 보는 들림(12/25): 위에서 보면 스프레더는 높이 올라올수록 길어 보입니다. 배에서 해치를 문 스프레더와 해치가 같은 비율로
    # 커지면 들린 것으로 보고, 그 해치가 스프레더와 함께 초록 ROI에 닿을 때 켭니다(12/26 사용자 결정). 빈 스프레더가 컨테이너 위로
    # 올라갈 때 생기는 가짜 해치 상자는 스프레더를 따라 움직여 거리로는 못 가리지만, 배를 벗어나 ROI까지 오지는 않습니다. 스프레더 실제 길이(20ft 6.06m, 40ft 12.19m)를 자로 써서 컨테이너를 해치로 본 상자를 뺍니다.
    LIFT_WINDOW_SEC = 12.0
    RAISED_SEC = 20.0       # 들린 뒤 이 시간 안에 ROI에 닿아야 함(넘으면 ENTER_SEC로 판정)
    RAISED_MISS_SEC = 2.0   # 스프레더가 문 해치가 이만큼 안 보이면 들린 것을 잊음
    LIFT_HOLD_SEC = 0.6
    LIFT_RATIO = 1.15
    LIFT_SHAPE_TOL = 0.15   # 해치 길이 ÷ 스프레더 길이가 이만큼 넘게 바뀌면 함께 올라온 것이 아님
    LIFT_WIDTH_40FT_M = 9.0
    # 빈 스프레더가 올라올 때 열린 선창·컨테이너 더미를 해치로 잘못 봐 켜지던 것을 막습니다(12/26). 잘못 본 상자는 점수가 낮고
    # 스프레더가 움직여도 제자리에 있습니다. 점수가 높으면 바로 켜고, 낮으면 스프레더와 같이 옮겨지는 것까지 보고 켭니다.
    LIFT_SURE_SCORE = 0.8
    LIFT_MOVE = 0.03        # 같이 옮겨지는지 보기 시작하는 스프레더 이동(화면 폭 비율)
    LIFT_FOLLOW = 0.6       # 해치가 스프레더 이동의 이만큼 이상 따라와야 함
    LIFT_EDGE = 0.2         # 점수가 낮으면 해치 왼쪽 끝이 스프레더보다 이만큼(스프레더 높이 대비) 육지 쪽에 있어야 함. 빈 스프레더에 붙어 그려진 가짜 상자를 거름
    # 사람 상자가 매달린 해치 안에 이만큼 들어 있으면 해치 위의 무늬·부품·그림자로 봅니다. 해치 상자는 프레임마다 폭이 크게
    # 흔들려(12/26 3호기 332 ↔ 528px), 최근 이 시간 동안 스프레더에서 가장 멀리까지 보인 끝을 씁니다.
    ON_HATCH = 0.8
    ON_HATCH_SEC = 3.0
    ON_HATCH_APART = 1.25   # 스프레더만 이만큼 더 커지면 해치를 내려놓고 올라간 것. 그때부터 해치 위 사람도 알람
    ON_HATCH_STILL = 0.1    # 내려놓은 해치는 제자리: 최근 1초 옆 이동이 스프레더 길이의 이 비율 이하
    # Backreach에서 드는 해치도 스프레더와 같은 비율로 커질 때만 켭니다(12/25). 바닥 해치 한 장과 두 장을 번갈아 잡거나 화면 왼쪽 끝을
    # 스프레더로 잘못 잡아 켜지던 것을 막습니다. 들면 곧 화면 왼쪽으로 잘려 나가므로 배 쪽보다 조금만 커져도 켭니다.
    BACK_LIFT_RATIO = 1.06
    BACK_SHAPE_TOL = 0.05
    # 화면 끝에 잘려 이보다 좁은 스프레더는 점수가 높을 때만 씁니다(진짜 0.8 이상, 해치 끝을 잘못 잡은 것 0.3 안팎).
    EDGE_WIDTH_1280 = 30
    EDGE_SCORE = 0.6

    def __init__(self):
        self.state = self.IDLE
        self.generation = 0
        self.landed_generation = None   # 2·3번에서 내려놓고 올라간 것을 확인한 운반 번호(HatchBackreachGate가 적음)
        self.fetch = False              # 2·3번에 스프레더가 해치를 가지러 와 있음(HatchBackreachGate가 적음). 이때부터 Apron도 감시합니다.
        self.lifted = False             # 2·3번에서 해치를 들고 올라간 것을 봄(HatchBackreachGate가 적음). 1번은 이때만 Backreach → 배 운반을 따라갑니다.
        self.held = []                  # 이번 프레임에 스프레더 중심이 든 해치 상자
        self.last_infer = None
        self.lengths = (None, None, None, None)
        self.scores = {}   # 이번 프레임 해치 번호 → 점수
        self.reset()

    @property
    def on(self):
        return self.state in (self.TO_LAND, self.TO_SHIP)

    @property
    def apron_on(self):
        """1번 초록 ROI 감시. 배에서 온 해치가 ROI를 완전히 넘어가면 끕니다. Backreach에서 가는 해치는 2·3번에 스프레더가 가지러 올 때부터 켭니다."""
        return self.fetch or self.lifted or self.on and not (self.state == self.TO_LAND and self.passed)

    @property
    def backreach_on(self):
        """2·3번 감시. Backreach에서 온 해치가 ROI에 닿으면 끕니다."""
        return self.on and not (self.state == self.TO_SHIP and self.passed)

    @property
    def direction(self):
        return self.state if self.on else self.TO_SHIP if self.fetch or self.lifted else None

    @property
    def needs_inference(self):
        # 3fps 대기 중에도 해치나 왼쪽 스프레더가 보이면 1초·2초 판정에 새 프레임을 씁니다.
        return self.on or self.fetch or self.lifted or self.check_left or bool(self.hold or self.history or self.raised)

    def measurement(self):
        sp, lid, rs, rh = self.lengths
        def fmt(v):
            return "-" if v is None else f"{v:.3f}"
        return f"sp_h={fmt(sp)} hatch_h={fmt(lid)} sp_ratio={fmt(rs)} hatch_ratio={fmt(rh)}"

    def _set(self, state, reason, keep_lift=False):
        if not self.on and state in (self.TO_LAND, self.TO_SHIP):
            self.generation += 1
        if state == self.TO_LAND or self.state == self.TO_SHIP and not keep_lift:
            self.lifted = False   # Backreach → 배 운반이 끝났거나 배에서 새 해치가 옴
        self.state, self.reason = state, reason
        self.tid = self.last_box = self.last_seen = None
        self.crossed = self.landed_side = self.saw_backreach = False
        self.check_left = False
        self.history = {}
        self.lift = deque()
        self.lift_since = None
        self.raised = None   # 배에서 들린 해치: [들림을 본 시각, 들기 전 스프레더 높이, 해치 높이, 스프레더가 문 해치를 본 시각]
        self.back = deque()
        self.back_since = self.carry_since = None
        self.other_tids = set()
        self.base = self.hold = self.lost_from = None
        self.start_heights = (None, None)
        self.returned_to_ship = False
        self.outbound = None   # 2·3번이 못 본 채 Backreach에서 배로 가는 해치를 ROI에서 마지막으로 본 시각
        self.passed = False
        self.pass_since = self.away_since = None
        self.load = self.load_sp = None   # 매달린 해치의 마지막 자리와 그때 스프레더 중심 x
        self.load_ends = deque()          # 매달린 해치를 실제로 본 (시각, 스프레더 중심에서 왼쪽·오른쪽 끝까지, 위, 아래, 스프레더 중심, 스프레더 ÷ 해치 높이)
        self.sp_x = None                  # 스프레더 중심 x(잠깐 안 보이면 마지막 값)
        self.load_lows = []               # 이번 운반에서 가장 작았던 스프레더 ÷ 해치 높이 3개(작은 순)
        self.apart = 0                    # 스프레더만 올라가 있는 연속 프레임 수
        self.apart_from = None            # 그 시작 시각

    def reset(self, reason="입력 초기화"):
        self.last_infer = None
        self._set(self.IDLE, reason, keep_lift=True)   # 옮기는 중 영상이 잠깐 끊겨도 2·3번에서 든 것은 잊지 않습니다.

    @staticmethod
    def _cx(box):
        return (box[0] + box[2]) / 2

    @staticmethod
    def _height(box):
        return float(box[3] - box[1]) if box is not None else None

    @staticmethod
    def _location(sp, contour):
        """스프레더 중심이 같은 y의 ROI 왼쪽인지, ROI 안인지."""
        if sp is None:
            return False, False
        x, y = map(float, _yt_center(sp))
        if cv2.pointPolygonTest(contour, (x, y), False) >= 0:
            return False, True
        left = None
        for i, (x2, y2) in enumerate(contour):
            x1, y1 = contour[i - 1]
            if min(y1, y2) <= y <= max(y1, y2):
                edge = min(x1, x2) if y1 == y2 else x1 + (x2 - x1) * (y - y1) / (y2 - y1)
                left = edge if left is None else min(left, edge)
        return left is not None and x < left, False

    def _measure(self, sp, box):
        # 이동 시작 전과 비교합니다. 내려놓음 판정에서는 최저점 기준으로 다시 기록합니다.
        sh, hh = self._height(sp), self._height(box)
        s0, h0 = self.start_heights
        self.lengths = (sh, hh, sh / s0 if sh and s0 else None, hh / h0 if hh and h0 else None)

    @staticmethod
    def _hatch_size(sp, box):
        """스프레더 길이를 자로 쓴 상자의 실제 크기 (20ft 스프레더인지, 길이 m, 폭 m)."""
        length = float(sp[3] - sp[1])
        is_20ft = length / float(sp[2] - sp[0]) < 2.3   # 상자 길이/폭: 20ft 약 1.4~1.6, 40ft 약 2.9~3.9
        meter = length / (6.06 if is_20ft else 12.19)
        return is_20ft, float(box[3] - box[1]) / meter, float(box[2] - box[0]) / meter

    def _hatch_sized(self, sp, box, width_40ft=7.0):
        """20ft 스프레더에 물린 상자는 길이로, 40ft는 해치와 길이가 같아 폭으로 컨테이너와 가립니다."""
        is_20ft, length, wide = self._hatch_size(sp, box)
        return (length >= 10.0 and wide >= 4.5) if is_20ft else wide >= width_40ft

    def _carried(self, sp, box):
        """스프레더가 해치를 물고 있는 크기인지. 빈 스프레더가 높이 떠서 바닥 해치 위를 지나면 해치가 스프레더에 비해 작게 보입니다."""
        if sp is None or not _yt_point_in_box(_yt_center(sp), box):
            return False
        return self._height(box) >= 1.4 * self._height(sp) or (sp[0] > 2 and self._hatch_sized(sp, box))

    def _lifted(self, now, boxes, sp, contour, width):
        """배 쪽에서 스프레더와 해치가 함께 올라오면 그 해치 번호."""
        while self.lift and now - self.lift[0][0] > self.LIFT_WINDOW_SEC:
            self.lift.popleft()
        middle = (contour[:, 0].min() + contour[:, 0].max()) / 2
        if sp is None or sp[2] - sp[0] < self.MIN_WIDTH_1280 * width / 1280 or _yt_center(sp)[0] <= middle:
            self.lift_since = None
            return None
        held = [(tid, b) for tid, b in boxes.items() if _yt_point_in_box(_yt_center(sp), b)]
        if not held:
            self.lift_since = None
            return None
        tid, box = max(held, key=lambda x: (x[1][2] - x[1][0]) * (x[1][3] - x[1][1]))
        sh, hh = self._height(sp), self._height(box)
        self.lift.append((now, sh, hh, _yt_center(sp)[0], box[0], self.scores.get(tid, 0.0), tid))
        _, low_sh, low_hh, *_ = min(self.lift, key=lambda x: x[1])
        lifted = (sp[2] < width * 0.997 and self._hatch_sized(sp, box, self.LIFT_WIDTH_40FT_M)
                  and sh >= self.LIFT_RATIO * low_sh and abs((hh / sh) / (low_hh / low_sh) - 1) <= self.LIFT_SHAPE_TOL
                  and hh >= 1.06 * low_hh  # 해치도 같이 커져야 들린 것(제자리 해치 위 빈 스프레더 제외)
                  and (self._lift_sure(now) or (sp[0] - box[0] >= self.LIFT_EDGE * sh and self._lift_follows(width))))
        if not lifted:
            self.lift_since = None
            return None
        self.lift_since = now if self.lift_since is None else self.lift_since
        return tid if now - self.lift_since >= self.LIFT_HOLD_SEC else None

    def _arrived(self, now, boxes, sp, contour):
        """배에서 들린 해치가 스프레더에 매달린 채 초록 ROI에 닿으면 그 해치 번호."""
        if self.raised is None:
            return None
        if now - self.raised[0] > self.RAISED_SEC or now - self.raised[3] > self.RAISED_MISS_SEC:
            self.raised = None   # 스프레더까지 안 보여도 지웁니다(안 그러면 계속 모든 장면을 분석함).
            return None
        held = [(tid, b) for tid, b in boxes.items() if sp is not None and _yt_point_in_box(_yt_center(sp), b)]
        if held:
            self.raised[3] = now
        held = [(tid, b) for tid, b in held if box_overlaps_polygon(b, contour) and self._hatch_sized(sp, b)]
        return max(held, key=lambda x: (x[1][2] - x[1][0]) * (x[1][3] - x[1][1]))[0] if held else None

    def on_hatch(self, box):
        """매달린 해치 안에 거의 다 든 상자인지. 위에서 보면 해치 밑은 가려지므로 그 안에서 잡힌 사람은 해치 표면입니다(12/26).
        해치를 잠깐 놓친 1초까지는 스프레더를 따라 옮겨서 봅니다. 내려놓고 스프레더만 올라가면 실제로 올라간 사람일 수 있어 빼지 않습니다."""
        if (self.fetch or self.lifted) and not self.on:   # 1번이 해치를 따라가기 전: 이번 프레임에 스프레더가 문 해치로 봅니다.
            return any(max(0.0, min(box[2], b[2]) - max(box[0], b[0])) * max(0.0, min(box[3], b[3]) - max(box[1], b[1]))
                       >= self.ON_HATCH * max(1e-6, (box[2] - box[0]) * (box[3] - box[1])) for b in self.held)
        if not self.on or self.apart >= 2 or not self.load_ends or self.last_infer - self.load_ends[-1][0] > self.MISS_SEC:
            return False
        _, left, right, top, bottom, *_ = zip(*self.load_ends)
        x1, y1, x2, y2 = self.sp_x + min(left), top[-1], self.sp_x + max(right), bottom[-1]
        inside = max(0.0, min(box[2], x2) - max(box[0], x1)) * max(0.0, min(box[3], y2) - max(box[1], y1))
        return inside >= self.ON_HATCH * max(1e-6, (box[2] - box[0]) * (box[3] - box[1]))

    def _lift_sure(self, now):
        """최근 1초 동안 해치 점수가 계속 높았는지."""
        recent = [x[5] for x in self.lift if now - x[0] <= 1.0]
        return len(recent) >= 3 and float(np.median(recent)) >= self.LIFT_SURE_SCORE

    def _lift_follows(self, width):
        """스프레더가 육지 쪽으로 온 만큼 해치 왼쪽 끝도 따라왔는지. 오른쪽 끝은 화면에 잘려 쓰지 않습니다."""
        x, edge, _, tid = self.lift[-1][3:]
        moved = [(e[4] - edge) / (e[3] - x) for e in self.lift if e[6] == tid and e[3] - x >= self.LIFT_MOVE * width]
        return len(moved) >= 3 and float(np.median(moved)) >= self.LIFT_FOLLOW

    def _back_lifted(self, now, boxes, sp, left):
        """Backreach에서 스프레더와 해치가 같은 비율로 함께 커지면(실제로 들림) 켜고 그 해치 상자를 냅니다."""
        while self.back and now - self.back[0][0] > self.LIFT_WINDOW_SEC:
            self.back.popleft()
        held = [(tid, b) for tid, b in boxes.items() if left and _yt_point_in_box(_yt_center(sp), b)]
        if not held:
            self.back_since = None
            return None
        tid, box = max(held, key=lambda x: (x[1][2] - x[1][0]) * (x[1][3] - x[1][1]))
        sh, hh = self._height(sp), self._height(box)
        self.back.append((now, sh, hh))
        # 한 장만 잘못 잡힌 크기와 비교하지 않게, 들기 전 모습 3장 이상보다 같은 비율로 커졌는지 봅니다.
        low = [(s, h) for _, s, h in self.back if min(sh / s, hh / h) >= self.BACK_LIFT_RATIO
               and abs((hh / h) / (sh / s) - 1) <= self.BACK_SHAPE_TOL]
        if len(low) < 3:
            self.back_since = None
            return None
        self.back_since = now if self.back_since is None else self.back_since
        if now - self.back_since < self.LIFT_HOLD_SEC:
            return None
        if not self.lifted:
            self.outbound = now
            return None   # 2·3번에서 스프레더가 올라간 것을 못 봤으면 1번 혼자 켜지 않습니다(1호기 12/26 16:01 오탐).
        box, low = boxes[tid], min(low)
        self._set(self.TO_SHIP, f"Backreach 해치 들림(높이 {sh / low[0]:.2f}배)")
        self.start_heights = low
        self.tid = tid
        return box

    def _motion(self, now, boxes, sp, contour, width, left):
        """해치가 스프레더와 함께 들리거나 차선 쪽으로 이동하면 운반 방향을 정합니다."""
        middle = (contour[:, 0].min() + contour[:, 0].max()) / 2
        box = self._back_lifted(now, boxes, sp, left)
        if box is not None:
            return box
        if self.outbound is not None:
            # 2·3번이 못 본 채 배로 가는 해치는 ROI를 벗어날 때까지 배에서 온 해치로 보지 않습니다.
            if any(box_overlaps_polygon(b, contour) for b in self.held):
                self.outbound = now
            elif now - self.outbound > self.MISS_SEC:
                self.outbound = self.raised = None
                self.lift.clear()
        if self.state == self.IDLE and self.outbound is None:
            if self._lifted(now, boxes, sp, contour, width) is not None:
                self.raised = [now, *min(self.lift, key=lambda x: x[1])[1:3], now]
            tid = self._arrived(now, boxes, sp, contour)
            if tid is not None:
                low, box = self.raised[1:3], boxes[tid]
                self._set(self.TO_LAND, f"들린 해치 ROI 도착(높이 {self._height(sp) / low[0]:.2f}배)")
                self.start_heights = tuple(low)
                self.tid = tid
                self.crossed = True
                return box
        self.history = {tid: h for tid, h in self.history.items() if now - h[-1][0] <= self.MISS_SEC}
        carry = False
        for tid, box in boxes.items():
            recent = self.history.setdefault(tid, deque())
            recent.append((now, box, self._height(sp)))
            while now - recent[0][0] > 2.0:
                recent.popleft()
            if len(recent) < 3:
                continue
            base = recent[0][1]
            x0 = self._cx(base)
            dx = self._cx(box) - x0
            from_ship = x0 > middle
            in_lane = box_overlaps_polygon(base, contour)
            moved = abs(dx) >= width * 0.025 and (in_lane or (dx < 0) == from_ship)
            ratio = self._height(box) / self._height(base)
            raised = ratio >= 1.10 and sp is not None and _yt_point_in_box(_yt_center(sp), box)
            if not (moved or raised):
                continue
            if self.returned_to_ship and from_ship and not raised and not box_overlaps_polygon(box, contour):
                continue
            to_land = dx < 0 if in_lane and moved else from_ship
            if to_land and (self.state != self.IDLE or self.outbound is not None):
                continue
            if to_land:
                # 스프레더가 물고 있는 해치가 Apron에 끊기지 않고 걸쳐 있을 때만 켭니다. 배 위에서만 움직인 상자로는 켜지 않습니다.
                since = now
                for t, b, _ in reversed(recent):
                    if not box_overlaps_polygon(b, contour):
                        break
                    since = t
                if (now - since < self.ENTER_SEC or sp is None or not _yt_point_in_box(_yt_center(sp), box)
                        or not self._hatch_sized(sp, box)):
                    continue
            elif x0 >= middle:
                continue   # Backreach에서 나온 해치가 아니라 배 쪽에서 되돌아가는 짐
            elif not moved or not (self._carried(sp, box) or in_lane and (
                    abs(dx) >= width * 0.1 or sp is not None and _yt_point_in_box(_yt_center(sp), box))):
                continue   # 바닥 해치 상자만 흔들린 것이나 빈 스프레더가 위를 지나는 것. 들림은 _back_lifted가 봅니다.
            elif not in_lane and not box_overlaps_polygon(box, contour):
                carry = True
                self.carry_since = now if self.carry_since is None else self.carry_since
                if now - self.carry_since < self.LIFT_HOLD_SEC:
                    continue
            if not to_land and not self.lifted:
                self.outbound = now
                continue   # 2·3번에서 스프레더가 올라간 것을 못 봤으면 1번 혼자 켜지 않습니다.
            reason = "해치 들림" if raised else f"해치 이동 dx={dx:.1f}"
            self._set(self.TO_LAND if to_land else self.TO_SHIP, reason)
            self.start_heights = (recent[0][2], self._height(base))
            self.tid = tid
            self.crossed = any(box_overlaps_polygon(b, contour) for _, b, _ in recent)
            return box
        if not carry:
            self.carry_since = None
        return None

    def _follow(self, now, boxes, sp, contour):
        """가림 뒤 번호가 바뀌면 같은 해치를 이어 봅니다. 앞서 함께 보이던 다른 해치는 제외합니다."""
        # 가장자리에서 겹친 바닥 해치에 기존 번호가 남기도 합니다. 진입 전에는 진행 방향으로
        # 실제 Apron에 들어온 해치가 하나일 때만 그 번호를 이어받습니다.
        if not self.crossed and boxes:
            entering = [tid for tid, b in boxes.items() if box_overlaps_polygon(b, contour)
                        and (self._cx(b) - self._cx(self.last_box)) * (1 if self.state == self.TO_SHIP else -1) > 0]
            if self.tid in boxes and sp is not None and _yt_point_in_box(_yt_center(sp), boxes[self.tid]):
                entering = []   # 따라가던 해치가 스프레더 밑에 그대로 있음
            if len(entering) == 1 and (self.tid not in boxes or not box_overlaps_polygon(boxes[self.tid], contour)):
                self.tid = entering[0]
        if self.tid in boxes:
            return boxes[self.tid]
        if not boxes:
            return None
        # 백리치로 넘어간 해치가 화면 왼쪽에서 잘렸다가 다른 번호로 잡힐 수 있습니다.
        # 기존에 함께 놓여 있던 해치는 제외하고, 스프레더 바로 아래 한 장만 다시 연결합니다.
        if self.landed_side and sp is not None:
            under = [tid for tid, b in boxes.items() if tid not in self.other_tids and
                     self._cx(b) < contour[:, 0].min() and _yt_point_in_box(_yt_center(sp), b)]
            if len(under) == 1:
                self.tid = under[0]
                self.base = self.hold = None
                return boxes[self.tid]
        if now - self.last_seen > self.MISS_SEC:
            # 차선을 지나는 중에 1초 넘게 놓친 해치는 스프레더 아래에 새로 잡힌 한 장으로 이어 봅니다(안 그러면 끝나도 안 꺼짐).
            if self.crossed and not self.landed_side and sp is not None:
                to_land = self.state == self.TO_LAND
                under = [tid for tid, b in boxes.items() if tid not in self.other_tids and _yt_point_in_box(_yt_center(sp), b)
                         and (self._cx(b) < contour[:, 0].max() if to_land else self._cx(b) > contour[:, 0].min())]
                if len(under) == 1:
                    self.tid = under[0]
                    self.base = self.hold = None
                    return boxes[self.tid]
            return None
        prev = self.last_box
        matches = []
        for tid, box in boxes.items():
            if tid in self.other_tids:
                continue
            if calculate_iou(box, prev) >= 0.3:
                matches.append(tid)
                continue
            # 겹치지 않으면 진행 방향으로 상자 한 폭 이내의 틈과 같은 높이의 Apron 후보 하나만 허용합니다.
            dx = self._cx(box) - self._cx(prev)
            gap = max(prev[0], box[0]) - min(prev[2], box[2])
            overlap_y = min(prev[3], box[3]) - max(prev[1], box[1])
            if ((dx < 0) == (self.direction == self.TO_LAND) and gap <= prev[2] - prev[0]
                    and overlap_y >= 0.5 * (prev[3] - prev[1])
                    and (box_overlaps_polygon(box, contour) or
                         (box_overlaps_polygon(prev, contour) and gap <= 0 and sp is not None
                          and _yt_point_in_box(_yt_center(sp), box)))):
                matches.append(tid)
        if len(matches) == 1:
            self.tid = matches[0]
            return boxes[self.tid]
        return None

    def _held(self, now, matches, seconds):
        """반대 관측은 즉시 취소. 미검출(None)은 0.5초까지만 잇고, 다시 확인된 프레임에서만 전환합니다."""
        if self.hold and now - self.hold[1] > 0.5:
            self.hold = None
        if matches is None:
            return False
        if not matches:
            self.hold = None
            return False
        self.hold = (self.hold[0] if self.hold else now, now)
        return now - self.hold[0] >= seconds

    def _rise(self, now, sp, box, width):
        """해치가 그대로인데 스프레더만 올라온 경우. 폭이 좁게 잘린 상자는 측정에서 뺍니다."""
        sh, hh = self._height(sp), self._height(box)
        if self.base and hh is not None and abs(hh / self.base[1] - 1) > self.HATCH_TOL + 1e-9:
            self.base = self.hold = None
        if sp is None or box is None or sp[2] - sp[0] < self.MIN_WIDTH_1280 * width / 1280:
            return self._held(now, None, self.RISE_SEC)
        if not _yt_point_in_box(_yt_center(sp), box):
            return self._held(now, False, self.RISE_SEC)
        if self.base is None or sh < self.base[0]:
            self.base = (sh, hh)
        ratio = sh / self.base[0]
        self.lengths = (sh, hh, ratio, hh / self.base[1])
        return self._held(now, ratio >= self.RISE_RATIO, self.RISE_SEC)

    def _pass(self, now, boxes, sp, box, contour, width):
        """해치가 지나온 구역 감시만 끕니다. 배 → Backreach는 ROI를 완전히 넘어간 때, Backreach → 배는 ROI에 닿은 때입니다.
        추적 번호는 바닥 해치에 옮겨 붙기도 해서, 스프레더 밑에 매달린 해치를 기준으로 봅니다."""
        x = _yt_center(sp)[0] if sp is not None else None
        held = [b for b in boxes.values() if sp is not None and _yt_point_in_box(_yt_center(sp), b)]
        seen = True
        if held:
            # 겹친 바닥 해치가 함께 잡히면 ROI에 걸친 쪽을 매달린 해치로 봅니다.
            load = max(held, key=lambda b: (box_overlaps_polygon(b, contour), (b[2] - b[0]) * (b[3] - b[1])))
        elif sp is None and box is not None:
            load = box
        else:
            # 해치를 놓치면 마지막 자리를 스프레더가 움직인 만큼 옮겨서 봅니다.
            seen, load = False, self.load
            if load is not None and x is not None and self.load_sp is not None:
                dx = x - self.load_sp
                load = (load[0] + dx, load[1], load[2] + dx, load[3])
        if load is None:
            return
        if seen:
            self.load, self.load_sp = load, x
            if x is not None:
                ratio = self._height(sp) / self._height(load)
                self.load_ends.append((now, load[0] - x, load[2] - x, load[1], load[3], x, ratio))
                # 스프레더를 한두 장 짧게 잘못 재도 올라간 것으로 보지 않게, 세 번째로 작은 값과 비교합니다(12/26 5호기 15:06 오탐).
                self.load_lows = sorted([*self.load_lows, ratio])[:3]
                # 높이 든 해치는 화면 아래로 잘려 스프레더만 커진 것처럼 보입니다. 매달린 해치는 스프레더와 함께 움직이고 내려놓은 해치는
                # 제자리이므로, 최근 1초 동안 해치(화면 옆에서 잘린 쪽은 빼고)나 스프레더가 옆으로 안 움직였을 때만 내려놓은 것으로 봅니다.
                last = [e for e in self.load_ends if now - e[0] <= 1.0]
                edge, limit = 0.01 * width, self.ON_HATCH_STILL * self._height(sp)
                sides = [p for p in ([e[1] + e[5] for e in last], [e[2] + e[5] for e in last])
                         if min(p) > edge and max(p) < width - edge]
                moved = [max(p) - min(p) for p in sides]
                xs = [e[5] for e in last]
                still = now - last[0][0] >= 0.5 and (max(xs) - min(xs) <= limit or bool(moved) and max(moved) <= limit)
                # 한 장 잘못 재도 흔들리지 않게 최근 3장의 가운데 값을 씁니다. 1초 이상 올라가 있었으면 정말 내려놓은 것이라 그대로 둡니다.
                ratios = sorted(e[6] for e in list(self.load_ends)[-3:])
                up = ratios[len(ratios) // 2] >= self.ON_HATCH_APART * self.load_lows[-1]
                if up and (still or self.apart_from is not None and now - self.apart_from >= 1.0):
                    self.apart += 1
                    self.apart_from = now if self.apart_from is None else self.apart_from
                else:
                    self.apart, self.apart_from = 0, None
        self.sp_x = self.sp_x if x is None else x
        while self.load_ends and now - self.load_ends[0][0] > self.ON_HATCH_SEC:
            self.load_ends.popleft()
        over = box_overlaps_polygon(load, contour)
        wait = self.ZONE_SEC
        if self.state == self.TO_SHIP:
            if not (seen and sp is not None):
                self.pass_since = None
                return   # 매달린 해치가 확실히 보일 때만 Backreach를 끄고 켭니다.
            gone = over
        else:
            gone = not over and self._cx(load) < contour[:, 0].min()
            if not seen:
                if self.passed:
                    return   # 넘어간 뒤 빈 스프레더가 돌아오는 것으로는 다시 켜지 않습니다.
                if sp is None and over and self._cx(load) < (contour[:, 0].min() + contour[:, 0].max()) / 2:
                    gone, wait = True, self.ZONE_GONE_SEC
        if not gone:
            self.passed, self.pass_since = False, None
            return
        self.pass_since = now if self.pass_since is None else self.pass_since
        self.passed = self.passed or now - self.pass_since >= wait

    def _lost(self, now, boxes, sp, box, contour, left):
        """따라가던 해치를 놓친 채 남은 감시를 끕니다. 스프레더가 화면 왼쪽(Backreach)에 있는 동안은 해치가 안 보여도 유지합니다."""
        if box is not None or left or (sp is not None and any(_yt_boxes_touch(sp, b) for b in boxes.values())):
            self.lost_from = None
            return False
        if sp is not None:
            self.lost_from = now if self.lost_from is None else self.lost_from
            if now - self.lost_from >= self.LOST_SEC:
                self._set(self.IDLE, "해치 없이 스프레더만 15초")
                return True
        middle = (contour[:, 0].min() + contour[:, 0].max()) / 2
        limit = self.SHIP_LOST_SEC
        if self.state == self.TO_SHIP:
            if sp is not None and cv2.pointPolygonTest(contour, tuple(map(float, _yt_center(sp))), False) >= 0:
                return False   # 스프레더가 아직 Apron 위에 있음
            limit = self.TO_SHIP_LOST_SEC
        if self._cx(self.last_box) > middle and now - self.last_seen >= limit:
            self._set(self.IDLE, f"배 쪽에서 해치 사라짐 {limit:.0f}초")
            return True
        return False

    def update(self, now, tracks, roi, width):
        """실제 새로 추론한 1번 프레임만 사용합니다. 미검출과 카메라 수신 중단을 구분합니다."""
        if not TOPDOWN_HAS_HATCH:
            self.reset("HATCH 모델 없음")
            return
        if now is None or (self.last_infer is not None and now <= self.last_infer):
            return
        contour = polygon_contour(roi)
        if contour is None or tracks is None or width <= 0:
            self.reset("TOPDOWN 입력 없음")
            return
        if self.last_infer is not None and now - self.last_infer > self.INPUT_TIMEOUT_SEC:
            self.reset("TOPDOWN 수신 중단")
        self.last_infer = now
        boxes, self.scores = {}, {}
        best = None
        for t in tracks:
            if t[6] not in (TOPDOWN_HATCH_ID, self.SPREADER):
                continue
            if t[2] <= t[0] or t[3] <= t[1] or not np.isfinite(t[:4]).all():
                continue
            if t[6] == TOPDOWN_HATCH_ID:
                boxes[int(t[4])] = tuple(t[:4])
                self.scores[int(t[4])] = float(t[5])
            elif t[2] - t[0] < self.EDGE_WIDTH_1280 * width / 1280 and t[5] < self.EDGE_SCORE:
                continue
            elif best is None or t[5] > best[5]:
                best = t
        sp = best[:4] if best is not None else None
        self.held = [b for b in boxes.values() if sp is not None and _yt_point_in_box(_yt_center(sp), b)]
        left, inside = self._location(sp, contour)
        # 스프레더가 Backreach 쪽에 있으면 매 프레임 확인해야 들리는 순간을 놓치지 않습니다.
        self.check_left = not self.on and left
        self._measure(sp, None)

        if self.state == self.TO_LAND and self.landed_generation == self.generation:
            self._set(self.PLACED, "2·3번 스프레더가 내려놓고 올라감")
            return
        # 빈 스프레더만으로는 켜지 않습니다. 해치가 실제로 들리거나 옮겨질 때만 켭니다.
        if self.tid is None:
            box = self._motion(now, boxes, sp, contour, width, left)
            if box is None:
                if self.state == self.PLACED and inside:
                    self._set(self.IDLE, "스프레더 Apron 진입")
                return
        else:
            box = self._follow(now, boxes, sp, contour)
        if box is not None:
            self.last_box, self.last_seen = box, now
            self.other_tids = set(boxes) - {self.tid}
            self._measure(sp, box)
        if self._lost(now, boxes, sp, box, contour, left):
            return
        self._pass(now, boxes, sp, box, contour, width)
        if self.state == self.TO_LAND and self.passed:
            # 내려놓는 것을 못 보고 다음 작업이 시작된 경우: Backreach에서 다시 들면 그쪽으로 바꾸고, 스프레더가 배 쪽으로 가면 끝냅니다.
            lifted = self._back_lifted(now, boxes, sp, left) if box is None else None
            if lifted is not None:
                self.last_box, self.last_seen = lifted, now
                self.other_tids = set(boxes) - {self.tid}
                self._pass(now, boxes, sp, lifted, contour, width)
                return
            away = sp is not None and _yt_center(sp)[0] > (contour[:, 0].min() + contour[:, 0].max()) / 2
            self.away_since = (now if self.away_since is None else self.away_since) if away else None
            if away and now - self.away_since >= self.ZONE_SEC:
                self._set(self.IDLE, "해치를 넘긴 뒤 스프레더 배 쪽 복귀")
                return
        # 살짝 들었다가 제자리에 다시 놓은 해치: 해치는 마지막 자리에 보이는데 빈 스프레더만 차선이나 배 쪽에 3초 있으면 끕니다.
        # 해치가 안 보이거나 스프레더에 닿아 있으면(매달림) 끄지 않습니다.
        if not self.landed_side:
            away = sp is not None and (inside or _yt_center(sp)[0] >= contour[:, 0].max())
            apart = (away and any(calculate_iou(b, self.last_box) >= 0.5 for b in boxes.values())
                     and not any(_yt_boxes_touch(sp, b) for b in boxes.values()))
            if self._held(now, apart if sp is not None and boxes else None, self.PUT_BACK_SEC):
                self._set(self.IDLE, "해치 제자리·빈 스프레더 이탈 3초")
                return
        if box is not None:
            if box_overlaps_polygon(box, contour):
                self.crossed = True
                self.landed_side = False
                self.base = self.hold = None
                return
        if not self.crossed:
            return
        middle = (contour[:, 0].min() + contour[:, 0].max()) / 2
        if self.state == self.TO_SHIP:
            # 해치를 한 번이라도 들었으면 미검출만으로 빈손 복귀로 처리하지 않습니다. ROI를 완전히 지나야 끝난 것입니다.
            if box is not None and self._cx(box) > middle and not box_overlaps_polygon(box, contour):
                self._set(self.IDLE, "해치 배 방향 Apron 이탈")
                self.returned_to_ship = True
            return
        if box is not None and self._cx(box) < middle:
            self.landed_side = True
        if not self.landed_side:
            return
        # 운반 중 잠깐 보이지 않는 해치를 바닥의 다른 해치로 바꾸어 잡아도, 아직 차선에 있는
        # 스프레더를 빈손 복귀로 보지 않습니다. 왼쪽 관측 뒤 실제 ROI 재진입을 확인합니다.
        if left:
            self.saw_backreach = True
        if self._rise(now, sp, box, width):
            self._set(self.PLACED, "해치 정지·스프레더 단독 상승 0.5초")
        elif self.saw_backreach and inside and not any(_yt_boxes_touch(sp, b) for b in boxes.values()):
            self._set(self.IDLE, "해치와 분리된 빈 스프레더 Apron 복귀")


class ApronBackreachDetector(BackreachDetector):
    """1번 초록 ROI 전용. 해치 운반 중에만 기존 Backreach의 사람·차량·YT 접촉 판정을 사용합니다."""
    gui_name = "APRON BACKREACH"

    def __init__(self, config, roi_poly=None, roi_lines=None):
        super().__init__(config, roi_poly, roi_lines)
        self.transfer = ApronHatchTransfer()

    def roi_match(self, box, class_id, contour):
        # 위에서 내려다보는 1번 카메라는 사람·차량 모두 ROI에 닿으면 봅니다(차량은 바로, 사람은 3장 이어지면 냄).
        return 'bbox_overlap' if box_overlaps_polygon(box, contour) else None

    def process(self, tracks, track_map, frame, fid, **kwargs):
        transfer = self.transfer
        transfer.update(kwargs.get("infer_time"), kwargs.get("topdown_tracks"), self.roi_poly, frame.shape[1])
        if not transfer.apron_on:
            return []
        rows = kwargs.get("topdown_tracks")
        person = TOPDOWN_CLASS_NAMES.index("PERSON")
        kwargs["topdown_tracks"] = [t for t in (rows if rows is not None else []) if int(t[6]) != person or not transfer.on_hatch(t)]
        events = super().process(tracks, track_map, frame, fid, backreach_on=1,
                                 signal_generation=transfer.generation, person_model=TOPDOWN_MODEL, **kwargs)
        for event in events:
            event["decision_trace"].update(detector=type(self).__name__, reason="hatch_transfer_and_bbox_overlaps_apron",
                                           hatch_tid=transfer.tid, direction=transfer.direction)
        return events


# ==========================================
# YT 헤드압착·위험구역 사람 진입에 쓰는 PLC·CPS 수신
# ==========================================
class PeriodicWorker:
    """정해진 주기로 같은 일을 하는 백그라운드 스레드(PLC 수신)의 기반 클래스.
    하위 클래스는 tick()(한 주기에 할 일)과 interval(초)을 정하고, 준비가 끝나면 start()를 부릅니다.
    - tick()에서 난 예외는 on_error()가 로그로 남기고 다음 주기에 다시 합니다(스레드가 죽지 않음).
    - 기다림은 wait_after(started)가 정합니다. 기본은 tick을 시작한 때부터 interval이 될 때까지 남은 시간."""
    thread_name = None    # 스레드 이름(None이면 파이썬 기본 이름)

    def start(self):
        self.running = True
        self.thread = threading.Thread(target=self._run, name=self.thread_name, daemon=True)
        self.thread.start()

    def stop(self):
        self.running = False

    def _run(self):
        self.on_start()
        while self.running:
            started = time.monotonic()
            try:
                self.tick()
            except Exception as e:
                self.on_error(e)
            self.wait_after(started)

    def on_start(self):
        """스레드가 처음 돌 때 한 번."""

    def tick(self):
        raise NotImplementedError

    def on_error(self, e):
        logger.error(f"🚨 [{type(self).__name__}] 반복 중 예외(다음 주기에 다시 함): {e}\n{traceback.format_exc()}")

    def wait_after(self, started):
        time.sleep(max(0.0, self.interval - (time.monotonic() - started)))


# 크레인 PLC·CPS 최신 값(인터페이스 서버 GET plc_cps.url, PlcCpsPoller가 채움). 판정에서는 plc_cps_now()로 읽습니다.
# data: 응답 dict, received_at: 받은 time.time(),
# plc_changed_at·lane_changed_at: plc_update_at·lane_updated_at이 마지막으로 바뀐 time.monotonic()(앱을 켠 뒤 처음 받은 값은 안 셈),
# plc_bad·lane_bad: 판정에 못 쓰는 값이면 그 이유(plc_cps_problem), 괜찮으면 None
# crane: 크레인 상태 요약(CraneState.snapshot, PlcCpsPoller가 PLC를 받을 때마다 통째로 바꿔 넣음, 12/03 그림자 단계)
PLC_CPS_LATEST = {"data": None, "received_at": None, "plc_changed_at": None, "lane_changed_at": None,
                  "plc_bad": None, "lane_bad": None, "crane": None}

class PlcAirLock:
    """착지 신호 없이 잠긴 잠김(공중 잠김, 짐 없는 스프레더)을 가려 판정에 줄 PLC 값을 안 잠긴 것으로 바꿉니다(12/08).
    update(plc, now, limit)를 PLC 값을 받을 때마다 부르고, 바꾼(또는 그대로인) 값을 돌려받습니다. 앱을 켰을 때 이미 잠겨 있으면
    잠긴 순간을 못 봐 그대로 둡니다. 재생 스크립트도 이 클래스로 같은 판단을 합니다."""

    def __init__(self):
        self.land_at = self.prev = None
        self.air = False

    def update(self, plc, now, limit):
        if plc is None:
            return None
        if plc.get("spreader_landPin") is True:
            self.land_at = now
        locked = plc.get("spreader_twistLock") is True
        if locked and self.prev is False:
            self.air = bool(limit) and (self.land_at is None or now - self.land_at > float(limit))
            if self.air:
                ago = "없음" if self.land_at is None else f"{now - self.land_at:.0f}초 전"
                logger.info(f"[PLC_CPS] 착지 신호 없이 잠김(마지막 착지 {ago}, 기준 {float(limit):g}초): 짐 없는 잠김으로 보고 "
                            f"풀릴 때까지 판정에는 안 잠긴 것으로 씀. H={plc.get('hoist_pos')} T={plc.get('trolley_pos')}")
        elif not locked:
            self.air = False
        self.prev = locked
        return dict(plc, spreader_twistLock=False, air_lock=True) if locked and self.air else plc


PLC_AIR_LOCK = PlcAirLock()

PLC_FLAG_KEYS = ("hoist_cmd", "trolley_cmd", "gantry_cmd", "spreader_landPin", "spreader_twistLock",
                 "spreader_twinMode", "hatchCover_mode")

PLC_INT_KEYS = ("hoist_pos", "trolley_pos", "gantry_pos", "spreader_length")


def plc_cps_problem(data):
    """판정에 쓰기 전 값 검사 → (PLC 문제, 차선 문제), 문제가 없으면 None. 서버는 형식(400)만 보고 범위는 보지 않습니다.
    위치(mm)는 0점을 몰라(호이스트는 레일 아래로 내려가면 음수일 수 있음) 정수인지만 봅니다."""
    bad = [k for k in PLC_FLAG_KEYS if not isinstance(data.get(k), bool)]
    bad += [k for k in PLC_INT_KEYS if type(data.get(k)) is not int]   # bool도 int라서 type으로 봅니다
    if not bad and data["spreader_length"] not in (20, 40, 45, 400):   # 400 = 트윈(yt_plc_target)
        bad.append(f"spreader_length={data['spreader_length']}(20·40·45·400(트윈)이 아님)")
    lane = data.get("lane")
    return ", ".join(bad) or None, None if type(lane) is int and lane >= 1 else f"lane={lane}"


def plc_cps_ingest(data, now):
    """GET 응답 하나를 PLC_CPS_LATEST에 넣습니다(now = time.monotonic()). 서버는 마지막 값을 계속 돌려주므로,
    plc_update_at·lane_updated_at이 이전 응답과 달라졌을 때만 새로 들어온 값으로 봅니다."""
    prev = PLC_CPS_LATEST["data"]
    bads = dict(zip(("plc", "lane"), plc_cps_problem(data)))
    changed = {key: prev is not None and data.get(at_key) != prev.get(at_key)
               for key, at_key in (("plc", "plc_update_at"), ("lane", "lane_updated_at"))}
    for key, name in (("plc", "PLC"), ("lane", "차선")):
        if changed[key] and bads[key] and bads[key] != PLC_CPS_LATEST[key + "_bad"]:
            logger.warning(f"[PLC_CPS] {name} 값 이상이라 판정에 안 씀: {bads[key]}")
    PLC_CPS_LATEST.update(data=data, received_at=time.time(), plc_bad=bads["plc"], lane_bad=bads["lane"])
    if not bads["plc"]:
        PLC_AIR_LOCK.update(data, now, SYS_CFG["plc_cps"].get("air_lock_land_sec"))
    for key in ("plc", "lane"):
        if changed[key]:
            PLC_CPS_LATEST[key + "_changed_at"] = now


def plc_cps_url(cfg):
    return str(cfg.get("url") or "").strip()


def plc_cps_now(now=None):
    """판정에 쓸 PLC·CPS 값 {"plc": 값 dict 또는 None, "lane": CPS 차선 또는 None, "why": {"plc"·"lane": 못 쓰는 이유}}.
    None이면 그 값 없이 지금까지처럼 영상만으로 판정합니다. 못 쓰는 경우: plc_cps.use_for_events 꺼짐,
    앱을 켠 뒤 시각(plc_update_at·lane_updated_at)이 한 번도 안 바뀜(서버에 남은 시험 값·옛 값), stale_sec 넘게 안 바뀜(끊김),
    값 이상(plc_cps_problem)."""
    cfg, latest = SYS_CFG["plc_cps"], PLC_CPS_LATEST
    if not plc_cps_url(cfg):
        return {"plc": None, "lane": None, "why": {"plc": "주소 없음", "lane": "주소 없음"}}
    now = time.monotonic() if now is None else now
    out = {"plc": None, "lane": None, "why": {}}
    for key in ("plc", "lane"):
        at, bad = latest[f"{key}_changed_at"], latest[f"{key}_bad"]
        if not cfg.get("use_for_events"):
            out["why"][key] = "use_for_events 꺼짐"
        elif at is None:
            out["why"][key] = "앱을 켠 뒤 새 값이 안 옴"
        elif now - at > float(cfg["stale_sec"]):
            out["why"][key] = f"{now - at:.0f}초째 안 바뀜(기준 {float(cfg['stale_sec']):g}초)"
        elif bad:
            out["why"][key] = f"값 이상({bad})"
    data = latest["data"]
    if "plc" not in out["why"]:
        out["plc"] = {k: data[k] for k in PLC_FLAG_KEYS + PLC_INT_KEYS}
        if PLC_AIR_LOCK.air and out["plc"]["spreader_twistLock"] is True:
            out["plc"].update(spreader_twistLock=False, air_lock=True)   # 공중 잠김: 짐 없는 잠김(PlcAirLock)
    if "lane" not in out["why"]:
        out["lane"] = data["lane"]
    return out


class CraneState:
    """PLC 값만으로 정하는 크레인 상태(12/03 사용자 설계). update(t, plc)를 PLC를 받을 때마다 부르고, plc가 None이면
    (끊김·멈춤·값 이상·use_for_events 꺼짐) 모름입니다. H = hoist_pos(클수록 낮음), T = trolley_pos(클수록 바다 쪽).
    선적·양하는 잠긴 곳으로 나눕니다(차선에서 낮게 잠김 = 선적, 11/28~12/01 잠김→풀림 1,180회 중 차선→배 659·배→차선 432).
    이벤트 동작(사용자 결정 12/03, 3단계에서 판정에 씀): HDS 구역은 HDS_ZONE 상태에서 켜고 자리는 지금 T를 따름,
    헤드압착은 HEAD_CRUSH 상태, VIDEO_ONLY 상태는 지금처럼 영상만으로 판정. 같은 규칙의 오프라인 계산기와 검증 결과는
    docs/deliverables/크레인상태_20261203(git 미추적)에 있습니다."""
    (UNKNOWN, HIGH, EMPTY_DOWN, EMPTY_HOVER, LANDED, LOAD_LIFT, CARRY_HIGH, DISCHARGE_DOWN, AFTER_DISCHARGE, SHIP_LOW,
     LAND_OFF_LANE) = ("UNKNOWN", "HIGH", "EMPTY_DOWN", "EMPTY_HOVER", "LANDED", "LOAD_LIFT", "CARRY_HIGH",
                       "DISCHARGE_DOWN", "AFTER_DISCHARGE", "SHIP_LOW", "LAND_OFF_LANE")
    KO = {UNKNOWN: "모름", HIGH: "위에서 대기", EMPTY_DOWN: "빈 스프레더 내려옴", EMPTY_HOVER: "빈 스프레더 낮게 멈춤",
          LANDED: "착지·잠김", LOAD_LIFT: "선적 들어 올림", CARRY_HIGH: "잠김·위", DISCHARGE_DOWN: "양하 내려옴",
          AFTER_DISCHARGE: "양하 뒤 올라감", SHIP_LOW: "배 쪽 낮음", LAND_OFF_LANE: "육측 차선 밖 낮음"}
    HDS_ZONE = frozenset((EMPTY_DOWN, LANDED, LOAD_LIFT, DISCHARGE_DOWN))
    HEAD_CRUSH = frozenset((EMPTY_DOWN, DISCHARGE_DOWN, LOAD_LIFT))
    VIDEO_ONLY = frozenset((UNKNOWN, LAND_OFF_LANE))

    def __init__(self, cfg):
        self.cfg = cfg
        self.state, self.since = self.UNKNOWN, None
        self.lock_id = 0
        self.lock_kind = None      # "선적"(차선에서 낮게 잠김) / "선적 운반"(2000을 넘음) / "양하" / None(잠긴 순간을 못 봄)
        self.locked_prev = self.pin_prev = None   # None = 직전 값을 모름(앱 시작·PLC 복구 직후)
        self.after_discharge = False
        self.gantry_at = self.descend_at = None
        self.lane = None
        self.recent_h = deque()    # (t, H) descend_win_sec 동안

    def update(self, t, plc):
        c = self.cfg
        if plc is None:
            self.locked_prev = self.pin_prev = self.descend_at = None
            self.recent_h.clear()
            return self._set(t, self.UNKNOWN)
        T, H = plc["trolley_pos"], plc["hoist_pos"]
        locked, pin = plc["spreader_twistLock"] is True, plc["spreader_landPin"] is True
        self.lane = next((str(name) for name, lo, hi in c["lanes"] if lo <= T < hi), None)
        low = H >= c["low_h"]
        if plc["gantry_cmd"] is True:
            self.gantry_at = t
        self.recent_h.append((t, H))
        while t - self.recent_h[0][0] > c["descend_win_sec"]:
            self.recent_h.popleft()
        if H - self.recent_h[0][1] >= c["descend_min"]:
            self.descend_at = t
        if locked and self.locked_prev is False:                   # 잠긴 순간
            self.lock_id += 1
            self.lock_kind = "선적" if self.lane and low else "양하"
        elif locked and self.locked_prev is None:                  # 잠긴 채로 시작: 어디서 잠겼는지 모름
            self.lock_kind = None
        if locked and not low and self.lock_kind == "선적":        # 선적 들어 올림은 2000을 넘으면 끝
            self.lock_kind = "선적 운반"
        if not locked and self.locked_prev:                        # 풀린 순간: 차선에서 낮게 풀리면 양하 끝
            self.after_discharge = bool(self.lane and low)
            self.lock_kind = None
        # 다시 내려앉음(같은 차선 다시 잡기). 양하는 내려앉음과 풀림이 같은 1초에 함께 들어오는 일이 많아 풀린 순간은 뺌
        if not locked and pin and self.pin_prev is False and self.locked_prev is False:
            self.after_discharge = False
        if not low:
            self.after_discharge = False
        self.locked_prev, self.pin_prev = locked, pin

        if not low:
            s = self.CARRY_HIGH if locked else self.HIGH
        elif not self.lane and not (locked and self.lock_kind == "선적"):
            s = self.SHIP_LOW if T >= c["ship_t"] else self.LAND_OFF_LANE
        elif locked:
            s = self.LANDED if pin else self.LOAD_LIFT if self.lock_kind == "선적" else self.DISCHARGE_DOWN
        elif self.after_discharge:
            s = self.AFTER_DISCHARGE
        elif pin:
            s = self.LANDED
        elif self.descend_at is not None and t - self.descend_at <= c["descend_hold_sec"]:
            s = self.EMPTY_DOWN
        else:
            s = self.EMPTY_HOVER                                   # 낮게 멈춤: HDS 안 켬(사용자 12/03)
        return self._set(t, s)

    def gantry_moving(self, t):
        return self.gantry_at is not None and t - self.gantry_at <= self.cfg["gantry_hold_sec"]

    def _set(self, t, s):
        if s != self.state:
            self.state, self.since = s, t
        return s

    def snapshot(self, t):
        return {"state": self.state, "name": self.KO[self.state], "since_sec": round(t - (self.since or t), 1),
                "lane": self.lane, "lock_id": self.lock_id, "lock_kind": self.lock_kind,
                "gantry_moving": self.gantry_moving(t)}


# 화면에 크레인 상태·PLC 값을 그리는 카메라(PLC를 쓰는 이벤트)와 잠긴 곳 영어 이름(Camera.draw, 글꼴이 한글을 못 그림)
PLC_HUD_EVENTS = YT_EVENTS

LOCK_KIND_EN = {"선적": "LOAD", "선적 운반": "LOAD CARRY", "양하": "DISCHARGE"}


class PlcCpsPoller(PeriodicWorker):
    thread_name = "plc-cps"
    STATUS_SEC = 60.0   # 연결 상태를 로그에 남기는 주기(초). 스피커 핑(SPEAKER_PING_SEC)처럼 끊기지 않아도 한 줄씩 남깁니다.

    def __init__(self, cfg):
        self.url = plc_cps_url(cfg)
        if not self.url:
            self.running = False
            self.thread = None
            logger.info("[PLC_CPS] 주소가 비어 있어 조회하지 않음 (영상만으로 판정)")
            return
        self.interval = max(0.2, float(cfg["interval_sec"]))
        self.timeout = max(0.5, float(cfg["timeout_sec"]))
        self._failures = 0
        self._last = None
        self._usable = None   # (PLC를 판정에 씀, 차선을 판정에 씀). 바뀔 때만 로그
        self._stat_at = time.monotonic()   # 연결 상태 로그: 마지막으로 남긴 때, 그 뒤 [성공, 실패] 횟수, 마지막 실패 이유
        self._stat = [0, 0]
        self._last_error = None
        self.crane = CraneState(SYS_CFG["crane_state"])
        self._gantry = False
        self.start()

    def _fetch(self):
        response = requests.get(self.url, timeout=self.timeout)
        response.raise_for_status()
        data = response.json()  # 문서의 StandardResponse가 아니라 값들만 담긴 dict가 옵니다(lane, hoist_pos, ...)
        if not isinstance(data, dict):
            raise ValueError(f"JSON 객체가 아닙니다: {str(data)[:200]}")
        return data

    def on_start(self):
        logger.info(f"[PLC_CPS] 수신 시작 url={self.url} interval={self.interval:g}s")

    def tick(self):
        if not self.url:
            return
        try:
            data = self._fetch()
        except Exception as e:
            comm_stat("plc_cps", "failed")
            self._failures += 1
            self._stat[1] += 1
            self._last_error = e
            if self._failures == 1:
                logger.warning(f"[PLC_CPS] 수신 실패(이유는 다시 될 때까지 다시 남기지 않음. 연결 상태는 {self.STATUS_SEC:g}초마다): {e}")
        else:
            comm_stat("plc_cps", "ok")
            self._stat[0] += 1
            if self._failures:
                logger.info(f"[PLC_CPS] 수신 다시 됨 (연속 실패 {self._failures}회 뒤)")
                self._failures = 0
            plc_cps_ingest(data, time.monotonic())
            # 시각(*_at)만 바뀐 응답은 남기지 않습니다(주기적으로 보내면 매초 한 줄이 됨). 끊김은 아래 판정 사용 로그로 봅니다.
            values = {k: v for k, v in data.items() if not k.endswith("_at")}
            if values != self._last:
                self._last = values
                if all(v is None for v in data.values()):
                    logger.info("[PLC_CPS] 데이터 없음 (모든 값 null: CPS·PLC가 아직 보내지 않음)")
                else:
                    logger.info("[PLC_CPS] " + " ".join(f"{k}={v}" for k, v in data.items()))
        state = plc_cps_now()
        usable = (state["plc"] is not None, state["lane"] is not None)
        if usable != self._usable:
            self._usable = usable
            logger.info("[PLC_CPS] 판정에 씀: " + ", ".join(
                f"{name} {'예' if ok else '아니오(' + state['why'][key] + ')'}"
                for (key, name), ok in zip((("plc", "PLC"), ("lane", "차선")), usable)))
        if time.monotonic() - self._stat_at >= self.STATUS_SEC:
            (logger.warning if self._failures else logger.info)(self.status_text(state))
            self._stat_at, self._stat = time.monotonic(), [0, 0]
        self._update_crane(state["plc"])

    def status_text(self, state):
        """연결 상태 로그 한 줄: 지금 수신이 되는지(안 되면 연속 실패 횟수와 이유), 지난 주기의 성공·실패 횟수,
        PLC·차선 값을 판정에 쓰는지(못 쓰면 이유). 서버는 응답해도 값이 안 바뀌면(크레인 쪽 끊김) 뒤쪽에 드러납니다."""
        link = (f"수신 안 됨(연속 실패 {self._failures}회: {self._last_error})" if self._failures else "수신 됨")
        used = ", ".join(f"{name} {'예' if state[key] is not None else '아니오(' + state['why'][key] + ')'}"
                         for key, name in (("plc", "PLC"), ("lane", "차선")))
        return (f"[PLC_CPS] 연결 상태: {link} | 최근 {self.STATUS_SEC:g}초 성공 {self._stat[0]} 실패 {self._stat[1]} | "
                f"판정에 씀: {used}")

    def _update_crane(self, plc):
        """크레인 상태를 갱신하고 PLC_CPS_LATEST["crane"]에 넣습니다(통째로 바꿔 넣어 읽는 쪽은 잠금 없이 읽음)."""
        crane, now = self.crane, time.monotonic()
        prev, prev_since = crane.state, crane.since
        s = crane.update(now, plc)
        PLC_CPS_LATEST["crane"] = crane.snapshot(now)
        if s != prev:
            took = f"{now - prev_since:.0f}초 뒤" if prev_since is not None else "처음"
            what = ("PLC 없음" if plc is None else
                    f"T={plc['trolley_pos']} H={plc['hoist_pos']} 잠김 {plc['spreader_twistLock']} "
                    f"착지 {plc['spreader_landPin']} 차선 {crane.lane or '-'} 잠금 #{crane.lock_id} {crane.lock_kind or ''}")
            logger.info(f"[CRANE] {crane.KO[prev]} → {crane.KO[s]} ({took}) {what}".rstrip())
        gantry = crane.gantry_moving(now)
        if gantry != self._gantry:
            self._gantry = gantry
            logger.info(f"[CRANE] 갠트리 이동 {'시작' if gantry else '끝'}")


class FrameContext:
    """판정기 입력(frame_inputs)을 만들 때 쓰는 이번 프레임 값. Camera._run_logic이 프레임마다 하나 만듭니다."""
    __slots__ = ("fr", "fid", "t_main", "t_topdown", "yt_snapshot")

    def __init__(self, fr, fid, t_main, t_topdown, yt_snapshot):
        self.fr, self.fid, self.t_main, self.t_topdown, self.yt_snapshot = fr, fid, t_main, t_topdown, yt_snapshot


class TopdownDetector(BaseEventDetector):
    """YT 이벤트에 topdown 추적 결과를 넘깁니다.
    사진 가리기는 그 트랙을 메인 모델 번호(사람·차량)로 바꿔 씁니다(topdown_privacy_tracks)."""

    def frame_inputs(self, cam, ctx):
        return {
            'privacy_tracks': topdown_privacy_tracks(ctx.t_topdown),
            'topdown_tracks': ctx.t_topdown,
            'camera_key': cam.camera_key,
        }


# ============================================================================
# [YT 헤드압착 모듈 시작] 항만 AI 이벤트 02 - YT 헤드압착 위험 감지
# ----------------------------------------------------------------------------
# 판단 순서 (협의안 v2 슬라이드 4·5):
#   YT·샤시 인식 → YT(헤드나 빈·반 샤시) 정지 5초 → 양하 감시 시작 →
#   스프레더 결착 컨테이너 인식·규격(20ft/40ft) → 적재영역(빨강) 설정 →
#   하락 예측 지점이 적재영역을 벗어난 상태가 5초 이상 → yt_head_crush (4번, 관제 11)
#   감시 중 빈 샤시로 만든 위험구역(노랑)에 작업자 → yt_zone_person (5번, 관제 10)
# YT 헤드압착과 HDS 자동 경보는 작업장 ROI가 있으면 일반·그랩 스프레더 상자가 닿아야 합니다.
#      5번 위험구역(노랑)은 그리지 않습니다. 감시가 시작되면 빈 샤시 박스로 자동으로 만듭니다(yt_danger_zone).
# 통합본 연결:
#   - 모델·추적: topdown 엔진과 추적기(Camera.trk_topdown)를 같이 씁니다(NPU 메모리 추가 없음).
#     4번은 YT·컨테이너·스프레더, 5번은 작업자(PERSON)를 같은 topdown 검출에서 봅니다. 사진 얼굴·번호판 블러도
#     topdown PERSON·VEHICLE·YT 상자로 합니다.
#   - 감시 상태: 카메라마다 YTDischargeMonitor 하나(Camera.yt_monitor)를 프레임마다 한 번 갱신하고,
#     두 이벤트는 그 결과(yt_snapshot)를 받아 판단만 합니다.
#   - 감시 시작(정차)은 영상으로만 합니다. PLC 값을 쓸 수 있으면(plc_cps.use_for_events) 컨테이너가
#     매달린 YT를 트롤리 위치로 골라(plc_lanes) 그 YT만 이탈 시간·위험구역 사람을 셉니다. CPS가 안내한 차선과 달라도
#     셉니다(다른 차선에 내리는 것은 괜찮고, 그 자리 YT와 겹치는 것이 위험).
# 클래스 이름은 topdown 표(TOPDOWN_CLASS_NAMES)입니다.
YT_DEFAULT_CONFIG = {
    # 양하 감시 시작: YT 헤드나 빈·반 샤시가 이 시간 동안 서 있으면 감시합니다(빈 샤시가 없어도 됨, 11/28).
    # 12/03 5초 → 3초(2호기 226 시험 설정, 사용자 결정). 아래 arm_reseen_sec와 함께 씁니다.
    "arm_stop_sec": 3.0,
    # 감시를 켜려면 정차를 시작하고 이 시간(초) 뒤에 헤드나 빈·반 샤시를 다시 봐야 합니다(12/03).
    # YT가 굴러 들어오는 동안 한 대가 유닛 여러 개로 갈리고, 지나간 자리 유닛이 정차 첫 순간에 본 헤드를 기억한 채 감시를
    # 켜면 헤드압착 오탐이 납니다. 감시 시작 3초만 쓰면 226 재생(이벤트 구간 230개)에서 헤드압착이 0 → 14건(모두 오탐)이었고,
    # 이 값 2초를 함께 쓰면 0건(사람 진입 343 → 344건)이었습니다. 5초 시절에는 release_sec 3초 때문에 저절로 이렇게 동작했습니다.
    "arm_reseen_sec": 2.0,
    # 헤드를 못 보는 YT(샤시만 봄, 또는 헤드가 화면 밖에 선 YT)는 서고 나면 내려오는 짐·스프레더에 샤시가 가려 다시 못 봐 감시를 못 켰다(12/09 4호기 246:
    # 헤드가 화면 밖, 09:29~11:05 감시 7번 켬·131번 못 켬). 켜면 정차 arm_reseen_sec 뒤 그 자리(container_search_zone)에
    # 컨테이너·스프레더·차량이 보여도 샤시를 다시 본 것으로 칩니다(헤드를 다시 본 YT는 원래대로 켜짐). 카메라·단말 설정으로 켭니다.
    "arm_on_cover": False,
    # 정차한 컨테이너로 위험구역 켜기(12/09 4-2 사용자 "그냥 정차한 컨테이너 있으면 위험구역 활성화"): 컨테이너 상자가
    # arm_stop_sec 동안 서 있으면(정차 arm_reseen_sec 뒤에도 보임) 그 상자를 샤시로 보는 YT로 감시를 켜고 HDS 구역만 씁니다
    # (헤드 쪽을 몰라 헤드압착은 안 셈). 감시 중에는 그 상자와 겹침 0.5 이상인 컨테이너만 그 YT로 봐서, 옆으로 지나가는 차·짐이
    # 감시를 옮기거나 끝내지 못하게 합니다. 이 값을 켜면 다른 감시 중 YT도 같습니다(빈 샤시 겹침 0.5·헤드 겹침 0.3 미만은 무시,
    # 샤시만 보던 YT에 새 헤드를 붙이지 않음).
    "container_units": False,
    # 스프레더가 멈추면 위험구역 켜기(12/09 4-2 사용자: 컨테이너가 다 내려온 뒤에야 켜짐 → 1안). 트롤리가 서서 짐을 내리면 스프레더는
    # 화면 가운데(주점) 쪽으로 줄며 다가가 픽셀 위치로는 멈춤을 못 봅니다. 그래서 (가운데 - 화면 가운데) ÷ 상자 길이(높이에 따라
    # 안 변함)가 spreader_stop_ratio 안에 있으면 선 것으로 보고, 움직였다가 선 스프레더만 arm_stop_sec 뒤 감시를 켭니다(늘 같은
    # 자리에 잡히는 고정물 막기). 구역은 스프레더 상자를 땅 높이로 줄인 자리(서 있는 컨테이너·샤시에서 배운 40ft 길이로 축소,
    # 20ft는 상자 길이/폭이 3.5 미만)이고 HDS만 씁니다. spreader_max_sec 넘게 켜져 있으면 끕니다(세워 둔 스프레더).
    "spreader_units": False,
    "spreader_stop_ratio": 0.1,
    # 감시를 켠 뒤에는 이만큼 움직여야 끕니다(짐을 내리는 동안 흔들림·상자 떨림으로 0.2~5초마다 꺼지던 것 막기, 12/09 4-2 YT44).
    "spreader_depart_ratio": 0.35,
    "spreader_max_sec": 180.0,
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
    "deviation_hold_sec": 3.0,  # 12/08 팀장 지시 5초 → 3초(영상 방식, spreader_proxy hold_sec가 없을 때도 이 값)
    # 컨테이너 추적 방식에서 헤드압착으로 알람할 이탈 방향(12/07): head(헤드 쪽 끝 넘침), end(헤드를 못 봐 어느 끝인지 모름),
    # tail(헤드 반대쪽 끝), cross(옆으로 비켜 내림). 기본은 지금처럼 넷 다. 낙하 위치·스프레더 방식은 헤드가 F에 들 때만 세므로
    # 그와 맞추려면 카메라 설정에 ["head", "end"]를 적습니다(3호기 236: 뒤쪽 끝 넘침 76~84px로 헤드압착 오탐).
    "crush_directions": ["head", "end", "tail", "cross"],
    # 검출이 이 시간 이하로 끊기면 상태를 유지합니다.
    "lost_grace_sec": 1.0,
    # YT가 이 시간 동안 보이지 않으면 감시를 끝냅니다. 감시 전에는 헤드나 샤시, 감시 중에는 그 자리의 헤드·빈 샤시·컨테이너·스프레더·
    # 차량 중 하나라도 보이면 YT가 있는 것으로 봅니다(하역 중 헤드·샤시가 짐에 가려지는 건 괜찮음, _YTUnit.keep_alive).
    "release_sec": 3.0,
    # 선적 건너뛰기(12/08 체크리스트 2번, 사용자: 컨테이너가 샤시에 있고 빈 스프레더가 잡힌 이벤트):
    #  loaded_pass_sec: 운반 창이 아닌 창(PLC 적하 창·스프레더 방식)에서 그 YT 위에 이 초 안에 컨테이너가 잡혔고(가운데가 YT 구역 안,
    #   스프레더와 안 겹침) 스프레더가 내려앉을 자리 F의 가운데가 그 컨테이너 상자 안이면 짐을 집는 것으로 보고 헤드압착을 안 셈. F 가운데가
    #   헤드 쪽이면(스프레더가 비켜 헤드로 내려옴) 그대로 판정(12/08 사용자: 선적에서 스프레더가 YT로 올 때 헤드압착이 필요). 0이면 끔.
    #   2-2 226 12/08 적하 창 알람 9건 중 7건이 짐 위로 내려오는 모양(05:16:19 F는 컨테이너 두 개 위, 헤드 겹침 0.21).
    #  hds_on_loading: PLC 적하 창(빈 스프레더가 YT 짐을 집으러 내려옴)에도 HDS 구역을 켤지. 기본 끔(12/08 사용자: 선적은 짐을 집어
    #   올려 떠날 때 일정 높이까지 HDS = 잠김 + hds_lock_h). 226 12/07~08 HDS 193건 중 122건이 선적 접근.
    #  pickup_lock_h: PLC로 차선(plc_lanes 트롤리 범위 ± pickup_lane_margin_mm) 안 이 높이 이상(샤시 높이)에서 잠그면 YT에서 짐을 집어
    #   올리는 선적으로 보고, 트롤리가 잠근 자리에서 pickup_move_mm 넘게 움직이거나 짐이 가장 높이 올라간 곳에서 pickup_descend_mm 넘게
    #   다시 내려올 때까지 운반 창을 안 엶(짐이 헤드에서 멀어지는 중). 0이면 끔. 12/08 03:20·04:41 운반 창 알람 2건은 H 2837·2873 차선
    #   잠김 뒤 그 자리에서 들어 올리는 중. 12/01 15:17 실제 압착 시험은 차선 A(T 3184)에서 집어 T 6269까지 갔다 돌아와 내린 것이라
    #   트롤리가 움직인 뒤로는 보통 운반으로 봐 그대로 잡음.
    "loaded_pass_sec": 10.0,
    "hds_on_loading": False,
    "pickup_lock_h": 2650,
    "pickup_lane_margin_mm": 150,
    "pickup_move_mm": 300,
    "pickup_descend_mm": 100,
    # 낙하 위치·스프레더 방식에서 헤드가 지금 안 보일 때 마지막으로 본 헤드 상자를 쓰는 조건(12/08, _YTUnit.check_drop):
    # 본 지 head_memory_sec 안이고 그 상자가 F에 head_memory_min_ioa 넘게 들 때(가장자리에 걸친 정도로는 안 셈).
    # 헤드가 보이면 지금 상자만 씁니다. 전에는 기억한 헤드·이번 정차의 가장 큰 헤드를 min_ioa(0.2)로 써서 F 가장자리에 걸린
    # 오탐이 났습니다(2-2 226 12/08 05:16 기억한 헤드 겹침 0.21~0.25). 12/01 15:17 실제 압착은 기억한 헤드(본 지 3~5초) 겹침 0.65.
    # 스프레더·컨테이너가 헤드를 덮었는지로 가르는 방식은 버림: 226은 매달린 짐을 못 잡고 높이 뜬 스프레더는 화면에서
    # 바닥 자리와 다른 곳에 보여, 15:17 실제 압착에서 덮은 비율이 0이었음.
    "head_memory_sec": 10.0,
    "head_memory_min_ioa": 0.5,
    # 영상 크레인 상태(VisionCraneState, 12/09 사용자 설계): PLC를 못 쓰고 이 값이 true이며 vision_map(녹화로 배운 카메라별
    # 차선·착지 지도)이 있으면, 스프레더 상태로 HDS 위험구역·헤드압착을 판정합니다. 스프레더를 vision_lost_sec 넘게 못 보면
    # 상태 UNKNOWN(구역·헤드압착 없음). vision_min_ioa: 헤드가 예상 착지 자리에 이만큼 들어가면 헤드압착 시간을 셈(12/09 재생:
    # 216은 정상 하역에서도 차선 아래 헤드가 착지 상자 끝과 원근으로 약 0.4 겹쳐 0.3이면 오알람). vision_min_shift: 착지 자리가
    # 그 차선에 선 샤시·컨테이너보다 헤드 쪽으로 착지 길이 × 이 비율 넘게 나가야 셈. vision_head_score: 이 점수 미만 헤드는 안 씀.
    "yt_vision_state": False,
    "vision_map": None,
    "vision_lost_sec": 1.5,
    # 12/10 22시 사용자 "0.5로 바꾸고": 12/09 현장 시험 헤드압착 3장면(216 14:27·226 14:13·14:23)을 13클래스 검출로 다시 돌리면 0.6은
    # 226 14:23 하나만, 0.5는 셋 다 잡음(12/09 4.5시간 재생에서 0.5로 늘어난 다른 알람 0).
    # 12/11 사용자 "둘 다 푼 걸로" → 0.4(짐이 높을 때는 예상 착지 자리가 헤드와 0.3~0.48만 겹쳐 셈이 늦음, vision_hit_carry_high와 함께:
    # 12/09 시험 216 14:27 4.0초·226 14:13 1.2초·14:23 1.8초 빨라짐, 탑 4대 이벤트 클립 100개 새 알람 0)
    "vision_min_ioa": 0.4,
    # 짐 든 스프레더가 차선 위 s 1.3보다 높게 떠 있어도(CARRY_HIGH) 헤드압착 시간을 셈(12/11 사용자). 거짓이면 예전처럼 1.3 아래부터
    "vision_hit_carry_high": True,
    # 고정물(vision_map.fixed)을 거의 품은 스프레더 상자에서 고정물 쪽을 잘라 낸 뒤 남은 폭이 이보다 좁으면 스프레더로 안 봄(px, 1280 화면).
    # 12/10 236: 크레인 구조물만 잡힌 상자를 자르면 55~63px 띠가 남아 "높이 뜬 스프레더"로 보고 위험구역을 켰음. 구조물에 걸친 진짜 스프레더는 122px 남음
    "vision_fixed_min_width": 80,
    # 위 띠를 버리는 것은 원래 상자가 고정물 높이의 이 비율 넘게 길 때만(화면 높이를 채운 구조물 모양). 짧은 상자는 구조물에 걸친 진짜 스프레더
    "vision_fixed_full_ratio": 0.85,
    "vision_head_score": 0.5,
    "vision_min_shift": 0.1,
    # 짐 아래 헤드(head_under_load)는 헤드가 같은 자리(IoU 0.5)에 이 초 넘게 있었을 때만 셈(12/12 사용자 "둘 다 고침"): 떠 있는 짐 아래로
    # 지나가는 YT 헤드가 0.3초 만에 울렸음(3-2 14:22~14:29, 1-2 09:30·09:57). 시험 장면은 헤드가 20초 넘게 서 있어 안 늦어짐(12/12 검토 E4a). 0이면 끔
    "vision_head_stand_sec": 0.5,
    # 넓힌 가로 허용(cross_ratio > 1)으로만 차선에 붙은 스프레더 아래 헤드가 최근 1초 차선 방향으로 이 px/s 넘게 움직이면 head_under_load로
    # 안 셈(12/22 사용자 안 A: 236 12/20 19:44:57 YT가 들어와 서는 중 9.2px/s, 현장 시험·합성 알람은 0.8px/s 이하). 0이면 끔
    "vision_head_move_px_s": 5.0,
    # 빈 스프레더(surely_empty: 3초 안에 빈 것을 봤고, 5초 넘게 이어서 보였고, 10초 동안 든 것을 못 봄)면 영상 방식 헤드압착을 아예 안 셈: 상태 셈(head_under_load·
    # head_unseen_chassis)과 YT 통과(yt_passing_under_load) 모두(12/22 사용자, 216 12/19 23:42~23:45 묶음 오탐. 적하 때 빈 스프레더가 헤드 위로
    # 내려오는 것을 못 잡는 것을 알고 고름). false면 예전대로 셈. PLC 방식(226)은 이 값과 관계없음
    "vision_empty_no_crush": True,
    # 높이 매달려만 있으면 헤드압착을 안 셈(12/22 사용자 FH 안): s가 vision_high_s 넘으면 최근 30초 가장 높던 s보다 vision_high_fall 넘게
    # 낮아졌을 때(실제로 내려옴)만 셈. 낮게 매달린 것(s ≤ vision_high_s)은 그대로 셈: 12/11 236 시험1은 헤드 위 s 1.20에서 착지 없이
    # 1.10까지 매달렸다 올라감(12/12 '떠 있으면 안 셈은 안 됨'). 문턱 1.25(12/22 사용자): 시험1 처음 s 1.203이 1.20과 0.002 차이라 여유를 둠.
    # 216 12/19 23:44:47 오탐(CARRY_HIGH)이 1.20보다 하나 더 남는 것은 받아들임. 현장 시험 첫 알람은 236 1649만 +7초, 나머지 그대로.
    # 이미 세는 중이면 끊길 때까지 다시 안 봄. 둘 중 하나가 0이나 null이면 끔
    "vision_high_s": 1.25,
    "vision_high_fall": 0.03,
    # 헤드압착 셈 이어 세기(초, 12/11 사용자): 셈 조건이 이 시간 이하로 끊겼다 다시 맞으면 처음부터 다시 세지 않고 이어 셈. 0이면 끔.
    "vision_hit_gap_sec": 0.0,
    # 헤드를 못 본 YT(12/10 사용자, 3호기 236은 12/09 착지 42번 모두 헤드 못 봄): vision_nohead_chassis를 켜면 그 차선에 선 온 샤시
    # (길이가 40ft 착지 상자 × vision_nohead_full_ratio 이상)의 헤드 쪽 끝(lane_dir: -1 화면 위·왼쪽, 1 아래·오른쪽)보다 F가
    # vision_min_shift × L0 넘게 나가면 셈. 반 길이 물체(20ft·반 샤시)를 기준으로 쓰면 정상 작업에서 약 210px 넘쳐 보여 뺌
    # (12/09 재생: 216 41사이클 중 14:27:35 위험 장면 하나만, 236 42사이클 0). 헤드 방향이 작업마다 바뀌는 카메라(226·246)는 끔.
    "vision_nohead_chassis": False,
    "vision_nohead_full_ratio": 0.8,
    # 차선 가로 고정(vision_map.lanes[i].f_cross가 있는 차선만, 12/13 사용자 "F가 차선 가로로 바뀌면 이상"): 높이 든 스프레더는 원근으로
    # 지도 descent.bx보다 더 가로로 밀려 보여(236 20ft 정상 착지로 다시 맞춘 bx 698 대 지도 168) s 1.15 넘으면 차선이 안 잡힘. 차선 잡기
    # 가로 허용을 bx가 미는 쪽으로만 (s − 1) × L0 × 이 값만큼 넓힘. F 가로 자리는 f_cross 그대로라 넓혀도 F는 차선 밖으로 안 감
    "vision_cross_tol_per_s": 2.5,
    # YT 통과(12/10 사용자, YTDischargeMonitor._pass_chassis): 헤드압착 창이 열려 F가 있을 때 그 아래를 지나가는 YT(헤드·빈·반 샤시)가
    # pass_chassis_hold_sec 넘게 보이면 헤드압착. 지나감 = 앞뒤 끝이 같은 쪽으로 1초에 F 길이 × pass_chassis_min_speed 넘게 움직임.
    # 착지 자리 아래 섰던 것(짐 받는 YT·짐 받고 떠나는 YT)은 뺍니다. hold 0이면 끔.
    "pass_chassis_hold_sec": 2.0,
    "pass_chassis_min_ioa": 0.3,
    "pass_chassis_min_speed": 0.05,
    # 영상 방식 YT 통과는 스프레더가 실제로 내려오는 중(최근 4초 중 가장 높던 s보다 이만큼 넘게 낮음)일 때만 셈(12/12 사용자 "둘 다 고침":
    # 3-2 14:22~14:24 스프레더가 s 1.22 안팎에 떠 있는 동안 지나가는 YT마다 울림, 떠 있을 때 s는 ±0.03 흔들림). 0이면 예전처럼(HIGH만 뺌)
    "pass_chassis_desc_drop": 0.08,
    # ... 그리고 그동안 스프레더의 차선 쪽 끝(화면 끝에 안 잘리는 쪽)이 원근만큼 차선 쪽으로 같이 움직였을 때만(지도 값으로 셈한 이동량의 이 비율,
    # s 감소는 0.4까지만 침). 12/16 1-2 216 17:13: 배 위에 멈춘 스프레더가 화면 끝에 잘려 길이가 흔들리며 s만 2.06 → 1.11로 떨어지고 끝은
    # 제자리였는데, 들어오는 빈 YT에 울림. 잘린 상자·20ft↔40ft 바뀜은 정상 작업에도 흔해(12/17 사용자) 그것으로는 안 가름. 0이면 끔
    "pass_chassis_desc_move": 0.25,
    # 영상 방식 YT 통과는 스프레더가 차선 위에 있을 때만 셈(12/21 사용자: 컨테이너가 차선 옆에서 가로로 오는 중에 헤드가 F 아래를 지난 것은
    # 정상 진입, 246 12/20 02:16:34·226 12/21 08:07:37). 차선 위 = 지도로 원근을 뺀 가로 어긋남이 차선 잡기 기본 허용(tol)의 이 배수 안.
    # 화면 상자끼리 겹침으로 보면 높이 뜬 컨테이너는 원근으로 옆에 보여 하강 처음 약 4초(226·246)를 못 셈. 0이면 끔
    "pass_chassis_cross_tol": 2.0,
    # 영상 크레인 상태의 HDS 위험구역 폭(사람 진입 설정): 작업 차선(YT가 선 차선) 전체 + 좌우로 이 차선 수만큼(12/09 사용자: 작업 차선과
    # 좌우 차선 절반씩). 차선 폭은 vision_map 차선의 lane_px(녹화에서 옆 차선 YT 간격으로 잼, 착지 높이 px). lane_px가 없으면
    # danger_zone_width_ratio(40ft 길이 비율)를 씁니다. 바닥 흰 점선은 차선이 아니라 약 2.5m 눈금입니다(12/05).
    "hds_side_lanes": 0.5,
    # 격자 구역(12/09 사용자 설계·판독, YTGridZones): 카메라별 바닥 흰 점선 10칸을 grid_col_split개씩 나눈 열 × 화면 20행.
    # vision_map 없이도 단말 화면과 관제 사진·영상에 격자 선을 표시합니다. 격자 판정에는 vision_map이 필요합니다.
    # vision_grid에는 실제 흰 점선 11줄만 적음(나눈 선은 코드가 칸 가운데에 그음).
    # 인천(12/23 사용자 확인)은 바닥이 점선이 아니라 차선마다 실선 두 줄이고 차선 사이에 좁은 틈이 있음: bounds에 실선을 모두 적고
    # (1호기 14줄 = 13칸) "gaps"에 틈인 칸 번호(왼쪽부터 0)를 적음. 틈은 차선으로 안 고르고, 카메라 밀림은 이 실선 전체로 잼.
    # 줄 수는 카메라마다 달라도 됨. gaps가 없으면 평택처럼 점선 칸 모두가 차선.
    # {"ref_w", "ref_h", "rows", "flip", "offset_px", "bounds": [{"x", "slope", "curve"(없으면 0)} × 11]}
    # (d = y − ref_h/2일 때 선의 x = x + slope × d + curve × d², 왼쪽부터)
    "vision_grid": None,
    "grid_col_split": 2,         # 흰 점선 칸 하나를 몇 열로 나눌지(12/10 사용자 "20×20": 2 → 20열 반 칸, 1이면 예전 10열)
    # 옆 위험구역: 작업 칸 열 ± 이 열·행 ± 이 행. 12/10 18시 사용자 "위험구역이랑 착지 지역을 따로 가져가지 말자" → 0(HDS 구역 = 작업 칸,
    # 화면도 한 구역). 그 전에는 1열(반 칸)·2행
    "grid_side_cols": 0,
    # 영상 방식 HDS 작업 칸 열 = 실제 작업 차선(점선 한 칸 = 2열, _ground_lane: 높이로 밀리지 않는 쪽 착지 상자 끝이 든 차선) ± 이 열
    # (PLC 방식 _plc_work_cols도 같은 값). 12/22 현장 요청 "작업차선만(총 2칸폭)" → 0(작업 차선 2열만). 12/10 21:42~12/22는 1(좌우
    # 반 칸씩 더해 4열, 236 관제 사진 "작업 차선의 좌우로 1칸씩"). 그 전에는 착지 컨테이너 상자가 걸친 열이라 비스듬히 보는 카메라에서
    # 높은 쪽(236 오른쪽)으로 2열 밀렸음. None이면 그 예전 방식(착지 상자 열)으로 돌아가니 옆 칸을 빼려면 0으로 적음
    "grid_work_lane_pad_cols": 0,
    # YT 먼저 보기(12/13 사용자 화이트보드, 시험용): 차선의 YT가 실은 것으로 작업을 가름. 실은 컨테이너면 선적이라 헤드압착·HDS 끔,
    # 빈 샤시 + 컨테이너 집은 스프레더가 내려오면 양하작업(YT가 앞으로 나갈 때까지 헤드압착·HDS 켬). 거짓이면 지금 단계 규칙 그대로
    "grid_op_from_yt": False,
    # 하차 구역 헤드 기억(head_mem)을 같은 차선에 다른 자리 헤드가 보이면 지움(12/13 사용자: 옛 자리 기억으로 오탐). 거짓이면 그대로
    "grid_head_mem_refresh": False,
    # 차선별 차량진입(12/13 사용자, grid_op_from_yt와 같이 켬): YT가 차선 한쪽 화면 끝으로 전진해 들어오면 켜고(방향은 그 차량진입마다 정함)
    # 헤드와 뒷부분(샤시·YT 위 컨테이너)이 둘 다 반대쪽 출구 끝으로 나가거나 들어온 끝으로 후진해 나가야 끔. 양하작업은 차량진입 동안 YT가 entry_stop_sec 서 있고 빈 샤시에 컨테이너 든 스프레더가
    # 올 때만 켜고, 차량진입이 꺼지거나 착지 뒤 빈 스프레더가 올라가면 해제. 작업 구분이 선적이면 헤드압착 끄고 HDS는 컨테이너 들고 올라갈
    # 때만. 헤드가 출구로 나가고 샤시만 남으면 그 차선만 샤시 출구 쪽 끝을 헤드 자리로(head_unseen_chassis). 거짓이면 grid_op_from_yt 그대로
    "grid_entry_state": False,
    "entry_max_sec": 600.0,   # 차량진입 최대 유지
    "entry_lost_sec": 30.0,   # 출구로 나간 흔적 없이 차선에 아무것도 안 보인 지 이만큼이면 끔(앱 시작 뒤 이 안에 선 YT는 입구 없이 켬)
    # 양하작업을 켜려면 YT(헤드·샤시·컨테이너 가운데)가 이만큼 entry_stop_px(1280×720 기준) 안에서만 움직여야 함(지나가기만 하는 YT 거름,
    # 위치 맞추는 작은 앞뒤 허용). 0이면 안 봄. 12/13 감독 세션 "일단 1초", 재생 0·1·2초 견준 뒤 정함
    "entry_stop_sec": 1.0,
    "entry_stop_px": 30.0,
    # 내려놓음(12/13 사용자 "GrabSpreader → Spreader로 바뀐 뒤 작업 종료가 느림"): 작업 차선에서 들기 상자를 본 뒤 착지했고 그 뒤 빈 스프레더가
    # 이만큼 이어지면 그 작업을 끝냄: 양하작업 해제, 작업구역·하차 구역·헤드압착을 스프레더가 그 차선을 떠나거나 들기 상자가 다시 보일 때까지
    # 끔(차량진입은 그대로). 0이면 안 봄(빈 스프레더가 올라갈 때 AFTER_DISCHARGE로만 해제)
    "flow_end_empty_sec": 1.0,
    # 영상 방식(PLC 아님): 양하작업 중 착지 뒤 빈 스프레더가 flow_end_empty_sec 이어지면 차선을 못 골라도 양하작업 해제(12/15, 1호기 탑 216은
    # 빈 스프레더가 올라가며 화면 끝에 걸려 차선을 못 골라 CARRY_HIGH로 가 위 두 해제를 못 타고 구역이 남음). 거짓이면 예전대로
    "vision_release_on_empty": True,
    # 양하작업 시작·다시 시작: 짐이 높이 s가 이 값 이상이거나 차선 밖일 때부터 들려 있어야 함(집으러 빈 채 내려와 닿기 직전에 들기로
    # 바뀐 것을 안 셈, 12/09 3호기 탑 13:09·13:32). 나타날 때부터 들고 있으면 낮아도 셈. 반 샤시에 더 내림·해제 뒤 다시 시작에만 봄
    # (빈 샤시를 본 첫 시작은 예전대로: 든 짐을 모델이 빈 스프레더로 내도 켜져야 함). 0이면 안 봄
    "flow_start_high_s": 0.0,
    # 스프레더 종류(든/빈): 빈 것은 최근 이 초 동안 더 많이 잡힌 쪽으로 정함(12/21 사용자 선택 1초, 1·2·3초 재생 비교). 0이면 1초 안에
    # 마지막으로 본 쪽(예전). 든 것은 한 번만 봐도 바로 인정(grab_vote_rise_now): 든 컨테이너를 v4a가 대부분 빈 것으로 잡아도 양하
    # 하강을 놓치지 않게(시험 3호기 12/11 16:49). 1초 안에 아무것도 못 봤으면 모름. 같으면 마지막으로 본 쪽. grab_vote_score: 점수 합으로 셈
    "grab_vote_sec": 1.0,
    "grab_vote_rise_now": True,
    "grab_vote_score": False,
    # (vision_release_on_empty) 착지 뒤 스프레더가 안 보이는(UNKNOWN, vision_lost_sec 지난 뒤) 채 이만큼 이어져도 해제. 0이면 안 봄.
    # 기본 0(끔): 12/15 재생에서 한 번도 안 돌아 검증 안 됨. 카메라별로 켤 때 예: 3.0
    "vision_release_gone_sec": 0.0,
    # 영상 방식: 차량진입이 없는 차선 위 빈 스프레더(HIGH·EMPTY_HOVER·EMPTY_DOWN, 양하작업 없음)는 단계 규칙으로 구역을 켜지 않음(12/15 사용자 A안, 4호기 탑 15:33:08·16:58:34)
    "vision_empty_no_entry_off": True,
    # 운전자 하차 칸을 양옆에서 이만큼 열씩 덜어냄(12/10 사용자 "주황색 구역 폭을 2칸 줄여줘" → 1, 헤드 자체 열보다 좁아지지는 않음)
    "grid_driver_trim_cols": 1,
    # 운전자 하차 칸 크기 [열, 행](12/10 20시 사용자 "운전자 위험구역은 5*5로"): 헤드 가운데가 있는 칸을 가운데로 한 고정 크기 칸.
    # 격자 끝에 걸리면 격자 안으로 밀어 크기를 지킴. 비우면(None·[]) 예전처럼 헤드를 driver_zone_ratio·len_ratio로 키운 칸(위 trim 적용)
    "grid_driver_cells": [5, 5],
    # 헤드가 화면 밖에 있는 정차 YT(헤드 못 봄, 샤시 끝이 화면 위·아래 끝에서 헤드 길이 안): 그 화면 끝에 [열, 행] 칸(12/10 사용자 "폭 5 길이 3").
    # 다른 하차 칸처럼 HDS 위험구역이 켜진 동안, 샤시가 작업 칸에 걸린 YT만(12/10 21시 사용자). 비우면 끔
    "grid_driver_edge_cells": [5, 3],
    # 영상 방식에서 지금 보이는 헤드가 없을 때 하차 칸 기준(12/10 사용자): 샤시가 작업 칸에 걸린 감시 중 YT가 마지막으로 검출한 헤드를
    # 3분 기억 헤드(head_seen)보다 먼저 씀. 그 헤드를 실제로 본 지 이 초 안일 때만(유닛은 그 자리에 스프레더·짐만 보여도 남아, YT가
    # 떠난 빈 자리에 구역이 남지 않게). 0이면 끔(예전처럼 3분 기억 헤드)
    "driver_unit_head_sec": 60.0,
    # PLC 방식(2-2 226) 하차 칸 헤드도 그 헤드를 실제로 본 지 이 초 안인 유닛만(12/12 사용자 "승인"): 들어올 때 화면 위에서 잠깐 잡힌 헤드를
    # 유닛이 32~308초 기억해 위쪽에 하차 구역이 생겨 오탐 6건(10:19~15:33). 10초면 그 6건이 빠지고 실제 헤드 옆 2건은 남음,
    # 대신 위험구역 켬 동안 14%는 하차 구역이 꺼짐(후보 유닛 모두 헤드를 본 지 10초 넘음). 0이면 끔(예전처럼 기억한 헤드 모두)
    "plc_driver_head_sec": 10.0,
    # 정상 진입한 YT의 헤드가 출구 쪽 화면 끝으로 나가 샤시·컨테이너만 보일 때(12/16 사용자): 위 초 제한이 지나도 차량진입이 꺼질 때까지
    # 나간 헤드 자리에 하차 칸(grid_driver_cells)을 둠. grid_entry_state를 켠 카메라만
    "grid_driver_keep_exit": True,
    # 위 하차 칸 크기 [열, 행](12/16 사용자 "차선 중심으로 4*2"): 작업 차선(작업 칸 열) 가운데, 헤드가 나간 화면 끝에 붙임. 적으면 헤드가
    # 나간 순간부터 이 크기(기억한 헤드 자리 5×5 대신). 5×5보다 좁아 샤시 앞쪽 옆 작업자는 덜 잡음(216 12/14~16 클립으로 재고 정함).
    # 비우면 grid_driver_cells 크기로, 기억한 헤드 칸이 없어진 뒤에만
    "grid_driver_exit_cells": [4, 2],
    # 운전자 하차 칸의 열을 작업 칸 열(작업 차선 2열)에 맞춤(12/22 현장 요청 "운전자 위험구역도 작업 차선으로"): 위 세 크기
    # (grid_driver_cells·edge_cells·exit_cells)의 열 수 대신 작업 칸 열을 쓰고 행은 그대로. 칸을 만든 상자(헤드, 화면 끝 칸은 샤시)가 선 점선 칸이
    # 작업 칸 열 밖이면 다른 차선 것이라 안 만듦(옮겨 그리지 않음. lanes 격자는 같은 차선의 다른 점선 칸도 같은 차선. 화면 밖으로 나간 헤드 자리 칸은 예외: 작업 칸 열 ±1로 받음). False면 예전 크기 그대로
    "grid_driver_lane_cols": True,
    # 하차 칸과 HDS 작업 구역이 겹친 곳은 HDS로만 봄(12/16 사용자): 작업 구역에 다 들어온 사람은 HDS로 기록하고 화면도 겹친 곳은 노랑만.
    # 경계에 걸친 사람은 하차 칸 안이면 그대로 하차. 거짓이면 예전처럼 하차 먼저
    "grid_driver_hds_first": True,
    # 격자 구역(작업+옆 위험구역·운전자 하차·차 진행 차로)은 사람 상자 전체가 들어와야 안으로 봄(12/10 사용자 "사람 객체가
    # 다 들어왔을 때", 이어서 "전부 완전 진입"). False면 예전처럼 조금만 겹쳐도 안. 격자가 아닌 구역(PLC·스프레더 방식)은 늘 조금만 겹쳐도 안.
    "grid_person_full_inside": True,
    # (사용자 결정 전, 기본 끔. 12/22) True면 작업·하차 칸은 사람 상자 전체의 가운데 점 하나가 구역 안이면 안으로 봄. 작업·하차 칸에서는
    # 위 grid_person_full_inside보다 이 설정이 먼저이고, 차 진행 차로와 격자가 아닌 구역은 그대로. 2열 구역에서 컨테이너 모서리 옆에 선
    # 작업자 상자가 경계를 1~18px 넘어 빠지는 것 때문에 준비함. 줄이기만 하는 규칙은 아님: 구역 위·아래 끝선에 걸친 사람이 새로 걸림
    "grid_person_center": False,
    "grid_side_rows": 0,         # 옆 위험구역: 작업 칸 행 ± 이 행(위 grid_side_cols와 같이 12/10 0)
    "lane_dir": 0,               # 작업 차선 진행 방향 기본값(+1 화면 아래, -1 위, 0 모름). 작업 칸을 달린 YT 2대 넘게 같은 쪽이면 그 값
    "head_len_px": 75.0,         # 헤드 길이(ref 화면 px): 하차 구역 헤드 자리 판단
    "grid_drift_check_sec": 60.0,  # 카메라 밀림 확인 주기(흰 점선 열 맞추기). 0이면 안 함
    "grid_drift_min_px": 6.0,    # 이만큼 넘게 3번 이어 밀리면 격자·학습 지도를 같이 옮김
    "grid_drift_max_px": 40.0,   # 이보다 크면 옮기지 않고 경고만(다시 배워야 함)
    # 스프레더가 잠겨 있는 동안(PLC를 쓸 때만)에는 감시 중인 YT가 안 보여도 감시를 끝내지 않고 마지막으로 본 헤드·샤시 자리로
    # 판정합니다(12/01). 226은 잠근 짐이 YT 옆에 매달리면 헤드·샤시 점수가 0.05 밑으로 떨어져 80초 동안 안 잡혔고, 그동안 헤드가
    # 낙하 자리에 55% 들어가 있었는데 감시가 3초 만에 끝나 알람이 없었습니다(12/01 15:17). 풀리면 release_sec 규칙으로 돌아갑니다.
    # shortcut: 가려진 사이 YT가 떠나면 풀릴 때까지 빈 자리를 헤드로 봄, 그런 오알람이 나오면 측면 카메라·재학습으로 YT 있음을 확인
    "keep_while_locked": True,
    # 하역 중 컨테이너를 찾는 범위 = YT 박스를 샤시 폭 × 이 비율만큼 사방으로 넓힌 영역입니다.
    # 사람 진입(5번)의 위험구역(노랑)과는 관계없습니다(그 가로는 danger_zone_width_ratio).
    "danger_margin_ratio": 0.5,
    # 위험구역(노랑) 안에 사람이 이 시간 이상 있으면 알람합니다(사람마다 따로, 구역을 나가면 다시 0초). 0이면 바로 알람합니다.
    # 사람 진입(yt_zone_person) 설정에 적습니다.
    "person_hold_sec": 1.0,  # 12/08 팀장 지시 3초 → 1초(작업 차선·양하 위험구역·운전자 하차 구역 같은 값)
    # 사람이 구역 안으로 안 잡힌 프레임(검출이 끊기거나 박스가 경계 밖으로 잠깐 흔들림)이 연속 이 수 이하면
    # 머문 시간을 이어 셉니다. 이보다 길면 구역을 나간 것으로 보고 다시 0초부터입니다. 사람 진입(yt_zone_person) 설정에 적습니다.
    "person_miss_frames": 3,
    # 이 시간(초) 넘게 10초 중앙값 상자가 static_person_px 안에 머문 "사람"은 물체로 보고 사람 진입에서 뺍니다(_StaticSpots). 0이면 안 뺌.
    # 226 topdown이 바닥에 쌓인 콘 더미를 PERSON 0.29~0.76으로 봐서 11/29 HDS 48건 중 7건이 오알람이었습니다. 그날 재생에서 서 있던
    # 작업자는 1.5px 안에 가장 오래 120초(재생 구간 끝까지라 더 길 수 있음), 콘 더미는 몇 시간 그대로였습니다. 처음에는 기본을 껐고,
    # 12/03부터 기본 180초(2호기 226 시험 설정). 0이면 안 뺍니다. px는 topdown 추론 화면 기준입니다. 사람 진입(yt_zone_person) 설정에 적습니다.
    "static_person_sec": 180,
    "static_person_px": 1.5,
    # 위험구역(노랑) 가로 = 빈 샤시 높이(차선 방향 길이) × 이 값, 샤시 가운데 기준입니다. 높이는 빈 샤시 그대로입니다.
    # 예: 1.5면 가로가 샤시 높이의 1.5배. 사람 진입(yt_zone_person) 설정에 적습니다. 12/03 기본 1.0 → 0.42(2호기 226 시험 설정).
    "danger_zone_width_ratio": 1.3,
    # 스프레더 방식(spreader_proxy) 카메라는 위험구역을 착지 지점(F) 기준으로(12/09 사용자: 20ft는 샤시 가운데가 아니라 착지 지점,
    # 2호기 PLC 방식과 같은 모양): 차선 방향은 F 길이 + 양 끝 F 길이 × hds_landing_margin_l(2호기 hds_margin_l 0.15), 가로 폭은 그대로.
    "hds_at_landing": True,
    "hds_landing_margin_l": 0.15,  # 12/08 사용자 "1호기처럼": 작업 차선 + 좌우 2차선(샤시 길이 × 1.3 / 2 = 가운데에서 ±2.5차선, 차선 약 112px)
    # 운전자 하차 구역(주황, 11/30 요청): 위 위험구역이 켜진 동안 감시 중인 YT 헤드 상자를 x축 양쪽으로 헤드 폭 × 이 값씩
    # 키운 구역을 하나 더 두고, 사람이 있으면 같은 사람 진입 이벤트(reason driver_alighting_zone)로 알람합니다
    # (머무름·제자리 빼기 기준도 같음). 0이면 끔. 현장 보정 전 처음 값이고, 사람 진입(yt_zone_person) 설정에 적습니다.
    "driver_zone_ratio": 1.0,
    "driver_zone_len_ratio": 1.5,   # 하차 구역을 헤드 앞뒤로 헤드 길이의 이만큼씩 더 넓힘(0 = 예전처럼 헤드 옆만)
    # 작업장 ROI가 있으면 YT와 사람은 중심점, 일반·그랩 스프레더는 상자 접촉으로 봅니다. 없으면 화면 전체입니다.
    "use_roi": True,
    # 헤드만 보이고 샤시가 안 보인 YT는 헤드 뒤(헤드가 움직여 온 쪽)에 가상 샤시를 두고 감시합니다(11/28).
    # 헤드+샤시 짝을 볼 때마다 차선 방향·샤시 길이(반 샤시는 상자 2배)·폭·헤드와의 간격을 그 짝으로 바꾸고, 아래는 짝을 보기
    # 전 처음 값입니다. axis "auto"는 헤드가 움직인 방향(그것도 모르면 헤드 상자의 짧은 변)을 차선 방향으로 보고,
    # length_px·width_px가 None이면 헤드 상자로 어림합니다(폭 = 헤드 폭, 길이 = 헤드 길이 × 4.5).
    # head_side는 헤드가 처음부터 서 있어 움직인 방향을 모를 때 헤드 쪽입니다: -1 = 작은 좌표(세로 차선이면 위), 1 = 큰 좌표.
    # 2호기 226(세로 화면, 아래에서 위로 달림)이 -1입니다. 다른 카메라는 yt_head_crush에 적습니다.
    "virtual_chassis": {"axis": "auto", "length_px": None, "width_px": None, "gap_px": 0, "head_side": -1},
    # PLC로 컨테이너가 매달린 YT 고르기(plc_cps.use_for_events가 켜져 있고 값이 최신일 때만, 아니면 영상만).
    # 차선마다 트롤리 위치 범위(mm, [시작, 끝))와 화면에서 그 차선이 차지하는 띠(차선을 가로지르는 방향 0~1, [시작, 끝)).
    # 스프레더가 잠겨 있으면 트롤리가 있는 차선의 띠 안에 샤시 가운데가 있는 YT만 "컨테이너가 위에 매달린 YT"로 봅니다
    # (트롤리가 어느 차선에도 없으면 그런 YT 없음). 헤드압착은 그 YT만 이탈 시간을 세고 규격은 스프레더 길이로,
    # 위험구역 사람 진입은 그 YT 구역만 켭니다. CPS 차선은 판정에 쓰지 않고 로그(보정 확인용)에만 남깁니다.
    # 더미 값입니다(4차선, 트롤리 4m 간격, 화면 4등분). 크레인·카메라마다 실제 트롤리 위치와 화면을 보고 보정해야 합니다.
    # shortcut: 차선을 화면의 곧은 띠로 봅니다. 원근 때문에 띠로 안 맞으면 차선마다 다각형으로 바꿉니다.
    "plc_lanes": [
        {"lane": 1, "trolley_mm": [0, 4000], "screen": [0.0, 0.25]},
        {"lane": 2, "trolley_mm": [4000, 8000], "screen": [0.25, 0.5]},
        {"lane": 3, "trolley_mm": [8000, 12000], "screen": [0.5, 0.75]},
        {"lane": 4, "trolley_mm": [12000, 16000], "screen": [0.75, 1.0]},
    ],
    # 스프레더 방식(12/01, 3호기 236, 기본 None = 끔): PLC 없이 영상만으로 판정할 때, 매달린 컨테이너가 안 잡히는 카메라용입니다
    # (236은 내려오는 19초 동안 SPREADER만 잡히고 CONTAINER는 착지한 뒤에야 잡힘). 스프레더 상자를 offset_px만큼 옮긴 것을
    # 짐이 내려앉을 바닥면 F로 보고, PLC 낙하 위치 방식과 같은 기준(check_drop: 헤드가 F에 min_ioa 넘게 듦 / 헤드를 못 봤으면
    # F가 샤시 끝 밖으로 나감)으로 deviation_hold_sec 동안 이어지면 헤드압착입니다. 사람 진입 위험구역도 F가 그 YT 자리에
    # 닿아 있는 동안만 켭니다(없으면 YT가 서 있는 내내 켜져 짐 없는 YT 옆 사람·착지 뒤 콘 작업자에 울림, 12/01 3건 중 2건).
    # 카메라 설정 yt_head_crush에 적습니다: {"offset_px": [dx, dy], "ref_w": 414, "ref_h": 736, "min_ioa": 0.3}
    #   offset_px: 스프레더 상자 → 착지한 컨테이너 자리(ref_w × ref_h 화면 기준 px). 스프레더가 높이 있어 카메라 쪽으로 밀려 보이는 만큼입니다.
    # shortcut: 오프셋이 고정값이라 착지 직전 높이에서만 맞음(더 높이 있으면 F가 옆으로 밀려 판정이 늦어짐), 높이를 알게 되면 높이별로
    # 높이 보정(12/02): spreader_proxy에 "height"를 적으면 고정 offset_px 대신 스프레더 상자 길이로 높이 배율을 구해 F를 잡습니다.
    #   {"len_px": {"20": 117, "40": 230}, "width_px": 64, "nadir": [347, 362], "max_scale": 1.25, "hold_sec": 1.0}
    #   len_px·width_px: 착지 높이에서 보이는 길이·폭(ref 화면 px, 샤시 위 컨테이너 상자 크기로 잼). nadir: 카메라 바로 아래 점.
    #   배율 s = 상자 길이 / len_px(길이/폭 < aspect_20(2.6)이면 20ft, 아니면 40ft·트윈). F = nadir 기준으로 상자를 1/s로 줄인 것.
    #   s > max_scale(아직 높이 있음)인 상자는 안 씁니다. hold_sec: 이 방식의 유지 시간(없으면 deviation_hold_sec).
    #   재생(12/02): 236 밤 오알람 5건 → 0/37, 가상 위험 25/26. 226(nadir [-62, 480], len 135·257) 가상 위험 68/72, 착지 약 6초 전.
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


def yt_danger_zone(chassis_box, axis, width_ratio, chassis_length=None, landing_box=None, landing_margin_l=0.15):
    """빈 샤시 박스로 만든 위험구역(노랑) [x1, y1, x2, y2].

    높이(차선 방향)는 샤시 박스 그대로이고, 가로(차선을 가로지르는 방향)는 샤시 길이 × width_ratio를
    샤시 가운데에 둡니다. axis는 차선 방향("y" 세로 차선, "x" 가로 차선)입니다.
    chassis_length: 샤시 전체 길이(YTUnit.length, 반 샤시는 상자 2배). 주면 폭을 이 길이로 잡습니다(12/09: 20ft 하나 실린
      트윈 샤시가 반 샤시로 잡히면 상자가 빈 절반만이라 폭이 절반이 되던 것). 없으면 상자 길이(예전과 같음).
    landing_box: 스프레더가 내려앉을 자리 F(spreader_proxy). 주면 2호기 PLC 방식처럼 착지 지점 기준으로 잡습니다(12/09 사용자:
      20ft는 샤시 가운데가 아니라 착지 지점): 차선 방향은 F 길이 + 양 끝 F 길이 × landing_margin_l, 가로는 F 가운데에 같은 폭."""
    x1, y1, x2, y2 = chassis_box
    along = 1 if axis == "y" else 0
    length = float(chassis_length) if chassis_length else (y2 - y1 if along else x2 - x1)
    half = length * width_ratio / 2.0
    if landing_box is not None:
        fx1, fy1, fx2, fy2 = [float(v) for v in landing_box[:4]]
        if along:
            grow = (fy2 - fy1) * landing_margin_l
            center = (fx1 + fx2) / 2.0
            return [center - half, fy1 - grow, center + half, fy2 + grow]
        grow = (fx2 - fx1) * landing_margin_l
        center = (fy1 + fy2) / 2.0
        return [fx1 - grow, center - half, fx2 + grow, center + half]
    if along:
        center = (x1 + x2) / 2.0
        return [center - half, y1, center + half, y2]
    center = (y1 + y2) / 2.0
    return [x1, center - half, x2, center + half]


def yt_vision_zone_ratio(cfg, lane_px, length):
    """영상 크레인 상태 위험구역 폭을 yt_danger_zone의 width_ratio(길이 대비)로: 차선 폭 lane_px가 있으면
    작업 차선 + 좌우 hds_side_lanes 차선 = lane_px × (1 + 2 × hds_side_lanes), 없으면 danger_zone_width_ratio."""
    if lane_px and length:
        return float(lane_px) * (1.0 + 2.0 * float(cfg.get("hds_side_lanes", 0.5))) / float(length)
    return float(cfg["danger_zone_width_ratio"])


def _yt_band_polygon(band, y1, y2):
    """좌우 격자선을 원래 구역의 세로 범위로 자릅니다. 왼쪽 위부터 시계 방향으로 점을 반환합니다."""
    ys, left, right = zip(*band)
    rows = [y1] + [y for y in ys if y1 < y < y2] + [y2]
    a = list(zip(np.interp(rows, ys, left).tolist(), rows))
    b = list(zip(np.interp(rows, ys, right).tolist(), rows))
    return [a[0], *b, *reversed(a[1:])]


def yt_lane_polygon(box, lane_dir, band=None):
    """상자 [x1, y1, x2, y2]를 차선 방향(lane_dir, YTDischargeMonitor가 YT 진행으로 잡은 단위 벡터)으로 기울인 평행사변형
    네 점(왼쪽 위부터 시계 방향). 가운데·차선 방향 길이·가로지르는 폭은 상자 그대로이고, 긴 변이 차선과 나란합니다.
    격자가 있으면 상자의 세로 범위만 유지하고 양옆은 화면에 그린 격자선(band)을 따릅니다."""
    x1, y1, x2, y2 = [float(v) for v in box[:4]]
    if band:
        return _yt_band_polygon(band, y1, y2)
    if lane_dir is None:
        return [[x1, y1], [x2, y1], [x2, y2], [x1, y2]]
    ux, uy = lane_dir
    if abs(uy) >= abs(ux):   # 세로 차선: 위아래 변은 가로 그대로, 옆 변이 차선을 따름
        k, cy = ux / uy, (y1 + y2) / 2.0
        return [[x1 + k * (y1 - cy), y1], [x2 + k * (y1 - cy), y1], [x2 + k * (y2 - cy), y2], [x1 + k * (y2 - cy), y2]]
    k, cx = uy / ux, (x1 + x2) / 2.0
    return [[x1, y1 + k * (x1 - cx)], [x2, y1 + k * (x2 - cx)], [x2, y2 + k * (x2 - cx)], [x1, y2 + k * (x1 - cx)]]


def _yt_box_touches_polygon(box, poly):
    """사람 상자와 구역이 면적으로 겹치는지 봅니다. 휜 격자는 행별 볼록 사각형으로 나눕니다."""
    rect = np.array([[box[0], box[1]], [box[2], box[1]], [box[2], box[3]], [box[0], box[3]]], np.float32)
    if len(poly) == 4:
        return cv2.intersectConvexConvex(rect, np.array(poly, np.float32))[0] > 0
    # _yt_band_polygon에서 오른쪽 경계는 앞에서부터, 왼쪽 경계는 뒤에서부터 내려갑니다.
    left = poly[0]
    for i in range(1, len(poly) // 2):
        if poly[i][1] < box[3] and poly[i + 1][1] > box[1]:
            quad = [left, poly[i], poly[i + 1], poly[-i]]
            if cv2.intersectConvexConvex(rect, np.array(quad, np.float32))[0] > 0:
                return True
        left = poly[-i]
    return False


def yt_plc_target(plc, lane, cfg):
    """PLC로 본 지금 크레인의 작업 차선. PLC 값을 쓸 수 없으면 None(영상만으로 판정).
    {"cps_lane": CPS 차선(로그용, 없으면 None), "trolley_lane": 트롤리 위치가 든 차선(plc_lanes에 없으면 None),
     "locked": 스프레더 잠김, "screen": 트롤리 차선의 화면 띠(없으면 None), "size": 매달린 컨테이너 규격(트윈이면 20ft 둘 = 40ft)}"""
    if plc is None:
        return None
    row = next((row for row in cfg["plc_lanes"]
                if row["trolley_mm"][0] <= plc["trolley_pos"] < row["trolley_mm"][1]), None)
    return {"cps_lane": lane, "trolley_lane": row and row["lane"], "locked": plc["spreader_twistLock"],
            "screen": row and row["screen"],
            # 트윈이면 PLC가 길이를 400으로 보냅니다. 모드를 바꿀 때 길이·트윈이 1~33초 어긋나 둘 중 하나만 봐도 트윈입니다(2호기 11/27).
            "size": "40ft" if plc["spreader_twinMode"] or plc["spreader_length"] == 400 else f"{plc['spreader_length']}ft"}


def yt_plc_over(target, chassis_box, axis, frame_size):
    """잠근 컨테이너가 이 YT(샤시 박스, 차선 방향 axis 1=세로) 위에 있는지: 잠김, 샤시 가운데가 트롤리 차선의
    화면 띠 안. frame_size는 (가로, 세로) 픽셀입니다."""
    if not target["locked"] or target["screen"] is None:
        return False
    cross = 0 if axis == 1 else 1   # 차선을 가로지르는 방향(세로 차선이면 x)
    position = _yt_center(chassis_box)[cross] / frame_size[cross]
    return target["screen"][0] <= position < target["screen"][1]


@dataclass
class _YTObj:
    box: list
    tid: int
    score: float
    name: str
    cls: int = -1


def yt_unit_head(u):
    """운전자 하차 구역 기준 헤드: 마지막으로 검출된 헤드(head_last), 없으면 정차 때 기억한 자리(head_box).
    감시 중에는 다시 세는 기준 미만으로 움직여도 기억 자리를 안 고쳐서(헤드압착·정차 판단용), 하차 구역은 최신 헤드를 따라갑니다(12/10 사용자)."""
    return u.get("head_last") or u["head_box"]


def _yt_event_object(label, box, score, raw_tid, class_id):
    """공통 처리(사진·궤적·관제 detectedObjects)에 넘기는 객체입니다. 번호는 topdown 공통 규칙(TOPDOWN_TID_BASE +
    추적 번호)이고, 궤적을 찾을 수 있게 추적기 번호(raw_tid)를 함께 넣습니다."""
    return {"label": label, "box": [int(v) for v in box], "score": float(score),
            "tid": TOPDOWN_TID_BASE + int(raw_tid), "class_id": int(class_id), "raw_tid": int(raw_tid)}


# YT 신고(12/02): flatcone처럼 앱 폴더에 파일을 만들면(ythead = 헤드압착, ythds = 사람 진입, 내용 = 카메라 IP 일부, 비우면 그
# 이벤트 카메라 첫 대) 메인 루프가 약 1초 안에 파일을 지우고, 그 카메라의 다음 판정 프레임에서 실제 이벤트와 같은 길(사진·녹화,
# 캐빈·스피커 알람, 관제 전송)로 한 건을 냅니다. 상자는 화면 전체, 단말 기록에는 reason operator_reported·source operator.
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
    from_container = False   # 정차한 컨테이너로 만든 YT(container_units): HDS 구역만, 헤드압착 안 셈
    from_spreader = False    # 멈춘 스프레더로 만든 YT(spreader_units, from_container도 참): sp_key 스프레더 자리, sp_moved 움직인 적 있음
    sp_key = sp_anchor = None
    sp_moved = False
    sp_zone = None           # 영상 방식에서 스프레더로 켠·끈 위험구역 상태(바뀔 때만 로그)
    kept_cycle = kept_until = None   # 잠김 동안 감시 유지(keep_while_locked): 로그를 남긴 감시 회차, 유지한 마지막 프레임 시각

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
        self.cover_seen = None   # 샤시만 본 YT 자리에 짐·스프레더가 보인 시각(arm_on_cover)
        self.head_seen = None if head is None else t
        self.last_seen = t
        self.head = head
        self.chassis = chassis   # 마지막으로 본 빈·반 샤시(샤시만 보인 YT에 헤드를 짝지을 때, view의 헤드 대신)
        self.travel = None       # 헤드가 마지막으로 달려온 (dx, dy). 가상 샤시를 그 반대쪽(지나온 쪽)에 둡니다.
        # 헤드를 봤으면 헤드 가운데로, 샤시만 봤으면 샤시 가운데로 정지를 잽니다.
        self.anchor = _yt_center((head or chassis).box)
        self.drive_from = self.anchor   # travel을 재는 기준점(헤드가 헤드 길이 이상 달릴 때마다, 갠트리 이동 중에 옮김)
        self.container = None
        self.container_seen = None
        self.evaluation = None
        self.dev_since = None
        self.drop = None          # PLC 낙하 위치 방식(plc_drop)에서 이 YT가 낙하 바닥면에 걸린 상태(check_drop)
        self.drop_since = None
        self.drop_logged = None   # "헤드를 못 봄" 로그를 남긴 창 번호(창마다 한 번)
        self.loaded_seen = None   # 이 YT 샤시 위에 컨테이너가 마지막으로 잡힌 시각(선적 건너뛰기, loaded_pass_sec)
        self.loaded_boxes = []    # 그때 컨테이너 상자들(트윈 20ft는 둘)
        self.pass_logged = None   # "선적이라 건너뜀" 로그를 남긴 창 번호
        # 스프레더 방식(spreader_proxy): F가 이 YT 자리에 닿아 있는지(None = 방식 안 씀), 마지막으로 닿은 시각, 화면·기록용 값
        self.spreader_over = None
        self.spreader_seen = None
        self.drop_box = None
        self.proxy = None
        # PLC·CPS로 본 이 YT: None(영상만) 또는 {"over": 잠근 컨테이너가 이 YT 위(yt_plc_over), "size", "cps_lane",
        # "trolley_lane"}. YTDischargeMonitor.update가 프레임마다 정합니다.
        self.plc = None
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

    def observe(self, head, chassis, t, cfg, hint, gantry=False):
        """이번 프레임의 헤드·샤시를 반영합니다(둘 중 하나는 None일 수 있음). gantry는 PLC로 본 갠트리 이동 중(최근 5초)."""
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
                # 상자 흔들림(정지 기준 8~13px)은 정차만 다시 세고, 갠트리 이동 중(화면이 통째로 밀림)은 기준점만 옮깁니다(11/28).
                drive = (center[0] - self.drive_from[0], center[1] - self.drive_from[1])
                if gantry:
                    self.drive_from = center
                elif abs(drive[self.axis]) >= head.box[self.axis + 2] - head.box[self.axis]:
                    self.travel = drive
                    self.drive_from = center
            self.anchor = center
            self.stop_since = t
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
        # 226은 빈·반 샤시를 20%만 잡음). 짐 실은 YT도 켜지지만 스프레더에 매달린 컨테이너가 없으면 알람할 것이 없습니다.
        # 본 시각은 정차 시작 + arm_reseen_sec 뒤여야 합니다(정차 첫 순간에만 본 지나간 자리 유닛 막기, 12/03).
        reseen_from = self.stop_since + float(cfg.get("arm_reseen_sec", 0.0))
        seen = [f"{what} {t - at:.1f}초 전" for what, at in (("헤드", self.head_seen), ("빈·반 샤시", self.empty_seen),
                                                                      ("그 자리 짐·스프레더", self.cover_seen))
                if at is not None and at >= reseen_from and t - at <= cfg["release_sec"]]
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
                        f"정차 {float(cfg.get('arm_reseen_sec', 0.0)):g}초 뒤에 헤드·빈 샤시를 "
                        f"{cfg['release_sec']:g}초 안에 못 봄")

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
        잡히지만 스프레더는 거의 늘 잡힙니다(226 검출률 98%, 11/28). YT가 출발하거나(observe) 그 자리에 release_sec 동안 아무것도 없으면 감시가 끝납니다."""
        zone = self.container_search_zone(cfg)
        if any(_yt_point_in_box(_yt_center(o.box), zone) for o in objects):
            self.last_seen = t

    def track_container(self, containers, spreaders, t, cfg):
        if self.plc is not None and not self.plc["over"]:
            # PLC·CPS로 보면 이 YT 위에 잠근 컨테이너가 없습니다. 검출 깜빡임이 아니므로 끊김 허용(lost_grace_sec) 없이 바로 비웁니다.
            if self.container is not None:
                self._log_deviation_end(t, cfg, "PLC·CPS로 보면 이 YT 위에 잠근 컨테이너가 없음")
            self.container = self.container_seen = self.evaluation = self.dev_since = None
            return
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
            size = self.plc["size"] if self.plc is not None else cfg["container_classes"][obj.name]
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

    def check_drop(self, drop, t, cfg, owner=None, heads=()):
        """PLC 낙하 위치 방식(plc_drop, 11/28): 창이 열린 동안 짐이 내려앉을 바닥면 F(drop["box"])에 걸린 시간을 셉니다.
        이번 정차에서 헤드를 봤으면 헤드 상자가 F에 min_ioa 넘게 들어감(head_under_load). 헤드가 지금 보이면 지금 상자만 쓰고,
        안 보이면(짐에 가려졌을 때 대비) 마지막으로 본 헤드 상자를 본 지 head_memory_sec 안이고 F에 head_memory_min_ioa 넘게
        들 때만 씁니다(12/08). 가로로 비켜 내리는 건 정상 작업이라 헤드가 F 밖이면 안 셉니다.
        헤드를 못 봤으면 F가 샤시 앞뒤 끝 밖으로 overhang_px 넘게 나감(head_unseen_overhang: 안 보이는 헤드가 그 끝에 있을 수 있음)."""
        self.container = self.container_seen = self.evaluation = self.dev_since = None   # 이 방식에서는 컨테이너 이탈을 안 셈
        hit = None
        if drop["open"] and drop.get("kind") != "carry" and float(cfg.get("loaded_pass_sec") or 0) > 0                 and self.loaded_seen is not None and self.loaded_seen >= self.stop_since                 and t - self.loaded_seen <= float(cfg["loaded_pass_sec"]) and drop.get("box")                 and any(_yt_point_in_box(_yt_center(drop["box"]), b) for b in self.loaded_boxes):
            # 샤시에 짐이 있는 YT로 빈 스프레더가 내려옴 = 그 짐을 집는 선적(스프레더는 짐 위에 내려앉음)
            if self.pass_logged != drop["carry"]:
                self.pass_logged = drop["carry"]
                logger.info(f"[YT] {self.name} YT{self.uid} 샤시 위 컨테이너({t - self.loaded_seen:.1f}초 전에 봄)를 집으러 오는 빈 스프레더라 "
                            f"헤드압착 판정 건너뜀(창 {drop.get('kind') or 'spreader'})")
            self.drop = self.drop_since = None
            return
        if drop["open"]:
            F = drop["box"]
            if self.head is not None and self.head_seen >= self.stop_since:
                box = self.head.box
                source = "current" if self.head_seen == t else "remembered"
                ioa = _yt_intersection(box, F) / max(1.0, _yt_box_area(box))
                need = drop["min_ioa"] if source == "current" else max(drop["min_ioa"], cfg["head_memory_min_ioa"])
                if source == "remembered" and t - self.head_seen > cfg["head_memory_sec"]:
                    need = float("inf")   # 오래전에 본 헤드는 그 자리에 아직 있다고 보지 않음
                if source == "remembered" and any(
                        _yt_intersection(h.box, F) <= 0 and _yt_box_area(h.box) >= 0.6 * _yt_box_area(box)
                        and min(h.box[2], box[2]) - max(h.box[0], box[0]) >= 0.5 * min(h.box[2] - h.box[0], box[2] - box[0])
                        and math.dist(_yt_center(h.box), _yt_center(box)) <= 2.0 * max(box[2] - box[0], box[3] - box[1])
                        for h in heads):
                    # 같은 차선 열에 지금 보이는 헤드가 F 밖에 있으면 기억한 헤드는 옮겨 간 것(12/21 사용자: 226 14:32:55 들어오던 YT 헤드가
                    # F 아래 끝에서 끊긴 뒤 F 밖에 다시 잡혀 멈췄는데, 9초 전 마지막 자리를 기억으로 써서 울림). 바로 옆(가운데 거리가 헤드 길이 2배 안)만:
                    # 앞에 선 다른 YT 헤드는 YT 한 대 길이만큼 떨어져 있어 기억을 지우지 않음.
                    # 다시 보인 헤드가 기억 헤드 넓이의 60% 이상일 때만(12/21 리뷰: 컨테이너가 헤드 대부분을 가려 F 밖 끝 조각만 잡히면 기억을 지워 진짜 헤드압착을 놓침).
                    # shortcut: 차선 열을 x 겹침으로 봄(세로 차선 226·216·236). 가로 차선 카메라에 쓰려면 y로 바꿈
                    need = float("inf")
                if ioa >= need:
                    hit = {"reason": "head_under_load", "box": list(box), "ioa": round(ioa, 3), "source": source}
            elif owner is not None and _yt_intersection(self.chassis_box, F) > 0:
                # 이 샤시는 헤드가 보이는 다른 유닛(같은 YT)의 샤시와 겹침: 헤드 위치는 그 유닛이 헤드로 판정함(226 12/21 09:54:26
                # YT212: 들어오던 YT가 더 나가며 옛 자리 반 샤시 유닛이 남아, 진짜 헤드(YT213)는 F 밖인데 옛 샤시 끝 밖 273px로 3번 울림)
                if self.drop_logged != drop["carry"]:
                    self.drop_logged = drop["carry"]
                    logger.info(f"[YT] {self.name} YT{self.uid} 낙하 위치가 샤시에 걸리지만 이 샤시의 헤드를 YT{owner}가 보고 있어 "
                                f"헤드 안 보임 판정 건너뜀")
            elif _yt_intersection(self.chassis_box, F) > 0:
                # shortcut: 세로 차선(226)만 봅니다(F와 같음). 가로 차선 카메라에 쓰려면 x 끝으로 바꿉니다.
                # head_end: 헤드가 붙는 샤시 끝만 봄("top" 화면 위, "bottom" 아래, 없으면 양쪽). PLC 방식은 update가 그 차선 YT의
                # 진행 방향으로 정함(12/19, 방향을 모르면 plc_drop 설정값). 양쪽을 보면 40ft 샤시 뒤에 내린 20ft가 샤시 뒤쪽을 가려 샤시가 짧게 잡힐 때 뒤 끝으로
                # 오알람(11/29 02:45).
                top, bottom = self.chassis_box[1] - F[1], F[3] - self.chassis_box[3]
                over = {"top": top, "bottom": bottom}.get(drop.get("head_end"), max(top, bottom))
                if self.drop_logged != drop["carry"]:
                    self.drop_logged = drop["carry"]
                    logger.info(f"[YT] {self.name} YT{self.uid} 낙하 위치가 샤시에 걸리는데 헤드를 못 봐 헤드압착 판정 못 함: "
                                f"컨테이너가 샤시 끝 밖으로 {over:.0f}px 나가는지로 봄(기준 {drop['overhang_px']:.0f}px, "
                                f"헤드 쪽 {drop.get('head_end') or '모름'})")
                if over >= drop["overhang_px"]:
                    hit = {"reason": "head_unseen_overhang", "box": list(self.chassis_box), "overhang_px": round(over, 1),
                           "source": "unseen", "head_end": drop.get("head_end")}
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
            "head_last": list(self.head.box) if self.head is not None else None,   # 마지막으로 검출된 헤드(하차 구역 기준)
            "head_seen_ago": None if self.head_seen is None else round(t - self.head_seen, 2),   # 헤드를 실제로 본 뒤 지난 초
            "chassis_half": self.half, "chassis_length": round(self.length, 1),
            "chassis_source": self.chassis_source,
            "head_tid": head.tid, "head_score": head.score,
            "head_label": head.name, "head_class_id": head.cls,
            "axis": "y" if self.axis == 1 else "x", "head_side": self.head_side,
            "stopped_sec": round(t - self.stop_since, 2),
            "load_area": self.load_area(cfg),
            "container": container, "evaluation": copy.deepcopy(self.evaluation),
            "deviation_sec": round(deviation_sec, 2), "deviation_hold_sec": cfg["deviation_hold_sec"],
            "plc": copy.deepcopy(self.plc), "drop": copy.deepcopy(self.drop),
            "spreader_over": self.spreader_over, "proxy": copy.deepcopy(self.proxy),
        }


def yt_spreader_names(cfg):
    """스프레더로 볼 topdown 클래스: 설정 spreader_classes + 짐 집은 스프레더(TOPDOWN_GRAB, 13클래스). 단말 설정 파일에 옛 기본값
    ["SPREADER"]가 남아 있어도 짐 집은 스프레더를 스프레더로 봅니다."""
    return set(cfg["spreader_classes"]) | set(TOPDOWN_GRAB)


class VisionCraneState:
    """영상 크레인 상태(12/09 사용자 설계, 카메라 설정 yt_vision_state + vision_map): PLC 없이 스프레더 상자만으로 CraneState와 같은
    이름의 상태를 정하고, PLC 낙하 위치 방식(_plc_drop)과 같은 모양의 drop(open·box·hds_open·hds_zone…)을 냅니다. 그래서 HDS·화면은
    고치지 않고 쓰고, 헤드압착은 감시 켠 YT 없이 이 상태가 기억한 차선 헤드로 셉니다(vision_hit).
    카메라는 크레인 몸체에 달려 갠트리가 움직여도 차선·착지 자리가 화면에서 같습니다(12/09 녹화: 226·246 2시간 넘게 5px 안).
    vision_map은 녹화로 배운 값입니다(docs/deliverables/YT비전모드_20261209/yt_map_learn.py의 config): fixed(고정물 SPREADER 상자),
    parking(세워 두는 자리), lanes[{id, x_band, landing{크기: 착지 컨테이너 상자}, L0{크기: 착지 높이 스프레더 길이},
    sp_to_ground{크기: 착지 스프레더 가운데 → 컨테이너 가운데 dx·dy}, aspect{크기: 길이/폭}, descent{bx·by: (s−1)당 가운데 밀림,
    res_p90, s_max}}]. s = 스프레더 길이 ÷ L0(1 = 샤시 높이). 차선은 지금 (가운데, s)가 그 차선 내려오는 길(착지 가운데 +
    (bx, by) × (s − 1)) 가까이일 때만 고릅니다(상자 가운데를 띠에 바로 넣는 방식은 높이에 따른 화면 밀림으로 12/09 버림).
    스프레더가 vision_lost_sec 넘게 안 보이면 UNKNOWN(구역·헤드압착 없음). 지금 영상 방식으로 돌아가지 않는 것은 그 방식이 거른
    고정물(236 구조물)을 스프레더로 써서 구역을 켜기 때문입니다(12/09 재생: 236 UNKNOWN 동안 642초 켜짐)."""
    (UNKNOWN, HIGH, EMPTY_DOWN, EMPTY_HOVER, LANDED, LOAD_LIFT, CARRY_HIGH, DISCHARGE_DOWN, AFTER_DISCHARGE) = (
        "UNKNOWN", "HIGH", "EMPTY_DOWN", "EMPTY_HOVER", "LANDED", "LOAD_LIFT", "CARRY_HIGH", "DISCHARGE_DOWN", "AFTER_DISCHARGE")
    HDS_ZONE = frozenset((EMPTY_DOWN, LANDED, LOAD_LIFT, DISCHARGE_DOWN))      # CraneState와 같음(12/03 사용자 결정)
    HEAD_CRUSH = frozenset((EMPTY_DOWN, DISCHARGE_DOWN, LOAD_LIFT))
    ACTIVE = frozenset((EMPTY_DOWN, EMPTY_HOVER, LANDED, LOAD_LIFT, DISCHARGE_DOWN, AFTER_DISCHARGE))   # 매 프레임 추론
    # 헤드압착 시간을 세는 상태: HEAD_CRUSH + 착지·차선 위 멈춤(내려오는 3~4초 안에 다 못 세면 헤드 위에 내려앉은 것을 놓침)
    HIT_COUNT = HEAD_CRUSH | frozenset((LANDED, EMPTY_HOVER))

    def __init__(self, vmap, cfg, name=""):
        self.cfg, self.name = cfg, name
        self.lanes = [ln for ln in vmap.get("lanes") or [] if ln.get("L0") and ln.get("descent")]
        self.fixed, self.parking = vmap.get("fixed") or [], vmap.get("parking") or []
        self.hist = deque()   # (t, cx, cy, 길이, 길이/폭, 상자), 3초
        self.s_hist = deque() # (t, s, 상자 양 끝 자리) 4초: 실제로 내려오는 중인지(_descending)
        self.s_long = deque() # (t, s) 30초: 높이 매달려만 있는지(_high_hold)
        self.state, self.since, self.lane, self.size, self.s = self.UNKNOWN, None, None, None, None
        self.last_sp = self.loaded_at = self.land_since = self.hit_since = None
        self.chain = None     # 헤드압착 이어 세기 [처음 시작, 마지막으로 맞은 시각](chain_hit)
        self.pending = None   # (바꿀 상태, 처음 본 시각): 0.5초 이어져야 바꿈(LANDED는 land_since로 1.5초)
        self.heads = {}       # 차선 id → [그 자리에 처음 본 시각, 마지막으로 본 시각, 헤드 상자, 처음 본 자리 상자]
        self.head_hist = {}   # 차선 id → deque[(시각, 헤드 가운데 x, y)] 최근 1.5초
        self.bases = {}       # 차선 id → 같은 꼴: 그 차선에 선 샤시·컨테이너(헤드압착 기준 자리)
        self.f_box = None
        self.carry = 0        # 위험구역·헤드압착 창이 열린 횟수(로그·HDS 기록의 cycle)
        # 짐 상태(13클래스, 12/10): 짐 집은 스프레더(GRAB)를 한 번이라도 보면 그 카메라 모델이 짐 상태를 낸다고 보고(grab_model),
        # 그 뒤로는 빈 SPREADER = 빈 스프레더. 9클래스 모델이면 grab_model이 안 켜져 지금 규칙 그대로입니다.
        self.grab_model = False
        self.grab_at = self.empty_at = None   # 마지막으로 짐 집은 / 빈 스프레더를 고른 시각
        self.kinds = deque()                  # (시각, 든 스프레더인지, 점수): grab_vote_sec 동안(grab_state 다수결)
        self.view_at = None                   # 스프레더가 끊기지 않고(3초 안) 보이기 시작한 시각
        self.grab_size = None                 # 짐 크기("20"/"40")
        self.cut_logged = None                # 고정물 잘라 낸 띠를 버린 로그를 마지막으로 남긴 시각(1분에 한 줄)
        self.dirs = {}                        # 차선 id → 헤드가 있을 수 있는 방향들(격자가 씀, YTGridZones._entry)
        self.flow_on = False                  # 양하작업 중(격자가 씀, YTGridZones.flow)
        self.work_base = None                 # (작업 차선에 선 샤시·컨테이너 또는 배운 40ft 착지 자리, 차선 축, 차선 id): 뒤 YT 가리기(rear_unit)
        self.nohead = {}                      # 차선 id → 진행 방향: 헤드가 출구로 나가 샤시만 남은 차량진입 차선(격자가 씀, grid_entry_state)

    def _clean(self, box):
        """고정물과 0.5 넘게 겹치면 버리고, 고정물을 거의 품은 상자(합쳐짐, 236)는 고정물 쪽을 잘라 냅니다(지도 학습과 같음).
        잘라 낸 뒤 남은 폭이 vision_fixed_min_width보다 좁고 원래 상자가 고정물 높이의 vision_fixed_full_ratio 넘게 길면(화면 높이를 채운
        구조물 모양) 구조물만 잡힌 것으로 보고 버립니다(12/10 236). 짧은 상자는 구조물에 걸친 진짜 스프레더라(차선으로 다가올 때) 남깁니다:
        폭만 보면 12/09 재생에서 사이클마다 위험구역이 2~5초 늦게 켜졌음. 20px 미만 띠는 예전처럼 늘 버립니다."""
        b = list(box)
        min_w = float(self.cfg.get("vision_fixed_min_width", 80) or 20)
        full = float(self.cfg.get("vision_fixed_full_ratio", 0.85))
        for q in self.fixed:
            if calculate_iou(b, q) >= 0.5:
                return None
            if _yt_intersection(b, q) >= 0.6 * _yt_box_area(q) and b[2] - b[0] > q[2] - q[0]:
                qc = _yt_center(q)[0]
                keep_left = qc > _yt_center(b)[0]
                # 상자 가운데가 고정물 가운데와 거의 같으면 1~2px 떨림에 남길 쪽이 바뀌어 차선이 잡혔다 빠짐: 차선 쪽을 남김
                # (12/11 3-2 15:58 헤드압착 시험: 짐이 헤드 위·구조물 한가운데에 13초 떠 있는 동안 차선이 2초만 잡혀 미탐)
                if abs(qc - _yt_center(b)[0]) <= float(self.cfg.get("vision_fixed_tie_px", 15)) and self.lanes:
                    keep_left = min((sum(ln["x_band"]) / 2.0 for ln in self.lanes), key=lambda x: abs(x - qc)) < qc
                if keep_left:
                    b[2] = q[0]
                else:
                    b[0] = q[2]
                if b[2] - b[0] < 20:
                    return None
                if b[2] - b[0] < min_w and box[3] - box[1] >= full * (q[3] - q[1]):
                    now = time.time()
                    if self.cut_logged is None or now - self.cut_logged >= 60.0:
                        self.cut_logged = now
                        logger.info(f"[YT] vision {self.name} 고정물 잘라 낸 띠 {b[2] - b[0]:.0f}px < {min_w:g} → 스프레더로 안 봄 "
                                    f"(상자 {[round(v) for v in box]}, 고정물 {list(q)}, 1분에 한 번만 남김)")
                    return None
        return b

    def _set(self, state, t, note=""):
        if state == self.state:
            self.pending = None
            return
        if state not in (self.LANDED, self.UNKNOWN):
            if self.pending is None or self.pending[0] != state:
                self.pending = (state, t)
                return
            if t - self.pending[1] < 0.5:
                return
        if state in self.HDS_ZONE | self.HEAD_CRUSH and self.state not in self.HDS_ZONE | self.HEAD_CRUSH:
            self.carry += 1
        logger.info(f"[YT] vision {self.name} {self.state} → {state} (차선 {self.lane}, {self.size}ft, "
                    f"s {self.s if self.s is None else round(self.s, 2)}){note}")
        self.state, self.since, self.pending = state, t, None
        if state != self.LANDED:
            self.land_since = None

    @staticmethod
    def _remember(store, lane_id, t, box):
        """차선마다 같은 자리(처음 본 자리와 IoU 0.5)에 보인 상자를 [처음 본 시각, 마지막 시각, 지금 상자, 처음 자리]로 기억."""
        old = store.get(lane_id)   # 처음 본 자리와 견줌(앞 프레임과 견주면 천천히 지나가는 것도 선 것으로 봄)
        keep = old is not None and calculate_iou(old[3], box) >= 0.5
        store[lane_id] = [old[0] if keep else t, t, list(box), old[3] if keep else list(box)]

    def _head_speed(self, lane_id, t, a):
        """그 차선 헤드 가운데가 최근 1초 동안 a축(차선 방향)으로 움직인 속도(px/s). 0.3초 넘게 쌓이지 않았으면 0."""
        q = [x for x in self.head_hist.get(lane_id, ()) if t - x[0] <= 1.0]
        if len(q) < 2 or q[-1][0] - q[0][0] < 0.3:
            return 0.0
        return abs(q[-1][1 + a] - q[0][1 + a]) / (q[-1][0] - q[0][0])

    def _standing(self, store, lane_id, t):
        """지금(0.5초 안) 보이거나, 같은 자리에 2초 넘게 서 있다 head_memory_sec 안에 사라진 상자."""
        seen = store.get(lane_id)
        if seen is None:
            return None
        if t - seen[1] <= 0.5 or (seen[1] - seen[0] >= 2.0 and t - seen[1] <= float(self.cfg["head_memory_sec"])):
            return seen[2]
        return None

    def chain_hit(self, t, drop):
        """헤드압착 셈 이어 세기(12/11 사용자): 판정기로 가는 셈(격자 단계로 거른 뒤 vision_hit)이 vision_hit_gap_sec 이하로 끊겼다
        다시 맞으면 처음 시작부터 셈(끊긴 동안도 시간에 넣음). 0이면 끔(지금과 같음).
        12/11 3-2 16:05 시험은 셈이 1.3초 끊겨 알람이 3초 늦었고, 12/09 226 14:13 시험은 겹침이 0.5 언저리를 오가 여러 번 처음부터 다시 셈."""
        gap = float(self.cfg.get("vision_hit_gap_sec") or 0)
        hit = drop.get("vision_hit")
        if hit is None:
            if self.chain is not None and t - self.chain[1] > gap:
                self.chain = None
            return
        start = t - float(hit["sec"])
        if self.chain is None or start - self.chain[1] > gap:
            self.chain = [start, t]
        self.chain[1] = t
        hit["sec"] = t - self.chain[0]

    def _held_base(self, lane_id, t):
        """짐에 가려 head_memory_sec 넘게 못 본 선 샤시·컨테이너라도, 지금(0.5초 안) 보이는 그 차선 헤드가 그 앞 끝에 붙어 있으면
        (가로 겹침 헤드 폭 절반 이상, 앞 끝과 틈이 헤드 길이 이하) 차가 그대로 선 것이라 그 자리를 계속 씀. 차가 움직이면 헤드가 떨어져 끝남.
        12/11 3-2 헤드압착 시험: 15:58 짐이 헤드 위에 13초 떠 있는 사이 샤시 기억이 끝나 기준이 배운 착지 자리로 바뀌어 미탐,
        16:05는 기억이 끝나기 0.53초 전에 알람. 감시 유닛 chassis_box는 옛 자리가 남아 있어(16:05 유닛 438) 쓰지 않음."""
        seen, h = self.bases.get(lane_id), self.heads.get(lane_id)
        if seen is None or h is None or seen[1] - seen[0] < 2.0 or t - h[1] > 0.5:
            return None
        base, head = seen[2], h[2]
        a = 1 if base[3] - base[1] >= base[2] - base[0] else 0   # 차선 방향 축(세로 차선이면 y)
        o = 1 - a
        if min(base[o + 2], head[o + 2]) - max(base[o], head[o]) < 0.5 * (head[o + 2] - head[o]):
            return None
        gap = base[a] - head[a + 2] if _yt_center(head)[a] < _yt_center(base)[a] else head[a] - base[a + 2]
        return base if -0.5 * (head[a + 2] - head[a]) <= gap <= head[a + 2] - head[a] else None

    def _rear_head(self, head, base, a, lane_id):
        """작업 YT 뒤에 서서 기다리는 다른 YT의 헤드: 차선에 선 샤시·컨테이너(base, 못 보면 배운 40ft 착지 자리)와 차선 방향 틈이
        좁은 폭보다 넓고, 아는 진행 방향(dirs) 모두에서 base 뒤쪽. 운전자 하차 구역에만 안 씀(헤드압착은 그대로 봄).
        1호기 12/21 08:26:28·09:14:20(PAC-214): 작업 YT 헤드는 화면 위 밖인데 뒤에 선 YT 헤드로 하차 구역이 생겨 기다리던 지상 작업자가
        울림(틈 158·186px, 폭 69~96px). 같은 YT 헤드와 짐 틈은 폭의 0.4~0.9배(_yt_groups). 착지 순간 짐에 가려 선 상자 기억이 끊기면
        착지 자리로 봄(안 그러면 09:14:30에 다시 울림)."""
        dirs = self.dirs.get(lane_id) or set()
        if base is None or not dirs:
            return False
        o = 1 - a
        hc, bc = _yt_center(head)[a], _yt_center(base)[a]
        gap = head[a] - base[a + 2] if hc > bc else base[a] - head[a + 2]
        return gap > min(head[o + 2] - head[o], base[o + 2] - base[o]) and all((hc - bc) * d < 0 for d in dirs)

    def rear_unit(self, box):
        """box(헤드나 샤시)가 작업 YT 뒤에서 기다리는 다른 YT의 것인지(_rear_head, 이번 프레임 work_base 기준). 12/21 사용자: 뒤 YT는 앞길
        구역만, 하차 구역은 작업 YT에만."""
        return self.work_base is not None and self._rear_head(box, *self.work_base)

    def update(self, t, spreaders, containers, heads, frame_size, bases=()):
        cfg = self.cfg
        cands = [(o.score, self._clean(o.box), o.name) for o in spreaders]
        cands = [c for c in cands if c[1] is not None]
        if cands:
            score, box, name = max(cands, key=lambda c: c[0])
            self.kinds.append((t, name in TOPDOWN_GRAB, float(score)))
            while self.kinds and t - self.kinds[0][0] > float(cfg.get("grab_vote_sec") or 0):
                self.kinds.popleft()
            if name in TOPDOWN_GRAB:
                self.grab_model, self.grab_at, self.grab_size = True, t, TOPDOWN_GRAB[name]
            else:
                self.empty_at = t
            w, h = box[2] - box[0], box[3] - box[1]
            self.hist.append((t, *_yt_center(box), max(w, h), max(w, h) / max(min(w, h), 1e-6), box))
            self.view_at = t if self.last_sp is None or t - self.last_sp > 3.0 else self.view_at
            self.last_sp = t
        while self.hist and t - self.hist[0][0] > 3.0:
            self.hist.popleft()
        # 차선 띠(폭의 절반씩 넓힘) 안에 가운데가 든 헤드·샤시를 차선마다 기억(헤드는 넓히기 전 띠와도 겹쳐야 함. 같은 자리 IoU 0.5면 처음 본 시각 유지). 점수 vision_head_score 미만은
        # 안 씀(12/09 216 09:56: 컨테이너 앞 끝을 0.25~0.40 헤드로 잡아 정상 하역에 헤드압착, 실제 헤드는 0.8대).
        for store, objs in ((self.heads, [h for h in heads if h.score >= float(cfg["vision_head_score"])]),
                            (self.bases, [b for b in bases if b.score >= 0.4])):
            for o in objs:
                cx = _yt_center(o.box)[0]
                for ln in self.lanes:
                    x1, x2 = ln["x_band"]
                    # 헤드는 차선 띠(넓히기 전)와 겹쳐야 함: 1호기 216 12/20 21:18~21:36 차선 옆 바닥 노란 쉘터(작업자 대피소, x 772~846, 띠 866~)를
                    # 헤드로 잡아(0.49~0.84) 하차 구역이 생김. 12/18~21 탑 4대 헤드 검출 중 띠와 안 겹친 것은 서 있는 물체뿐(달린 헤드 0)
                    if x1 - 0.5 * (x2 - x1) <= cx <= x2 + 0.5 * (x2 - x1) and (store is self.bases or x1 < o.box[2] and o.box[0] < x2):
                        self._remember(store, ln["id"], t, o.box)
        for lid, h in self.heads.items():   # 차선 헤드 가운데의 최근 1.5초(_head_speed)
            if h[1] == t:
                q = self.head_hist.setdefault(lid, deque())
                q.append((t, *_yt_center(h[2])))
                while t - q[0][0] > 1.5:
                    q.popleft()
        if self.last_sp is None or t - self.last_sp > float(cfg["vision_lost_sec"]) or not self.hist:
            self.lane = self.size = self.s = None
            self._set(self.UNKNOWN, t, " 스프레더 안 보임")
            return self._drop(t)
        now = [x for x in self.hist if t - x[0] <= 1.0] or [self.hist[-1]]
        cx, cy, L, asp = (float(np.median([x[i] for x in now])) for i in (1, 2, 3, 4))
        box = now[-1][5]
        if any(calculate_iou(box, p) >= 0.6 for p in self.parking):
            self.lane = self.size = self.s = None
            self._set(self.HIGH, t, " 세워 두는 자리")
            return self._drop(t)
        best = None
        grab = self.grab_state(t)
        for ln in self.lanes:
            d = ln["descent"]
            for size, L0 in ln["L0"].items():
                if grab and self.grab_size in ln["L0"] and size != self.grab_size:
                    continue   # 짐 크기를 알면 그 크기 착지 자리만(상자 모양으로 20/40 짐작하지 않음)
                s = L / float(L0)
                if not 0.85 <= s <= float(d.get("s_max", 1.6)) + 0.1:
                    continue
                land, g = ln["landing"][size], ln["sp_to_ground"][size]
                ex = (land[0] + land[2]) / 2.0 - g["dx"] + d["bx"] * (s - 1)
                ey = (land[1] + land[3]) / 2.0 - g["dy"] + d["by"] * (s - 1)
                # 차선을 가로지르는 쪽은 좁게(내려오는 길 오차 p90 + 5%), 차선 따라는 착지 길이 절반까지: YT가 차선 어디에 서느냐로
                # 착지 자리가 차선 방향으로 달라지고, 그 비켜 온 값이 예상 착지 자리(헤드압착)에 들어감
                vertical = land[3] - land[1] >= land[2] - land[0]
                cross, along = (abs(cx - ex), abs(cy - ey)) if vertical else (abs(cy - ey), abs(cx - ex))
                tol = max(0.15 * L0, float(d.get("res_p90", 0.0)) + 0.05 * L0)
                a0 = float((ln.get("aspect") or {}).get(size) or asp)
                score = cross / L0 + 0.3 * along / L0 + abs(asp - a0) / a0
                ok = cross <= tol
                if not ok and ln.get("f_cross") is not None:
                    # (f_cross) 높이 밀림을 지도 bx가 덜 잡은 만큼: bx(가로 차선이면 by)가 미는 쪽으로만 허용을 넓힘
                    off, push = ((cx - ex), d["bx"]) if vertical else ((cy - ey), d["by"])
                    ok = off * push > 0 and cross <= tol + float(cfg.get("vision_cross_tol_per_s", 2.5)) * max(0.0, s - 1.0) * L0
                if ok and along <= 0.5 * L0 and (best is None or score < best[0]):
                    best = (score, ln, size, s, cx - ex, cy - ey)
        if any(_yt_point_in_box(_yt_center(c.box), box) for c in containers) or grab:
            self.loaded_at = t
        loaded = self.loaded_at is not None and t - self.loaded_at <= 3.0
        if best is None:
            self.lane = self.size = self.s = None
            self._set(self.CARRY_HIGH if loaded else self.HIGH, t)
            return self._drop(t)
        _, ln, size, s, ox, oy = best
        self.lane, self.size, self.s = ln["id"], size, s
        land, L0 = ln["landing"][size], float(ln["L0"][size])
        self.cross_ratio = abs(ox if land[3] - land[1] >= land[2] - land[0] else oy) / max(
            0.15 * L0, float(ln["descent"].get("res_p90", 0.0)) + 0.05 * L0)   # 차선 잡기의 tol과 같은 식
        land = ln["landing"][size]
        self.f_box = [land[0] + ox, land[1] + oy, land[2] + ox, land[3] + oy]
        if ln.get("f_cross") is not None:
            # 차선 가로 방향은 그 차선 착지 자리에 고정(YT는 차선 안에 서고, 높은 스프레더는 원근 때문에 가로로 밀려 보임). 차선 따라는 위 그대로
            a = 0 if land[3] - land[1] >= land[2] - land[0] else 1
            dc = float(ln["f_cross"]) - (self.f_box[a] + self.f_box[a + 2]) / 2.0
            self.f_box[a] += dc
            self.f_box[a + 2] += dc
        old = [x for x in self.hist if 1.5 <= t - x[0] <= 2.5]
        rate = ((L - float(np.median([x[3] for x in old]))) / float(ln["L0"][size]) / 2.0) if old else 0.0
        if self.state == self.LANDED and rate > 0.02:
            if grab is not None:   # 짐 상태를 알면 그대로: 짐 집은 채 올라감 = 선적, 빈 스프레더 = 양하 뒤
                self._set(self.LOAD_LIFT if grab else self.AFTER_DISCHARGE, t, " 짐 상태로 가름")
            else:
                stays = any(calculate_iou(c.box, land) >= 0.5 for c in containers)
                self._set(self.AFTER_DISCHARGE if stays else self.LOAD_LIFT, t)
        elif self.state in (self.LOAD_LIFT, self.AFTER_DISCHARGE) and s <= 1.3:
            # 착지 자리에서 올라가는 중: 1.3 넘거나 차선을 벗어날 때까지 유지. 올라가기 시작한 순간 컨테이너가 스프레더에 가려
            # 선적으로 봤어도 3초 안에 착지 자리에 컨테이너가 보이면 하역 뒤로 고침(12/09 216 09:25). 짐 상태를 알면 그것을 따름
            if grab is not None:
                self._set(self.LOAD_LIFT if grab else self.AFTER_DISCHARGE, t, " 짐 상태로 가름")
            elif (self.state == self.LOAD_LIFT and t - (self.since or t) <= 3.0
                    and any(calculate_iou(c.box, land) >= 0.4 or calculate_iou(c.box, self.f_box) >= 0.4 for c in containers)):
                self._set(self.AFTER_DISCHARGE, t, " 착지 자리에 컨테이너가 남음")
        elif abs(s - 1.0) <= 0.08 and abs(rate) <= 0.015:
            self.land_since = self.land_since if self.land_since is not None else t
            if t - self.land_since >= 1.5:
                self._set(self.LANDED, t)
        elif rate < -0.02:
            self._set(self.DISCHARGE_DOWN if loaded else self.EMPTY_DOWN, t)
        elif s > 1.3:
            self._set(self.CARRY_HIGH if loaded else self.HIGH, t)
        elif self.state not in (self.DISCHARGE_DOWN, self.EMPTY_DOWN, self.LANDED):
            self._set(self.EMPTY_HOVER, t)
        if abs(s - 1.0) > 0.08:
            self.land_since = None
        return self._drop(t)

    def grab_state(self, t):
        """짐 상태: True 짐 집은 스프레더, False 빈 스프레더, None 모름(9클래스 모델이거나 1초 안에 스프레더 종류를 못 봄).
        마지막에 본 것이 든 것이면 바로 True(grab_vote_rise_now), 빈 것이면 grab_vote_sec 동안 더 많이 잡힌 쪽(내려놓는 중 든/빈
        튐을 누름). grab_vote_sec 0이면 예전처럼 1초 안에 더 나중에 본 쪽."""
        if not (self.grab_model or TOPDOWN_HAS_GRAB):
            return None
        g = self.grab_at if self.grab_at is not None and t - self.grab_at <= 1.0 else None
        e = self.empty_at if self.empty_at is not None and t - self.empty_at <= 1.0 else None
        if g is None and e is None:
            return None
        if self.cfg.get("grab_vote_rise_now", True) and g is not None and (e is None or g >= e):
            return True   # 든 것은 보는 즉시(든 → 빈만 다수결)
        if float(self.cfg.get("grab_vote_sec") or 0) > 0 and self.kinds:
            w = (lambda k: k[2]) if self.cfg.get("grab_vote_score") else (lambda k: 1.0)
            d = sum(w(k) if k[1] else -w(k) for k in self.kinds if t - k[0] <= float(self.cfg["grab_vote_sec"]))
            if d:
                return d > 0
        return g is not None and (e is None or g >= e)

    def surely_empty(self, t):
        """빈 스프레더가 확실함: 3초 안에 빈 SPREADER를 봤고 YT_LANE_ACTIVE_SEC 동안 들기 상자가 한 번도 없음. 화면 밖에
        있던 시간은 근거가 아니라 5초 넘게 이어서 보였을 때만(236 12/13 21:34). 20ft 들기를 가끔 빈 SPREADER로
        잡아서 grab False 한 번으로는 못 믿음. 들기 종류를 못 내는 9클래스 모델은 늘 거짓."""
        return bool((self.grab_model or TOPDOWN_HAS_GRAB) and self.empty_at is not None and t - self.empty_at <= 3.0 and t - self.view_at >= 5.0
                    and (self.grab_at is None or t - self.grab_at > YT_LANE_ACTIVE_SEC))

    def no_crush_empty(self, t):
        """빈 스프레더라 헤드압착을 안 셈(vision_empty_no_crush, 12/22 사용자). 빈 = surely_empty. 지금 상태 이름(EMPTY_DOWN·EMPTY_HOVER)으로
        정하면 든 스프레더도 낮게 떠 있으면 EMPTY_HOVER라 현장 시험 알람을 지움(12/22 비교: 236 15:57 11건 모두 없어지고 16:05는 29초,
        216 14:26은 20초 늦음. surely_empty는 현장 시험 50건 중 0건 지움)"""
        return bool(self.cfg.get("vision_empty_no_crush")) and self.surely_empty(t)

    def _high_hold(self, t):
        """높이 매달려만 있어 헤드압착을 안 셈(vision_high_s·vision_high_fall, 12/22 사용자 FH 안): s가 vision_high_s 넘고 최근 30초 가장
        높던 s보다 vision_high_fall 넘게 낮아지지 않음. 이미 세는 중(hit_since)이면 끊길 때까지 다시 안 봄"""
        h = self.s_long
        if self.s is not None and (not h or h[-1][0] != t):
            h.append((t, self.s))
        while h and t - h[0][0] > 30.0:
            h.popleft()
        top, fall = self.cfg.get("vision_high_s"), self.cfg.get("vision_high_fall")
        if not top or not fall or self.hit_since is not None:   # 0·null이면 끔(0을 문턱으로 쓰면 모든 높이가 높음이 됨)
            return False
        if self.s is None:
            return True
        return self.s > float(top) and max(v for _, v in h) - self.s <= float(fall)

    def _descending(self, t, ln):
        """스프레더가 실제로 내려오는 중인지: 최근 4초 중 가장 높던 s보다 pass_chassis_desc_drop 넘게 낮고, 그때부터 차선 쪽 끝이
        차선 쪽으로 같이 움직였음(pass_chassis_desc_move). 지도 값이 없거나 원근 이동이 없는 차선은 s만 봅니다."""
        cfg = self.cfg
        while self.s_hist and t - self.s_hist[0][0] > 4.0:
            self.s_hist.popleft()
        if self.s is None or ln is None:
            return False
        land = next(iter(ln["landing"].values()))
        o, b = (0, "bx") if land[3] - land[1] >= land[2] - land[0] else (1, "by")   # 차선을 가로지르는 축
        boxes = [x[5] for x in self.hist if t - x[0] <= 1.0] or [self.hist[-1][5]]
        ends = [float(np.median([q[k] for q in boxes])) for k in (o, o + 2)]
        self.s_hist.append((t, self.s, ends))
        _, s0, ends0 = max(self.s_hist, key=lambda x: x[1])
        fall, need = s0 - self.s, float(cfg.get("pass_chassis_desc_move") or 0)
        if fall <= float(cfg.get("pass_chassis_desc_drop") or 0):
            return False
        slope, aspect = float(ln["descent"].get(b) or 0.0), (ln.get("aspect") or {}).get(self.size)
        per_s = abs(slope) - float(ln["L0"][self.size]) / float(aspect) / 2.0 if aspect else 0.0   # s 1당 차선 쪽 끝 이동
        if need <= 0 or per_s <= 0:
            return True
        # slope > 0: 높을수록 오른쪽(아래)으로 밀려 보임 → 내려오면 왼쪽(위) 끝이 왼쪽(위)으로
        moved = ends0[0] - ends[0] if slope > 0 else ends[1] - ends0[1]
        return moved >= need * per_s * min(fall, 0.4)

    def _drop(self, t):
        cfg = self.cfg
        ln = next((x for x in self.lanes if x["id"] == self.lane), None)
        f = self.f_box if ln is not None else None
        hds_open = ln is not None and self.state in self.HDS_ZONE
        zone, hit, driver, chassis, axis = None, None, [], None, None
        self.work_base = None
        if ln is not None:
            chassis = ln["landing"].get("40") or next(iter(ln["landing"].values()))
            axis = "y" if chassis[3] - chassis[1] >= chassis[2] - chassis[0] else "x"
            length = max(chassis[2] - chassis[0], chassis[3] - chassis[1])
            zone = yt_danger_zone(chassis, axis, yt_vision_zone_ratio(cfg, ln.get("lane_px"), length), length, f,
                                  float(cfg.get("hds_landing_margin_l", 0.15)))
            # 헤드: 지금 보이거나 같은 자리에 2초 넘게 선(정차한 YT) 것만(12/09 216 09:56: 들어오며 지나간 헤드를 기억해 오알람).
            # 기준 자리 R: 그 차선에 선 샤시·컨테이너, 없으면 배운 착지 상자. 예상 착지 자리 F가 R보다 헤드 쪽으로 착지 길이 ×
            # vision_min_shift 넘게 나가고 헤드와 vision_min_ioa 넘게 겹칠 때만 셈. 겹침만 보면 원근으로 샤시 끝에 걸쳐 잡힌 헤드가
            # 정상 하역에서도 F 안에 들어감(12/09 236 09:03 샤시 위 끝 헤드 상자 겹침 0.98, 216 차선 아래 헤드 0.4).
            # 헤드를 못 보면(vision_nohead_chassis): 그 차선에 선 온 샤시(반 길이 물체 제외)의 헤드 쪽 끝(dirs, 모르면 lane_dir)으로 나간 거리만 봄.
            head = self._standing(self.heads, ln["id"], t)
            standing = self._standing(self.bases, ln["id"], t) or self._held_base(ln["id"], t)
            base = standing or (ln["landing"].get(self.size) or chassis)
            a = 1 if axis == "y" else 0
            self.work_base = (standing or chassis, a, ln["id"])
            driver = [head] if head is not None and not self.rear_unit(head) else []
            shift, ioa = 0.0, 0.0
            L0 = float(ln["L0"].get(self.size) or next(iter(ln["L0"].values())))
            hs = float(cfg.get("vision_head_stand_sec") or 0)
            if head is not None and hs > 0 and self.heads[ln["id"]][1] - self.heads[ln["id"]][0] < hs:
                head_ok = False   # 들어오며 지나가는 헤드(같은 자리에 아직 hs초 안 됨): 짐 아래로 달려 들어오는 YT는 YT 통과로 셈
            elif head is not None:
                shift = (base[a] - f[a]) if _yt_center(head)[a] < _yt_center(base)[a] else (f[a + 2] - base[a + 2])
                ioa = _yt_intersection(head, f) / max(_yt_box_area(head), 1e-6)
                head_ok = ioa >= float(cfg["vision_min_ioa"])
            else:
                side = self.dirs.get(ln["id"]) or {int(cfg.get("lane_dir") or 0)} - {0}   # 12/20: 설정은 위인데 1·3호기 YT는 대부분 아래로 들어옴
                head_ok = ((bool(cfg.get("vision_nohead_chassis")) or ln["id"] in self.nohead) and side and standing is not None and f is not None
                           and standing[a + 2] - standing[a] >= float(cfg["vision_nohead_full_ratio"]) * length)
                if head_ok:
                    shift = max((standing[a] - f[a]) if d < 0 else (f[a + 2] - standing[a + 2]) for d in side)
            counting = self.state in self.HIT_COUNT or (self.state == self.CARRY_HIGH and cfg.get("vision_hit_carry_high")
                                                           and (self.flow_on or not self.surely_empty(t)))   # 246 12/20 08:37. 양하작업 중이면 든 것을 빈 것으로 잘못 봐도 셈(vision_empty_no_crush가 켜져 있으면 surely_empty는 이 예외 없이 안 셈, 12/22)
            # 넓힌 가로 허용으로만 차선에 붙은 스프레더(cross_ratio > 1) 아래로 헤드가 차선 따라 움직이는 중이면 세지 않음: 옆에서 컨테이너를 든 채
            # 기다리는데 YT가 들어와 서는 중(236 12/20 19:44:57, 9.2px/s). 현장 시험·합성 알람은 0.8px/s 이하(12/22 사용자 안 A)
            vmove = float(cfg.get("vision_head_move_px_s") or 0)
            moving = (vmove > 0 and head is not None and self.cross_ratio > 1.0 and t - self.heads[ln["id"]][1] <= 0.5
                      and self._head_speed(ln["id"], t, a) > vmove)
            high = self._high_hold(t)   # 높이 매달려만 있음(12/22 FH)
            if (counting and head_ok and not self.no_crush_empty(t) and not moving and not high
                    and shift >= float(cfg["vision_min_shift"]) * L0):
                self.hit_since = self.hit_since if self.hit_since is not None else t
                hit = {"sec": t - self.hit_since, "box": list(f), "head_box": head, "ioa": round(ioa, 3),
                       "shift_px": round(shift, 1), "base_box": [round(v, 1) for v in base],
                       "reason": "head_under_load" if head is not None else "head_unseen_chassis"}
            else:
                self.hit_since = None
        else:
            self.hit_since = None
        desc = self._descending(t, ln)
        return {"open": ln is not None and self.state in self.HEAD_CRUSH,
                "kind": "carry" if self.state in (self.DISCHARGE_DOWN, self.LOAD_LIFT, self.CARRY_HIGH) else "loading",
                "box": f, "hds_zone": zone, "hds_open": hds_open, "carry": self.carry,
                "size": f"{self.size}ft" if self.size else None, "hold_sec": float(cfg["deviation_hold_sec"]),
                "min_ioa": float(cfg["vision_min_ioa"]), "overhang_px": 0.0,
                "T": None, "H": None, "lock_H": None, "spreader_length": self.size, "twin": False, "approach": None,
                "lane_t": None, "t_drop": None, "lane": self.lane,
                # 사람 진입 판정기가 자기 폭(hds_side_lanes·lane_px, 없으면 danger_zone_width_ratio)으로 구역을 다시 그릴 때 쓰는 차선 값
                "lane_box": chassis, "lane_axis": axis, "lane_px": None if ln is None else ln.get("lane_px"),
                "lane_len": None if chassis is None else max(chassis[2] - chassis[0], chassis[3] - chassis[1]),
                "vision": {"state": self.state, "s": None if self.s is None else round(self.s, 3), "lane": self.lane,
                           "size": self.size, "since": self.since, "grab": self.grab_state(t), "desc": desc,
                           "cross_ratio": None if self.s is None else round(self.cross_ratio, 2),
                           "no_crush": ln is not None and self.no_crush_empty(t)},
                "vision_hit": hit, "driver_heads": driver}


# 차선에 YT가 있다고 보는 시간(grid_op_from_yt): 컨테이너 바로 아래 YT는 1.5~2초 안 잡혀서 넉넉히 둠
YT_LANE_ACTIVE_SEC = 10.0


class YTGridZones:
    """영상 크레인 상태(VisionCraneState)의 HDS·헤드압착 구역과 켜는 시점을 카메라별 20×20 격자 칸으로 정합니다
    (12/09 사용자 설계 "차선 구분선 기준 격자 맵, 10x20", 판독 반영. 12/10 사용자 "20×20"). 격자는 바닥 흰 점선 11줄(카메라별
    vision_grid) 사이 10칸을 grid_col_split(기본 2)개씩 나눈 20열(반 칸) × 화면 20행.
    - 켜는 시점(단계): idle → approach(스프레더가 작업 차선에 0.5초 넘게 잡힘, 상태 이름이 HIGH여도) → landed → rise → idle.
      HDS는 approach·landed 동안 켜고(작업 종류와 관계없이, 영상으로는 선적을 못 가림), 빈 샤시로 양하가 확인되지 않은 사이클은
      컨테이너를 들고 올라가는 동안(LOAD_LIFT)도 켭니다. 헤드압착은 approach 동안과 양하 착지 동안. 빈 스프레더가 올라가기 시작하면 끕니다.
    - 작업구역 W = 실제 작업 차선 2열(± grid_work_lane_pad_cols, 12/22 현장 요청으로 0) × 예상 착지 상자 F(1초 가운데값) 행, 옆 위험구역 D = W 열 ± grid_side_cols,
      행 ± grid_side_rows. 차 진행 차로 T = 최근 2초에 1행 넘게 차선 방향으로 달린 YT가 실제로 선 차선(점선 한 칸 = 2열, 상자가
      비스듬히 넓게 잡혀도) × 지금 차 앞쪽 끝(헤드)부터 진행 방향 화면 끝 행(사용자 "진행 방향 뒤쪽은 위험이 아님", 12/10 "헤드 앞부터,
      차선 2칸"). 운전자 하차 = 멈춘 채 실제로 본 헤드 자리(짐작 안 함, 화면 밖으로 달려 나간 헤드 안 씀)를
      옆 헤드 폭 × driver_zone_ratio, 앞뒤 헤드 길이 × driver_zone_len_ratio 키운 칸, HDS와 같은 때.
    - 카메라 밀림: grid_drift_check_sec마다 흰 점선 조각을 격자 열에 맞춰 재고, 3번 이어 grid_drift_min_px 넘게 밀리면 격자와 학습 지도를
      같은 값으로 옮깁니다(12/09 236 09:22:14 갠트리 이동 중 카메라가 17px 돌아감)."""

    RISE = ("AFTER_DISCHARGE", "LOAD_LIFT")
    DESC = ("EMPTY_HOVER", "EMPTY_DOWN", "DISCHARGE_DOWN")

    def __init__(self, grid, vision, cfg, name=""):
        # 실제 바닥 흰 점선 11줄(카메라 밀림 확인은 이 선으로). 열 경계는 점선 칸을 grid_col_split개씩 나눈 선(점선 + 가운데 선)
        # curve(없으면 0): 렌즈 때문에 휘어 보이는 선(인천 케빈 카메라, 곧은 선으로는 바깥 차선이 최대 7px 어긋남)
        self.dash_bounds = [{"x": float(b["x"]), "slope": float(b["slope"]), "curve": float(b.get("curve") or 0.0)} for b in grid["bounds"]]
        if len(self.dash_bounds) < 2 or any(a["x"] >= b["x"] for a, b in zip(self.dash_bounds, self.dash_bounds[1:])):
            raise ValueError(f"vision_grid bounds {len(self.dash_bounds)}개(2개 이상, 왼쪽부터 적어야 함)")
        # 차선 사이 틈인 칸(인천, 실선 바닥): 차선으로 고르는 칸(lane_cells)에서 뺌. 있으면 카메라 밀림을 점선 조각 대신 실선 전체로 잼(_solid_shift)
        self.gaps = {int(k) for k in grid.get("gaps") or []}
        self.lane_cells = [(k, k + 1) for k in range(len(self.dash_bounds) - 1) if k not in self.gaps]
        if not self.lane_cells:
            raise ValueError("vision_grid gaps가 모든 칸이라 차선이 없음")
        split = max(1, int(cfg.get("grid_col_split", 2) or 1))
        self.bounds = [{"x": a["x"] + (b["x"] - a["x"]) * k / split, "slope": a["slope"] + (b["slope"] - a["slope"]) * k / split,
                        "curve": a["curve"] + (b["curve"] - a["curve"]) * k / split}
                       for a, b in zip(self.dash_bounds, self.dash_bounds[1:]) for k in range(split)] + [self.dash_bounds[-1]]
        self.ncols = len(self.bounds) - 1
        self.split = split
        # 인천은 차선 사이 틈의 가운데 선을 그리지 않으므로 그 틈 전체가 화면의 한 칸입니다.
        self.visible_cols = [i for i in range(self.ncols + 1) if i % split == 0 or i // split not in self.gaps]
        # 차선 목록(12/10 사용자 "PLC 방식도 그리드에 맞춰"): 차선마다 점선 번호 쌍 [시작, 끝](차선 = 점선 2칸). 226은 차선 사이에 빈 칸이
        # 있어 카메라마다 적음. PLC 방식 작업 칸(점선 한 칸)을 이 차선 열 안에서 고릅니다(없으면 F가 놓인 점선 한 칸).
        self.lanes = [(int(a), int(b)) for a, b in (grid.get("lanes") or []) if 0 <= int(a) < int(b) < len(self.dash_bounds)]
        self.ref_w, self.ref_h = float(grid.get("ref_w", 1280)), float(grid.get("ref_h", 720))
        self.rows, self.flip = int(grid.get("rows", 20)), bool(grid.get("flip", False))
        self.offset = float(grid.get("offset_px", 0.0))   # ref px, 카메라 밀림을 더함
        self.vision, self.cfg, self.name = vision, cfg, name
        # 높은 물체가 화면에서 밀리는 쪽(+1 오른쪽, -1 왼쪽, 0 모름): 착지 스프레더 → 컨테이너 dx(vision_map sp_to_ground)의 반대 부호.
        # 12/10 216·236 오른쪽, 226·246 왼쪽(236은 헤드가 빈 샤시보다 오른쪽 끝이 +29px로 같은 쪽)
        dxs = [float(g["dx"]) for ln in (getattr(vision, "lanes", None) or []) for g in (ln.get("sp_to_ground") or {}).values()
               if isinstance(g, dict) and g.get("dx") is not None]
        dx = float(np.median(dxs)) if dxs else 0.0
        self.lean = -1 if dx > 10 else (1 if dx < -10 else 0)
        self.W = self.H = None
        self.sx = self.sy = 1.0
        self.phase, self.op = "idle", None
        self.op_src = None                     # 작업 종류를 정한 근거: "grab"(짐 집은 스프레더, 작업별 켜는 시점) / "guess"(지금 규칙)
        self.lane_since = self.lost = self.approach_t = None
        self.empty_t, self.pres = {}, {}       # 차선 id → 빈 샤시를 마지막으로 본 시각 / (t, 착지 자리에 선 컨테이너 있음) 3초
        self.trk = defaultdict(deque)          # 추적 번호 → (t, cx, cy, 상자) 2초
        self.moving, self.seen = {}, {}        # 추적 번호 → (달린 시각, 1초 가운데 상자, 방향) / (본 시각, 상자, 클래스 이름)
        self.hpath = {}                        # 헤드 추적 번호 → [처음 y, 마지막 y, 마지막 상자, 마지막 시각, 마지막 속도 px/초]
        self.head_mem = None                   # (시각, 상자, 진행 방향): 이번 작업 YT의 멈춘 채 실제로 본 헤드
        self.head_gone = 0.0                   # 기억 자리에서 출발해 나간 헤드를 마지막으로 본 시각: 그보다 먼저 본 헤드로는 기억을 다시 안 세움
        self.votes = deque(maxlen=20)          # 작업 칸을 달린 YT 방향(+1 아래, -1 위)
        self.fh = deque()                      # (t, F) 1초
        self.view = None
        self.plc_logged = None                 # PLC 방식 위험구역 로그를 마지막으로 남긴 (켬, 구역 칸, 하차 칸)
        self.drift_t, self.drift_hits = None, []
        self.ytlog, self.yt_last = {}, {}      # (grid_op_from_yt) 차선 id → (t, 실은 것 "LOAD"/"DISCHARGE") 기록 / YT를 마지막으로 본 시각
        self.half_t = {}                       # (grid_op_from_yt) 차선 id → 반 샤시(YT_CHASSIS_HALF, 20ft 하나 더 실을 자리)를 마지막으로 본 시각
        self.flow = None                       # 양하작업 [차선 id, 시작 시각]
        self.sure_t = -1e9                     # 양하작업을 켠 스프레더가 진짜로 확인된 마지막 시각(아래 zones wait)
        self.fwd = {}                          # 추적 번호 → (상자, 방향): 앞으로 달리는 YT(양하작업 해제)
        # (grid_entry_state) 차선 id → 차량진입 상태 / 추적 번호 → 처음·마지막 상자·2초 기록 / (차선, 클래스 이름) → 가운데 기록(섬)
        self.entry, self.etrk, self.estill = {}, {}, {}
        self.t_start = self.wl = None          # 처음 판정 시각 / 마지막 작업 차선(스프레더가 고른 차선)
        self.flow_note = None                  # 마지막 양하작업 해제 (시각, 까닭) 화면 표시
        # (grid_entry_state) 이 차선 작업에서 들기 상자를 봄 / 착지를 봄 / 착지 뒤 빈 스프레더를 처음 본 시각 / 내려놓은 차선(떠날 때까지 구역 끔)
        self.grab_seen, self.flow_land, self.empty_since, self.put_lane, self.put_prev = False, False, None, None, None
        self.job_done = False                  # (grid_entry_state) 내려놓아 작업이 끝남: 다음 들기 상자·차량진입이 바뀔 때까지 선 YT 차로 안 그림
        self.grab_high, self.low_empty = None, None   # (flow_start_high_s) 지금 든 짐을 높은 곳·차선 밖·나타날 때부터 들고 있었음 / 빈 스프레더를 마지막으로 본 시각
        # (vision_release_on_empty) 이번 양하작업에 착지를 봄 / 그 뒤 빈 스프레더를 처음 본 시각 / 스프레더가 안 보이기 시작한 시각 / 그 해제 뒤 새 들기 상자를 기다리는 (차선, 차량진입 켠 시각)
        self.rel_land, self.rel_empty, self.rel_gone, self.rel_block = False, None, None, None
        self.plc_F = None                      # PLC 방식 이번 프레임 F(격자 차선 키의 _lane_land 높이)
        self.plc_wc = {}                       # PLC 방식 차선 키 → 마지막으로 정한 작업 칸 열(방식이 바뀔 때만 지움: YT가 가려져도, 다음 YT가 아직 안 보여도 그 열 유지)

    # ---------- 격자 ----------
    def _scale(self, frame_size):
        if frame_size and (float(frame_size[0]), float(frame_size[1])) != (self.W, self.H):
            self.W, self.H = float(frame_size[0]), float(frame_size[1])
            self.sx, self.sy = self.W / self.ref_w, self.H / self.ref_h

    def _bx(self, b, y):
        """선 b의 x(ref px, 카메라 밀림을 더함). y는 ref px(숫자나 배열)."""
        d = y - self.ref_h / 2
        return b["x"] + self.offset + b["slope"] * d + b["curve"] * d * d

    def X(self, i, y):
        return self.sx * self._bx(self.bounds[i], y / self.sy)

    def rh(self):
        return self.H / self.rows

    def column_ys(self):
        return [r * self.rh() for r in range(self.rows)] + [self.H] if any(b["curve"] for b in self.bounds) else [0.0, self.H]

    def hds_band(self, c0, c1):
        """작업 차선(c0~c1열) 좌우에 보이는 격자 한 칸씩. 격자 끝에서 반대편으로 늘리지 않습니다."""
        left = max((i for i in self.visible_cols if i < c0), default=0)
        right = min((i for i in self.visible_cols if i > c1 + 1), default=self.ncols)
        return [(y, self.X(left, y), self.X(right, y)) for y in self.column_ys()]

    def cols_of(self, box):
        yc = (box[1] + box[3]) / 2.0
        hit = [i for i in range(self.ncols) if min(box[2], self.X(i + 1, yc)) - max(box[0], self.X(i, yc))
               >= (self.X(i + 1, yc) - self.X(i, yc)) / 3.0]
        return (min(hit), max(hit)) if hit else None

    def rows_of(self, box):
        rh = self.rh()
        hit = [r for r in range(self.rows) if min(box[3], (r + 1) * rh) - max(box[1], r * rh) >= rh / 3.0]
        return (min(hit), max(hit)) if hit else None

    def quad(self, c0, c1, r0, r1):
        y0, y1 = r0 * self.rh(), (r1 + 1) * self.rh()
        return [(self.X(c0, y0), y0), (self.X(c1 + 1, y0), y0), (self.X(c1 + 1, y1), y1), (self.X(c0, y1), y1)]

    def label(self, i):
        return self.ncols - 1 - i if self.flip else i

    def lane_dir(self):
        v = sum(self.votes)
        return (1 if v > 0 else -1) if abs(v) >= 2 else (int(self.cfg.get("lane_dir") or 0) or None)

    def work_dir(self, lid=None):
        """하차 구역이 쓸 진행 방향(+1 화면 아래가 앞, -1 위): 차선 lid(없으면 양하작업 차선, 그것도 없으면 마지막 작업 차선)에 차량진입이 켜져 방향이
        정해졌으면 그 방향(grid_entry_state, 그 YT가 들어온 화면 끝의 반대쪽이 앞), 아니면 lane_dir()(달린 YT 투표·설정값).
        투표·설정값만 쓰면 재시작 직후나 차선을 평소와 반대로 쓰는 작업에서 반대쪽 끝 헤드를 기억함(12/10 236 21:34, 12/16 사용자)."""
        if self.cfg.get("grid_op_from_yt") and self.cfg.get("grid_entry_state"):
            e = self.entry.get(lid if lid is not None else (self.flow[0] if self.flow is not None else self.wl)) or {}
            if e.get("on") and e.get("dir"):
                return e["dir"]
        return self.lane_dir()

    def _lane_land(self, lane_id=None):
        if isinstance(lane_id, str):
            # PLC 방식 차선 키 = 격자 차선 열 "c0-c1"(영상 지도 차선과 무관, 12/13 밤 사용자): 그 차선을 PLC F 행 높이로 덮는 상자
            (c0, c1), F = map(int, lane_id.split("-")), self.plc_F
            ym = (F[1] + F[3]) / 2.0
            return [self.X(c0, ym), F[1], self.X(c1 + 1, ym), F[3]]
        lanes = self.vision.lanes
        ln = next((x for x in lanes if x["id"] == lane_id), lanes[0] if lanes else None)
        return None if ln is None else (ln["landing"].get("40") or next(iter(ln["landing"].values())))

    def _band(self, box):
        """상자 가운데가 든 차선 id(x_band를 양쪽으로 폭 절반씩 넓힌 띠. VisionCraneState 샤시 기억과 같고, 헤드 기억은 넓히기 전 띠와 겹침도 따짐). 없으면 None."""
        cx = (box[0] + box[2]) / 2.0
        return next((ln["id"] for ln in self.vision.lanes if ln["x_band"][0] - 0.5 * (ln["x_band"][1] - ln["x_band"][0]) <= cx
                     <= ln["x_band"][1] + 0.5 * (ln["x_band"][1] - ln["x_band"][0])), None)

    def _foot(self, box):
        """바닥 발자국 점(가운데 x, 헤드 쪽 끝 y: plc_drop head_end가 top이면 위 끝, 아니면 아래 끝)."""
        return (box[0] + box[2]) / 2.0, box[1] if (self.cfg.get("plc_drop") or {}).get("head_end") == "top" else box[3]

    def _plc_work_cols(self, key):
        """PLC 방식 작업 칸 열(12/22 현장 요청: 작업 차선 2칸만. 12/13 밤~12/22는 "위험 차선은 좌우 2칸 더해 4칸"): 차선 key("c0-c1")의
        차량진입 YT(샤시, 없으면 헤드, 여럿이면 큰 상자)가 선 점선 한 칸(_lane_cell: 밀리지 않는 쪽 끝 기준, 그 차선 안으로 맞춤. YT를 못 봤을
        때의 _work_lane_cols와 같은 칸) ± grid_work_lane_pad_cols(기본 0. 1 이상이면 차선 밖이어도 더하고, 격자 끝이면 안쪽으로 밀어 폭 유지.
        설정 None은 여기서 0으로 본다(YT를 못 봤을 때 길은 차선 전체, 영상 길은 착지 상자가 걸친 열)). 12/22 전에는 상자 가운데 x(_foot)가 든 칸이라, 226 왼쪽 자리에서 왼쪽으로 기운 실린 컨테이너 상자가 옆 칸(0~1열)을 골라
        헤드만 보일 때(2~3열)와 오갔음. 그 YT가 지금 안 보이면 그 차선에서 마지막으로 정한 열(없으면 None)."""
        ks = [k for k in self.etrk.values() if k["lane"] == key]
        ks = [k for k in ks if k["kind"] == "chassis"] or ks
        if not ks:
            return self.plc_wc.get(key)
        c = self._lane_cell(max((k["box"] for k in ks), key=_yt_box_area), tuple(map(int, key.split("-"))))
        pad = int(self.cfg.get("grid_work_lane_pad_cols", 0) or 0)
        w = min(self.split + 2 * pad, self.ncols)
        c0 = min(max(0, c - pad), self.ncols - w)   # 옆 열이 격자 밖이면 안쪽으로 밀어 폭 유지(pad 0이면 늘 점선 한 칸)
        self.plc_wc[key] = (c0, c0 + w - 1)
        return self.plc_wc[key]

    def _band_plc(self, box):
        """PLC 방식의 _band(12/13 밤 사용자 "차선 그리드가 기울어져 있어 반듯한 상자로 하면 안 맞음"): 바닥 발자국 점(가운데 x, 헤드 쪽 끝 y,
        plc_drop head_end가 top이면 위 끝)이 그 y에서 기울어진 격자선 X(i, y)로 든 격자 차선(vision_grid lanes, 없으면 점선 한 칸)의
        열 "c0-c1" = PLC 방식 차선 키(영상 지도와 무관, _lane_land가 받음). 없으면 None. 영상 방식은 _band 그대로."""
        fx, fy = self._foot(box)
        spans = self.lanes or self.lane_cells
        gl = next(((a * self.split, e * self.split - 1) for a, e in spans
                   if self.X(a * self.split, fy) <= fx <= self.X(e * self.split, fy)), None)
        return gl and f"{gl[0]}-{gl[1]}"

    def _yt_log(self, t, objects, hang, band=None):
        """(grid_op_from_yt) 차선 띠마다 YT(헤드·빈·반 샤시·매달리지 않은 컨테이너)를 본 시각과 실은 것을 기록: 띠 안(또는 띠 안 헤드와
        묶인, _yt_groups) 컨테이너가 있으면 LOAD, 아니면 빈·반 샤시가 있으면 DISCHARGE. 헤드만 보인 프레임은 본 시각만 남김."""
        cfg = self.cfg
        heads, empty, conts = set(cfg["head_classes"]), set(cfg["empty_chassis_classes"]), set(cfg["container_classes"])
        if TOPDOWN_HAS_GRAB or self.vision.grab_model:
            # 컨테이너 집은 스프레더 종류를 내는 모델이면 빈 SPREADER와 겹친 컨테이너는 IoU 0.4 넘게 포개질 때만 매달린 것(들기를 SPREADER로
            # 잘못 잡음), 아니면 YT에 실린 것(1-2 12/12 05:16 오탐: 떠 있는 빈 스프레더 아래 YT의 20ft 둘이 매달린 것으로 빠져 실은 것을
            # 몰라 지금 규칙으로 켬, 그때 IoU 0.27 이하). GRAB_* 상자와 겹친 컨테이너는 그대로 매달린 것
            sps = [(o.box, o.name in TOPDOWN_GRAB) for o in objects if o.name in yt_spreader_names(cfg)]
            hang = lambda b: any(_yt_intersection(b, sp) / max(_yt_box_area(b), 1e-6) >= 0.3 and (g or calculate_iou(b, sp) >= 0.4)
                                 for sp, g in sps)
        yts = {int(o.tid): o for o in objects if o.name in heads | empty or (o.name in conts and not hang(o.box))}
        lanes = {}
        groups = self._yt_groups({k: (o.name in heads, list(o.box)) for k, o in yts.items()})
        for k, o in yts.items():
            lanes.setdefault((band or self._band)(o.box), []).extend([o.name] + [yts[x].name for x in groups.get(k, [])])
        lanes.pop(None, None)
        for lid, names in lanes.items():
            self.yt_last[lid] = t
            if "YT_CHASSIS_HALF" in names:
                self.half_t[lid] = t
            kind = "LOAD" if conts & set(names) else ("DISCHARGE" if empty & set(names) else None)
            q = self.ytlog.setdefault(lid, deque())
            if kind:
                q.append((t, kind))
            while q and q[-1][0] - q[0][0] > 5.0:
                q.popleft()

    def _cargo(self, lane_id, t):
        """차선 YT가 실은 것: 마지막 관측 앞 5초 관측의 70% 넘는 쪽("LOAD"/"DISCHARGE"), 섞였거나 YT_LANE_ACTIVE_SEC 넘게 못 봤으면 None."""
        q = self.ytlog.get(lane_id)
        if not q or t - q[-1][0] > YT_LANE_ACTIVE_SEC:
            return None
        load = sum(k == "LOAD" for _, k in q) / len(q)
        return "LOAD" if load > 0.7 else ("DISCHARGE" if load < 0.3 else None)

    def _flow_end(self, t, why):
        """양하작업 해제: 그 차선 헤드·샤시 기억(격자 head_mem, VisionCraneState heads·bases)과 헤드압착 셈을 지움."""
        lid = self.flow[0]
        logger.info(f"[YT GRID] {self.name} 양하작업 해제: 차선 {lid}, 작업 구분 양하, 근거({why})")
        self.flow, self.fwd, self.head_mem, self.head_gone = None, {}, None, t
        self.vision.heads.pop(lid, None)
        self.vision.bases.pop(lid, None)
        self.vision.hit_since = None

    def _carried(self, t, lane, s, grab):
        """(flow_start_high_s) 지금 든 짐을 높은 곳(s가 기준 이상)·차선 밖에서부터, 또는 나타날 때부터 들고 있었는지."""
        if grab is False:
            self.low_empty = t
        if grab is not True:
            self.grab_high = None
        elif self.grab_high is None:
            self.grab_high = self.low_empty is None or t - self.low_empty > 2.0
        if grab is True and (lane is None or s is None or s >= float(self.cfg["flow_start_high_s"])):
            self.grab_high = True
        return bool(self.grab_high)

    def _put_down(self, t, lane, state, grab):
        """(grid_entry_state) 내려놓음: 작업 차선에서 들기 상자(grab True)를 보고 착지(LANDED)한 뒤 빈 스프레더(grab False)가
        flow_end_empty_sec 이어짐. 들기 상자를 다시 보거나 짐 상태를 모르면(9클래스) 처음부터 셈. 착지 전 SPREADER 깜빡임은 안 셈.
        스프레더가 차선을 벗어나면 기록을 지움."""
        if lane is None:
            self.grab_seen, self.flow_land, self.empty_since, self.put_prev = False, False, None, None
            return False
        sec = float(self.cfg.get("flow_end_empty_sec", 1.0) or 0)
        # 착지는 들기 상자를 본 뒤 내려앉은 때만(빈 스프레더로 내려와 착지한 뒤 집어 드는 선적은 안 셈)
        self.flow_land = self.flow_land or (state == "LANDED" and self.put_prev != "LANDED" and self.grab_seen)
        self.put_prev, self.grab_seen = state, self.grab_seen or grab is True
        if grab is not False or not self.flow_land or state not in ("LANDED", "AFTER_DISCHARGE", "EMPTY_HOVER"):
            self.empty_since = None
            return False
        self.empty_since = t if self.empty_since is None else self.empty_since
        if sec <= 0 or t - self.empty_since < sec:
            return False
        self.grab_seen = self.flow_land = False
        return True

    def _entry_set(self, lid, on, t, why, note=None, d=None, head_ok=True, boot=False):
        """(grid_entry_state) 차선 lid 차량진입을 켜거나 끔(켤 때 그 차량진입의 진행 방향 d). 끌 때 그 차선 양하작업도 해제."""
        e = self.entry[lid]
        logger.info(f"[YT GRID] {self.name} 차량진입 {'켜짐' if on else '꺼짐'}: 차선 {lid}, 근거({why})"
                    + (f", 진행 방향 {'아래' if d > 0 else '위'}" if on and d else ""))
        e.update(on=on, dir=d if on else None, head_ok=head_ok, exit={}, back={}, cargo=None, again=None, boot=boot)
        self.job_done = False   # 차량이 바뀜
        if on:
            e.update(t_on=t, stood=e["stopped"])
            # 앞 YT의 관측으로 새 차량진입의 작업 구분이 고정되지 않게 비움(216 12/19 23:42: 빈 샤시 YT가 나간 4초 뒤 실은 YT가 들어옴).
            # 앱 시작 직후 이미 선 YT(boot)는 안 비움: 스프레더에 가린 채 켜지면 작업 뒤 모습으로 고정됨(236 12/21 21:15). 이때 기록은 그 YT
            # 것만이 아니라 시작 뒤 그 차선 띠의 모든 관측. 설정을 다시 읽어 판정기를 새로 만든 뒤 30초(entry_lost_sec)도 이 길
            if not boot:
                self.ytlog.pop(lid, None)
        else:
            e.update(stopped=False, stood=False)
            if self.flow is not None and self.flow[0] == lid:
                self.flow_note = (t, note or "ENTRY OFF")
                self._flow_end(t, f"차량진입 꺼짐: {why}")

    def _forget(self, lid, t):
        """차선 lid의 헤드 기억(격자 head_mem, VisionCraneState heads·bases)을 지움(다음 YT·나감). head_mem은 하나뿐이라 옆 차선 것이면 남김."""
        if self.head_mem is None or (self._band_plc if isinstance(lid, str) else self._band)(self.head_mem[1]) in (lid, None):
            self.head_mem, self.head_gone = None, t
        self.vision.heads.pop(lid, None)
        self.vision.bases.pop(lid, None)

    def reset_job(self, t, why):
        """PLC↔영상 방식이 바뀜(12/13 사용자): 지난 방식의 양하작업·내려놓음·단계·헤드 기억과 영상 크레인 상태를 비움. 차량진입은
        두 방식에서 늘 갱신해 그대로 두고, 그 안의 양하작업 해제 뒤 기다림(again)만 지움. 차선 지도(카메라 밀림 반영)·짐 상태 모델·창 횟수는 남김."""
        logger.info(f"[YT GRID] {self.name} 판정 방식 바뀜({why}): 양하작업·내려놓음·단계·헤드 기억·영상 크레인 상태 비움")
        self.flow, self.fwd, self.head_mem, self.head_gone = None, {}, None, t
        self.grab_seen, self.flow_land, self.empty_since, self.put_lane, self.put_prev = False, False, None, None, None
        self.job_done = False
        self.grab_high, self.low_empty = None, None
        self.phase, self.op, self.op_src = "idle", None, None
        self.lane_since = self.lost = self.approach_t = self.wl = None
        self.fh.clear()
        self.plc_wc = {}
        for e in self.entry.values():
            e["again"] = None
        v = self.vision
        keep = (v.lanes, v.fixed, v.parking, v.grab_model, v.carry)
        v.__init__({}, v.cfg, v.name)
        v.lanes, v.fixed, v.parking, v.grab_model, v.carry = keep

    def _entry(self, t, objects, hang, foot=False):
        """(grid_entry_state, 12/13 사용자) 차선별 차량진입. 차선은 넓힌 띠(_band) 안이고 실제로 선 차선(_ground_lane)이 그 차선 착지 자리와
        같은 헤드·샤시·YT 위 컨테이너만 셈(옆 차선 YT 뺌). 진행 방향은 차량진입마다 정하고 그동안 고정(설정 lane_dir·투표 안 씀).
        켬: 헤드나 샤시(실은 컨테이너 포함)가 차선 위·아래 어느 쪽 화면 끝(한 행 안)에서 처음 잡혀 두 행 넘게 한 방향으로만 움직임. 들어온
        끝이 입구, 반대 끝이 출구. 헤드가 앞이면 전진이라 켜고, 샤시가 앞이고 헤드가 뒤면 후진으로 들어온 것이라 안 켬(단계 규칙). 헤드가
        안 보이면 일단 켜고 헤드가 뒤에 보이면 끔. 앱 시작 entry_lost_sec 안에 이미 선 YT도 켬(방향은 샤시 → 헤드 쪽, 모르면 처음 움직일 때).
        한 번 선 차량 뒤에 다른 헤드가 들어오면 다음 YT라 앞 차량(헤드 기억)을 정리하고 그 방향으로 다시 켬.
        끔: 헤드와 뒷부분(샤시·YT 위 컨테이너 한 덩어리, 마지막으로 보인 것)이 둘 다 출구 쪽 화면 끝(6px 안)으로 움직이다 사라짐, 또는 둘 다
        입구 쪽 끝으로 거꾸로 사라짐(후진 이탈). 차선 가운데서 사라진 것은 나감이 아님. 위치 맞추는 앞뒤는 방향을 안 바꿈. 그 밖에
        entry_max_sec 넘음, entry_lost_sec 넘게 차선에 아무것도 안 보임(가려진 끊김은 이 안에서 참음).
        섬(stopped, 양하작업을 켤 때만 봄): 헤드·샤시·컨테이너 클래스별 가운데가 entry_stop_sec 동안 entry_stop_px 안에서만 움직임(작은 앞뒤 허용)."""
        cfg, rh, H = self.cfg, self.rh(), self.H
        heads = set(cfg["head_classes"])
        names = heads | set(cfg["empty_chassis_classes"]) | set(cfg["container_classes"])
        stop_sec, lost = float(cfg.get("entry_stop_sec", 1.0)), float(cfg.get("entry_lost_sec", 30.0))
        stop_px = float(cfg.get("entry_stop_px", 30.0)) * self.sy
        self.t_start = t if self.t_start is None else self.t_start
        cy = lambda b: (b[1] + b[3]) / 2
        alive, now = set(), {}
        for o in objects:
            if o.name not in names or (o.name in cfg["container_classes"] and hang(o.box)):
                continue
            b, lid = list(o.box), self._band(o.box)
            if foot:
                lid = self._band_plc(b)
                if lid is None:
                    continue
            elif lid is None or self._ground_lane(b) != self._ground_lane(self._lane_land(lid)):
                continue
            tid, kind = int(o.tid), ("head" if o.name in heads else "chassis")
            alive.add(tid)
            k = self.etrk.setdefault(tid, {"q": deque(), "born": b, "in": False, "dirs": set()})
            k.update(box=b, lane=lid, kind=kind)
            k["q"].append((t, (b[0] + b[2]) / 2, cy(b), b))
            while t - k["q"][0][0] > 2.0:
                k["q"].popleft()
            d = self._rigid_dir(k["q"], rh)
            k["dirs"] |= {d} - {0}
            now.setdefault(lid, []).append((tid, k))
            e = self.entry.setdefault(lid, {"on": False, "t_on": None, "dir": None, "head_ok": True, "seen": t, "exit": {}, "back": {},
                                            "cargo": None, "stopped": False, "stood": False, "again": None})
            e["seen"] = t
            q = self.estill.setdefault((lid, o.name), deque())
            q.append((t, (b[0] + b[2]) / 2, cy(b)))
            while t - q[0][0] > stop_sec + 0.5:
                q.popleft()
        for lid, ks in now.items():
            e = self.entry[lid]
            hs = [cy(k["box"]) for _, k in ks if k["kind"] == "head"]
            cs = [cy(k["box"]) for _, k in ks if k["kind"] == "chassis"]
            # 헤드가 앞(진행 방향 d 쪽)이면 1, 샤시가 앞이면 -1, 둘 중 하나가 안 보이면 0
            front = lambda d: 0 if not (hs and cs) else (1 if (max(hs) if d > 0 else -min(hs)) > (max(cs) if d > 0 else -min(cs)) else -1)
            for tid, k in ks:
                b0, moved = k["born"], cy(k["box"]) - cy(k["born"])
                d = 1 if b0[1] <= rh else (-1 if b0[3] >= H - rh else 0)   # 위 끝에서 잡히면 아래로, 아래 끝이면 위로 들어옴
                if k["in"] or not d or k["dirs"] != {d} or moved * d < 2 * rh:
                    continue
                k["in"] = True
                f = front(d)
                if f < 0:
                    logger.info(f"[YT GRID] {self.name} 차선 {lid} {k['kind']} {tid}: 후진으로 들어옴(샤시가 앞) → 차량진입 안 켬")
                    continue
                if not e["on"]:
                    self._entry_set(lid, True, t, f"{k['kind']} {tid} {'위' if d > 0 else '아래'} 끝에서 들어옴", d=d, head_ok=f > 0 or bool(hs))
                elif k["kind"] == "head" and e["stood"]:
                    self._entry_set(lid, False, t, f"다음 YT 헤드 {tid}가 들어옴")
                    self._forget(lid, t)
                    self._entry_set(lid, True, t, f"다음 YT 헤드 {tid}가 {'위' if d > 0 else '아래'} 끝에서 들어옴", d=d)
            if e["on"] and e["dir"] and not e["head_ok"] and hs and cs:
                # 샤시만 보고 켠 차량진입에 헤드가 보임: 헤드가 뒤면 후진으로 들어온 것
                if front(e["dir"]) < 0:
                    self._entry_set(lid, False, t, "후진으로 들어옴(헤드가 뒤에 보임)")
                else:
                    e["head_ok"] = True
            if e["on"] and e["dir"] is None:
                # 시작 직후 선 YT: 샤시 → 헤드 쪽이 앞, 모르면 처음 두 행 넘게 한 방향으로 움직인 쪽
                if hs and cs:
                    e["dir"] = 1 if max(hs) > max(cs) else -1
                else:
                    e["dir"] = next((min(k["dirs"]) for _, k in ks if len(k["dirs"]) == 1 and
                                     abs(cy(k["box"]) - cy(k["born"])) >= 2 * rh), None)
        left = {(k["lane"], k["kind"]) for x, k in self.etrk.items() if x in alive}
        for tid in [x for x in self.etrk if x not in alive]:
            k = self.etrk.pop(tid)
            e, b = self.entry.get(k["lane"]), k["box"]
            if not (e and e["on"] and e["dir"]) or (k["lane"], k["kind"]) in left:
                continue   # 뒷부분(샤시·YT 위 컨테이너 한 덩어리)은 마지막으로 보인 것이 나가야 함: 양하 뒤 컨테이너가 샤시를 덮어 샤시는 중간에서 끊김
            q0 = next(x for x in k["q"] if k["q"][-1][0] - x[0] <= 1.0)
            for s, store, where in ((e["dir"], "exit", "출구 쪽 화면 끝으로 나감"), (-e["dir"], "back", "입구 쪽 화면 끝으로 후진해 나감")):
                # s 쪽 화면 끝에 닿아 사라졌고 사라지기 전 1초 동안 뒤 끝(화면 끝에 안 잘린 끝)이 반 행 넘게 s 쪽으로 움직임(서 있다 출발해 바로
                # 나가는 헤드는 2초 통째 달림(_rigid_dir)을 못 채움)
                end = 1 if s > 0 else 3
                if ((b[3] >= H - 6) if s > 0 else (b[1] <= 6)) and (b[end] - q0[3][end]) * s >= rh / 2:
                    e[store][k["kind"]] = t
                    if store == "exit" and k["kind"] == "head":
                        e["exit_head"] = b
                    logger.info(f"[YT GRID] {self.name} 차선 {k['lane']} {k['kind']} {tid} {where}")
                    if len(e["exit"]) == 2:
                        self._entry_set(k["lane"], False, t, "헤드·뒷부분(샤시·YT 위 컨테이너) 둘 다 출구 쪽 화면 끝으로 나감")
                        self._forget(k["lane"], t)
                    elif store == "exit" and k["kind"] == "chassis" and (k["lane"], "head") not in left:
                        # 뒷부분이 출구로 나갔고 헤드가 안 보임: 헤드는 서 있을 때부터 화면 밖이라 나감 기록이 없음(12/18, 216 12/16 13:18:15
                        # 짐 실은 YT가 떠난 뒤 30초(entry_lost_sec) 동안 빈 차선에 작업구역이 남아 울림)
                        self._entry_set(k["lane"], False, t, "뒷부분(샤시·YT 위 컨테이너)이 출구 쪽 화면 끝으로 나감(이번 프레임에 헤드 안 보임)")
                        self._forget(k["lane"], t)
                    elif len(e["back"]) == 2:
                        self._entry_set(k["lane"], False, t, "후진 이탈: 헤드·뒷부분 둘 다 입구 쪽 화면 끝으로 나감")
                        self._forget(k["lane"], t)
                    break
        for lid, e in self.entry.items():
            # 섬: 클래스별 기록이 entry_stop_sec를 채운 것 중 하나라도 가운데 움직임이 stop_px 안이면 섬, 채운 것이 다 벗어나면 안 섬,
            # 채운 것이 없으면(가려짐·새로 보임) 그대로
            full = [[x for x in q if q[-1][0] - x[0] <= stop_sec] for (l, _), q in self.estill.items()
                    if l == lid and q and t - q[-1][0] <= 0.5 and q[-1][0] - q[0][0] >= stop_sec - 1e-6]
            if full:
                e["stopped"] = any(max(x[1] for x in w) - min(x[1] for x in w) <= stop_px and
                                   max(x[2] for x in w) - min(x[2] for x in w) <= stop_px for w in full)
                e["stood"] = e["stood"] or e["stopped"]
            if not e["on"]:
                if e["t_on"] is None and e["stopped"] and t - self.t_start <= lost:
                    self._entry_set(lid, True, t, f"앱 시작 직후 이미 선 YT({stop_sec:g}초)", boot=True)
            elif t - e["t_on"] > float(cfg.get("entry_max_sec", 600.0)):
                self._entry_set(lid, False, t, f"최대 유지 {float(cfg.get('entry_max_sec', 600.0)):g}초 넘음")
            elif t - e["seen"] > lost:
                self._entry_set(lid, False, t, f"{lost:g}초 넘게 차선에 YT 안 보임")
        self.vision.nohead = {lid: e["dir"] for lid, e in self.entry.items() if e["on"] and e["dir"] and "head" in e["exit"]}
        # 들어온 방향을 모르면 최근 YT들의 방향과 설정값 양쪽 끝을 다 봄(그 방향들이 반대여도 216 12/09 14:25 시험을 안 놓치게)
        known = {lid: {e["dir"]} for lid, e in self.entry.items() if e["on"] and e["dir"]}
        self.vision.dirs = {ln["id"]: known.get(ln["id"]) or {self.lane_dir() or 0, int(cfg.get("lane_dir") or 0)} - {0} for ln in self.vision.lanes}

    # ---------- 판정 ----------
    def update(self, t, drop, objects, frame_size, plc_cargo=False):
        """영상 크레인 상태 drop을 받아 켜는 시점(drop open·hds_open)을 바꾸고 칸 구역(view)을 정합니다.
        plc_cargo가 False가 아니면 PLC 상태 흐름(YTDischargeMonitor._plc_state): 실은 것은 이 값("LOAD"/"DISCHARGE"/None)으로,
        차량진입은 바닥 발자국으로(_entry foot)."""
        self._scale(frame_size)
        if self.W is None:
            return
        cfg = self.cfg
        vs = drop.get("vision") or {}
        state, lane = vs.get("state") or "UNKNOWN", vs.get("lane")
        cont_names = set(cfg["container_classes"])
        sps = [o.box for o in objects if o.name in yt_spreader_names(cfg)]
        hang = lambda b: any(_yt_intersection(b, sp) / max(_yt_box_area(b), 1e-6) >= 0.3 for sp in sps)
        for ln in self.vision.lanes:
            land = ln["landing"].get("40") or next(iter(ln["landing"].values()))
            w, h = land[2] - land[0], land[3] - land[1]
            L = [land[0] - 0.2 * w, land[1] - 0.1 * h, land[2] + 0.2 * w, land[3] + 0.1 * h]
            has = False
            for o in objects:
                if _yt_intersection(o.box, L) / max(_yt_box_area(o.box), 1e-6) < 0.5:
                    continue
                if o.name in cont_names and not hang(o.box):
                    has = True
                elif o.name == "YT_CHASSIS_EMPTY":
                    self.empty_t[ln["id"]] = t
            q = self.pres.setdefault(ln["id"], deque())
            q.append((t, has))
            while q and t - q[0][0] > 3.0:
                q.popleft()
        on = bool(cfg.get("grid_op_from_yt"))
        ent = on and bool(cfg.get("grid_entry_state"))
        if on:
            self._yt_log(t, objects, hang, self._band_plc if plc_cargo is not False else None)
        if ent:
            self.wl = lane if lane is not None else self.wl
            self._entry(t, objects, hang, foot=plc_cargo is not False)
        # 단계
        if lane is None or state == "UNKNOWN":
            self.lane_since = None
            self.lost = self.lost if self.lost is not None else t
            if (self.phase in ("approach", "rise") and t - self.lost > 1.5) or (self.phase == "landed" and t - self.lost > 5.0):
                if self.phase == "rise":
                    # 작업이 끝남(짐 들고·놓고 올라가 떠남): 이번 작업 YT 헤드 기억도 끝내고 그 뒤에 다시 본 헤드로만 새로 기억.
                    # 떠나는 YT 헤드가 안 잡히면 지움 분기를 못 타 다음 작업 다가옴에 빈 차선 하차 구역(12/12 4-2 04:38·04:45)
                    if self.head_mem is not None:
                        logger.info(f"[YT GRID] {self.name} 하차 구역 헤드 기억 지움: 작업이 끝남")
                    self.head_mem, self.head_gone = None, t
                self._set_phase("idle", "스프레더가 작업 차선에서 안 잡힘")
        else:
            self.lost = None
            self.lane_since = self.lane_since if self.lane_since is not None else t
        if self.phase == "idle" and self.lane_since is not None and state not in ("LANDED",) + self.RISE \
                and t - self.lane_since >= 0.5 and vs.get("approach", True):
            # 선적은 증거가 셀 때만(앞 3초의 70% 넘게 착지 자리에 컨테이너가 서 있고 5초 안 빈 샤시 없음), 빈 샤시를 봤으면 양하, 아니면 모름
            q, et = self.pres.get(lane) or [], self.empty_t.get(lane)
            ratio = sum(h for _, h in q) / len(q) if q else 0.0
            self.approach_t = t
            self.op = "LOAD" if ratio >= 0.7 and (et is None or t - et > 5.0) else \
                ("DISCHARGE" if et is not None and t - et <= 30.0 else "UNKNOWN")
            self.op_src = "guess"
            self._grab_op(vs.get("grab"), ratio)
            self._set_phase("approach", f"스프레더가 작업 차선 {lane}에 잡힘(상태 {state}, 작업 {self.op}, 근거 {self.op_src})")
        elif self.phase == "approach":
            q = self.pres.get(lane) or []
            self._grab_op(vs.get("grab"), sum(h for _, h in q) / len(q) if q else 0.0)
        if self.phase in ("approach", "landed") and self.op == "LOAD" and (self.empty_t.get(lane) or 0) > (self.approach_t or 0):
            self.op = "DISCHARGE"   # 다가오는 중에 빈 샤시를 보면 양하
        if self.phase in ("approach", "rise", "idle") and state == "LANDED" and lane is not None:
            self.op = self.op or "UNKNOWN"
            self._set_phase("landed", "착지(s ≈ 1, 2초 정지)")
        elif self.phase == "landed" and (state in self.RISE or state in ("HIGH", "CARRY_HIGH")):
            if vs.get("grab") is not None and self.op_src != "grab" and state in self.RISE:
                self.op, self.op_src = ("LOAD" if state == "LOAD_LIFT" else "DISCHARGE"), "grab"   # 올라갈 때 짐 상태로 확정
            self._set_phase("rise", f"스프레더가 올라가기 시작({state}, 작업 {self.op})")
        elif self.phase == "rise" and state in self.DESC:
            self._set_phase("approach", "조금 들었다 다시 내림")
        eff = ("LOAD_LIFT" if self.op == "LOAD" else "AFTER_DISCHARGE") if state in self.RISE else state
        if self.op_src == "grab" and self.op == "DISCHARGE":
            # 작업별 켜는 시점(12/10 사용자 결정, 12/09 처음 결정): 양하는 다가옴·내려옴·착지 동안 HDS + 헤드압착, 빈 스프레더가 올라가면 끔
            head_on = hds_on = self.phase in ("approach", "landed")
        elif self.op_src == "grab" and self.op == "LOAD":
            # 선적은 빈 스프레더가 내려올 때 헤드압착, 착지 동안 끔, 짐을 들고 올라갈 때(LOAD_LIFT, s 1.3까지) HDS
            head_on = self.phase == "approach"
            hds_on = self.phase == "rise" and state == "LOAD_LIFT"
        else:
            # 짐 상태를 모름(9클래스 모델·스프레더 종류 못 봄): 양하·선적을 못 가려 HDS를 놓치지 않는 쪽으로 묶음(12/09 판독)
            unload = self.op != "LOAD"
            head_on = self.phase == "approach" or (self.phase == "landed" and unload)
            hds_on = self.phase in ("approach", "landed") or (self.phase == "rise" and state == "LOAD_LIFT" and self.op != "DISCHARGE")
        cargo = None
        if on:
            # YT 먼저 보기(12/13 사용자): 빈 샤시 YT 위로 컨테이너 든 스프레더가 내려오면(DISCHARGE_DOWN = 컨테이너 집은 스프레더이거나
            # 스프레더 상자 안 컨테이너, 9클래스도 됨) 양하작업(YT가 떠날 때까지, 실은 것 고정)
            cargo = plc_cargo if plc_cargo is not False else (self._cargo(lane, t) if lane is not None else None)
            e = self.entry.get(lane) if ent and lane is not None else None
            if e is not None and e["on"]:
                # 차량진입 동안은 처음 정해진 작업 구분을 고정: 몇 초 None이면 지금 규칙으로 돌아가 216 12/12 02:59·05:16 헤드압착이 다시 켜지고,
                # 매달린 컨테이너를 YT 위로 잘못 세면 LOAD↔DISCHARGE가 뒤집힘(20ft 들기를 빈 SPREADER로 잡으면 LOAD로 헤드압착 꺼짐, 실은
                # 컨테이너가 스프레더에 가려 빠지면 DISCHARGE로 양하작업 켜짐). 차량진입이 꺼지면 풂
                # 켤 때 기록을 비움(_entry_set). len(ytlog)는 켠 뒤 관측 수가 아니라 마지막 관측 앞 5초 창 안의 수(_yt_log): 넓힌 띠 안의 모든
                # YT를 세고(옆 차선·아직 안 나간 앞 YT 포함) 헤드만 보인 프레임은 안 셈. DISCHARGE(켜는 쪽)는 첫 판독에서 바로, LOAD(끄는 쪽)는
                # 관측 10번이 모인 뒤에만 고정하고 그 전에는 None(단계 규칙): 틀린 첫 관측 한 번으로 그 진입 내내 꺼지지 않게. 10은 재생으로 정한
                # 값이 아닌 잠정값(12/22). cargo == "DISCHARGE" or를 빼면 관측이 드문 진입에서 main보다 덜 켬. PLC 값은 바로 고정.
                # 앱 시작 직후 이미 선 YT(boot)는 예전대로 첫 판독에서 고정(246 12/20 13:29: 실림 관측 2번 뒤 들어 올려 빈 샤시만 남음)
                if e["cargo"] is None and (e.get("boot") or cargo == "DISCHARGE" or plc_cargo is not False or len(self.ytlog.get(lane) or ()) >= 10):
                    e["cargo"] = cargo
                cargo = e["cargo"]
            for lid, ee in self.entry.items():
                if ee["again"] == "wait" and lane != lid:
                    ee["again"] = "left"   # 빈 스프레더가 올라가 해제된 뒤 스프레더가 그 차선을 떠남: 새 컨테이너를 들고 오면 다시 켬
            if ent:
                if lane != self.put_lane or vs.get("grab") is True:
                    self.put_lane = None   # 내려놓은 차선을 스프레더가 떠났거나 들기 상자가 다시 옴
                put = self._put_down(t, lane, state, vs.get("grab"))
                # (vision_release_on_empty) _put_down은 차선을 못 고르면 기록을 지워, 착지 기록과 빈 스프레더 시각을 차선과 따로 셈
                if self.flow is None or plc_cargo is not False or not cfg.get("vision_release_on_empty"):
                    self.rel_land, self.rel_empty, self.rel_gone = False, None, None
                else:
                    self.rel_land = self.rel_land or (state == "LANDED" and lane == self.flow[0])
                    self.rel_empty = (t if self.rel_empty is None else self.rel_empty) if self.rel_land and vs.get("grab") is False else None
                    # 착지 뒤 스프레더가 안 보임(UNKNOWN, 들기 상자도 없음): 216은 화면을 떠난 뒤 빈 SPREADER를 1초 못 봐 위 조건을 못 탐(재생 15건).
                    # 짐 상태를 내는 모델만: 해제 뒤 다시 켜려면 새 들기 상자가 있어야 해서(9클래스는 못 냄)
                    self.rel_gone = (t if self.rel_gone is None else self.rel_gone) if self.rel_land and state == "UNKNOWN" \
                        and vs.get("grab") is not True and (self.vision.grab_model or TOPDOWN_HAS_GRAB) else None
                if vs.get("grab") is True or plc_cargo is not False:
                    self.rel_block = None   # 이 해제 뒤 새 들기 상자를 봄: 양하작업을 다시 켤 수 있음
                rel_sec, gone_sec = float(cfg.get("flow_end_empty_sec", 1.0) or 0), float(cfg.get("vision_release_gone_sec", 0.0) or 0)
                rel_e = self.rel_empty is not None and 0 < rel_sec <= t - self.rel_empty
                rel = rel_e or (self.rel_gone is not None and 0 < gone_sec <= t - self.rel_gone)
                if lane is not None and vs.get("grab") is True:
                    self.job_done = False   # 다음 컨테이너가 그 차선 위로 옴
                if put:
                    self.put_lane, self.job_done = lane, True
                    if self.flow is None:
                        logger.info(f"[YT GRID] {self.name} 내려놓음: 차선 {lane}, 양하작업 없이 켠 구역(단계 규칙)을 끔({state})")
                # 차량진입(12/13 사용자): 그 차선 차량진입 + YT 섬 + 빈 샤시(또는 빈 스프레더 해제 뒤 스프레더가 떠났다 옴) + 컨테이너 든
                # 스프레더가 그 차선 위(떠 있을 때부터, DISCHARGE_DOWN만 기다리면 시험 3장면·216 양하 HDS 6건을 놓침)
                # 컨테이너를 든 스프레더 = 상태 이름이 아니라 loaded(들기 상자이거나 3초 안 상자 안 컨테이너): 상태 머신은 s 1.08~1.3에 떠 있으면
                # 들고 있어도 EMPTY_HOVER라(든 채 떠 있는 상태 이름이 없음) 12/11 3-2 16:49 20ft 시험에서 양하작업이 한 번도 안 켜졌음
                carried = plc_cargo is not False or not float(cfg.get("flow_start_high_s") or 0) or self._carried(t, lane, vs.get("s"), vs.get("grab"))
                va = self.vision
                held = va.loaded_at is not None and t - va.loaded_at <= 3.0
                # 20ft 하나 실은 YT의 빈 반 샤시에 두 번째 20ft를 내림(16:49: TANK_20FT + YT_CHASSIS_HALF라 작업 구분이 LOAD로 고정돼 안 켜졌음).
                # 들기 상자(grab True)일 때만: 빈 스프레더도 YT 위 컨테이너가 상자 안에 들면 loaded로 보여(02:59·05:16 꼴) 그것으로는 못 가름.
                # 들어 올리고 있는(rise) 컨테이너는 빼냄(선적)이라 안 셈
                half = cargo == "LOAD" and vs.get("grab") is True and self.phase != "rise" \
                    and t - self.half_t.get(lane, -1e9) <= YT_LANE_ACTIVE_SEC
                # rel_block: 아래 vision_release_on_empty 해제 뒤 같은 차량에는 lane None("차선을 떠남")과 착지 때 남은 held로 다시 켜지 않음(재생 32/35번 바로 다시 옴)
                if self.flow is None and e is not None and e["on"] and e["stopped"] and held and self.rel_block != (lane, e["t_on"]) \
                        and state in ("CARRY_HIGH", "DISCHARGE_DOWN", "EMPTY_HOVER", "EMPTY_DOWN") and vs.get("approach", True) \
                        and (e["again"] == "left" and carried or (e["again"] is None and (cargo == "DISCHARGE" or half and carried))):
                    self.flow = [lane, t]
                    logger.info(f"[YT GRID] {self.name} 양하작업 시작: 차선 {lane}, 근거(차량진입 {t - e['t_on']:.1f}초, YT 섬, "
                                f"{'빈 스프레더 해제 뒤 다시 옴' if e['again'] else ('작업 구분 양하(빈 샤시)' if cargo == 'DISCHARGE' else '반 샤시에 20ft 더 내림')}, 컨테이너 든 스프레더 {state})")
                elif put and self.flow is not None and lane == self.flow[0]:
                    # 내려놓음: 빈 스프레더가 올라가기(AFTER_DISCHARGE) 전에 끝냄
                    self.flow_note = (t, "PUT DOWN")
                    self._flow_end(t, f"내려놓음: 착지 뒤 빈 스프레더로 {float(cfg.get('flow_end_empty_sec', 1.0)):g}초({state}, s {vs.get('s')})")
                    e["again"] = "wait"
                elif self.flow is not None and lane == self.flow[0] and state == "AFTER_DISCHARGE":
                    # 착지 뒤 빈 스프레더가 올라감(12/13 사용자 "박스 크기가 커지면 해제"). AFTER_DISCHARGE는 LANDED에서만 오므로 그 작업에
                    # 착지가 있었던 것. 같은 차량이 남아 있어도 스프레더가 차선을 떠났다 컨테이너를 들고 올 때까지 다시 안 켬
                    self.flow_note = (t, "EMPTY SPREADER UP")
                    self._flow_end(t, f"빈 스프레더 올라감({state}, s {vs.get('s')})")
                    e["again"], self.job_done = "wait", True
                elif rel:
                    # 착지 뒤 빈 스프레더가 이어지거나 스프레더가 안 보임, 차선을 못 골라도(1호기 탑 216: 화면 끝에 걸려 CARRY_HIGH) 위 AFTER_DISCHARGE 해제와 같게 풂
                    self.flow_note = (t, "EMPTY SPREADER" if rel_e else "SPREADER GONE")
                    ef = self.entry[self.flow[0]]
                    ef["again"], self.job_done, self.rel_block = "wait", True, (self.flow[0], ef["t_on"])
                    self._flow_end(t, (f"착지 뒤 빈 스프레더 {rel_sec:g}초" if rel_e else f"착지 뒤 스프레더 안 보임 {gone_sec:g}초")
                                   + f", 차선 못 골라도 해제(차선 {lane}, {state}, s {vs.get('s')})")
            elif self.flow is None and cargo == "DISCHARGE" and state == "DISCHARGE_DOWN":
                self.flow = [lane, t]
                q = self.ytlog[lane]
                logger.info(f"[YT GRID] {self.name} 양하작업 시작: 차선 {lane}, 작업 구분 양하, 근거(최근 YT 관측 {len(q)}번 중 빈 샤시 "
                            f"{sum(k == 'DISCHARGE' for _, k in q)}번, 컨테이너 든 스프레더 {state})")
            elif self.flow is not None and lane != self.flow[0] and \
                    t - self.yt_last.get(self.flow[0], -1e9) > YT_LANE_ACTIVE_SEC:
                self._flow_end(t, f"스프레더가 그 차선에 없고(차선 {lane}, {state}) {YT_LANE_ACTIVE_SEC:g}초 넘게 YT 안 보임")
            # 양하작업 동안 켬, 선적이면 끔, 빈 샤시 위에 컨테이너 집은 스프레더(grab True)가 떠 있으면 내려오기 전까지 끔(12/13 사용자). 그 밖
            # (실은 것 모름, 빈 SPREADER로 보임 = 20ft 들기를 SPREADER로 잡는 경우 포함, 9클래스)은 위 단계 규칙 그대로(놓치지 않는 쪽)
            if ent:
                # 차량진입: 양하작업 동안 켬. 선적이면 헤드압착 끄고 HDS는 컨테이너 들고 올라갈 때(rise, LOAD_LIFT = s 1.3까지)만(위 짐 상태로
                # 가른 선적과 같음, 12/13 사용자). 그 밖은 단계 규칙
                by_yt = self.flow is not None or cargo == "LOAD"
                if self.flow is not None:
                    head_on = hds_on = True
                elif self.put_lane is not None or any(x["again"] == "wait" for x in self.entry.values()):
                    head_on = hds_on = False   # 내려놓은(또는 빈 스프레더가 올라간) 뒤 스프레더가 그 차선을 떠나기 전: 같은 작업이라 단계 규칙으로 안 켬
                elif cargo == "LOAD":
                    head_on, hds_on = False, self.phase == "rise" and state == "LOAD_LIFT"
                elif plc_cargo is False and cargo is None and self.op == "UNKNOWN" and self.phase == "approach" and not held and va.surely_empty(t):
                    # 작업을 모르는데 확실히 빈 스프레더가 다가옴: 떨어질 컨테이너가 없어 양하처럼 켜지 않음(246·216 12/20 08:24~08:37).
                    # 빈 샤시를 봤거나(양하일 수 있음) 착지했거나 컨테이너를 들고 올라가면 단계 규칙대로 켬
                    hds_on = False
            else:
                by_yt = self.flow is not None or cargo == "LOAD" or (cargo == "DISCHARGE" and vs.get("grab") is True)
                if by_yt:
                    head_on = hds_on = self.flow is not None
        # PLC 상태 흐름: 양하면 예전 PLC 창(hds_lock = 잠김 + 낮음)이 켜진 동안 작업 구역 유지(착지·들고 올라감을 잠김이 풀릴 때까지, 12/13 밤
        # 사용자). 선적은 영상 규칙 그대로(착지·잠금 동안 끔, 컨테이너 들고 올라갈 때 LOAD_LIFT 동안만, 판독 226 12/12 13:31:24)
        hds_on = hds_on or (bool(vs.get("hold")) and cargo == "DISCHARGE")
        if plc_cargo is not False and ent and not (self.entry.get(lane) or {}).get("on"):
            # PLC 상태 흐름: 그 차선에 차량진입(YT)이 없으면 작업·하차 구역 안 켬(12/13 밤 사용자 판독: 226 12/12 13:17:29 YT 없는 곳 오알람)
            hds_on = False
        if plc_cargo is False and ent and cfg.get("vision_empty_no_entry_off") and lane is not None and self.flow is None \
                and not (self.entry.get(lane) or {}).get("on") and vs.get("grab") is not True and state in ("HIGH", "EMPTY_HOVER", "EMPTY_DOWN"):
            # 영상 방식: 그 차선에 차량진입 없이 빈 스프레더만 떠 있으면 단계 규칙(다가옴)으로 켠 구역을 끔(12/15 사용자 A안, 246 70초 넘게 떠 있음)
            head_on = hds_on = False
        if plc_cargo is False and ent and state == "CARRY_HIGH" and self.phase == "approach" and self.flow is None and self.yt_last \
                and not any(e["on"] for e in self.entry.values()) and t - max(self.yt_last.values()) > YT_LANE_ACTIVE_SEC:
            # 영상 방식: 어느 작업 차선에도 차량진입이 없고 YT가 한동안 안 보이면, 컨테이너를 든 스프레더가 높이 있어도 사람 구역을 안 켬(246 12/20
            # 19:48: 떠난 YT의 헤드 기억으로 빈 차선에 하차 구역이 생겨 울림). 새 YT가 보이면 차량진입이 켜지기 전이라도 켬. 높이 있을 때는 스프레더
            # 차선을 옆 차선으로 잘못 고를 수 있어(226) 차선을 안 가리고, 낮으면 아래 YT가 가려 안 보이는 것일 수 있어 그대로 둠
            hds_on = False
        drop["open"], drop["hds_open"] = head_on, hds_on
        if not head_on and drop.get("vision_hit") is not None:
            # 헤드압착은 화면에 켠 구간(HEAD CRUSH)에서만 셈: 상태 머신의 셈(HIT_COUNT)을 단계에 맞춤(12/10 발견한 어긋남)
            drop["vision_hit"] = None
            self.vision.hit_since = None
        # 작업구역
        F = drop.get("box")
        zl = self.flow[0] if self.flow is not None else lane   # 양하작업 동안은 그 차선(스프레더가 비켜도)
        if F is None and zl is not None and (self.phase in ("approach", "landed") or self.flow is not None):
            F = self._lane_land(zl)
        if F is not None:
            self.fh.append((t, list(F)))
        while self.fh and t - self.fh[0][0] > 1.0:
            self.fh.popleft()
        W_ = D_ = None
        if F is not None and zl is not None and self.fh:
            Fm = [float(np.median([f[k] for _, f in self.fh])) for k in range(4)]
            land = self._lane_land(zl)
            if isinstance(zl, str):
                # PLC 방식(차선 키가 격자 차선 열 문자열): 그 차선 YT를 아직 못 봤으면 F가 놓인 점선 한 칸(그 차선 안에서, 12/22)
                cc = self._plc_work_cols(zl) or self._work_lane_cols(Fm, tuple(map(int, zl.split("-"))))
            else:
                cc = self._work_lane_cols(land or Fm)
            W_, D_ = self._work_cells(cc, self.rows_of(Fm))
        self.vision.flow_on = self.flow is not None
        T_ = self._traffic(t, objects, hang)
        drv, src = [], None
        self._head_mem(t, [o.box for o in objects if o.name in cfg["head_classes"] and o.score >= float(cfg["vision_head_score"])]
                       if cfg.get("grid_head_mem_refresh") else ())
        if hds_on and D_:
            heads = drop.get("driver_heads") or []   # 상태 머신이 기억한 헤드(0.5점, 서 있음)
            if heads:
                src = "head"
            elif self.head_mem is not None and t - self.head_mem[0] <= 180.0:
                heads, src = [self.head_mem[1]], "head_seen"
            drv = self._drv_lane(self._driver_cells([h for h in heads if self._in_work_lane(h, D_)]), D_)
        work = self.cols_of(self._lane_land()) if self.vision.lanes else None
        self.view = {"phase": self.phase, "state": state, "eff": eff, "op": self.op, "op_src": self.op_src, "lane": lane,
                     "head_on": head_on,
                     "hds_on": hds_on, "W": W_, "D": D_, "T": T_, "DRV": drv, "DRV_SRC": src if drv else None,
                     "F": F, "work_cols": work, "lane_dir": self.lane_dir(), "offset_px": round(self.offset, 1)}
        if on:
            self.view.update(cargo=cargo, flow=("양하 진행중" if state == "DISCHARGE_DOWN" else "양하작업") if self.flow else None)
            if by_yt:
                self.view.update(op="DISCHARGE" if self.flow else cargo, op_src="yt")
        if ent:
            self.view.update(entry={lid: e["t_on"] if e["on"] else None for lid, e in self.entry.items()}, flow_end=self.flow_note)

    def update_plc(self, t, drop, heads, frame_size, objects=(), entry=True):
        """PLC 낙하 위치 방식(2-2 226, 12/10 사용자 "2번"): 켜는 시점은 PLC 창(open·hds_open) 그대로 두고 구역만 격자 칸으로 좁힙니다.
        작업 칸 = 그 차선 YT(못 봤으면 PLC F)가 선 점선 칸 기준(± grid_work_lane_pad_cols, 기본 0이면 한 칸) × F가 걸친 행(12/22), 옆 위험구역 = ± grid_side_cols·grid_side_rows(영상 방식과 같음), 하차 = heads(감시 중이고
        샤시가 F에 걸린, 헤드를 본 YT). 차 진행 차로(T)는 PLC 창이 닫혀도 구역이 생겨 범위가 넓어지므로 안 넣습니다.
        (12/13 사용자, grid_entry_state) 차선은 PLC 트롤리(plc_lane), 없으면 F(lane_cols). 차량진입은 바닥 발자국으로 갱신만 함(entry가
        거짓이면 이미 상태 흐름에서 돌림). 영상 지도 차선이 있는 PLC 차선은 이 함수 대신 상태 흐름(update + _plc_state)으로 구역을 정함."""
        self._scale(frame_size)
        cfg = self.cfg
        ent = bool(cfg.get("grid_op_from_yt")) and bool(cfg.get("grid_entry_state"))
        if ent and entry:
            # 양하작업·내려놓음은 안 돌림(PLC 창이 그 역할)
            sps = [o.box for o in objects if o.name in yt_spreader_names(cfg)]
            self._entry(t, objects, lambda b: any(_yt_intersection(b, sp) / max(_yt_box_area(b), 1e-6) >= 0.3 for sp in sps), foot=True)
        F = drop.get("box")
        lane = (self.plc_lane(drop.get("T"), F) if ent else None) or (self.lane_cols(F) if F is not None else None)
        cc = self._plc_work_cols(f"{lane[0][0]}-{lane[0][1]}") if ent and lane else None
        # 그 차선 YT를 아직 못 봤으면(cc 없음) F가 놓인 점선 한 칸(12/22 전에는 차선 전체 lane[0], 차선을 모르면 F가 걸친 열 전부)
        W_, D_ = self._work_cells(cc or self._work_lane_cols(F, lane[0] if lane else None), self.rows_of(F)) if F is not None else (None, None)
        if ent and not (lane and (self.entry.get(f"{lane[0][0]}-{lane[0][1]}") or {}).get("on")):
            # 그 격자 차선에 차량진입(YT)이 없으면 작업·하차 구역 안 켬(12/13 밤 사용자 판독: 226 12/13 08:35:25 차량 없는 곳 오알람)
            W_ = D_ = None
        drv = self._drv_lane(self._driver_cells([h for h in heads if self._in_work_lane(h, D_)]), D_) if drop["hds_open"] and D_ else []
        self._log_plc_zone(drop, F, W_, D_, drv, lane)
        self.view = {"phase": "plc", "state": "PLC", "eff": None, "op": None, "op_src": "plc", "lane": drop.get("lane"),
                     "head_on": drop["open"], "hds_on": drop["hds_open"], "W": W_, "D": D_, "T": {}, "DRV": drv,
                     "DRV_SRC": "head" if drv else None, "F": F, "work_cols": W_[:2] if W_ else None,
                     "lane_dir": self.lane_dir(), "offset_px": round(self.offset, 1)}

    def plc_lane(self, T, F):
        """(12/13 밤 사용자 "진입 차선은 PLC로") 트롤리 T가 든 plc_lanes 차선을, 그 screen(정규화 x 구간) 가운데에 가장 가까운 격자 차선
        (self.lanes)으로. lane_cols와 같은 꼴 + PLC 차선 번호. T가 어느 구간에도 없거나 차선 목록·screen이 없으면 None(lane_cols(F)로)."""
        rows = self.cfg.get("plc_lanes") or []
        row = next((r for r in rows if T is not None and r["trolley_mm"][0] <= T < r["trolley_mm"][1]), None)
        if row is None and T is not None and rows:
            # 구간 밖이면 _plc_drop처럼 snap_t 안 가장 가까운 차선 가운데(226 구간 폭 100mm라 운반 중 트롤리가 자주 벗어남)
            near = min(rows, key=lambda r: abs(T - sum(r["trolley_mm"]) / 2.0))
            snap = float((self.cfg.get("plc_drop") or {}).get("snap_t", 335))
            row = near if abs(T - sum(near["trolley_mm"]) / 2.0) <= snap else None
        if row is None or not row.get("screen") or not self.lanes:
            return None
        sc = (row["screen"][0] + row["screen"][1]) / 2.0 * self.W
        mid = lambda ab, y: (self.X(ab[0] * self.split, y) + self.X(ab[1] * self.split, y)) / 2.0
        a, b = min(self.lanes, key=lambda ab: abs(mid(ab, self.H / 2.0) - sc))
        d = (F[0] + F[2]) / 2.0 - mid((a, b), (F[1] + F[3]) / 2.0) if F is not None else 0.0
        return (a * self.split, b * self.split - 1), (a, b), round(d, 1), row["lane"]

    def lane_cols(self, F):
        """F 가운데에서 가장 가까운 차선(self.lanes)의 열 범위와 (차선 점선 쌍, F 가운데 − 차선 가운데 px). 한 차선 폭 넘게 멀면 None.
        F는 PLC 보정식 자리라 바닥 차선보다 수십 px 비켜 있을 수 있어(12/10 226 착지 스프레더 대비 +57px, 바닥 차선 대비 약 +27px)
        띠 안인지가 아니라 가장 가까운 차선으로 고릅니다(226 차선 사이는 2칸 넘게 떨어져 있음)."""
        if not self.lanes:
            return None
        y = (F[1] + F[3]) / 2.0
        cx = (F[0] + F[2]) / 2.0
        best = None
        for a, b in self.lanes:
            xa, xb = self.X(a * self.split, y), self.X(b * self.split, y)
            d = cx - (xa + xb) / 2.0
            if abs(d) <= (xb - xa) and (best is None or abs(d) < abs(best[2])):
                best = ((a * self.split, b * self.split - 1), (a, b), d)
        return None if best is None else (best[0], best[1], round(best[2], 1))

    def _log_plc_zone(self, drop, F, W_, D_, drv, lane=None):
        """PLC 방식 격자 위험구역이 켜질 때·칸이 바뀔 때·꺼질 때만 한 줄(현장 로그로 실제 구역을 확인하게, 12/10 사용자 "로그 개선")."""
        on = bool(drop["hds_open"])
        key = (on, D_, tuple(drv))
        if key == self.plc_logged:
            return
        was_on = bool(self.plc_logged and self.plc_logged[0] and self.plc_logged[1])   # 구역이 실제로 그려져 있었음
        self.plc_logged = key
        if on and D_:
            q = self.quad(*D_)
            cells = lambda c: f"열 {c[0]}~{c[1]} 행 {c[2]}~{c[3]}"
            fit = (f"차선 점선 {lane[1][0]}~{lane[1][1]}에 맞춤({f'PLC 차선 {lane[3]}, ' if len(lane) > 3 else ''}F 가운데가 차선 가운데보다 {lane[2]:+g}px)" if lane
                   else ("차선 목록에 없는 자리라 F가 놓인 점선 칸 기준(± grid_work_lane_pad_cols)" if self.lanes
                         else "F가 놓인 점선 칸 기준(± grid_work_lane_pad_cols, 차선 목록 없음)"))
            logger.info(f"[YT GRID] {self.name} PLC 위험구역 {'바뀜' if was_on else '켬'}: 작업 칸 {cells(W_)}({fit}), 구역 {cells(D_)}"
                        f"(x {round(min(p[0] for p in q))}~{round(max(p[0] for p in q))}, y {round(q[0][1])}~{round(q[2][1])}), "
                        f"하차 {', '.join(cells(c) for c in drv) or '없음(본 헤드 없음)'}, F={[round(v) for v in F]}")
        elif on:
            logger.info(f"[YT GRID] {self.name} PLC 위험구역을 켜야 하는데 F가 격자 칸에 안 걸려 구역 없음: F={F and [round(v) for v in F]}")
        elif was_on:
            logger.info(f"[YT GRID] {self.name} PLC 위험구역 끔")

    def _work_lane_cols(self, box, within=None):
        """HDS 작업 칸 열(영상 방식, PLC 방식에서 그 차선 YT를 못 봤을 때): 착지 상자·F(box)가 선 점선 한 칸(_ground_lane cells, 2열)
        ± grid_work_lane_pad_cols(기본 0: 12/22 현장 요청 "작업차선만". 12/10~12/22는 1, "작업 차선 좌우로 1칸씩").
        vision_grid lanes(226, 차선 = 점선 2칸)는 안 씀: 쓰면 차선 전체 4열이 됨(12/22, lanes가 없는 216·236·246은 영상 길에서 결과가 같음).
        within(PLC 격자 차선 열)을 주면 그 차선 안의 칸으로 맞춤(226 F 폭 138px이 칸 폭 약 75px보다 넓어, 밀리지 않는 쪽 끝이 차선 밖
        칸에 5~9px 차이로 걸림). 설정이 None이면 예전처럼 within, 없으면 상자가 걸친 열."""
        pad = self.cfg.get("grid_work_lane_pad_cols", 0)
        if pad is None:
            return within or self.cols_of(box)
        c0 = self._lane_cell(box, within)
        return max(0, c0 - int(pad)), min(self.ncols - 1, c0 + self.split - 1 + int(pad))

    def _lane_cell(self, box, within=None):
        """상자가 선 점선 칸의 첫 열(_ground_lane cells: 밀리지 않는 쪽 상자 끝 기준, lean 0이면 가장 많이 겹친 칸). within(차선 열)을 주면 그 차선 안의 칸으로 맞춤."""
        c0 = self._ground_lane(box, cells=True)[0]
        return min(max(c0, within[0]), max(within[0], within[1] + 1 - self.split)) if within else c0

    def _work_cells(self, cc, rr):
        """작업 칸 W(열 cc × 행 rr)와 옆 위험구역 D(± grid_side_cols 열, ± grid_side_rows 행). 칸을 못 정하면 (None, None)."""
        if not (cc and rr):
            return None, None
        sc, sr = int(self.cfg.get("grid_side_cols", 1)), int(self.cfg.get("grid_side_rows", 2))
        return ((cc[0], cc[1], rr[0], rr[1]),
                (max(0, cc[0] - sc), min(self.ncols - 1, cc[1] + sc), max(0, rr[0] - sr), min(self.rows - 1, rr[1] + sr)))

    def _driver_cells(self, heads, clip=True):
        """운전자 하차 칸: grid_driver_cells [열, 행]이 있으면 헤드 가운데 칸을 가운데로 한 그 크기 칸(격자 밖으로 나간 칸은 버림, clip=False면 안으로 밀어 크기 유지).
        없으면 헤드 상자를 옆으로 헤드 폭 × driver_zone_ratio, 앞뒤로 헤드 길이 × driver_zone_len_ratio 키워 칸으로 하고
        양옆에서 grid_driver_trim_cols열씩 덜어냄(헤드가 걸친 열보다 좁아지지는 않음)."""
        out = []
        trim = int(self.cfg.get("grid_driver_trim_cols", 0) or 0)
        size = self.cfg.get("grid_driver_cells") or None
        for hb in heads:
            if size:
                yc, xc = (hb[1] + hb[3]) / 2.0, (hb[0] + hb[2]) / 2.0
                ci = next((i for i in range(self.ncols) if self.X(i, yc) <= xc < self.X(i + 1, yc)), None)
                if ci is None or not 0 <= yc < self.H:
                    continue   # 헤드 가운데가 격자 밖
                ri = min(self.rows - 1, int(yc // self.rh()))
                nc, nr = min(int(size[0]), self.ncols), min(int(size[1]), self.rows)
                # 격자 밖으로 나간 칸은 안으로 옮기지 않고 버림(12/21 사용자: 226 헤드가 화면 위 끝이면 헤드 뒤 컨테이너 앞까지 밀렸음)
                c0, r0 = ci - (nc - 1) // 2, ri - (nr - 1) // 2
                if not clip:   # 화면 밖으로 나간 헤드 자리 칸(exit)은 12/16 결정대로 화면 끝에서 크기 유지
                    c0, r0 = min(max(0, c0), self.ncols - nc), min(max(0, r0), self.rows - nr)
                out.append((max(0, c0), min(self.ncols - 1, c0 + nc - 1), max(0, r0), min(self.rows - 1, r0 + nr - 1)))
                continue
            hw, hl = hb[2] - hb[0], hb[3] - hb[1]
            gw, gl = hw * float(self.cfg["driver_zone_ratio"]), hl * float(self.cfg["driver_zone_len_ratio"])
            rect = [hb[0] - gw, hb[1] - gl, hb[2] + gw, hb[3] + gl]
            cc, rr = self.cols_of(rect), self.rows_of(rect)
            if cc and rr:
                # 헤드가 걸친 열(작아서 1/3씩 못 걸치면 헤드 가운데가 있는 열)보다는 좁히지 않음
                yc, xc = (hb[1] + hb[3]) / 2.0, (hb[0] + hb[2]) / 2.0
                mid = next(((i, i) for i in range(self.ncols) if self.X(i, yc) <= xc < self.X(i + 1, yc)), None)
                hc = self.cols_of(hb) or mid or cc
                cc = (min(cc[0] + trim, hc[0]), max(cc[1] - trim, hc[1]))
                out.append((cc[0], cc[1], rr[0], rr[1]))
        return out

    def _drv_lane(self, cells, D):
        """(grid_driver_lane_cols, 12/22 현장 요청) 운전자 하차 칸의 열을 작업 칸 D의 열로 바꾸고 행은 그대로 둡니다. 바꾼 뒤 같아진
        칸은 하나만 남깁니다. 하차 칸을 만드는 다섯 곳(update, update_plc, use_unit_heads, keep_exit_head, add_edge_drivers)이
        view["DRV"]에 넣기 전에 불러 판정·화면·로그가 같은 칸을 씁니다. 작업 차선 것인지는 칸을 만들기 전에 _in_work_lane이 가립니다."""
        if not self.cfg.get("grid_driver_lane_cols", True) or not D:
            return cells
        return list(dict.fromkeys((D[0], D[1], r0, r1) for _, _, r0, r1 in cells))

    def _in_work_lane(self, box, D):
        """(grid_driver_lane_cols) 하차 칸을 만들 상자(헤드, 화면 끝 칸은 샤시)가 작업 차선에 섰는지: 상자가 선 점선 칸(_ground_lane
        cells, 밀리지 않는 쪽 끝 기준)이 작업 칸 D의 열 안이어야 함. vision_grid lanes(226)가 D를 품는 차선을 적었으면 그 차선의 다른
        점선 칸도 같은 차선. 키운 칸(5열)이 D와 겹치는지로 보면 바로 옆 차선 헤드의 행에 작업 차선 열로 칸이 생김(12/22 총괄 리뷰).
        _ground_lane(box)을 lanes째로 쓰지 않는 까닭: 차선 밖 상자를 가장 가까운 차선으로 붙여 차선 사이 빈 칸의 헤드가 남음.
        설정을 끄면 늘 참(예전 그대로)."""
        if not self.cfg.get("grid_driver_lane_cols", True) or not D:
            return True
        c0, c1 = next(((a * self.split, b * self.split - 1) for a, b in self.lanes
                       if a * self.split <= D[0] and D[1] <= b * self.split - 1), (D[0], D[1]))
        g0, g1 = self._ground_lane(box, cells=True)
        return c0 <= g0 and g1 <= c1

    def _work_box(self):
        """작업 칸(D)을 덮는 상자(차선이 기울면 네 점의 바깥)."""
        q = self.quad(*self.view["D"])
        return [min(x for x, _ in q), min(y for _, y in q), max(x for x, _ in q), max(y for _, y in q)]

    def use_unit_heads(self, units):
        """영상 방식, HDS 켬 동안 지금 보이는 헤드(driver_heads)가 없으면: 샤시가 작업 칸(D)에 걸린 감시 중 YT가 마지막으로 검출한 헤드를
        3분 기억 헤드보다 먼저 씀. 그 헤드를 본 지 driver_unit_head_sec 안일 때만(유닛은 스프레더·짐만 보여도 남음, 12/10 사용자)."""
        sec = float(self.cfg.get("driver_unit_head_sec") or 0)
        v = self.view
        if not v or sec <= 0 or not (v.get("hds_on") and v.get("D")) or v.get("DRV_SRC") == "head":
            return
        work = self._work_box()
        heads = [yt_unit_head(u) for u in units if u["armed"] and u["chassis_source"] != "chassis_only"
                 and u.get("head_seen_ago") is not None and u["head_seen_ago"] <= sec
                 and _yt_intersection(u["chassis_box"], work) > 0 and not (self.vision is not None and self.vision.rear_unit(u["chassis_box"]))]
        heads = [h for h in heads if self._in_work_lane(h, v["D"])]   # 모두 옆 차선 헤드면 앞서 정한 칸(기억 헤드)을 그대로 둠
        if heads:
            v["DRV"], v["DRV_SRC"] = self._drv_lane(self._driver_cells(heads), v["D"]), "unit"

    def keep_exit_head(self):
        """(grid_driver_keep_exit) HDS 켬 동안: 작업 차선 차량진입의 헤드가 출구로 나갔고 그 YT가 선 적 있으면 나간 쪽 화면 끝에 하차 칸.
        차량진입이 꺼지거나 다음 YT로 바뀌면 exit가 비어 같이 꺼짐. 다른 하차 칸이 있으면 그대로 두되, grid_driver_exit_cells를 적었으면
        기억한 헤드 칸(unit·head_seen)을 이 칸으로 바꿈(나갔다 다시 들어와 보이는 헤드는 그대로)."""
        v = self.view
        if not (self.cfg.get("grid_driver_keep_exit") and v and v.get("hds_on") and v.get("D")):
            return
        size = self.cfg.get("grid_driver_exit_cells") or None
        if v["DRV"] and not (size and v.get("DRV_SRC") in ("unit", "head_seen")):
            return
        lid = self.flow[0] if self.flow is not None else self.wl
        e = self.entry.get(lid) or {}
        if not (e.get("on") and e["stood"] and "head" in e["exit"]):
            return
        if v["DRV"] and any(k["lane"] == lid and k["kind"] == "head" for k in self.etrk.values()):
            return   # 지금 그 차선에 헤드가 보임: 기억한 헤드 칸을 안 바꿈
        # 작업 칸 열 ±1 밖이면 다른 차선(마지막 작업 차선이 낡음)
        hb = e["exit_head"]
        cc = self.cols_of(hb)
        if not cc or cc[1] < v["D"][0] - 1 or cc[0] > v["D"][1] + 1:
            return
        if size:
            nc, nr = min(int(size[0]), self.ncols), min(int(size[1]), self.rows)
            c0 = min(max(0, (v["D"][0] + v["D"][1] + 1 - nc) // 2), self.ncols - nc)
            r0 = 0 if e["dir"] < 0 else self.rows - nr
            v["DRV"] = self._drv_lane([(c0, c0 + nc - 1, r0, r0 + nr - 1)], v["D"])
        else:
            v["DRV"] = self._drv_lane(self._driver_cells([hb], clip=False), v["D"])
        v["DRV_SRC"] = "exit"

    def add_edge_drivers(self, units):
        """헤드가 화면 밖에 있는 정차 YT(12/10 사용자 "안 보일 때는 폭 5 길이 3으로 헤드가 화면 밖으로 나간 위치로"): 감시 중이고 헤드를
        본 적 없으며(chassis_only) 샤시 한쪽 끝이 화면 위·아래 끝에서 헤드 길이 안이면, 그 화면 끝에 grid_driver_edge_cells [열, 행] 칸.
        열은 샤시 가운데 칸 기준(격자 안으로 밀어 크기 유지), 행은 그 끝에서부터. 두 끝이 다 닿으면 진행 방향 앞쪽 끝, 방향을 모르면 안 만듦.
        다른 하차 칸처럼 HDS 위험구역이 켜진 동안, 샤시가 작업 칸(D)에 걸린 YT만(12/10 21시 사용자 "HDS 위험구역 감지 때 켜지는 걸로")."""
        size = self.cfg.get("grid_driver_edge_cells") or None
        if not self.view or not size or self.W is None or not (self.view.get("hds_on") and self.view.get("D")):
            return
        if self.view.get("DRV_SRC") == "exit":
            return   # 같은 YT의 나간 헤드 자리 칸이 이미 있음
        work = self._work_box()
        nc, nr = min(int(size[0]), self.ncols), min(int(size[1]), self.rows)
        hl = float(self.cfg.get("head_len_px", 75.0)) * self.sy
        # 지금(3초 안) 보이는 헤드만: 들어올 때 입구 쪽에서 본 옛 헤드로 막으면 화면 밖에 선 진짜 헤드 쪽 칸이 없어짐(12/19 리뷰, 사람 놓침 재현)
        headed = [u["chassis_box"] for u in units if u["chassis_source"] != "chassis_only"
                  and u.get("head_seen_ago") is not None and u["head_seen_ago"] <= 3.0]
        add = []
        for u in units:
            if not u["armed"] or u["chassis_source"] != "chassis_only":
                continue
            cb = u["chassis_box"]
            if any(_yt_intersection(cb, b) >= 0.5 * min(_yt_box_area(cb), _yt_box_area(b)) and self._ground_lane(cb) == self._ground_lane(b)
                   for b in headed):
                continue   # 헤드를 본 YT에 실린 컨테이너가 따로 잡힌 것(216 12/19 14:19:41: 헤드는 아래인데 화면 위 끝에 하차 칸)
            if _yt_intersection(cb, work) <= 0 or not self._in_work_lane(cb, self.view["D"]):
                continue   # 작업 칸에 안 걸린 YT(옆 차선에 선 것)
            vs = getattr(self, "vision", None)
            if vs is not None and vs.rear_unit(cb):
                continue   # 작업 YT 뒤에서 기다리는 YT(12/21 사용자: 하차 구역은 작업 YT에만)
            top, bottom = cb[1] <= hl, cb[3] >= self.H - hl
            if top and bottom:
                d = self.work_dir()
                if d is None:
                    continue
                top, bottom = d < 0, d > 0
            if not (top or bottom):
                continue
            r0 = 0 if top else self.rows - nr
            yc = (r0 + nr / 2.0) * self.rh()
            xc = (cb[0] + cb[2]) / 2.0
            ci = next((i for i in range(self.ncols) if self.X(i, yc) <= xc < self.X(i + 1, yc)), None)
            if ci is None:
                continue
            c0 = min(max(0, ci - (nc - 1) // 2), self.ncols - nc)
            add.append((c0, c0 + nc - 1, r0, r0 + nr - 1))
        add = self._drv_lane(add, self.view["D"])
        if add:
            self.view["DRV"] = list(dict.fromkeys(list(self.view["DRV"]) + add))
            self.view["DRV_SRC"] = self.view.get("DRV_SRC") or "edge"

    def _grab_op(self, grab, ratio):
        """짐 상태로 작업 종류를 정함: 짐 집은 스프레더가 다가오면 양하, 빈 스프레더가 오고 착지 자리에 컨테이너가 서 있으면(앞 3초의
        70% 넘게) 선적. 모르면 그대로 둠. 양하로 정한 사이클은 짐 상태가 잠깐 빈 스프레더로 보여도 낮추지 않습니다(HDS를 덜 켜지 않게)."""
        if grab is True:
            self.op, self.op_src = "DISCHARGE", "grab"
        elif grab is False and ratio >= 0.7 and not (self.op_src == "grab" and self.op == "DISCHARGE"):
            self.op, self.op_src = "LOAD", "grab"

    def _set_phase(self, phase, why):
        if phase != self.phase:
            logger.info(f"[YT GRID] {self.name} 단계 {self.phase} → {phase}: {why}")
            self.phase = phase

    def _traffic(self, t, objects, hang):
        """차 진행 차로: 달리는 YT(헤드·샤시·스프레더 밑이 아닌 컨테이너) 열 × 차 앞쪽 끝부터 진행 방향 화면 끝 행. 작업 칸을 달린 방향을
        모으고 작업 열 ±1칸 헤드 경로(하차 구역)를 기록합니다.
        달림은 상자가 통째로(앞뒤 끝이 같은 쪽으로) 2초에 한 행 넘게 움직일 때만 봅니다(_rigid_dir). 헤드가 보이는 YT는 헤드와 붙은 샤시·짐을
        한 대로 묶어 헤드가 달릴 때만 달린다고 보고, 헤드 쪽이 달리는 쪽이면 전진, 반대면 후진입니다. 어느 쪽이든 실제로 달리는 쪽 끝부터
        구역을 그립니다(12/10 4-2 19:11 서 있는 YT의 짐 상자가 20ft 둘에서 40ft 하나로 바뀌며 가운데만 내려가 뒤쪽에 구역이 생김.
        사용자 "1이랑 2로, 후진이어도 헤드랑 샤시가 같이 잡히니 판별")."""
        cfg = self.cfg
        head_names = set(cfg["head_classes"])
        names = head_names | set(cfg["empty_chassis_classes"]) | set(cfg["container_classes"])
        work = self.cols_of(self._lane_land()) if self.vision.lanes else None
        rh, alive, cur, raw, young = self.rh(), set(), {}, {}, set()
        for o in objects:
            if o.name not in names or (o.name in cfg["container_classes"] and hang(o.box)):
                continue
            tid = int(o.tid)
            alive.add(tid)
            q = self.trk[tid]
            q.append((t, (o.box[0] + o.box[2]) / 2, (o.box[1] + o.box[3]) / 2, list(o.box)))
            while q and t - q[0][0] > 2.0:
                q.popleft()
            last = [x for x in q if t - x[0] <= 1.0]
            bm = [float(np.median([x[3][k] for x in last])) for k in range(4)]
            self.seen[tid] = (t, bm, o.name)
            cur[tid] = (o.name in head_names, bm, self._rigid_dir(q, rh))
            raw[tid] = list(o.box)
            if q[-1][0] - q[0][0] < 1.0:
                young.add(tid)
            if o.name in head_names and work:
                cc = self.cols_of(bm)
                if cc and cc[1] >= work[0] - 1 and cc[0] <= work[1] + 1:
                    hp = self.hpath.setdefault(tid, [(bm[1] + bm[3]) / 2, 0.0, None, 0.0, 0.0, t])   # 끝: 처음 잡힌 시각
                    hp[1], hp[2], hp[3] = (bm[1] + bm[3]) / 2, bm, t
            if tid in self.hpath:   # 마지막으로 잡힐 때의 속도(최근 0.5초)
                old = next(x for x in q if t - x[0] <= 0.6)
                self.hpath[tid][4] = abs(q[-1][2] - old[2]) / max(0.1, t - old[0])
        groups = self._yt_groups(cur)
        members = {m for ms in groups.values() for m in ms}
        keep, still = bool(cfg.get("grid_op_from_yt")), {}   # 작업 차선 띠에 선 YT도 보이는 동안 차 진행 차로 유지(12/13 사용자)
        ent = keep and bool(cfg.get("grid_entry_state"))
        # 차량진입이면 선 YT 유지는 실제로 작업 차선(스프레더가 고른 차선의 점선 칸)에 선 것만: 넓힌 띠는 옆 차선까지 걸쳐 246 2→19건
        wl = self._ground_lane(self._lane_land(self.flow[0] if self.flow is not None else self.wl)) if ent and self.vision.lanes else None
        inwork = (lambda b: self._ground_lane(b) == wl) if ent else (lambda b: self._band(b) is not None)
        if ent and self.job_done:
            # 내려놓은(또는 빈 스프레더가 올라간) 뒤 그 작업이 끝남: 선 YT 앞 차 진행 차로를 남기지 않음(12/13 사용자, 216 08:48·09:01:
            # 스프레더가 떠난 뒤 YT 위에 놓인 컨테이너로 구역이 다시 생겨 울림). 달리는 YT는 그대로
            keep = False
        for tid, (is_head, bm, d) in cur.items():
            if tid in members:
                self.moving.pop(tid, None)   # 헤드가 보이는 YT의 샤시·짐은 헤드로 판단(상자가 바뀌어도 안 달림)
                continue
            box, rev, rbox = bm, None, raw[tid]
            if is_head:
                parts = [bm] + [cur[x][1] for x in groups.get(tid, [])]
                box = [min(p[0] for p in parts), min(p[1] for p in parts), max(p[2] for p in parts), max(p[3] for p in parts)]
                rparts = [rbox] + [raw[x] for x in groups.get(tid, [])]
                rbox = [min(p[0] for p in rparts), min(p[1] for p in rparts), max(p[2] for p in rparts), max(p[3] for p in rparts)]
                if not d and tid in young:
                    # 헤드 추적 번호가 1초 안에 새로 붙으면(달리는 헤드는 번호가 자주 바뀜, 236 20:14:47~49 194→199→200) 헤드만으로
                    # 달림을 못 보니, 묶인 짐·샤시가 모두 같은 쪽으로 통째로 달리면 그 방향을 씀
                    ds = {cur[x][2] for x in groups.get(tid, [])} - {0}
                    d = ds.pop() if len(ds) == 1 else 0
                rev = bool(d) and ((bm[1] + bm[3]) / 2 - (box[1] + box[3]) / 2) * d < 0
            if d:
                if tid not in self.moving and work and not rev:   # 후진은 차선 방향 표에 안 넣음
                    cc = self.cols_of(box)
                    if cc and cc[1] >= work[0] and cc[0] <= work[1]:
                        self.votes.append(d)
                if rev and (tid not in self.moving or self.moving[tid][2] != d):
                    logger.info(f"[YT GRID] {self.name} 후진하는 YT(헤드 {tid}, {'아래' if d > 0 else '위'}로): "
                                f"샤시 끝부터 차 진행 차로를 그림")
                self.moving[tid] = (t, box, d, rbox)
            elif tid in self.moving:
                self.moving[tid] = (self.moving[tid][0], box, self.moving[tid][2], rbox)
            elif keep and inwork(box):
                still[tid] = (box, rbox)   # 이 번호로 달린 적 없는 선 YT(번호가 자주 바뀜): 차선 방향으로 그림
            if self.flow is not None and not ent:   # 차량진입이면 해제는 차량진입 꺼짐(_entry)
                # 양하작업 해제 (a): 그 차선(실제 차선 2열) YT가 앞으로(후진 아님) 달려 뒤 끝이 착지 자리 앞 끝을 지남. 헤드만 보이면 안 셈
                # (샤시가 매달린 컨테이너에 가려 헤드 상자만 조금 움직여도 지난 것으로 보임). 헤드 없는 상자는 차선 방향과 같을 때만 앞
                land = self._lane_land(self.flow[0])
                if d and (not is_head or groups.get(tid)) and ((not rev) if is_head else d == self.lane_dir()) \
                        and self._ground_lane(rbox) == self._ground_lane(land):
                    self.fwd[tid] = (rbox, d)
                    if (rbox[1] > land[3]) if d > 0 else (rbox[3] < land[1]):
                        self._flow_end(t, f"YT {tid} 앞으로 달려 뒤 끝이 착지 자리 앞 끝을 지남")
                else:
                    self.fwd.pop(tid, None)
        for tid, (b, d) in list(self.fwd.items()):
            if tid not in alive:
                self.fwd.pop(tid, None)   # 해제(_flow_end)가 fwd를 비웠을 수 있음
                if self.flow is not None and ((b[3] >= self.H - 6) if d > 0 else (b[1] <= 6)):
                    self._flow_end(t, f"YT {tid} 앞으로 달리다 화면 끝으로 나감")
        for tid in list(self.moving):
            if tid not in alive or (t - self.moving[tid][0] > 3.0 and not (keep and inwork(self.moving[tid][1]))):
                del self.moving[tid]
        for tid in list(self.seen):
            if t - self.seen[tid][0] > 5.0:
                del self.seen[tid]
                self.trk.pop(tid, None)
        out, ends, d0 = {}, {}, self.lane_dir()
        for tid, (_, b, dirn, rb) in [*self.moving.items(), *((k, (None, b, d0, rb)) for k, (b, rb) in still.items() if d0)]:
            if tid not in groups:
                # 헤드가 안 보이는 YT: 앞에 붙은 샤시·컨테이너까지 한 대로 봄(216 12/19 05:50: 컨테이너 앞 자기 샤시 위에 구역이 생겨 울림).
                # 지금 달리는 중이면 같은 쪽으로 지금(0.3초 안) 같이 달리는 것만, 앞에 멈춘 다른 YT는 뺌(236 12/20 08:43: 20ft 둘 실은 YT의 앞 20ft 위에 뒤 20ft의 구역이 생겨 울림)
                run = tid not in still and self.moving[tid][0] >= t
                rb = self._join_parts(rb, [r for k, r in raw.items() if k != tid and k not in groups and k not in members
                                           and (not run or k in self.moving and t - self.moving[k][0] <= 0.3 and self.moving[k][2] == dirn)])
            # 열은 차가 실제로 선 차선(점선 한 칸, 1초 가운데 상자로), 행은 지금 상자 앞 끝부터(1초 가운데값은 달리는 만큼 뒤처짐)
            cc, rr = self.cols_of(b) and self._ground_lane(b, cells=True), self.rows_of(rb)
            if cc and rr:
                out[tid] = (cc[0], cc[1], rr[1], self.rows - 1) if dirn > 0 else (cc[0], cc[1], 0, rr[0])
                ends[tid] = (cc, dirn, rb)
        # 같은 차선·같은 방향 구역을 가진 앞 YT가 있으면 그 YT 뒤 끝이 든 행까지만(1호기 12/21 01:38:13·01:56:50: 뒤에 들어온 YT의 구역이
        # 앞에 선 YT 컨테이너 옆까지 뻗어 그 앞 끝 작업자가 울림). 두 차 사이는 남김(12/19 사용자), 겹쳐 붙은 앞 YT는 안 자름
        rh = self.rh()
        for tid, (cc, dirn, rb) in ends.items():
            ahead = [e[2] for k, e in ends.items() if k != tid and e[0] == cc and e[1] == dirn
                     and ((e[2][1] >= rb[3]) if dirn > 0 else (e[2][3] <= rb[1]))]
            if ahead:
                c0, c1, r0, r1 = out[tid]
                if dirn > 0:
                    r1 = max(r0, min(self.rows - 1, int(min(e[1] for e in ahead) // rh)))
                else:
                    r0 = min(r1, max(0, int(max(e[3] for e in ahead) // rh)))
                out[tid] = (c0, c1, r0, r1)
        return out

    def _ground_lane(self, box, cells=False):
        """달리는 차가 실제로 선 차선의 열 (c0, c1): 점선 한 칸이 차선 하나(vision_grid lanes가 있으면 그 차선). cells면 lanes를 안 쓰고
        늘 점선 한 칸(2열): 차 진행 차로 구역(12/13 사용자 "차가 지나다니는 차선은 그리드상 2칸", 226 lanes [[0,2],[3,5]]면 4열이 됐음).
        위에서 비스듬히 봐서 차 상자는 높이만큼 한쪽으로 넓게 잡혀(236 차선 하나 = 2열인데 상자가 4열에 걸침, 12/10 사용자 "실제 차선
        차폭 2칸인데 4칸으로 잡음"), 밀리지 않는 쪽 상자 끝(땅에 닿은 차 옆면)에서 점선 칸 폭 0.3만큼 들어간 점이 든 차선을 고릅니다.
        밀리는 쪽을 모르면(self.lean 0) 상자와 가장 많이 겹친 차선.
        상자 가운데가 화면 밖이면(헤드만 보이는 YT의 가상 샤시) 화면 끝 높이에서 봅니다. 화면 밖으로 늘린 휜 차선 선은 실제와
        어긋나 옆 차선이 골라집니다(4호기 12/25 17:20: 2번 차선에서 기다리는 YT를 1번으로 봄)."""
        y = min(max((box[1] + box[3]) / 2.0, 0.0), self.H)
        spans = (None if cells else self.lanes) or self.lane_cells
        xs = [(self.X(a * self.split, y), self.X(b * self.split, y), a, b) for a, b in spans]
        if self.lean:
            g = float(np.median([(xb - xa) / (b - a) for xa, xb, a, b in xs]))
            p = box[0] + 0.3 * g if self.lean > 0 else box[2] - 0.3 * g
            best = min(xs, key=lambda s: 0.0 if s[0] <= p <= s[1] else min(abs(p - s[0]), abs(p - s[1])))
        else:
            best = max(xs, key=lambda s: min(box[2], s[1]) - max(box[0], s[0]))
        return best[2] * self.split, best[3] * self.split - 1

    def _rigid_dir(self, q, rh):
        """2초 기록 q(t, cx, cy, 상자)의 상자가 통째로 세로로 한 행(rh) 넘게 움직였으면 방향(+1 아래, -1 위), 아니면 0.
        앞뒤 끝이 둘 다 같은 쪽으로 rh 넘게 움직여야 하고, 화면 끝(6px 안)에 걸린 끝은 잘린 것이라 반대쪽 끝만 봅니다.
        한쪽 끝만 늘거나 줄면(짐 상자 20ft 둘 ↔ 40ft 하나, 가려짐) 달림이 아닙니다. 2초 창의 앞 절반·뒤 절반 모두 같은 쪽으로
        rh/4 넘게 움직여야 해서, 한 번에 뛴 상자(추적 번호가 옆 상자로 옮겨 감, 화면 끝에 걸친 상자의 크기 바뀜)도 달림이 아닙니다."""
        if len(q) < 3:
            return 0
        (t0, x0, _, b0), (t1, x1, _, b1) = q[0], q[-1]
        top_ok = b0[1] > 6 and b1[1] > 6
        bot_ok = b0[3] < self.H - 6 and b1[3] < self.H - 6
        dt, db = b1[1] - b0[1], b1[3] - b0[3]
        if top_ok and bot_ok:
            if dt * db <= 0 or min(abs(dt), abs(db)) < rh:
                return 0
            pos = lambda b: (b[1] + b[3]) / 2
        elif top_ok:
            pos = lambda b: b[1]   # 아래 끝이 화면 끝에 걸림
        elif bot_ok:
            pos = lambda b: b[3]   # 위 끝이 화면 끝에 걸림
        else:
            return 0
        mid = min(q, key=lambda x: abs(x[0] - (t0 + t1) / 2))[3]
        d1, d2 = pos(mid) - pos(b0), pos(b1) - pos(mid)
        dy = d1 + d2
        if abs(dy) < rh or abs(dy) < 2 * abs(x1 - x0) or d1 * d2 <= 0 or min(abs(d1), abs(d2)) < rh / 4:
            return 0
        return 1 if dy > 0 else -1

    @staticmethod
    def _yt_groups(cur):
        """헤드 추적 번호 → 같은 YT로 묶은 샤시·컨테이너 번호들. 헤드와 가로로 (좁은 폭의) 절반 넘게 겹치고, 헤드나 이미 묶인 상자와
        세로 틈이 좁은 폭 안이면 붙입니다(가까운 것부터, 한 상자는 헤드 하나에만, 헤드끼리는 안 묶음). 12/10 탑 3대 기록에서 헤드와
        바로 뒤 짐·샤시 틈은 좁은 폭의 0.4~0.9배(236 20ft 둘 실은 YT 71px = 0.6배), 다른 차는 1.1배 넘어서 폭 하나로 자릅니다
        (절반이던 때는 짐이 따로 달려 구역이 차 가운데부터 생김)."""
        heads = {tid: v[1] for tid, v in cur.items() if v[0]}
        rest = {tid: v[1] for tid, v in cur.items() if not v[0]}
        groups = {h: [] for h in heads}
        while rest:
            best = None
            for tid, b in rest.items():
                for h, hb in heads.items():
                    w = min(hb[2] - hb[0], b[2] - b[0])
                    if min(hb[2], b[2]) - max(hb[0], b[0]) < 0.5 * w:
                        continue
                    gap = min(max(0.0, max(p[1], b[1]) - min(p[3], b[3])) for p in [hb] + [cur[x][1] for x in groups[h]])
                    if gap <= w and (best is None or gap < best[0]):
                        best = (gap, tid, h)
            if best is None:
                break
            groups[best[2]].append(best[1])
            del rest[best[1]]
        return groups

    def _join_parts(self, box, rest):
        """헤드가 안 보이는 선 YT의 box에 같은 YT의 샤시·컨테이너를 이어 붙인 상자(열은 box 그대로). 땅에 닿은 쪽 옆선(_ground_lane과 같은 쪽)
        차이가 좁은 폭의 절반(과 점선 한 칸 폭의 절반) 안이고 세로 틈이 좁은 폭의 0.3 안일 때만 붙임. 216 12/19 실측은 옆선 19px·틈 23px(0.2배)까지이고,
        _yt_groups처럼 틈을 폭 하나까지 두면 기울어 겹쳐 보이는 옆 차선 YT나 줄 선 앞 YT가 붙어 그 사이 사람을 놓침."""
        box, rest = list(box), list(rest)
        g = float(np.median([self.X(b * self.split, box[1]) - self.X(a * self.split, box[1]) for a, b in self.lane_cells]))
        while True:
            for b in rest:
                w = min(box[2] - box[0], b[2] - b[0])
                dl, dr = abs(b[0] - box[0]), abs(b[2] - box[2])
                side = dl if self.lean > 0 else dr if self.lean < 0 else max(dl, dr)
                if side <= 0.5 * min(w, g) and max(box[1], b[1]) - min(box[3], b[3]) <= 0.3 * w:
                    break
            else:
                return box
            rest.remove(b)
            box = [box[0], min(box[1], b[1]), box[2], max(box[3], b[3])]

    def _head_mem(self, t, heads=()):
        """운전자 하차 구역 헤드: 작업 열 ±1칸, 착지 자리 앞쪽 끝 근처(뒤로 1.5헤드 ~ 앞으로 2.5헤드)에서 멈춘 채(사라지기 전 0.5초 속도
        20px/초 이하) 마지막으로 잡힌 헤드를 3분 기억(화면 끝에 걸려 선 것 포함, 그 뒤 가려져도). 20px/초 넘게 움직이던 채 앞쪽 화면 끝에서
        사라진 헤드는 화면 밖으로 나간 것이라 안 씀(사용자 12/09), 기억한 자리에서 출발해 나갔으면 기억도 지움(작업 YT가 떠남)."""
        d, land = self.work_dir(), (self._lane_land() if self.vision.lanes else None)
        if d is None or land is None:
            return
        if self.head_mem is not None and self.head_mem[2] != d:
            # 진행 방향(앞쪽 끝)이 바뀌면 그 전 방향으로 고른 헤드는 반대쪽 끝 자리일 수 있음(12/10 236: 재시작 직후 설정값 -1로 화면 위 헤드를
            # 기억 → 실제 방향 +1인 YT의 하차 구역이 화면 맨 위에 그려짐)
            logger.info(f"[YT GRID] {self.name} 하차 구역 헤드 기억 지움: 진행 방향이 바뀜({self.head_mem[2]:+d} → {d:+d})")
            self.head_mem = None
        if heads and self.head_mem is not None:
            # (grid_head_mem_refresh) 작업 열 ±1칸에 보이는 헤드(heads, 점수 vision_head_score 이상)가 다 기억 자리와 다르면(IoU 0.5 미만)
            # 기억을 지움. 기억 때까지의 예전 추적 번호로는 다시 안 세우고, 지금 헤드가 멈춘 채 착지 앞 끝 근처면 아래에서 새로 기억
            work, cols = self.cols_of(land), [self.cols_of(b) for b in heads]
            inlane = [b for b, cc in zip(heads, cols) if cc and work and cc[1] >= work[0] - 1 and cc[0] <= work[1] + 1]
            if inlane and all(calculate_iou(b, self.head_mem[1]) < 0.5 for b in inlane):
                logger.info(f"[YT GRID] {self.name} 하차 구역 헤드 기억 지움: 같은 차선에 다른 자리 헤드가 보임")
                self.head_mem, self.head_gone = None, max(self.head_gone, self.head_mem[0])
        hl = float(self.cfg.get("head_len_px", 75.0)) * self.sy
        front = land[3] if d > 0 else land[1]
        near = lambda b: -1.5 * hl <= ((b[1] + b[3]) / 2 - front) * d <= 2.5 * hl
        edge = lambda b: b[3] >= self.H - 6 if d > 0 else b[1] <= 6
        for tid, (fy, ly, lb, lt, vel, t0) in list(self.hpath.items()):
            if t - lt > 300.0:
                del self.hpath[tid]
                continue
            if lb is None:
                continue
            moving = vel > 20.0 * self.sy
            if t - lt > 1.5 and moving and edge(lb):
                if self.head_mem is not None and lt >= self.head_mem[0] and \
                        abs(fy - (self.head_mem[1][1] + self.head_mem[1][3]) / 2) < hl:
                    self.head_mem, self.head_gone = None, lt
                    logger.info(f"[YT GRID] {self.name} 하차 구역 헤드 기억 지움: 그 자리에서 출발해 화면 밖으로 나감")
                del self.hpath[tid]
                continue
            if moving or not near(lb) or lt - t0 < 0.5:
                continue   # 0.5초 안 된 헤드는 속도를 몰라 0으로 보이므로 멈춘 헤드로 안 봄(들어오며 처음 잡힌 헤드)
            if lt <= self.head_gone:
                continue   # 떠난 YT가 멈춰 있을 때의 예전 추적 번호(12/11 4-2 23:35: 지운 기억이 다음 프레임에 되살아나 빈 차선에 하차 구역)
            if self.head_mem is None or lt >= self.head_mem[0]:
                self.head_mem = (lt, lb, d)
        if self.head_mem is not None and t - self.head_mem[0] > 180.0:
            self.head_mem = None

    def zones(self, drop):
        """작업·하차·차 진행 차로의 판정과 표시에 같은 다각형을 씁니다."""
        v, out = self.view, []
        if not v:
            return out

        def shape(rng, lane):
            if not self.gaps:   # 인천 실선 격자 이외에는 기존 열 범위를 유지합니다.
                return self.quad(*rng)
            y0, y1 = rng[2] * self.rh(), (rng[3] + 1) * self.rh()
            return _yt_band_polygon(self.hds_band(*lane[:2]), y0, y1)

        box = drop.get("box") or v.get("F")
        if v["hds_on"] and v["D"]:
            lane = v.get("W") or v["D"]
            work = shape(v["D"], lane)
            wait = self.flow is not None and self.sure_t < self.flow[1]   # 이 양하작업을 켠 뒤 확인된 스프레더가 아직 없음: 알람만 미룸
            first = bool(self.cfg.get("grid_driver_hds_first"))
            out.append(({"uid": None, "cycle": drop.get("carry", 0), "chassis_box": box, "plc": None, "grid": "work", "first": first, "wait": wait}, work))
            for rng in v["DRV"]:   # 운전자 하차 칸도 HDS 켬 동안만(12/10 21시 사용자, 19:59 "정차하면 바로"를 되돌림)
                out.append(({"uid": None, "cycle": drop.get("carry", 0), "chassis_box": box, "plc": None, "hds_kind": "driver",
                             "grid": "driver", "cut": work if first else None, "wait": wait}, shape(rng, lane)))
        for tid, rng in v["T"].items():
            q = self.quad(*rng)
            out.append(({"uid": f"T{tid}", "cycle": 0, "chassis_box": [q[0][0], q[0][1], q[2][0], q[2][1]], "plc": None,
                         "grid": "traffic", "lean": self.lean}, shape(rng, rng)))
        return out

    # ---------- 카메라 밀림 ----------
    def check_drift(self, t, frame):
        """grid_drift_check_sec마다 한 장으로 흰 점선 열 이동을 재고, 3번 이어 grid_drift_min_px 넘으면 격자와 학습 지도를 같이 옮깁니다."""
        period = float(self.cfg.get("grid_drift_check_sec") or 0)
        if period <= 0 or frame is None or (self.drift_t is not None and t - self.drift_t < period):
            return
        self.drift_t = t
        self._scale((frame.shape[1], frame.shape[0]))
        try:
            small = frame if (self.sx, self.sy) == (1.0, 1.0) else cv2.resize(frame, (int(self.ref_w), int(self.ref_h)))
            if self.gaps:
                dx = self._solid_shift(small)
                if dx is not None:
                    self._apply_drift(dx)
                return
            hsv = cv2.cvtColor(small, cv2.COLOR_BGR2HSV)
            th = cv2.morphologyEx(cv2.cvtColor(small, cv2.COLOR_BGR2GRAY), cv2.MORPH_TOPHAT,
                                  cv2.getStructuringElement(cv2.MORPH_RECT, (31, 31)))
            n, _, st, cen = cv2.connectedComponentsWithStats(((th > 40) & (hsv[..., 1] < 70)).astype(np.uint8), 8)
        except cv2.error:
            return
        dxs = []
        for i in range(1, n):
            if 25 <= st[i][3] <= 220 and 3 <= st[i][2] <= 22 and st[i][3] >= 3 * st[i][2]:
                x, y = cen[i]
                dd = [x - self._bx(b, y) for b in self.dash_bounds[1:-1]]
                j = int(np.argmin(np.abs(dd)))
                if abs(dd[j]) <= 25:
                    dxs.append(dd[j])
        if len(dxs) < 8:
            return
        self._apply_drift(float(np.median(dxs)))

    def _solid_shift(self, small):
        """실선 바닥(인천 vision_grid gaps)의 가로 밀림(ref px, 지금 격자 자리 기준). 선 전체를 -45~45px 옮겨 보며 가늘고 흰 줄과 가장 많이
        겹치는 자리를 고릅니다. 선이 두 줄씩(간격 약 23px) 붙어 있어 선마다 가까운 줄을 찾으면 옆 줄에 붙으므로 한꺼번에 맞춥니다.
        겹친 비율이 0.25보다 낮거나(밤·비·차에 가림) 6px 넘게 떨어진 다른 자리보다 1.25배 넘게 좋지 않으면 None(이번에는 안 잼)."""
        h, w = small.shape[:2]
        gray = cv2.GaussianBlur(cv2.cvtColor(small, cv2.COLOR_BGR2GRAY), (1, 9), 0)
        th = cv2.morphologyEx(gray, cv2.MORPH_TOPHAT, np.ones((1, 13), np.uint8))
        white = ((th > 12) & (cv2.cvtColor(small, cv2.COLOR_BGR2HSV)[..., 1] < 90)).astype(np.uint8)
        white = cv2.dilate(white, np.ones((1, 3), np.uint8))
        ys = np.arange(int(h * 0.24), int(h * 0.98), 4)
        xs = np.concatenate([self._bx(b, ys) for b in self.dash_bounds])
        yy = np.tile(ys, len(self.dash_bounds))
        shifts = np.arange(-45, 46)
        rate = np.array([white[yy, np.clip(np.round(xs + d).astype(int), 0, w - 1)].mean() for d in shifts])
        k = int(np.argmax(rate))
        away = rate[np.abs(shifts - shifts[k]) > 6]
        if rate[k] < 0.25 or rate[k] < 1.25 * float(away.max()):
            return None
        near = np.abs(shifts - shifts[k]) <= 2
        return float((shifts[near] * rate[near]).sum() / rate[near].sum())

    def _apply_drift(self, dx):
        """잰 밀림 dx가 3번 이어 grid_drift_min_px를 넘으면 격자와 학습 지도를 옮깁니다(check_drift)."""
        if abs(dx) < float(self.cfg.get("grid_drift_min_px", 6.0)):
            self.drift_hits = []
            return
        self.drift_hits.append(dx)
        if len(self.drift_hits) < 3:
            return
        dx, self.drift_hits = float(np.median(self.drift_hits)), []
        if abs(dx) > float(self.cfg.get("grid_drift_max_px", 40.0)):
            logger.warning(f"[YT GRID] {self.name} 카메라가 {dx:+.0f}px 밀린 것 같아 격자를 옮기지 않음(기준 "
                           f"{self.cfg.get('grid_drift_max_px')}px 넘음, 격자·학습 지도를 다시 배워야 함)")
            return
        self.shift(dx)
        logger.info(f"[YT GRID] {self.name} 카메라 밀림 {dx:+.1f}px: 격자·착지 자리·고정물을 같이 옮김(지금 격자 이동 {self.offset:+.1f}px)")

    def shift(self, dx):
        """격자와 학습 지도(착지 자리·차선 띠·고정물·세우는 자리)를 ref px dx만큼 같이 옮깁니다."""
        self.offset += dx
        if self.vision is None:
            return   # view_grid에는 옮길 학습 지도가 없음
        fx = dx * self.sx
        sh = lambda b: [b[0] + fx, b[1], b[2] + fx, b[3]]
        for ln in self.vision.lanes:
            ln["x_band"] = [ln["x_band"][0] + fx, ln["x_band"][1] + fx]
            ln["landing"] = {k: sh(v) for k, v in ln["landing"].items()}
        self.vision.fixed = [sh(b) for b in self.vision.fixed]
        self.vision.parking = [sh(b) for b in self.vision.parking]


def _selfcheck_hds_work_lane():
    """자체 검사(앱은 안 부름. 손으로, 사본 폴더에서 그 폴더를 현재 폴더로 두고(불러오면 모듈 옆 system_config.json을 다시 쓰고 현재 폴더에
    로그 폴더가 생김): python3 -c "import multi_event_hjit as m; m._selfcheck_hds_work_lane()"):
    기본 설정(grid_work_lane_pad_cols 0)이면 영상 방식(_work_lane_cols)·PLC 방식(_plc_work_cols) 모두 작업 칸 W = 위험구역 D = 작업 차선
    2열이고 격자 양 끝 차선에서도 2열(12/22 현장 요청). 1을 주면 4열(끝 차선은 영상 3열·PLC 4열)로 돌아와 이 값이 폭을 정함도 봅니다.
    lanes를 적은 격자(226)에서 그 차선 YT를 못 봤을 때의 길도 2열인지, lanes가 없는 격자는 고르는 칸이 전과 같은지도 봅니다."""
    class _V:
        lanes = []

    def cols(pad, k, plc):
        cfg = dict(YT_DEFAULT_CONFIG) if pad is None else dict(YT_DEFAULT_CONFIG, grid_work_lane_pad_cols=pad)
        g = YTGridZones({"bounds": [{"x": 100 + 100 * i, "slope": 0.0} for i in range(11)]}, _V(), cfg, "selfcheck")
        g._scale((1280, 720))
        box = [105 + 100 * k, 200, 195 + 100 * k, 500]   # 점선 k번째 칸(열 2k~2k+1)에 선 YT·착지 상자
        if plc:
            g.etrk = {1: {"lane": f"{2 * k}-{2 * k + 1}", "kind": "chassis", "box": box}}
        W, D = g._work_cells(g._plc_work_cols(f"{2 * k}-{2 * k + 1}") if plc else g._work_lane_cols(box), g.rows_of(box))
        assert W == D, (pad, k, plc, W, D)
        return W[:2]

    for plc in (False, True):
        for k in (0, 4, 9):
            assert cols(None, k, plc) == (2 * k, 2 * k + 1), (k, plc, cols(None, k, plc))
        assert cols(1, 4, plc) == (7, 10), (plc, cols(1, 4, plc))
    assert cols(1, 0, False) == (0, 2) and cols(1, 9, False) == (17, 19) and cols(1, 0, True) == (0, 3) and cols(1, 9, True) == (16, 19)

    # lanes 격자(226 꼴, 차선 = 점선 2칸): 그 차선 YT를 못 봤을 때(_plc_work_cols None)의 영상·update·update_plc 길도 2열
    def lgrid(lean):
        g = YTGridZones({"bounds": [{"x": 100 + 100 * i, "slope": 0.0} for i in range(11)], "lanes": [[0, 2], [3, 5]]},
                        _V(), dict(YT_DEFAULT_CONFIG, grid_op_from_yt=True, grid_entry_state=True), "selfcheck")
        g._scale((1280, 720))
        g.lean = lean
        return g

    F = [410, 200, 590, 500]   # 차선 점선 3~5(열 6~9) 가운데, 폭 1.8칸(226 F 꼴)
    for lean, want in ((0, (6, 7)), (1, (6, 7)), (-1, (8, 9))):
        g = lgrid(lean)
        assert g._plc_work_cols("6-9") is None
        assert g._work_lane_cols(F) == want, (lean, g._work_lane_cols(F))                    # 영상 방식
        assert g._work_lane_cols(F, (6, 9)) == want, (lean, g._work_lane_cols(F, (6, 9)))    # update의 PLC 길
        drop = {"box": F, "T": None, "hds_open": True, "open": False, "lane": None}
        g.update_plc(0.0, drop, [], (1280, 720), entry=False)
        assert g.view["W"] is None                                                           # 차량진입 없으면 구역 없음(그대로)
        g.entry["6-9"] = {"on": True}
        g.update_plc(0.1, drop, [], (1280, 720), entry=False)
        assert g.view["W"][:2] == g.view["D"][:2] == want, (lean, g.view["W"])
        g.cfg = dict(g.cfg, grid_op_from_yt=False)                                           # 차량진입을 안 쓰는 카메라
        g.update_plc(0.2, drop, [], (1280, 720))
        assert g.view["W"][:2] == want, (lean, g.view["W"])
    # PLC 방식에서 YT가 보일 때(_plc_work_cols)도 같은 칸: 왼쪽으로 기울어 왼쪽 점선 칸까지 덮은 실린 컨테이너 상자(가운데는 6~7열),
    # 샤시만 잡힌 상자, 헤드 모두 밀리지 않는 쪽(lean -1이면 오른쪽) 칸. lean 0·+1에서도 차선(6~9열) 밖으로 안 나감. pad 1이면 예전 폭
    wide, chas, head = [400, 200, 580, 500], [510, 200, 590, 500], [520, 100, 580, 160]
    for lean in (-1, 0, 1):
        for kind, box in (("chassis", wide), ("chassis", chas), ("head", head)):
            g = lgrid(lean)
            g.etrk = {1: {"lane": "6-9", "kind": kind, "box": box}}
            c = g._plc_work_cols("6-9")
            assert c in ((6, 7), (8, 9)) and (lean != -1 or c == (8, 9)), (lean, kind, box, c)
            assert c == g._work_lane_cols(box, (6, 9)), (lean, kind, c)          # YT를 못 봤을 때의 길과 같은 규칙
            g.etrk = {}
            assert g._plc_work_cols("6-9") == c                                 # 안 보이면 마지막으로 정한 칸(그대로)
            g.cfg = dict(g.cfg, grid_work_lane_pad_cols=1)
            g.etrk = {1: {"lane": "6-9", "kind": kind, "box": box}}
            assert g._plc_work_cols("6-9") == (c[0] - 1, c[1] + 1), (lean, kind)
    # update_plc 길도 YT가 선 칸(F는 왼쪽 칸 6~7열, 샤시는 8~9열): 그 길에서 _plc_work_cols를 빼면 F 칸이 나와 잡힘(12/22 리뷰)
    g = lgrid(-1)
    g.etrk = {1: {"lane": "6-9", "kind": "chassis", "box": [510, 200, 590, 500]}}
    g.entry["6-9"] = {"on": True}
    g.update_plc(0.0, {"box": [410, 200, 520, 500], "T": None, "hds_open": True, "open": False, "lane": None}, [], (1280, 720), entry=False)
    assert g.view["W"][:2] == g.view["D"][:2] == (8, 9), g.view
    # 실제 길에서도 차선 안으로 맞춤: YT를 봤을 때(_plc_work_cols)와 update_plc에서 못 봤을 때, 상자가 차선 밖 칸에 걸려도 차선 6~9열 안
    for lean, box, want in ((-1, [540, 200, 720, 500], (8, 9)), (1, [280, 200, 460, 500], (6, 7))):
        g = lgrid(lean)
        g.etrk = {1: {"lane": "6-9", "kind": "chassis", "box": box}}
        assert g._plc_work_cols("6-9") == want, (lean, g._plc_work_cols("6-9"))
    g = lgrid(-1)
    g.entry["6-9"] = {"on": True}
    g.update_plc(0.0, {"box": [540, 200, 720, 500], "T": None, "hds_open": True, "open": False, "lane": None}, [], (1280, 720), entry=False)
    assert g.view["W"][:2] == (8, 9), g.view
    # 밀리지 않는 쪽 끝이 차선 밖 칸에 걸려도 그 차선 안 칸(226 차선 사이 빈 칸으로 안 나감), 차선을 모르면 F가 놓인 칸
    g = lgrid(1)
    assert g._work_lane_cols([280, 200, 460, 500], (6, 9)) == (6, 7) and g._work_lane_cols([280, 200, 460, 500]) == (4, 5)
    g = lgrid(-1)
    assert g._work_lane_cols([540, 200, 720, 500], (6, 9)) == (8, 9) and g._work_lane_cols([540, 200, 720, 500]) == (10, 11)
    # lanes가 없는 격자(216·236·246)는 고르는 칸이 전과 같음: _ground_lane의 cells 여부가 결과를 안 바꿈
    for lean in (-1, 0, 1):
        g = lgrid(lean)
        g.lanes = []
        for x in range(60, 1100, 7):
            for w in (60, 90, 135, 180):
                b = [x, 200, x + w, 500]
                assert g._ground_lane(b) == g._ground_lane(b, cells=True), (lean, b)
    # 화면 밖 가상 샤시: 화면 끝 높이의 차선(4호기 12/25 17:20 실제 값, 2번 차선 = 6~7열. 예전에는 1번 = 2~3열)
    g = YTGridZones({"bounds": [{"x": x, "slope": s, "curve": c} for x, s, c in (
        (323.2, 0.0258, 1.661e-4), (344.8, 0.0261, 1.532e-4), (399.7, 0.024, 1.25e-4), (421.5, 0.023, 1.157e-4),
        (475.6, 0.0207, 8.85e-5), (497.4, 0.0209, 7.57e-5), (550.5, 0.0202, 4.43e-5))], "gaps": [0, 2, 4]}, _V(), dict(YT_DEFAULT_CONFIG), "selfcheck")
    g._scale((1280, 720))
    g.lean = 1
    assert g._ground_lane([439, 740, 491, 993], cells=True) == g._ground_lane([441, 661, 490, 710], cells=True) == (6, 7)

    # 운전자 하차 칸(grid_driver_lane_cols): 켜면 다섯 가지 모두 열 = 작업 칸 열·행 그대로·다른 차선 헤드 칸 없음, 끄면 예전 칸
    class _V2(_V):
        rear_unit = staticmethod(lambda box: False)

    def drv(on, lanes, kind):
        grid = dict({"bounds": [{"x": 100 + 100 * i, "slope": 0.0} for i in range(11)]}, **({"lanes": lanes} if lanes else {}))
        g = YTGridZones(grid, _V2(), dict(YT_DEFAULT_CONFIG, grid_driver_lane_cols=on), "selfcheck")
        g._scale((1280, 720))
        g.lean = 0
        D, F = (8, 9, 6, 12), [505, 200, 595, 500]
        head, far = [520, 100, 580, 160], [820, 300, 880, 360]   # 작업 차선(열 8~9) 헤드 / 세 칸 옆 차선 헤드(행도 다름: 열만 옮기면 칸이 둘)
        g.view = {"hds_on": True, "W": D, "D": D, "T": {}, "DRV": [], "DRV_SRC": None}
        unit = {"armed": True, "chassis_source": "detected", "head_seen_ago": 1.0, "chassis_box": F}
        if kind == "head":     # update의 head·head_seen과 같은 호출(update 전체는 아래 upd·upd226)
            return g._drv_lane(g._driver_cells([h for h in (head, far) if g._in_work_lane(h, D)]), D)
        if kind == "plc":
            g.update_plc(0.0, {"box": F, "T": None, "hds_open": True, "open": False, "lane": None}, [head, far], (1280, 720))
            assert g.view["D"][:2] == (8, 9), g.view["D"]
        elif kind == "unit":
            g.use_unit_heads([dict(unit, head_box=head), dict(unit, head_box=far)])
        elif kind == "exit":
            g.wl, g.entry = 0, {0: {"on": True, "stood": True, "exit": {"head"}, "exit_head": [520, 0, 580, 40], "dir": -1}}
            g.keep_exit_head()
        elif kind == "edge":
            g.add_edge_drivers([dict(unit, chassis_source="chassis_only", head_seen_ago=None, chassis_box=[505, 0, 595, 400])])
        return list(g.view["DRV"])

    old = {"head": [(7, 11, 1, 5), (13, 17, 7, 11)], "exit": [(7, 10, 0, 1)], "edge": [(7, 11, 0, 2)]}
    for lanes in (None, [[0, 2], [3, 5]]):
        for kind in ("head", "plc", "unit", "exit", "edge"):
            off, on = drv(False, lanes, kind), drv(True, lanes, kind)
            assert off == old.get(kind, old["head"]), (lanes, kind, off)                # 끄면 예전 칸
            assert on == [(8, 9) + off[0][2:]], (lanes, kind, on)                       # 켜면 열 8~9, 행 그대로, 옆 차선 헤드 칸 없음

    # 작업 차선(열 8~9, x 500~600)에 선 헤드에만 칸: 키운 칸(5열)이 겹쳐도 바로 옆 차선 헤드는 옮겨 그리지 않음
    def kept(lean, lanes, box, edge=False):
        grid = dict({"bounds": [{"x": 100 + 100 * i, "slope": 0.0} for i in range(11)]}, **({"lanes": lanes} if lanes else {}))
        g = YTGridZones(grid, _V2(), dict(YT_DEFAULT_CONFIG), "selfcheck")
        g._scale((1280, 720))
        g.lean = lean
        g.update_plc(0.0, {"box": [505, 200, 595, 500], "T": None, "hds_open": True, "open": False, "lane": None},
                     [] if edge else [box], (1280, 720))
        assert g.view["D"][:2] == (8, 9), (lean, lanes, g.view["D"])
        if edge:
            g.add_edge_drivers([{"armed": True, "chassis_source": "chassis_only", "head_seen_ago": None, "chassis_box": box}])
        assert all(c[:2] == (8, 9) for c in g.view["DRV"]), g.view["DRV"]
        return bool(g.view["DRV"])

    hb = lambda cx: [cx - 30, 100, cx + 30, 160]
    over = {0: [525, 100, 615, 160], 1: [520, 100, 620, 160], -1: [480, 100, 580, 160]}   # 기운 쪽으로 한 열 넘어간 작업 차선 헤드
    for lean in (0, 1, -1):
        for lanes in (None, [[0, 2], [3, 5]]):
            assert kept(lean, lanes, hb(550)) and kept(lean, lanes, over[lean]), (lean, lanes)
            for cx in (625, 675):   # 오른쪽 옆 차선(가운데 10·11열): lanes 격자에서는 차선 밖
                assert not kept(lean, lanes, hb(cx)), (lean, lanes, cx)
            # 가운데 6·7열: lanes 없는 격자는 왼쪽 옆 차선, lanes 격자는 같은 차선(점선 3~5)의 다른 점선 칸
            assert [kept(lean, lanes, hb(cx)) for cx in (425, 475)] == [bool(lanes)] * 2, (lean, lanes)
        assert not kept(lean, [[0, 2], [3, 5]], hb(350)) and not kept(lean, [[0, 2], [3, 5]], hb(250))   # 차선 사이 빈 칸 / 다른 차선
    assert kept(0, None, [505, 0, 595, 400], edge=True) and not kept(0, None, [590, 0, 690, 400], edge=True)   # 화면 끝 칸은 샤시로

    # update()를 실제로 지나는 장면(12/22 리뷰: 위 검사는 update를 안 불러, 그 안의 고친 줄을 main 꼴로 되돌려도 통과했음)
    class _V3(_V2):
        loaded_at = grab_model = hit_since = None
        flow_on = False
        surely_empty = staticmethod(lambda t: False)

    B11 = [{"x": 100 + 100 * i, "slope": 0.0} for i in range(11)]

    def upd(seen, mem, on=True):
        """영상 방식(숫자 차선). 착지 자리(x 505~640)가 기운 쪽(오른쪽)으로 한 열 넘어가도 작업 칸은 8~9열."""
        v = _V3()
        v.lanes = [{"id": 0, "landing": {"40": [505, 200, 640, 500]}, "x_band": [450, 650], "L0": {"40": 300.0}}]
        g = YTGridZones({"bounds": B11}, v, dict(YT_DEFAULT_CONFIG, grid_driver_lane_cols=on), "selfcheck")
        g._scale((1280, 720))
        g.lean = 1
        for t in (0.0, 1.0):   # 스프레더가 차선에 0.5초 넘게 잡혀야 다가옴 단계로 켜짐
            g.head_mem = mem and (t, mem, 1)
            g.update(t, {"vision": {"state": "DISCHARGE_DOWN", "lane": 0, "s": 1.5}, "box": [505, 200, 640, 500],
                         "driver_heads": seen}, [], (1280, 720))
        assert g.view["hds_on"] and g.view["D"][:2] == (8, 9), g.view
        return list(g.view["DRV"]), g.view["DRV_SRC"]

    own, side, memb = [520, 100, 580, 160], [595, 300, 655, 360], [520, 520, 580, 580]   # side: 바로 옆 차선(가운데 10열), 다른 행
    assert upd([own, side], None) == ([(8, 9, 1, 5)], "head")                  # 옆 차선 헤드는 옮겨 그리지 않음
    assert upd([side], memb) == ([], None)   # 옆 차선 헤드만 보이면 기억이 있어도 칸 없음(기억으로 넘기는 고침은 12/22 재생에서 효과 없어 뺌)
    assert upd([], memb) == ([(8, 9, 13, 17)], "head_seen")                    # 헤드가 안 보이면 기억 헤드(전과 같음)
    assert upd([side], None) == ([], None)                                     # 옆 차선 헤드만 보임, 기억 없음
    assert upd([own, side], memb, on=False) == ([(7, 11, 1, 5), (8, 12, 7, 11)], "head")    # 끄면 예전 칸

    def upd226(F, etrk):
        """226 꼴(lanes 격자, PLC 상태 흐름: 차선 키가 문자열 "6-9"). 차량진입은 손으로 켬(_entry는 이번에 안 바뀜)."""
        g = YTGridZones({"bounds": B11, "lanes": [[0, 2], [3, 5]]}, _V3(),
                        dict(YT_DEFAULT_CONFIG, grid_op_from_yt=True, grid_entry_state=True), "selfcheck")
        g._scale((1280, 720))
        g.lean = -1
        g._entry = lambda *a, **k: None
        for t in (0.0, 1.0, 2.0):
            g.plc_F = F
            g.update(t, {"vision": {"state": "DISCHARGE_DOWN", "lane": "6-9", "s": 1.5, "hold": True}, "box": F, "kind": "carry",
                         "driver_heads": [[420, 100, 480, 160], [520, 300, 580, 360], [620, 500, 680, 560]]},
                     [], (1280, 720), plc_cargo="DISCHARGE")
            g.entry["6-9"] = dict(g.entry.get("6-9") or {}, on=True, t_on=0.0, stopped=True, stood=True, again=None,
                                  cargo="DISCHARGE", exit=set(), dir=1)
            g.etrk = etrk
        assert g.view["hds_on"], g.view
        return g.view["D"][:2], list(g.view["DRV"])

    # YT를 못 봤으면 F가 놓인 칸(차선 6~9열 안), 봤으면 그 샤시가 선 칸. 하차 칸은 같은 차선 헤드 둘(다른 점선 칸 포함)만, 차선 밖 헤드는 없음
    assert upd226([400, 200, 490, 500], {}) == ((6, 7), [(6, 7, 1, 5), (6, 7, 7, 11)])
    assert upd226([480, 200, 640, 500], {}) == ((8, 9), [(8, 9, 1, 5), (8, 9, 7, 11)])   # F가 차선 밖 칸으로 넘어가도 차선 안
    assert upd226([400, 200, 490, 500], {1: {"lane": "6-9", "kind": "chassis", "box": [505, 150, 595, 600]}})[0] == (8, 9)

    # 사람 판정(grid_person_center, 기본 끔): 판정기 process를 실제로 돌려 구역 안으로 센 사람 번호를 봄. 구역 x 500~600, y 200~500
    def inside(kind, lean=None, **cfg):
        det = YTZonePersonDetector(dict(cfg, use_roi=False))
        unit = dict({"uid": None, "cycle": 0, "chassis_box": [500, 200, 600, 500], "plc": None},
                    **({"grid": kind} if kind else {}), **({"lean": lean} if lean is not None else {}))
        det.zone_shapes = lambda snapshot: [(unit, [(500, 200), (600, 200), (600, 500), (500, 500)])]
        pc = TOPDOWN_CLASS_NAMES.index("PERSON")
        rows = [[540, 300, 560, 330, 1, 0.9, pc],    # 1: 다 안
                [570, 300, 610, 330, 2, 0.9, pc],    # 2: 오른쪽 경계에 걸침, 가운데 점(590)은 안
                [585, 300, 625, 330, 3, 0.9, pc],    # 3: 오른쪽 경계에 걸침, 가운데 점(605)은 밖
                [540, 185, 560, 225, 4, 0.9, pc],    # 4: 위 끝선에 걸침, 가운데 점(y 205)은 안
                [700, 300, 720, 330, 5, 0.9, pc]]    # 5: 다 밖
        det.process(None, None, None, 0, yt_snapshot={"timestamp": 1.0}, topdown_tracks=rows)
        return sorted(det.inside_since)

    for kind in ("work", "driver"):
        assert inside(kind) == [1], kind                                             # 기본(끔): 상자 전체가 안이어야
        assert inside(kind, grid_person_center=True) == [1, 2, 4], kind              # 켬: 가운데 점. 위 끝선에 걸친 사람도 새로 걸림
        assert inside(kind, grid_person_center=True, grid_person_full_inside=False) == [1, 2, 4], kind   # 작업·하차 칸은 이 설정이 먼저
    for on in (False, True):   # 차로(밀리는 쪽 −1이면 오른쪽 절반 네 모서리)와 격자가 아닌 구역(조금만 겹쳐도 안)은 켜도 그대로
        assert inside("traffic", lean=-1, grid_person_center=on) == [1], on
        assert inside("traffic", lean=1, grid_person_center=on) == [1, 2], on
        assert inside(None, grid_person_center=on) == [1, 2, 3, 4], on
    return True


def _selfcheck_entry_cargo():
    """자체 검사(앱은 안 부름. 손으로, _selfcheck_hds_work_lane처럼 사본 폴더에서: python3 -c "import multi_event_hjit as m; m._selfcheck_entry_cargo()"):
    차량진입을 켤 때 YT 관측 기록 비우기와 작업 구분 처음 값 고정(_entry_set, update)을 실제로 지나는 세 장면(12/22).
    빈 스프레더가 차선 위에 떠 있고 20ft 실은 YT가 옴. 10Hz."""
    class _V:
        lanes = [{"id": 0, "landing": {"40": [505, 200, 595, 500]}, "x_band": [450, 650], "L0": {"40": 300.0}}]
        loaded_at = grab_model = hit_since = None
        flow_on = False
        surely_empty = staticmethod(lambda t: False)
        rear_unit = staticmethod(lambda box: False)

    def run(scene):
        v = _V()
        v.heads, v.bases = {}, {}
        g = YTGridZones({"bounds": [{"x": 100 + 100 * i, "slope": 0.0} for i in range(11)]}, v,
                        dict(YT_DEFAULT_CONFIG, grid_op_from_yt=True, grid_entry_state=True), "selfcheck")
        obj = lambda box, tid, name: _YTObj(box, tid, 0.9, name, TOPDOWN_CLASS_NAMES.index(name))
        seen = []   # 켠 뒤 프레임마다 (boot, 고정 값, 창 안 관측 수)
        for i in range(60):
            t, objs = i / 10, []
            if scene == "boot":       # 이미 선 YT. 실림 관측 3번 뒤 컨테이너가 가려져 헤드만 보임
                objs = [obj([520, 520, 580, 580], 1, "YT_HEADER")] + ([obj([505, 200, 595, 500], 2, "CONTAINER_20FT")] if i < 3 else [])
            else:
                if scene == "prev" and i < 20:   # 앞 YT의 빈 샤시 관측 20번(움직이는 중이라 시작 직후 길로는 안 켜짐)
                    objs = [obj([505, 200 + 10 * i, 595, 500 + 10 * i], 9, "YT_CHASSIS_EMPTY")]
                y = min(30 * (i - 20), 520)     # 2초부터 위 끝에서 들어와 섬
                if i >= 20:
                    objs += [obj([520, y, 580, y + 60], 1, "YT_HEADER"), obj([505, y - 320, 595, y - 20], 2, "CONTAINER_20FT")]
            g.update(t, {"vision": {"state": "EMPTY_HOVER", "lane": 0, "s": 1.5, "grab": False}, "box": None, "driver_heads": []},
                     objs, (1280, 720))
            e = g.entry.get(0)
            if e and e["on"]:
                seen.append((bool(e.get("boot")), e["cargo"], len(g.ytlog.get(0) or ())))
        return seen

    # 앱 시작 직후 이미 선 YT: 기록을 안 비우고 관측 3번뿐이어도 켠 프레임에 바로 고정(main과 같음)
    assert run("boot")[0] == (True, "LOAD", 3), run("boot")[0]
    for scene in ("enter", "prev"):
        s = run(scene)
        assert s[0] == (False, None, 0), (scene, s[0])                                      # 들어와서 켬: 켠 프레임에 기록을 비움
        assert all(c is None for _, c, n in s if n < 10), (scene, s)   # 관측 10번 전에는 고정 안 함(안 비우면 prev는 켠 프레임에 DISCHARGE)
        assert [c for _, c, n in s if n >= 10] and all(c == "LOAD" for _, c, n in s if n >= 10), (scene, s)   # 10번 뒤 LOAD


def segment_in_polygon(a, b, poly):
    """선분 a-b에서 다각형 poly 안에 든 부분들 [((x, y), (x, y)), …](오목한 다각형이면 여러 토막)."""
    (ax, ay), (bx, by) = a, b
    dx, dy = bx - ax, by - ay
    pts = [(float(p[0]), float(p[1])) for p in poly]
    cuts = [0.0, 1.0]
    for (px, py), (qx, qy) in zip(pts, pts[1:] + pts[:1]):
        ex, ey = qx - px, qy - py
        den = dx * ey - dy * ex
        if abs(den) > 1e-9:
            s, u = ((px - ax) * ey - (py - ay) * ex) / den, ((px - ax) * dy - (py - ay) * dx) / den
            if 0.0 < s < 1.0 and 0.0 <= u <= 1.0:
                cuts.append(s)
    cuts.sort()
    contour = np.array(pts, np.float32)
    at = lambda s: (ax + dx * s, ay + dy * s)
    return [(at(s), at(e)) for s, e in zip(cuts, cuts[1:])
            if e - s > 1e-6 and cv2.pointPolygonTest(contour, at((s + e) / 2), False) >= 0]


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
        self._plc_note = None   # PLC·CPS 매칭 결과 로그(바뀔 때만)
        self._stats = None      # 10초 동안 topdown에서 본 컨테이너·탱크 수([YT] stats 로그)
        # 가상 샤시 값(virtual_chassis). 헤드+샤시 짝을 볼 때마다 그 짝으로 바꿉니다(_learn_chassis).
        self.hint = dict(self.config["virtual_chassis"])
        self.spreader_seen = None   # 작업장 ROI에 닿은 스프레더를 마지막으로 본 시각
        self.spreader_roi = None
        self.ground_len = None   # 땅 높이 40ft 길이(픽셀): 감시를 켠 컨테이너·빈 샤시 YT에서 배움(spreader_units 땅 자리 계산)
        self.gantry_at = None   # PLC gantry_cmd가 마지막으로 true였던 시각
        self.pass_q, self.pass_first, self.pass_stood = {}, {}, set()   # 빈 샤시 통과: 샤시 추적 번호별 1초 기록·F 아래 처음 본 시각·섰음
        self.pass_since = self.pass_last = self.pass_F = None   # pass_F: (시각, 마지막 착지 자리 F)
        self.pass_spots = {}   # 착지 자리 아래 섰던 샤시·컨테이너 추적 번호 → (마지막으로 본 시각, 상자): 새 번호가 그 자리에서 나오면 섰던 것
        self.pass_coast = {}   # 짐에 가려 안 보이는 지나가는 YT: 추적 번호 → (F 아래 처음 본 시각, 마지막으로 본 시각, 상자, 차선 방향 속도, 물체)
        # PLC 낙하 위치 방식(카메라 설정 yt_head_crush.plc_drop, 226 보정값이라 코드 기본값 없음, _plc_drop). 값이 빠지면 안 씀.
        drop_cfg = self.config.get("plc_drop")
        missing = [k for k in ("ref_w", "ref_h", "land_t0", "land_x0", "land_q", "land_y", "width_px", "len_px",
                               "lock_lift", "t_still", "t_still_sec", "hold_sec", "min_ioa", "hds_margin_w", "hds_margin_l")
                   if k not in (drop_cfg or {})]
        self.drop_cfg = drop_cfg if drop_cfg and not missing else None
        if drop_cfg and missing:
            logger.warning(f"[YT] {name} plc_drop에 {', '.join(missing)} 값이 없어 PLC 낙하 위치 판정을 안 씀(컨테이너 추적으로 판정)")
        if self.config.get("spreader_proxy"):
            logger.info(f"[YT] {name} 스프레더 방식 켬(PLC를 못 쓸 때): {self.config['spreader_proxy']}")
        vmap = self.config.get("vision_map")
        self.vision = VisionCraneState(vmap, self.config, name) if self.config.get("yt_vision_state") and vmap else None
        self.grid = None
        self.view_grid = None   # vision_map이 없어도 격자선으로 YT 작업·하차 구역의 좌우 폭을 정합니다.
        if self.config.get("vision_grid"):
            try:
                grid = YTGridZones(self.config["vision_grid"], self.vision, self.config, name)
                if self.vision is not None:
                    self.grid = grid
                else:
                    self.view_grid = grid
                    logger.info(f"[YT GRID] {name} 차선 {len(grid.lane_cells)}개, HDS 폭은 작업 차선과 좌우 격자 한 칸씩")
            except (KeyError, TypeError, ValueError) as e:
                logger.warning(f"[YT] {name} vision_grid를 못 읽어 격자 구역을 안 씀: {e}")
        if self.config.get("yt_vision_state"):
            logger.info(f"[YT] {name} 영상 크레인 상태 {'켬' if self.vision else '못 켬(vision_map 없음)'}: "
                        f"차선 {len(self.vision.lanes) if self.vision else 0}개")
        self._proxy_off_logged = False   # 스프레더 방식 설정이 화면 방향과 안 맞아 끈 것을 한 번만 남김(_usable_proxy)
        self._lock_prev, self._lock_h, self._lifted = None, None, False
        self._came_down = False    # 마지막 잠김 뒤 안 잠긴 빈 스프레더가 내려온 적 있음(적하 창 조건)
        self._plc_hist = deque()   # (시각, trolley_pos, hoist_pos), t_still_sec 동안
        self._pstate = None        # PLC 상태 흐름의 지난 영상 상태 이름(_plc_state)
        self._t_last = self._t_prev = None   # 마지막 T와 그 전에 다른 값이었던 T(다가옴 판단)
        self._drop_held = None     # 열려 있는 창의 종류·F·위험구역·T(닫힐 때 close_grace_sec 동안 이어 씀)
        self._grace_since = None   # 열린 창이 닫힐 조건이 된 시각
        self._hds_open = False     # 사람 진입 위험구역이 켜져 있는지(바뀔 때 로그)
        self.carry = 0             # 낙하 위치 창이 열린 횟수
        # 화면 속 차선 방향(단위 벡터, 앞뒤 구별 없음): 헤드가 헤드 길이 이상 실제로 달린 이동(_YTUnit.travel)을 모아 정합니다
        # (11/30). 위험구역(노랑)을 차선과 평행한 사변형으로 그리는 데 씁니다(yt_lane_polygon). 켠 뒤 YT가 한 대 달리기 전에는 None.
        self.lane_dir = None
        self._mode = None          # 지난 프레임 판정 방식("plc"/"vision", 격자 있을 때): 바뀌면 격자·영상 상태를 비움(reset_job, grid_entry_state 켤 때만)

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

    def update(self, fid, t, tracks, roi_poly=None, frame_size=None, plc=None, lane=None):
        """프레임 하나를 반영합니다. tracks는 topdown 트랙 [x1, y1, x2, y2, 추적 번호, 점수, 클래스] 배열(t_topdown),
        roi_poly는 카메라 작업 차선 ROI(초록, 픽셀), frame_size는 (가로, 세로) 픽셀,
        plc·lane은 plc_cps_now()의 값입니다(None이면 영상만으로 판정)."""
        with self.lock:
            key = (fid, float(t))
            if key == self.frame_key:
                return self.snapshot
            self.frame_key = key
            t = float(t)
            cfg = self.config
            objects = _yt_parse_tracks(tracks)
            contour = polygon_contour(roi_poly) if cfg["use_roi"] else None
            roi = contour.tolist() if contour is not None else None
            names = yt_spreader_names(cfg)
            # 배 쪽 일반·그랩 스프레더는 작업장에 상자 끝이라도 닿아야 모든 YT 판정에 넣습니다.
            # 밖에서 보이면 즉시 해제하고, 아예 검출이 없을 때만 마지막 접촉을 잠시 유지합니다.
            before = len(objects)
            if contour is not None:
                objects = [o for o in objects if o.name not in names or box_overlaps_polygon(o.box, contour)]
            spreaders = [o for o in objects if o.name in names]
            if spreaders:
                self.spreader_seen = t
            elif len(objects) != before or roi != self.spreader_roi:
                self.spreader_seen = None
            self.spreader_roi = roi
            present = self.spreader_seen is not None and 0 <= t - self.spreader_seen <= cfg["lost_grace_sec"]
            roi_active = roi is None or present
            heads = [o for o in objects if o.name in cfg["head_classes"]]
            chassis = [o for o in objects if o.name in cfg["empty_chassis_classes"]]
            containers = [o for o in objects if o.name in cfg["container_classes"]]
            self._log_stats(t, containers)
            vehicles = [o for o in objects if o.name in cfg["vehicle_classes"]]
            if roi is not None:
                heads = [o for o in heads if point_in_polygon(roi, *_yt_center(o.box))]
                chassis = [o for o in chassis if point_in_polygon(roi, *_yt_center(o.box))]

            matched = set()
            half_classes = cfg["half_chassis_classes"]
            if plc is not None and plc["gantry_cmd"] is True:
                self.gantry_at = t
            # gantry_cmd는 이동 중 1~2초마다 깜빡여서 마지막 true에서 5초까지 이동 중으로 봅니다(PLC 없으면 안 봄).
            gantry = plc is not None and self.gantry_at is not None and t - self.gantry_at <= 5.0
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
                unit.observe(head, ch, t, cfg, self.hint, gantry)
                if unit.travel is not travel:
                    self._learn_lane(unit.travel)
            for ch in chassis:
                if any(ch is paired for _, paired in pairs):
                    continue
                # 헤드와 짝이 안 된 빈·반 샤시: 그 자리(샤시 박스 안)에 YT가 있으면 그 YT가 본 것으로, 없으면 샤시만 보인 YT로 감시합니다.
                unit = next((u for u in self.units if not u.from_container and _yt_point_in_box(_yt_center(ch.box), u.chassis_box)), None)
                if (unit is not None and unit.armed and cfg["container_units"]
                        and calculate_iou(ch.box, unit.chassis_box) < 0.5):
                    continue   # 감시 중인 자리를 지나가는 다른 차 샤시: 그 YT를 옮기거나 끝내지 않음(12/09 4-2 11:29:48)
                if unit is None:
                    unit = _YTUnit(self.next_uid, None, ch, t, ch.name in half_classes, self.name)
                    self.next_uid += 1
                    self.units.append(unit)
                elif unit.uid in matched:
                    continue
                matched.add(unit.uid)
                unit.observe(None, ch, t, cfg, self.hint)
            if cfg["container_units"]:
                for c in containers:
                    # 컨테이너로 만든 YT끼리만 짝지음. 감시 중이면 겹침 0.5 이상만(옆 차선으로 지나가는 짐이 갱신 못 하게).
                    unit = next((u for u in self.units if u.from_container and not u.from_spreader and u.uid not in matched and (
                        calculate_iou(c.box, u.chassis_box) >= 0.5 if u.armed
                        else _yt_point_in_box(_yt_center(c.box), u.chassis_box))), None)
                    if unit is None:
                        if any(u.from_container and not u.from_spreader and u.armed and _yt_point_in_box(_yt_center(c.box), u.chassis_box)
                               for u in self.units):
                            continue   # 감시 중인 자리 위를 지나가는 짐: 새 YT도 만들지 않음
                        unit = _YTUnit(self.next_uid, None, c, t, False, self.name)
                        unit.from_container = True
                        self.next_uid += 1
                        self.units.append(unit)
                    matched.add(unit.uid)
                    unit.observe(None, c, t, cfg, self.hint)
                    unit.cover_seen = t
            if cfg["spreader_units"] and frame_size:
                self._spreader_units(spreaders, t, frame_size, matched, cfg)
            target = yt_plc_target(plc, lane, cfg) if frame_size else None
            drop = self._plc_drop(t, plc, frame_size)
            if drop is not None and self.grid is not None:
                # 헤드가 붙는 샤시 끝 = 그 차선 YT의 실제 진행 방향 쪽. 설정값(plc_drop head_end)은 방향을 모를 때만(226 12/19: 설정은 "bottom"인데
                # 10시부터 YT가 위로 들어와 샤시 뒤에 내리는 20ft를 헤드 위로 보고 22:04~23:43에 20건 울림)
                self.grid._scale(frame_size)
                gl = self.grid.plc_lane(drop["T"], drop["box"])
                d = self.grid.work_dir(f"{gl[0][0]}-{gl[0][1]}") if gl else None   # 트롤리가 어느 차선인지 모르면 다른 차선 방향을 빌리지 않음
                if d:
                    drop["head_end"] = "bottom" if d > 0 else "top"
            if self.grid is not None and frame_size:
                mode = "vision" if drop is None and target is None else "plc"
                if self._mode not in (None, mode) and cfg.get("grid_entry_state"):
                    self.grid.reset_job(t, f"{self._mode} → {mode}")
                self._mode = mode
            if self.grid is not None and not (drop is None and target is None):
                self.grid.sure_t = t   # PLC 방식은 잠김 신호로 켜므로 늘 확인됨
            if drop is None and target is None and self.vision is not None and frame_size:
                # 영상 크레인 상태: 이 카메라는 늘 이 상태로 판정(UNKNOWN이면 구역·헤드압착 없음)
                if self.grid is not None and spreaders:
                    self.grid.sure_t = t
                drop = self.vision.update(t, spreaders, containers, heads, frame_size, bases=chassis + containers)
                if self.grid is not None:
                    self.grid.update(t, drop, objects, frame_size)   # 켜는 시점(open·hds_open)과 칸 구역
                self.vision.chain_hit(t, drop)
            nomap = self._nomap_units(drop, roi_active)
            proxy = self._usable_proxy(frame_size) if drop is None and target is None and frame_size else None
            locked = cfg["keep_while_locked"] and plc is not None and plc["spreader_twistLock"] is True
            for unit in self.units:
                # 샤시 위 컨테이너(선적 건너뛰기): 가운데가 이 YT 구역(container_search_zone) 안이고 스프레더와 안 겹침(매달린 짐 아님).
                # 윗면이 원근으로 샤시 상자보다 크고 비켜 보여(226 04:55 컨테이너 [295,110,440,519] 대 샤시 [387,282,468,548])
                # 상자 겹침 비율로는 못 셈. 옆 차선(약 116px) 짐은 구역 밖.
                zone = unit.container_search_zone(cfg)
                loaded = [list(c.box) for c in containers if _yt_point_in_box(_yt_center(c.box), zone)
                          and not any(_yt_intersection(c.box, sp.box) >= 0.3 * min(_yt_box_area(c.box), _yt_box_area(sp.box))
                                      for sp in spreaders)]
                if loaded:
                    unit.loaded_seen = t
                    unit.loaded_boxes = loaded
                # 헤드를 들어오며 화면 끝에서만 보고 밖에 세운 YT도 같습니다(12/09 4-2: 헤드를 본 적 있는 유닛이라 처음 조건에서 빠짐).
                if (cfg["arm_on_cover"] and not unit.armed and not unit.from_spreader
                        and any(_yt_point_in_box(_yt_center(o.box), zone) for o in containers + spreaders + vehicles)):
                    unit.cover_seen = unit.last_seen = t
                waited = unit.waited
                was_armed = unit.armed
                unit.update_arming(t, cfg)
                if unit.armed and not was_armed and not unit.from_spreader and not unit.half and unit.length > 1.0:
                    self.ground_len = unit.length   # 감시를 켠 YT 길이(반 샤시는 이미 2배) = 땅 높이 40ft
                if unit.from_spreader and unit.armed and t - unit.armed_at > cfg["spreader_max_sec"]:
                    logger.info(f"[YT] {self.name} YT{unit.uid} 감시 끝(스프레더 {cfg['spreader_max_sec']:g}초 넘게 멈춤): 세워 둔 스프레더로 봄")
                    unit.disarm()
                    unit.sp_moved = False
                if cfg["arm_on_cover"] and unit.waited and not waited:
                    # 시험용(12/09 4-2): 짐·스프레더로도 못 켰으면 그때 구역과 물체 가운데를 남깁니다.
                    logger.info(f"[YT] {self.name} YT{unit.uid} 짐·스프레더 확인: 헤드 {unit.head is not None}, 구역 "
                                f"{[round(v) for v in zone]}, 물체 가운데 "
                                f"{[(o.name, [round(v) for v in _yt_center(o.box)]) for o in containers + spreaders + vehicles][:6]}")
                unit.plc = None if target is None else {
                    "over": yt_plc_over(target, unit.chassis_box, unit.axis, frame_size), "size": target["size"],
                    "cps_lane": target["cps_lane"], "trolley_lane": target["trolley_lane"]}
                unit.spreader_over = unit.proxy = None
                if not roi_active:
                    # 재진입하면 이전 컨테이너 이탈·헤드압착 시간을 이어 세지 않습니다. YT 정차 상태는 유지합니다.
                    unit.container = unit.container_seen = unit.evaluation = unit.dev_since = None
                    unit.drop = unit.drop_since = unit.drop_box = unit.spreader_seen = None
                elif unit.from_container:
                    # 짐을 집거나 내릴 때 스프레더에 가려도 감시 유지. 다른 물체로는 유지하지 않음(지나가는 차).
                    if unit.armed and any(_yt_point_in_box(_yt_center(sp.box), unit.chassis_box) for sp in spreaders):
                        unit.last_seen = t
                elif unit.uid in nomap:
                    unit.track_container(containers, spreaders, t, cfg)
                    unit.spreader_over = present
                elif unit.armed and drop is not None:
                    if drop.get("vision") is None:   # 영상 크레인 상태는 헤드압착을 상태가 직접 셈(vision_hit)
                        unit.check_drop(drop, t, cfg, self._head_owner(unit, t, cfg), heads)
                    else:   # 지도에 없는 차선에서 세던 값(_nomap_units)은 이어 쓰지 않음
                        unit.container = unit.container_seen = unit.evaluation = unit.dev_since = None
                elif unit.armed and proxy:
                    unit.check_drop(self._spreader_drop(unit, spreaders, t, proxy, frame_size, cfg), t, cfg)
                elif unit.armed:
                    unit.track_container(containers, spreaders, t, cfg)
                if unit.armed and unit.plc is None and drop is None and unit.spreader_over is None:
                    unit.spreader_over = present
                    if unit.spreader_over != unit.sp_zone:
                        unit.sp_zone = unit.spreader_over
                        logger.info(f"[YT] {self.name} YT{unit.uid} 위험구역 {'켬(스프레더 보임)' if unit.spreader_over else '끔(스프레더 안 보임)'}")
                if unit.armed and not unit.from_container:
                    unit.keep_alive(heads + chassis + containers + spreaders + vehicles, t, cfg)
                    if locked and t - unit.last_seen > cfg["release_sec"]:
                        if unit.kept_cycle != unit.cycle:
                            unit.kept_cycle = unit.cycle
                            logger.info(f"[YT] {self.name} YT{unit.uid} {t - unit.last_seen:.1f}초 동안 안 보이지만 스프레더가 "
                                        f"잠겨 있어 감시 유지(마지막으로 본 자리로 판정)")
                        unit.kept_until = t
            for unit in self.units[:]:
                self._replace_departed(unit, t)
            for unit in self.units:
                if unit.kept_until == t:
                    continue   # 잠김 동안 유지(keep_while_locked)
                gone = t - unit.last_seen
                if gone > cfg["release_sec"]:
                    what = "그 자리에 헤드·빈 샤시·컨테이너·스프레더·차량이" if unit.armed else "헤드·빈 샤시가"
                    unit.log_restart(t, cfg, f"{what} {gone:.1f}초 동안 안 보임(기준 {cfg['release_sec']:g}초)")
            self.units = [unit for unit in self.units if unit.kept_until == t or t - unit.last_seen <= cfg["release_sec"]]
            self._log_plc(target)
            if drop is not None and roi_active:
                drop["pass_hit"] = self._pass_chassis(t, heads + chassis, drop, frame_size, containers)
            else:
                self._pass_chassis(t, heads + chassis, None, frame_size, containers)
            # 화면 스레드가 잠금 없이 읽으므로 다 채운 뒤 한 번에 바꿉니다. 채우는 도중에 공개하면 구역은 켜짐인데 좌표가 없는 상태를
            # 그리다 프로그램이 꺼집니다(4호기 12/25 14:29).
            snap = {"timestamp": t, "units": [unit.view(t, cfg) for unit in self.units], "drop": drop,
                    "lane_dir": self.lane_dir, "spreader_roi_active": roi_active}
            if self.grid is not None and drop is not None and frame_size:
                if drop.get("vision") is None:
                    if self.vision is not None:
                        self.vision.work_base = None   # PLC 창 프레임: 영상 작업 자리가 낡았으니 뒤 YT 가리기 안 씀
                    # PLC 낙하 위치 방식(2-2 226): 켜는 시점은 PLC, 위험구역은 격자 칸(12/10 사용자 "2번"). 하차 헤드는 driver_zones와
                    # 같은 기준(감시 중, 샤시가 F에 걸림, 헤드를 본 YT)
                    F = drop.get("box")
                    sec = float(cfg.get("plc_driver_head_sec") or 0)
                    heads = [yt_unit_head(u) for u in snap["units"] if F is not None and u["armed"]
                             and u["chassis_source"] != "chassis_only" and _yt_intersection(u["chassis_box"], F) > 0
                             and (sec <= 0 or (u.get("head_seen_ago") is not None and u["head_seen_ago"] <= sec))]
                    if cfg.get("grid_op_from_yt") and cfg.get("grid_entry_state"):
                        # (12/13 밤 사용자 "지금 로직의 state 조건을 PLC로") 영상 방식과 같은 격자 상태 흐름에 PLC 값을 넣음. 헤드압착 창(open)은 PLC 그대로
                        g = self.grid
                        g._scale(frame_size)
                        gl = g.plc_lane(drop.get("T"), F) if F is not None else None
                        lid = f"{gl[0][0]}-{gl[0][1]}" if gl else None   # 차선 키 = 격자 차선 열(영상 지도 차선 있든 없든 같게)
                        g.plc_F = F
                        d2 = dict(drop, vision=dict(self._plc_state(t, plc, lid), hold=drop["hds_open"]), driver_heads=heads)
                        g.update(t, d2, objects, frame_size,
                                 plc_cargo={"carry": "DISCHARGE", "loading": "LOAD"}.get(drop["kind"], "LOAD" if getattr(self, "_pickup", False) else None))
                        if lid is not None:
                            drop["hds_open"] = d2["hds_open"]
                        else:
                            # PLC 차선을 모름(트롤리가 어느 차선 구간·snap_t 안에도 없음): 예전 PLC 창 구역
                            g.update_plc(t, drop, heads, frame_size, objects, entry=False)
                    else:
                        self.grid.update_plc(t, drop, heads, frame_size, objects)
                else:
                    self.grid.use_unit_heads(snap["units"])
                self.grid.keep_exit_head()
                self.grid.add_edge_drivers(snap["units"])
                snap["grid"] = dict(self.grid.view or {}, lines=self._grid_lines(roi=roi_poly), cols=self._grid_cols())
                snap["grid_zones"] = self.grid.zones(drop)
                for u in snap["units"]:
                    if u["uid"] in nomap:
                        u.update(nomap=True, hds_band=self.grid.hds_band(*self.grid._ground_lane(u["chassis_box"], cells=True)))
            elif self.grid is not None and frame_size:
                # 낙하 창 정보가 없는 프레임(PLC·영상 상태 없음)도 격자 선은 그림(12/10 사용자)
                self.grid._scale(frame_size)
                snap["grid"] = {"lines": self._grid_lines(roi=roi_poly)}
            if self.view_grid is not None and frame_size:
                g = self.view_grid
                g._scale(frame_size)
                snap["grid_view"] = self._grid_lines(g, roi_poly)
                for u in snap["units"]:
                    if roi_active and u["armed"]:
                        u["hds_band"] = g.hds_band(*g._ground_lane(u["chassis_box"], cells=True))
            self.snapshot = snap
            return self.snapshot

    def _nomap_units(self, drop, roi_active):
        """(인천, 12/25) 착지 지도(vision_map)에 없는 차선에 선 감시 중 YT 번호. 인천 지도는 착지 표본이 모자란 차선이 비어 있어, 그 차선만
        지도가 없을 때처럼 컨테이너 추적으로 봅니다. 스프레더가 지도에 있는 차선에서 작업 중이면 비웁니다. 지도에 있는 차선은 평택과 같습니다."""
        vs = (drop or {}).get("vision")
        g = self.grid
        if vs is None or vs["lane"] is not None or not roi_active or g is None or g.W is None:
            return set()
        known = {tuple(g._ground_lane(box, cells=True)) for ln in self.vision.lanes for box in ln["landing"].values()}
        return {u.uid for u in self.units if u.armed and not u.from_container and not u.from_spreader
                and tuple(g._ground_lane(u.chassis_box, cells=True)) not in known}

    def _plc_state(self, t, plc, lane):
        """PLC 값으로 영상 크레인 상태 이름(VisionCraneState)을 정해 격자 상태 흐름에 넣을 vision 꼴 dict(12/13 밤 사용자).
        착지(landPin) = LANDED. 잠김(= 들기 상자): 내려옴 DISCHARGE_DOWN, 착지 뒤 낮은 동안(hds_lock_h 이상) LOAD_LIFT, 그 밖 CARRY_HIGH.
        안 잠김: 내려옴 EMPTY_DOWN, 착지 뒤(잠김 풀림 = 내려놓음) 낮은 동안 AFTER_DISCHARGE, 낮게 떠 있음 EMPTY_HOVER, 그 밖 HIGH.
        오르내림은 _plc_drop의 t_still_sec 기록에서 descend_min 넘게 바뀜. lane = PLC 차선에 대응하는 영상 지도 차선 id.
        approach = H ≥ approach_h(격자 단계 idle → approach 조건에 더함)."""
        pd, hist, prev = self.drop_cfg, self._plc_hist, self._pstate
        H, locked = plc["hoist_pos"], plc["spreader_twistLock"] is True
        dh = H - hist[0][2] if hist and hist[0][0] <= t - float(pd["t_still_sec"]) else 0
        mn, low = pd.get("descend_min", 50), H >= pd.get("hds_lock_h", pd.get("approach_h", 2000))
        if plc["spreader_landPin"] is True:
            st = "LANDED"
        elif locked:
            st = "DISCHARGE_DOWN" if dh >= mn else (
                "LOAD_LIFT" if low and prev in ("LANDED", "LOAD_LIFT") else "CARRY_HIGH")
        else:
            st = "EMPTY_DOWN" if dh >= mn else (
                "AFTER_DISCHARGE" if low and prev in ("LANDED", "AFTER_DISCHARGE") else
                ("EMPTY_HOVER" if low else "HIGH"))
        self._pstate = st
        if locked:
            self.vision.loaded_at = t   # 컨테이너 든 스프레더(양하작업 켜는 조건 held)
        # 접근 단계는 호이스트가 approach_h 아래로 내려왔을 때만(12/13 밤 사용자: 영상처럼 높이 떠 있어도 켜면 구역 시간이 47% 늘었음)
        return {"state": st, "lane": lane, "grab": locked, "s": None, "approach": H >= pd.get("approach_h", pd.get("hds_lock_h", 2000))}

    def _grid_cols(self, g=None):
        """격자 열 경계 선 ncols + 1줄의 점(위 → 아래, 곧은 선은 양 끝, 휜 선은 행마다. 번호 = 열 번호. 작업 칸을 칠할 때 씀)."""
        g = g or self.grid
        if g.W is None:
            return []
        ys = g.column_ys()
        return [tuple((g.X(i, y), y) for y in ys) for i in range(g.ncols + 1)]

    def _grid_lines(self, g=None, roi=None):
        """화면에 그릴 격자 선(진한 초록): 열 경계 ncols + 1줄(점선 + 가운데 선, 차선 사이 틈의 가운데 선은 뺌), 행 경계 rows − 1줄.
        인천 실선 격자는 ROI 안쪽 선만 표시합니다. ROI를 바꿔도 바닥 차선의 위치와 칸 간격은 유지합니다."""
        g = g or self.grid
        if g.W is None:
            return []
        lines = [part for i, col in enumerate(self._grid_cols(g)) if i in g.visible_cols
                 for part in zip(col, col[1:])]
        lines += [((g.X(0, r * g.rh()), r * g.rh()), (g.X(g.ncols, r * g.rh()), r * g.rh())) for r in range(1, g.rows)]
        if g.gaps and roi is not None and len(roi) >= 3:
            lines = [part for a, b in lines for part in segment_in_polygon(a, b, roi)]
        return lines

    def check_grid(self, t, frame):
        """카메라 밀림 확인(격자 구역을 쓰는 카메라만, 메인 루프에서 프레임마다 불러도 grid_drift_check_sec마다 한 번)."""
        grid = self.grid or self.view_grid
        if grid is not None:
            with self.lock:
                grid.check_drift(t, frame)

    def _usable_proxy(self, frame_size):
        """스프레더 방식 설정(spreader_proxy)을 쓸 수 있으면 그 값, 아니면 None. 설정 기준 화면(ref_w × ref_h)과 지금 화면(가로, 세로)의
        방향이 다르면 offset_px·높이 값이 맞지 않아 끄고 한 번만 남깁니다(컨테이너 추적으로 판정). 12/07 3호기 236: 12/01 세로 화면
        (414x736) 보정값이 가로 화면(1280x720)에 남아 offset이 142px로 늘고, 화면 높이만큼 잡힌 스프레더 상자로 낙하 자리가 차선 전체를
        덮어 화면 위 끝 헤드를 짐 밑으로 보고 헤드압착 오탐 5건(21:37~22:04)을 냈습니다."""
        proxy = self.config.get("spreader_proxy")
        if not proxy:
            return None
        if (float(proxy["ref_w"]) < float(proxy["ref_h"])) != (frame_size[0] < frame_size[1]):
            if not self._proxy_off_logged:
                self._proxy_off_logged = True
                logger.warning(f"[YT] {self.name} 스프레더 방식 끔: 설정 기준 화면 {proxy['ref_w']}x{proxy['ref_h']}와 지금 화면 "
                               f"{frame_size[0]}x{frame_size[1]}의 방향(가로·세로)이 달라 낙하 자리가 맞지 않음. 컨테이너 추적으로 판정하고, "
                               f"지금 화면으로 다시 보정해야 함")
            return None
        return proxy

    @staticmethod
    def _spreader_drop(unit, spreaders, t, proxy, frame_size, cfg):
        """스프레더 방식(spreader_proxy, 12/01): 이 YT 자리(container_search_zone)에 닿은 스프레더 상자를 offset_px만큼 옮긴
        바닥면 F로 check_drop이 받는 값을 만듭니다. 스프레더가 lost_grace_sec 안에 안 보이면 마지막 F로 이어 봅니다."""
        # offset_px: 높이 보정(height)을 쓸 때도 줄인 뒤 더합니다(12/08: 226 세로 맞춤에서 PLC F와 남는 쏠림 (−16, 6)px,
        # 빼면 가운데 오차 중앙 23 → 13px). 높이 보정에 offset_px가 없으면 전과 같습니다.
        offset = proxy.get("offset_px") or (0.0, 0.0)
        dx = offset[0] * frame_size[0] / proxy["ref_w"]
        dy = offset[1] * frame_size[1] / proxy["ref_h"]
        zone, centre = unit.container_search_zone(cfg), _yt_center(unit.chassis_box)
        hcfg = proxy.get("height")
        if hcfg:
            # 높이 보정: 상자 길이로 구한 배율이 max_scale 이하(충분히 내려옴)인 스프레더만 낙하 자리로 씁니다.
            feet = (yt_height_footprint(s.box, hcfg, proxy, frame_size) for s in spreaders)
            boxes = [f[1] for f in feet if f is not None and f[0] <= float(hcfg.get("max_scale", 1.25))]
        else:
            boxes = [s.box for s in spreaders]
        boxes = [[b[0] + dx, b[1] + dy, b[2] + dx, b[3] + dy] for b in boxes]
        boxes = [b for b in boxes if _yt_boxes_touch(b, zone)]
        if boxes:
            unit.spreader_seen = t
            # 짐(F)이 이 YT 위에 있는 동안은 헤드·샤시가 가려져 안 보여도 YT가 있는 것으로 봅니다(12/08 YT 추적 완화:
            # PLC 없이는 헤드가 가려지고 release_sec 3초 뒤 감시가 끝나 12/01 15:17 실제 압착을 놓침. PLC 방식은 잠김 동안 유지).
            unit.last_seen = t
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
        # 샤시만 남은 YT에서 F가 샤시 끝 밖으로 나간 것으로 보입니다(12/01 236 재생, 정상 양하에서 4.4초).
        judged = "overhang_px" in proxy or (unit.head is not None and unit.head_seen is not None
                                            and unit.head_seen >= unit.stop_since)
        return dict(unit.proxy, open=box is not None and judged, head_end=proxy.get("head_end"), carry=unit.cycle)

    def _plc_drop(self, t, plc, frame_size):
        """PLC 낙하 위치 방식(plc_drop, 226 11/28): 짐(스프레더)이 내려앉을 바닥면 F를 트롤리 위치·스프레더 길이로 정합니다.
        226 모델은 매달린 컨테이너를 못 잡아서 컨테이너 상자 대신 이것으로 헤드압착·위험구역을 봅니다.
        F는 컨테이너 위·운전석 지붕 높이(보정한 높이)에서 가운데 x = land_x0 + land_q × (T − land_t0), y = land_y,
        차선 방향 길이 len_px[스프레더 길이](트윈·400이면 "400"), 폭 width_px입니다(ref_w × ref_h 화면 기준 → 실제 화면으로 늘림).
        창(open)은 트롤리가 t_still_sec 동안 t_still 안에서 서 있고 F 가운데가 화면 안이며 다음 중 하나일 때 열립니다.
          carry: 잠근 뒤 hoist_pos가 lock_lift 넘게 줄었음(들어 올림, 풀 때까지 유지). 위치값만 씁니다(*_cmd 안 씀).
            approach_h가 있고 plc_lanes가 있으면(11/28: H 2000을 지날 때 51/53번 트롤리가 아직 움직임) 차선으로 판단합니다.
              다가옴(approach) = H ≥ approach_h, 호이스트가 내려오는 중(descending), 가장 가까운 차선 가운데(plc_lanes
              트롤리 범위의 가운데)가 snap_t 안, 직전에 다른 값이었던 T보다 그 가운데에 멀어지지 않음.
              T가 차선 범위 안: 서 있거나 다가오면 열고 실제 T로 그림. 범위 밖이지만 snap_t 안: 다가오거나
              (서 있고 H ≥ approach_h이고 내려오는 중)이면 열고 그 차선 가운데로 그림. 어느 차선 가운데와도 snap_t 넘게
              멀면(보정 안 된 차선, lane "unknown") 서 있고 (H ≥ approach_h이고 내려오는 중이거나 land_h에서
              near_landing 안)일 때만 실제 T로 엶.
            approach_h나 plc_lanes가 없으면 서 있을 때만 실제 T로 엽니다(a5b7fe9와 같음).
          loading: 안 잠김·착지 안 함이고 빈 스프레더가 내려옴(hoist_pos가 t_still_sec 동안 descend_min 넘게 늘었거나
            land_h에서 near_landing 안이면서 올라가는 중이 아님). 서 있는 스프레더(226 대기 T 2385, H 1500)는 안 엽니다.
            마지막 잠김 뒤 안 잠긴 채 내려온 적이 있어야 엽니다(양하에서 풀고 올라가는 스프레더가 착지 높이 근처에서
            잠깐 서면 적하 창이 3~7초 열려 HDS가 났음, 11/29 02:38·03:19).
        방식을 못 쓰면(plc_drop 없음·PLC 없음) None이고, 그때는 컨테이너 추적 방식으로 판정합니다(4호기)."""
        pd = self.drop_cfg
        if pd is None or plc is None or frame_size is None:
            self._lock_prev, self._lock_h, self._lifted, self._came_down = None, None, False, False
            self._drop_held = self._grace_since = None   # PLC가 끊기면 바로 닫음
            self._plc_hist.clear()
            self._t_last = self._t_prev = None
            return None
        T, H = plc["trolley_pos"], plc["hoist_pos"]
        if T != self._t_last:   # 직전에 다른 값이었던 T(PLC는 1초쯤마다 바뀌고 프레임마다 같은 값이 옴)
            self._t_prev, self._t_last = self._t_last, T
        locked = plc["spreader_twistLock"] is True
        if not locked:
            self._lock_h, self._lifted, self._pickup = None, False, False
        elif self._lock_prev is False:
            # 잠긴 순간의 높이. 앱을 켠 뒤·PLC가 끊겼다 돌아왔을 때 이미 잠겨 있으면 이번 운반은 안 봅니다.
            self._lock_h = H
            margin = float(self.config.get("pickup_lane_margin_mm", 150))
            low = float(self.config.get("pickup_lock_h") or 0)
            self._pickup = bool(low) and H >= low and any(
                row["trolley_mm"][0] - margin <= T <= row["trolley_mm"][1] + margin for row in self.config.get("plc_lanes") or [])
            self._pickup_at = (T, H)
            if self._pickup:
                logger.info(f"[YT] {self.name} 차선 샤시 높이에서 잠김(H={H}, T={T}): YT에서 짐을 집어 올리는 선적으로 보고 "
                            f"트롤리가 움직이거나 다시 내려올 때까지 운반 창 안 엶")
        if locked and getattr(self, "_pickup", False):
            t0, top = self._pickup_at[0], min(self._pickup_at[1], H)
            self._pickup_at = (t0, top)
            if abs(T - t0) > float(self.config.get("pickup_move_mm", 300)) or H - top > float(self.config.get("pickup_descend_mm", 100)):
                self._pickup = False
                logger.info(f"[YT] {self.name} 선적 들어 올림 끝(트롤리 {T - t0:+d}mm, 가장 높이 {top}에서 {H - top:+d}): 운반으로 봄")
        if self._lock_h is not None and self._lock_h - H >= pd["lock_lift"] and not getattr(self, "_pickup", False):
            self._lifted = True
        self._lock_prev = locked
        hist, span = self._plc_hist, float(pd["t_still_sec"])
        hist.append((t, T, H))
        while len(hist) > 1 and hist[1][0] <= t - span:
            hist.popleft()
        full = hist[0][0] <= t - span
        still = full and max(s[1] for s in hist) - min(s[1] for s in hist) <= pd["t_still"]
        descending = full and H - hist[0][2] >= pd.get("descend_min", 50)
        # 풀고 올라가는 빈 스프레더(H가 줄어듦)는 land_h 근처를 지나가도 적하로 안 봅니다(11/28).
        rising = full and hist[0][2] - H >= pd.get("descend_min", 50)
        land_band = "land_h" in pd and abs(H - pd["land_h"]) <= pd.get("near_landing", 400)
        near = land_band and not rising
        if locked:
            self._came_down = False
        elif descending and plc["spreader_landPin"] is not True:
            self._came_down = True
        if self._lifted:
            kind = "carry"
        elif not locked and plc["spreader_landPin"] is not True and self._came_down and (descending or near):
            kind = "loading"
        else:
            kind = None
        approach, centre, t_drop, gate, lane = False, None, T, still, None
        # 차선은 PLC 차선 판정(yt_plc_target)과 같은 plc_lanes에서 읽습니다. approach_h가 없으면 안 씁니다(기본 plc_lanes는 더미).
        lanes = self.config["plc_lanes"] if "approach_h" in pd else []
        if self._lifted and lanes:
            # 속도로 설 자리를 예측하지 않고(PLC 1초 간격이라 위치값보다 나쁨) 가장 가까운 차선 가운데로 붙입니다.
            row = min(lanes, key=lambda r: abs(T - (r["trolley_mm"][0] + r["trolley_mm"][1]) / 2.0))
            centre = (row["trolley_mm"][0] + row["trolley_mm"][1]) / 2.0
            band = next((r for r in lanes if r["trolley_mm"][0] <= T < r["trolley_mm"][1]), None)
            high, snap = H >= pd["approach_h"], abs(T - centre) <= pd.get("snap_t", 335)
            lane = band["lane"] if band else row["lane"] if snap else "unknown"
            # 호이스트가 내려오는 중(descending)이어야 합니다: 운반 높이(226 H 2000)로 차선을 지나가면 안 엶(11/28 12:58 20ft).
            approach = (high and descending and snap and self._t_prev is not None
                        and abs(T - centre) <= abs(self._t_prev - centre))
            if band is not None:
                gate = still or approach   # 차선 범위 안: 실제 T로 그림
            elif snap:
                # 차선 범위 밖·가까운 차선 가운데가 snap_t 안: 서 있어도 그 가운데로 그림
                # (차선 사이에서 잠깐 멈춘 트롤리의 실제 T로 그리면 옆 차선 헤드가 걸림, 11/28 K1 T 3492)
                t_drop, gate = centre, approach or (still and high and descending)
            else:
                # 보정 안 된 차선(어느 차선 가운데와도 snap_t 넘게 멂): 서 있고 짐이 내려오거나(H ≥ approach_h)
                # 착지 높이 근처면 실제 T로 엶. 운반 높이로 멈춘 것(안 내려옴·착지 높이 아님)은 안 엶(11/28)
                gate = still and ((high and descending) or land_band)
        key = "400" if plc["spreader_twinMode"] or plc["spreader_length"] == 400 else str(plc["spreader_length"])
        length = pd["len_px"].get(key)
        sx, sy = frame_size[0] / pd["ref_w"], frame_size[1] / pd["ref_h"]
        # 차선마다 원근으로 길이·세로 자리가 다름(226 12/07~08: 차선 B 40ft 컨테이너 윗면이 차선 A보다 약 8% 짧고 가운데가 9px
        # 헤드 쪽): len_q(트롤리 1mm당 길이 비율)·land_yq(1mm당 세로 px). 없으면 0 = 모든 차선 같은 길이·land_y(예전과 같음).
        if length is not None and pd.get("len_q"):
            length = length * (1.0 + float(pd["len_q"]) * (t_drop - pd["land_t0"]))
        cx = (pd["land_x0"] + pd["land_q"] * (t_drop - pd["land_t0"])) * sx
        cy = (pd["land_y"] + float(pd.get("land_yq") or 0.0) * (t_drop - pd["land_t0"])) * sy
        box = zone = None
        if length is not None:
            # shortcut: 세로 차선(226, 트롤리가 x로 움직임)만 됩니다. 가로 차선 카메라는 가운데 식부터 y로 바꿔야 합니다.
            half_l, half_w = length * sy / 2.0, pd["width_px"] * sx / 2.0
            box = [cx - half_w, cy - half_l, cx + half_w, cy + half_l]
            zone = _yt_expand(box, pd["hds_margin_w"] * pd["width_px"] * sx, pd["hds_margin_l"] * length * sy)
            if all(k in pd for k in ("ground_x0", "ground_q", "ground_y")):
                # 위험구역은 짐 높이(F)가 아니라 작업자 발이 있는 바닥 높이 자리로 옮깁니다(크기는 그대로, 바닥 자리보다 조금 큼).
                # 226: 바닥 x = 216 + 0.187 × (T − 3195)(차선 페인트), y 400(소실점·위아래 배율). 11/28
                dx = (pd["ground_x0"] + pd["ground_q"] * (t_drop - pd["land_t0"])) * sx - cx
                dy = pd["ground_y"] * sy - cy
                zone = [zone[0] + dx, zone[1] + dy, zone[2] + dx, zone[3] + dy]
        open_ = kind is not None and (gate if kind == "carry" else still) and box is not None and 0 <= cx < frame_size[0]
        # 사람 진입 위험구역만 따로 켜는 기준(hds_lock_h, 12/01 현장 요청): 스프레더가 잠겨 있고 hoist_pos가 이 값 이상(절반쯤
        # 내려옴)이면 트롤리 정지·다가옴·들어 올림과 관계없이 켜고, 풀리면 끕니다. 구역은 차선 가운데로 붙이지 않고 실제 T를
        # 따라 움직입니다. 적하(빈 스프레더가 내려옴)는 안 잠긴 상태라 지금까지처럼 적하 창이 열린 동안 켭니다.
        # 값이 없으면 낙하 위치 창(open)만 따릅니다. 헤드압착 판정은 이 값과 관계없이 창을 따릅니다.
        hds_lock = None
        if "hds_lock_h" in pd and zone is not None:
            shift = (pd["ground_q"] if "ground_q" in pd else pd["land_q"]) * (T - t_drop) * sx
            lock_zone = [zone[0] + shift, zone[1], zone[2] + shift, zone[3]]
            lock_cx = cx + pd["land_q"] * (T - t_drop) * sx
            hds_lock = locked and H >= pd["hds_lock_h"] and 0 <= lock_cx < frame_size[0]

        # 격자(vision_grid)가 있으면 실제 위험구역은 격자 칸([YT GRID] 줄)이라, 이 사각형은 안 쓰는 값으로 표시(12/10 로그가 헷갈림)
        rect_name = "HDS" if self.grid is None else "HDS 사각형(안 씀, 격자 칸 사용)"

        def note(opened):
            self.carry += 1 if opened else 0
            what = {"carry": "잠근 짐 운반", "loading": "빈 스프레더 내려옴(적하)", None: "운반·내려옴 아님"}[kind]
            logger.info(f"[YT] plc {self.name} 낙하 위치 {'열림' if opened else '닫힘'}({what}): T={T} H={H} "
                        f"lock_H={self._lock_h} 잠김 {locked} 착지 {plc['spreader_landPin']} 트롤리 정지 {still} "
                        f"다가옴 {approach} 차선 {f'미등록 T={T}' if lane == 'unknown' else lane} 차선 가운데 {centre} "
                        f"F의 T={t_drop} 길이 {key} "
                        f"F={[round(v) for v in box] if box else None} {rect_name}={[round(v) for v in zone] if zone else None}")

        held = self._drop_held
        if held is not None and (kind not in (None, held["kind"]) or (held["kind"] == "carry" and not locked)
                                 or (held["kind"] == "loading" and (locked or plc["spreader_landPin"] is True))):
            # 바로 닫음: 창 종류가 바뀜, 운반은 풀림, 적하는 잠김·착지
            note(False)
            held = self._drop_held = self._grace_since = None
        if open_:
            if held is None:
                note(True)
            self._drop_held, self._grace_since = {"kind": kind, "box": box, "zone": zone, "t_drop": t_drop}, None
        elif held is not None:
            # 닫힐 조건이어도 close_grace_sec(기본 0) 안에는 같은 창으로 보고 마지막 F·위험구역·T로 이어 셉니다
            # (운반 중 트롤리·호이스트가 같이 잠깐 멈추면 다가옴이 끊겨 헤드압착·사람 진입 시간이 처음부터 다시 세짐, 11/28 K1)
            self._grace_since = t if self._grace_since is None else self._grace_since
            if t - self._grace_since < float(pd.get("close_grace_sec", 0.0)):
                kind, box, zone, t_drop, open_ = held["kind"], held["box"], held["zone"], held["t_drop"], True
            else:
                note(False)
                self._drop_held = self._grace_since = None
        # 잠김 기준이 켜졌으면 실제 T 자리, 아니면 창(운반·적하)이 열린 동안 그 창의 구역
        # 적하 창(빈 스프레더가 YT 짐을 집으러 내려옴)은 hds_on_loading일 때만(12/08 사용자: 선적은 들어 올려 떠날 때 일정 높이까지)
        hds_open, hds_zone = (True, lock_zone) if hds_lock else             (open_ and (hds_lock is None or (kind == "loading" and bool(self.config.get("hds_on_loading", False)))), zone)
        if hds_open != self._hds_open:
            self._hds_open = hds_open
            if "hds_lock_h" in pd:
                logger.info(f"[YT] plc {self.name} 위험구역 {'켬' if hds_open else '끔'}(잠김 {locked}, H={H}, "
                            f"기준 H {pd['hds_lock_h']} 이상): T={T} {rect_name}={[round(v) for v in hds_zone] if hds_zone else None}")
        return {"open": open_, "kind": kind, "box": box, "hds_zone": hds_zone, "hds_open": hds_open, "carry": self.carry,
                "size": "40ft twin" if key == "400" else f"{key}ft",
                "hold_sec": float(pd["hold_sec"]), "min_ioa": float(pd["min_ioa"]),
                # 헤드를 못 본 YT: F가 샤시 끝 밖으로 이만큼 넘게 나가면 알람(기본 스프레더 길이 F의 10%)
                "overhang_px": float(pd["overhang_px"]) * sy if "overhang_px" in pd else 0.1 * (length or 0.0) * sy,
                "head_end": pd.get("head_end"),
                "T": T, "H": H, "lock_H": self._lock_h, "spreader_length": plc["spreader_length"],
                "twin": plc["spreader_twinMode"], "approach": approach, "lane_t": centre, "t_drop": t_drop,
                # 차선 번호(plc_lanes), "unknown" = 보정 안 된 차선, None = 차선 판단 안 씀(approach_h·plc_lanes 없음)
                "lane": lane}

    def _log_stats(self, t, containers):
        """topdown에서 본 컨테이너·탱크를 10초씩 모아, 하나라도 봤으면 한 줄 남깁니다(11/27).
        4호기 녹화기(/home/hudaters/record.py)가 이 줄로 YT 카메라 녹화를 켜고 끕니다. 문구를 바꾸면 녹화기도 같이 고쳐야 합니다."""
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

    def _pass_chassis(self, t, chassis, drop, frame_size, others=()):
        """YT 통과(12/10 사용자 "예상 착지 지점이 생성된 시점에 그 아래를 지나가는 빈 샤시 YT가 2초간 감지되면 헤드압착",
        "지나가는 샤시만"): chassis = 셀 물체(YT 헤드·빈·반 샤시), others = 섰는지만 볼 물체(컨테이너). 짐 아래를 지나가는 YT는 샤시가
        짐에 가려 잘 안 잡히고 헤드가 잘 잡혀 헤드도 셉니다(12/10 합성 샘플: 짐이 낮을 때 샤시 0번, 헤드 4초 0.8~0.9).
        헤드압착 창이 열려(drop open) F가 있을 때, F와 pass_chassis_min_ioa 넘게 겹친 헤드·샤시가 통째로
        (앞뒤 끝이 같은 쪽으로, 화면 끝에 닿은 끝은 빼고) 최근 1초에 F 길이 × pass_chassis_min_speed 넘게 움직이면 지나가는 샤시로 보고,
        열린 F 아래 처음 들어온 때부터 pass_chassis_hold_sec 넘으면 hit.
        뺄 것(섰던 것): 착지 자리(F, 창이 닫혀도 30초 기억) 아래 앞뒤 끝이 다 1초 가까이 멈춘 샤시·컨테이너(others). 창과 상관없이
        기억하고, 그 자리(60초)에서 새 번호로 나온 빈 샤시도 섰던 것으로 봅니다. PLC carry 창은 선적에서 짐을 들어 올린 뒤에도 열려,
        컨테이너 실은 채 서 있던 YT가 짐을 들자 새 번호 빈 샤시로 바로 떠날 수 있어서입니다. 한쪽 끝만 움직이면(짐에 가림) 셈도 빼기도
        안 합니다. 추적 번호가 바뀐 샤시(1초 안에 사라진 번호 자리와 겹침)는 F 아래 처음 들어온 시각을 이어받습니다.
        F 아래이거나 F 바로 앞에서 F 쪽으로 달리던 YT가 짐에 가려 안 보이게 되면(위에서 보면 매달린 컨테이너 바로 아래 YT는 거의 안 잡힘)
        마지막 속도로 옮긴 자리가 열린 F와 겹치는 동안 최대 3초까지 F 아래 있는 것으로 셉니다. 다시 보였는데 서 있으면 그만 셉니다.
        12/09 새 모델 검출 4.5시간(탑 4대): 창이 열린 동안 F 아래 빈 샤시 97건은 짐 받으려고 서 있던 샤시였고 통째 이동은 2초에
        F 길이의 3% 안이었습니다(짐이 내려오며 상자 한쪽 끝만 바뀌는 것은 통째 이동이 아님)."""
        cfg = self.config
        hold = float(cfg.get("pass_chassis_hold_sec") or 0)
        if hold <= 0 or not frame_size:
            self.pass_q, self.pass_first, self.pass_stood, self.pass_spots, self.pass_coast = {}, {}, set(), {}, {}
            self.pass_since = self.pass_last = self.pass_F = None
            return None
        box = drop.get("box") if drop is not None else None
        if box is not None:
            self.pass_F = (t, list(box))
        Fs = self.pass_F[1] if self.pass_F is not None and t - self.pass_F[0] <= 30.0 else None   # 섰는지 보는 착지 자리
        # 지나감을 세는 자리(창 열림). 영상 방식에서 빈 스프레더가 높이 떠(HIGH) 기다리는 동안은 안 셈: 격자 approach는 HIGH에도 창을 열어
        # 선적 자리로 들어오는 실은 YT의 헤드가 F를 지나가며 울렸음(12/10 22:12:10 246)
        vis = drop.get("vision") if drop is not None else None
        high = (vis or {}).get("state") == VisionCraneState.HIGH
        # 영상 방식은 스프레더가 실제로 내려오는 중일 때만(pass_chassis_desc_drop, 12/12 3-2: 떠 있는 동안 지나가는 YT마다 울림)
        hover = vis is not None and float(cfg.get("pass_chassis_desc_drop") or 0) > 0 and not vis.get("desc")
        if vis is None and drop is not None and drop.get("H") is not None and cfg.get("grid_op_from_yt") and cfg.get("grid_entry_state"):
            # PLC 방식도 같게(12/13 밤 사용자 판독 226 12/12 02:13:18: 안 잠긴 빈 스프레더가 멈춰 떠 있는데 지나간 YT로 울림): 잠김(컨테이너
            # 듦)이거나 호이스트가 실제로 내려오는 중(t_still_sec 기록에서 descend_min 넘게 H 증가)일 때만 셈
            hist, mn = self._plc_hist, (self.drop_cfg or {}).get("descend_min", 50)
            hover = hover or not (self._lock_prev is True or (hist and drop["H"] - hist[0][2] >= mn))
        k = float(cfg.get("pass_chassis_cross_tol") or 0)
        if vis is not None and k > 0 and (vis.get("cross_ratio") is None or vis["cross_ratio"] > k):
            hover = True   # 컨테이너가 아직 차선 옆(가로로 오는 중)
        if vis is not None and vis.get("no_crush"):
            hover = True   # 빈 스프레더면 YT 통과도 안 셈(vision_empty_no_crush, 12/22 사용자)
        Fo = box if box is not None and drop.get("open") and not high and not hover else None
        min_ioa = float(cfg["pass_chassis_min_ioa"])

        def ioa(b, F):
            return _yt_intersection(b, F) / max(_yt_box_area(b), 1e-6) if F is not None else 0.0

        def near(b, c):
            return calculate_iou(b, c) >= 0.3 or _yt_point_in_box(_yt_center(b), c)

        ref = Fs or [0.0, 0.0, 0.0, 0.6 * float(frame_size[1])]   # 착지 자리를 아직 모르면 세로 차선·화면 높이 60%
        a = 1 if ref[3] - ref[1] >= ref[2] - ref[0] else 0       # 차선 방향 축(F의 긴 쪽)
        edge = float(frame_size[a])
        v_min = float(cfg["pass_chassis_min_speed"]) * (ref[a + 2] - ref[a])
        objs = [(o, True) for o in chassis] + [(o, False) for o in others]
        head_names = set(cfg["head_classes"])
        heads = [o.box for o in chassis if o.name in head_names and o.score >= float(cfg["vision_head_score"])]

        def attached(c, h):
            # 같은 YT의 헤드: 차선 가로로 헤드 폭 절반 넘게 겹치고 샤시 앞 끝과 틈이 헤드 길이 안(_held_base와 같은 기준)
            if min(c[1 - a + 2], h[1 - a + 2]) - max(c[1 - a], h[1 - a]) < 0.5 * (h[1 - a + 2] - h[1 - a]):
                return False
            gap = c[a] - h[a + 2] if _yt_center(h)[a] < _yt_center(c)[a] else h[a] - c[a + 2]
            return -0.5 * (h[a + 2] - h[a]) <= gap <= h[a + 2] - h[a]
        seen = {o.tid for o, _ in objs}
        gone = [(k, q[-1][1]) for k, q in self.pass_q.items() if k not in seen and t - q[-1][0] <= 1.0]
        self.pass_spots = {k: v for k, v in self.pass_spots.items() if t - v[0] <= 60.0}
        best = None
        for o, is_chassis in objs:
            if o.tid not in self.pass_q:
                if any(near(o.box, sb) for _, sb in self.pass_spots.values()):
                    self.pass_stood.add(o.tid)   # 섰던 자리에서 나온 새 번호(짐 들린 뒤 보이는 빈 샤시, 번호 바뀜)
                for k, last in gone:
                    if k in self.pass_first and near(o.box, last):
                        self.pass_first.setdefault(o.tid, self.pass_first[k])
            q = self.pass_q.setdefault(o.tid, deque())
            q.append((t, list(o.box)))
            while len(q) > 2 and t - q[1][0] >= 1.0:
                q.popleft()
            span, moving = t - q[0][0], False
            if span >= 0.8 - 1e-6:   # 1초 가까이 봐야 셈(감시 없을 때 추론 초당 3장)
                b0, b1 = q[0][1], q[-1][1]
                free = [b1[k] - b0[k] for k in (a, a + 2) if 2.0 < min(b0[k], b1[k]) and max(b0[k], b1[k]) < edge - 2.0]
                lim = v_min * span
                if free and all(abs(d) < lim for d in free):
                    if ioa(o.box, Fs) >= min_ioa:
                        self.pass_stood.add(o.tid)
                moving = bool(free) and (len(free) == 1 or free[0] * free[1] > 0) and min(abs(d) for d in free) >= lim
            if o.tid in self.pass_stood:
                self.pass_spots[o.tid] = (t, list(o.box))
            if not is_chassis or Fo is None:
                continue
            if vis is not None and o.name not in head_names and any(attached(o.box, h) for h in heads):
                # 영상 방식은 헤드가 보이면 샤시로 안 셈(12/21 사용자 "샤시면 컨테이너가 안착할 곳"): 샤시는 헤드가 가렸을 때 대신 세는 용.
                # PLC 방식은 그대로(226 12/20 15:38: 헤드가 착지 자리 아래 1.9초 있다가 샤시로 이어 2초를 채움)
                self.pass_coast.pop(o.tid, None)   # 가려진 것으로 옮겨 세지도 않음
                continue
            r = ioa(o.box, Fo)
            run = moving and o.tid not in self.pass_stood
            if run:
                v = sum(free) / len(free) / span   # 차선 방향 속도(px/초, 부호 있음)
                FL = Fo[a + 2] - Fo[a]
                Fx = list(Fo)
                Fx[a], Fx[a + 2] = Fo[a] - 0.3 * FL, Fo[a + 2] + 0.3 * FL
                toward = v * ((Fo[a] + Fo[a + 2]) - (o.box[a] + o.box[a + 2])) > 0
                if r >= min_ioa or (toward and ioa(o.box, Fx) >= min_ioa):
                    # F 아래이거나 F 바로 앞(F 길이 30% 안)에서 F 쪽으로 달림: 짐에 가려 안 보이게 되면 이 속도로 옮겨 셈
                    self.pass_coast[o.tid] = (self.pass_first.setdefault(o.tid, t) if r >= min_ioa else self.pass_first.get(o.tid),
                                              t, list(o.box), v, o)
            elif o.tid in self.pass_coast and span >= 0.8 - 1e-6 and (
                    o.tid in self.pass_stood or (free and all(abs(d) < v_min * span for d in free))):
                self.pass_coast.pop(o.tid)   # 보이는데 섰음: 지나가는 것 아님
            if r < min_ioa:
                continue
            self.pass_first.setdefault(o.tid, t)
            if run and (best is None or self.pass_first[o.tid] < best[0]):
                best = (self.pass_first[o.tid], o, r, v)
        # 짐에 가려 안 보이게 된 지나가는 YT(12/10 합성 샘플: 헤드가 F 끝에 닿자마자 매달린 컨테이너에 가려 1.5~2초 검출 없음): 이번 장면에서
        # 달리는 것으로 안 잡혔으면 마지막 속도로 옮긴 자리가 열린 F와 겹치는 동안(마지막으로 본 뒤 3초까지) F 아래 있는 것으로 셈.
        # 서 있던 것은 여기 들어오지 않음.
        for k, (first, tl, cb, v, o) in list(self.pass_coast.items()):
            if tl == t:
                continue
            pb = list(cb)
            pb[a] += v * (t - tl)
            pb[a + 2] += v * (t - tl)
            r = ioa(pb, Fo)
            if Fo is None or t - tl > 3.0 or (r < min_ioa and first is not None):
                self.pass_coast.pop(k)   # 창 닫힘·3초 넘음·옮긴 자리가 F를 벗어남
                continue
            if r < min_ioa:
                continue   # 가려진 채 아직 F 앞
            if first is None:
                first = self.pass_first.setdefault(k, t)
                self.pass_coast[k] = (first, tl, cb, v, o)
            if best is None or first < best[0]:
                best = (first, _YTObj(pb, o.tid, o.score, o.name, o.cls), r, v)
        for k in [k for k, q in self.pass_q.items() if t - q[-1][0] > 1.0]:   # 1초 넘게 안 보임
            self.pass_q.pop(k)
            if k not in self.pass_coast:
                self.pass_first.pop(k, None)
            self.pass_stood.discard(k)
        if best is None:
            if self.pass_last is None or t - self.pass_last > 1.0:
                self.pass_since = self.pass_last = None
            return None
        gap_ok = self.pass_last is not None and t - self.pass_last <= 1.0
        self.pass_since = min(self.pass_since, best[0]) if gap_ok and self.pass_since is not None else best[0]
        self.pass_last = t
        first, o, r, speed = best
        return {"sec": round(t - self.pass_since, 2), "hold_sec": hold, "box": list(o.box), "tid": o.tid, "label": o.name,
                "score": o.score, "class_id": o.cls, "ioa": round(r, 3), "speed_px": round(abs(speed), 1),
                "min_ioa": min_ioa, "reason": "yt_passing_under_load"}

    def _log_plc(self, target):
        """PLC로 고른 YT가 바뀔 때 한 줄 남깁니다(plc_lanes 보정·오탐 분석용: 양하 때 CPS 차선 = 트롤리 차선이어야 맞음)."""
        note = None if target is None else (
            target["cps_lane"], target["trolley_lane"], target["locked"],
            tuple(unit.uid for unit in self.units if unit.plc["over"]))
        if note == self._plc_note:
            return
        self._plc_note = note
        if target is None:
            logger.info(f"[YT] {self.name} PLC 안 씀(영상만으로 판정)")
            return
        cps_lane, trolley_lane, locked, uids = note
        logger.info(f"[YT] {self.name} PLC·CPS: CPS 차선 {cps_lane if cps_lane is not None else '없음'}, "
                    f"트롤리 차선 {trolley_lane if trolley_lane is not None else '없음'}, "
                    f"스프레더 {'잠김' if locked else '열림'} → 컨테이너가 매달린 YT "
                    f"{', '.join(f'YT{uid}' for uid in uids) or '없음'}")

    def _head_owner(self, unit, t, cfg):
        """이번 정차에서 헤드를 못 본 유닛의 샤시를 절반 넘게 덮는, 헤드가 보이는(head_memory_sec 안) 다른 감시 유닛 번호.
        같은 YT가 앞으로 더 나가며 옛 자리에 남은 유닛이나, 샤시 일부만 따로 잡힌 유닛을 가립니다. 앞뒤로 선 다른 YT는 샤시가 거의 안 겹칩니다.
        주인은 샤시를 실제로 검출한 유닛만. 헤드 앞쪽에 놓인 가상 샤시는 앞 YT 자리를 덮어 앞 YT 헤드압착을 놓치게 함(12/21 리뷰).
        PLC 운반 경로에만 씁니다(스프레더 대리 경로는 재생 근거가 없어 그대로)."""
        if unit.head is not None and unit.head_seen >= unit.stop_since:
            return None
        area = _yt_box_area(unit.chassis_box)
        return next((o.uid for o in self.units if o is not unit and o.armed and not o.from_container and o.chassis_source == "detected"
                     and o.head is not None
                     and o.head_seen >= o.stop_since and t - o.head_seen <= cfg["head_memory_sec"]
                     and _yt_intersection(o.chassis_box, unit.chassis_box) >= 0.5 * area), None)

    def _spreader_units(self, spreaders, t, frame_size, matched, cfg):
        """멈춘 스프레더로 YT를 만들고 켭니다(spreader_units). 자리 = (가운데 - 화면 가운데) ÷ 상자 길이."""
        W, H = frame_size
        for sp in spreaders:
            w, h = sp.box[2] - sp.box[0], sp.box[3] - sp.box[1]
            length = max(w, h, 1.0)
            cx, cy = _yt_center(sp.box)
            key = ((cx - W / 2.0) / length, (cy - H / 2.0) / length)
            unit = min((u for u in self.units if u.from_spreader and u.uid not in matched
                        and math.dist(key, u.sp_key) <= (0.5 if u.armed else 0.5)),
                       key=lambda u: math.dist(key, u.sp_key), default=None)
            if unit is None:
                unit = _YTUnit(self.next_uid, None, sp, t, False, self.name)
                unit.from_container = unit.from_spreader = True
                unit.sp_anchor = key
                self.next_uid += 1
                self.units.append(unit)
            matched.add(unit.uid)
            if math.dist(key, unit.sp_anchor) > cfg["spreader_depart_ratio" if unit.armed else "spreader_stop_ratio"]:
                if unit.armed:
                    logger.info(f"[YT] {self.name} YT{unit.uid} 감시 끝(감시 {t - unit.armed_at:.1f}초): 스프레더가 움직임")
                    unit.disarm()
                unit.sp_anchor, unit.stop_since, unit.waited, unit.sp_moved = key, t, False, True
            unit.sp_key = key
            unit.last_seen = t
            if unit.sp_moved:
                unit.cover_seen = t   # 움직였다가 선 스프레더만 감시를 켬(늘 같은 자리에 잡히는 고정물 막기)
            if not unit.armed:
                # 땅 높이 자리: 화면 가운데를 중심으로 (땅 40ft 길이 ÷ 지금 길이)만큼 줄임. 20ft 스프레더는 땅 길이도 절반.
                ground = self.ground_len or self.hint.get("length_px")
                if ground and length / max(min(w, h), 1.0) < 3.5:
                    ground = ground / 2.0
                k = min(1.0, ground / length) if ground else 1.0
                box = [W / 2.0 + (sp.box[0] - W / 2.0) * k, H / 2.0 + (sp.box[1] - H / 2.0) * k,
                       W / 2.0 + (sp.box[2] - W / 2.0) * k, H / 2.0 + (sp.box[3] - H / 2.0) * k]
                unit.set_geometry(box, box)

    def _replace_departed(self, new, t):
        """새로 멈춘 YT(new)의 헤드가 예전 YT의 샤시 자리에 있으면 예전 YT는 떠난 것이므로 지웁니다. 두 대가 같은 자리에 있을 수 없습니다.
        keep_alive는 그 자리에 보이는 새 YT·짐·스프레더로도 예전 YT를 이어 봐서, 떠난 자리 기준으로 헤드압착이 울렸습니다(5호기 12/24 11:22).
        새 YT가 멈춘 뒤에도 예전 헤드가 보였으면 지우지 않습니다. 하역 중 헤드가 가려진 YT는 다른 헤드가 그 샤시 위에 멈출 수 없어 그대로 둡니다."""
        if not new.armed or new.head is None or new.head_seen != t or new.from_container:
            return
        center, area = _yt_center(new.head.box), _yt_box_area(new.head.box)
        for old in self.units[:]:
            if (old is new or not old.armed or old.from_container or old.armed_at >= new.armed_at
                    or (old.head_seen is not None and old.head_seen >= new.stop_since)):
                continue
            box = old.chassis_box
            if old.chassis_source == "virtual":   # 짐작한 샤시 길이라 앞뒤 끝 10%는 뒤차 헤드일 수 있어 뺍니다.
                cut = -0.1 * old.length
                box = _yt_expand(box, cut if old.axis == 0 else 0.0, cut if old.axis == 1 else 0.0)
            # 짐의 무늬를 헤드로 잘못 본 작은 상자로는 지우지 않습니다.
            if not _yt_point_in_box(center, box) or area < 0.6 * _yt_box_area(old.head_box if old.head is not None else new.head.box):
                continue
            old.log_restart(t, self.config, f"떠난 YT: 그 샤시 자리에 YT{new.uid} 헤드가 멈춤")
            self.units.remove(old)

    def _match_unit(self, head_box, exclude):
        best, best_dist = None, None
        center = _yt_center(head_box)
        limit = 0.5 * math.hypot(head_box[2] - head_box[0], head_box[3] - head_box[1])
        for unit in self.units:
            if unit.uid in exclude or unit.head is None:
                continue
            if unit.armed and self.config["container_units"] and calculate_iou(head_box, unit.head.box) < 0.3:
                continue   # 감시 중에는 옆으로 지나가는 다른 YT 헤드로 자리를 옮기지 않음(12/09)
            # 감시 중 고정한 박스가 아니라 마지막으로 본 헤드 위치와 비교해야 출발하는 YT를 따라갑니다.
            dist = math.dist(center, _yt_center(unit.head.box))
            if dist <= max(limit, unit.width) and (best_dist is None or dist < best_dist):
                best, best_dist = unit, dist
        return best

    def _match_chassis_only(self, head, ch, exclude, half_classes):
        """헤드가 붙을 샤시만 보던 YT: 헤드와 짝지은 샤시가 그 YT 샤시 박스 안에 있거나, 이번에 샤시가 안 보였으면
        그 YT가 마지막으로 본 샤시와 헤드가 짝지어지면(_yt_pair_heads 간격) 그 YT입니다."""
        for unit in self.units:
            if unit.head is not None or unit.uid in exclude or unit.from_container:
                continue
            if unit.armed and self.config["container_units"]:
                continue   # 감시 중에는 지나가는 다른 YT 헤드를 붙이지 않음(12/09)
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
        vision = (self.snapshot.get("drop") or {}).get("vision") or {}
        return (any(unit["armed"] for unit in self.snapshot["units"])
                or vision.get("state") in VisionCraneState.ACTIVE)


class _YTDetectorBase(TopdownDetector):
    """YT 이벤트 공통. 카메라의 양하 감시 상태(kwargs['yt_snapshot'])를 받아 판단만 합니다."""
    gui_name = "YT"
    # topdown(1280 입력)을 쓰므로 가로 1280으로 받습니다.
    stream_max_width = 1280
    reported = ()   # 작업자 신고로 쌓인 번호(report_yt_event → _yt_reported_events)

    def __init__(self, config, roi_poly=None, roi_lines=None):
        super().__init__(deep_merge_dict(YT_DEFAULT_CONFIG, config), roi_poly, roi_lines)
        self.report_seen = {}   # 신고 상자용: 종류별 마지막으로 본 topdown 상자(_yt_reported_events)

    def frame_inputs(self, cam, ctx):
        # 이번 프레임의 양하 감시 상태(카메라의 YTDischargeMonitor가 프레임마다 한 번 갱신)를 YT 두 이벤트가 같이 받습니다.
        return {**super().frame_inputs(cam, ctx), 'yt_snapshot': ctx.yt_snapshot}


class YTHeadCrushDetector(_YTDetectorBase):
    """하락 예측 지점이 적재영역을 벗어난 상태가 deviation_hold_sec 이상이면 알람합니다."""
    gui_name = "YT HEAD CRUSH"
    alarm_once_per_object = False   # 목숨과 연결: 같은 컨테이너라도 위험이 이어지면 쿨다운(5초)마다 다시 알람

    def process(self, tracks, track_map, frame, fid, **kwargs):
        snapshot = kwargs.get('yt_snapshot') or {}
        hold = float(self.config["deviation_hold_sec"])
        triggered = _yt_reported_events(self, YT_HEAD_CRUSH_EVENT, frame, fid, kwargs)
        if snapshot.get("spreader_roi_active") is False:
            return triggered
        drop = snapshot.get("drop")
        vhit = (drop or {}).get("vision_hit")
        if vhit is not None and vhit["sec"] >= drop["hold_sec"]:
            # 영상 크레인 상태(VisionCraneState): 내려오는 짐의 예상 착지 자리에 그 차선 헤드가 hold_sec 넘게 들어감
            # 헤드를 못 보고 샤시로 센 경우(head_unseen_chassis)는 그 샤시가 알람 물체
            label, obj = ("YT_HEADER", vhit["head_box"]) if vhit["head_box"] is not None else ("YT_CHASSIS_EMPTY", vhit["base_box"])
            alarm = _yt_event_object(label, obj, 1.0, 0, TOPDOWN_CLASS_NAMES.index(label))
            vs = drop["vision"]
            triggered.append({
                'tid': alarm['tid'], 'bbox': [float(v) for v in vhit["box"]],
                'frame': frame.copy() if frame is not None else None, 'fid': fid,
                'privacy_tracks': kwargs.get('privacy_tracks', []), 'privacy_fid': fid, 'objects': [alarm],
                'decision_trace': {
                    'detector': 'YTHeadCrushDetector', 'reason': vhit["reason"], 'direction': vhit["reason"],
                    'unit': None, 'cycle': drop["carry"], 'window': 'vision', 'hit': vhit, 'hold_sec': drop["hold_sec"],
                    'min_ioa': drop["min_ioa"], 'footprint': vhit["box"], 'head_box': vhit["head_box"],
                    'vision_state': vs["state"], 'lane': vs["lane"], 'size': vs["size"], 's': vs["s"], 'plc': None,
                },
            })
        phit = (drop or {}).get("pass_hit")
        if phit is not None and phit["sec"] >= phit["hold_sec"]:
            # YT 통과(12/10 사용자): 헤드압착 창이 열린 동안 예상 착지 자리 F 아래를 지나가는 YT(헤드·빈·반 샤시)
            alarm = _yt_event_object(phit["label"], phit["box"], phit["score"], phit["tid"], phit["class_id"])
            triggered.append({
                'tid': alarm['tid'], 'bbox': [float(v) for v in phit["box"]],
                'frame': frame.copy() if frame is not None else None, 'fid': fid,
                'privacy_tracks': kwargs.get('privacy_tracks', []), 'privacy_fid': fid, 'objects': [alarm],
                'decision_trace': {
                    'detector': 'YTHeadCrushDetector', 'reason': phit["reason"], 'direction': phit["reason"],
                    'unit': None, 'cycle': drop.get("carry"), 'window': 'pass', 'hit': phit, 'hold_sec': phit["hold_sec"],
                    'min_ioa': phit["min_ioa"], 'footprint': drop.get("box"), 'chassis_box': phit["box"], 'head_box': None,
                    'vision_state': (drop.get("vision") or {}).get("state"), 'lane': drop.get("lane"), 'plc': None,
                },
            })
        for unit in snapshot.get("units", []):
            hit = unit["drop"]
            proxy = unit.get("proxy") if drop is None else None
            if proxy and hit is not None and unit["armed"] and hit["sec"] >= proxy["hold_sec"]:
                # 스프레더 방식(spreader_proxy, 12/01): PLC 없이 스프레더 상자를 옮긴 바닥면으로 같은 기준을 봅니다.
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
                        'chassis_box': unit["chassis_box"], 'head_box': unit["head_box"], 'plc': None,
                    },
                })
                continue
            if drop is not None and hit is not None and unit["armed"] and hit["sec"] >= drop["hold_sec"]:
                # PLC 낙하 위치 방식(plc_drop, 11/28): 내려앉을 바닥면에 헤드가 들어감 / 헤드를 못 봤는데 짐이 샤시 끝 밖으로 나감
                alarm = _yt_event_object(unit["head_label"], hit["box"], unit["head_score"], unit["head_tid"],
                                         unit["head_class_id"])
                triggered.append({
                    'tid': alarm['tid'],
                    'bbox': [float(v) for v in hit["box"]],
                    'frame': frame.copy() if frame is not None else None,
                    'fid': fid,
                    'privacy_tracks': kwargs.get('privacy_tracks', []),
                    'privacy_fid': fid,
                    'objects': [alarm],
                    'decision_trace': {
                        'detector': 'YTHeadCrushDetector', 'reason': hit["reason"], 'direction': hit["reason"],
                        'unit': unit["uid"], 'cycle': unit["cycle"], 'window': drop["kind"], 'hit': hit,
                        'hold_sec': drop["hold_sec"], 'min_ioa': drop["min_ioa"], 'overhang_px': drop["overhang_px"],
                        'footprint': drop["box"], 'trolley_pos': drop["T"], 'hoist_pos': drop["H"],
                        'lock_hoist_pos': drop["lock_H"], 'spreader_length': drop["spreader_length"],
                        'spreader_twin': drop["twin"], 'approach': drop["approach"], 'lane_centre_t': drop["lane_t"],
                        'lane': drop["lane"],
                        'chassis_box': unit["chassis_box"], 'plc': unit["plc"],
                    },
                })
                continue
            container, evaluation = unit["container"], unit["evaluation"]
            if not unit["armed"] or container is None or not evaluation or not evaluation["deviated"]:
                continue
            if unit["deviation_sec"] < hold:
                continue
            if evaluation["direction"] not in self.config.get("crush_directions", ("head", "end", "tail", "cross")):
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
                    'plc': unit["plc"],
                },
            })
        return triggered


class _StaticSpots:
    """제자리에서 안 움직이는 "사람" 검출 자리(바닥에 쌓인 콘 더미 등)를 찾습니다(사람 진입이 씀, 11/29).
    BUCKET초마다 자리(가운데가 NEAR px 안)에 잡힌 상자의 중앙값 상자를 내고, 기준 상자에서 움직인 거리(_shift)가
    still_px 안인 채로 static_sec 넘게 머물면 물체로 봅니다. 움직임이 still_px를 넘거나 GAP초 넘게 안 보이면 그 자리에서 다시
    셉니다. 물체로 본 자리는 FORGET초 동안 안 보여도(짐·YT에 가려짐) 기억하고, match와 같은 허용(still_px × 2) 안에서 밀린 것은
    다시 세지 않습니다. 12/07 4호기 246 바닥 표시가 10분 넘게 가려졌다가(옛 FORGET 600초) 또는 3px 밀려 180초를 다시 세는 사이
    위험구역 3초로 HDS 오탐 2건을 냈습니다."""
    BUCKET, NEAR, GAP, FORGET = 10.0, 12.0, 60.0, 1800.0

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
        tol = 2 * self.still_px if spot["static"] else self.still_px
        moved = spot["anchor"] is None or self._shift(m, spot["anchor"]) > tol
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
    위험구역은 감시 중인 YT마다 빈 샤시 박스로 만듭니다(yt_danger_zone, 가로 비율 danger_zone_width_ratio). PLC 낙하 위치
    방식이면 F로 만듭니다. 차선 방향을 잡았으면 차선과 나란하게 기울입니다(zone_shapes). 운전자 하차 구역(주황)도 같이 봅니다.
    작업 차선 ROI가 있으면 그 안의 사람만 봅니다.
    사람 박스가 구역에 조금이라도 겹치면 안으로 봅니다. 안으로 안 잡힌 프레임이 연속 person_miss_frames
    이하면 머문 시간을 이어 셉니다(검출 깜빡임). static_person_sec가 0보다 크면 그 시간 넘게 제자리(static_person_px 안)인
    "사람"은 물체(콘 더미 등)로 보고 뺍니다(_StaticSpots, 감시 창과 관계없이 늘 셈)."""
    gui_name = "YT ZONE PERSON"
    # 같은 사람이 구역에 계속 있으면 쿨다운(기본 60초, 12/16 사용자 30 → 60, 12/10 600 → 30)마다 다시 알람합니다. 쿨다운은 사람(추적 번호)마다입니다(12/10 사용자, 위험구역·운전자 하차
    # 같이). 12/01~12/07에 번호만으로 셌더니 작은 상자가 몇 초마다 새 번호를 받아 4호기 246이 하루 679건을 냈습니다(카메라 하나면 40건).
    # 그래서 알람 낸 사람 자리를 기억해(remember), 그 번호가 사라진 뒤 same_spot_sec 안에 그 자리에 나타난 새 번호는 쿨다운이 끝날
    # 때까지 같은 사람으로 봅니다(_same_as_fired).
    alarm_once_per_object = False
    cooldown_per_object = True

    def __init__(self, config, roi_poly=None, roi_lines=None):
        super().__init__(config, roi_poly, roi_lines)
        sec = float(self.config.get("static_person_sec", 0))
        self.static = _StaticSpots(sec, self.config.get("static_person_px", 1.5)) if sec > 0 else None
        self.inside_since = {}   # 추적 번호 -> 구역 안으로 처음 잡힌 시각
        self.missed = {}         # 추적 번호 -> 구역 안으로 안 잡힌 연속 프레임 수
        self.last_inside = {}    # 추적 번호 -> 구역 안으로 마지막으로 잡힌 시각(기준 전에 나간 사람 로그용)
        self.fired = {}          # 알람 낸 사람 추적 번호 -> {"box": 마지막 상자, "t": 알람 시각, "seen": 마지막으로 본 시각}
        self._t = None           # 마지막 판정 시각(remember가 씀)

    def on_fired(self, ev):
        self.remember(ev['tid'], ev['bbox'])   # 번호가 바뀐 같은 사람을 쿨다운 동안 거름(_same_as_fired)

    def remember(self, tid, box):
        """Camera가 이 판정기의 이벤트를 실제로 낸 뒤 부릅니다(쿨다운에 막힌 판정은 기억하지 않음).
        tid는 이벤트 번호(TOPDOWN_TID_BASE + 추적 번호, _yt_event_object)라 추적 번호로 바꿔 기억합니다."""
        if self._t is not None:
            self.fired[int(tid) - TOPDOWN_TID_BASE] = {"box": [float(v) for v in box[:4]], "t": self._t, "seen": self._t}

    def _same_as_fired(self, person, t, visible, camera_key):
        """쿨다운 안에 알람 낸 사람이 사라지고 same_spot_sec 안에 그 자리(상자를 사방 same_spot_grow배 넓힘)에 나타난 새 번호면
        그 사람으로 보고 기억을 이 번호로 옮깁니다(옮겼으면 True). 기억에 있는 번호의 판정은 same_person으로 표시돼 Camera가 안 냅니다."""
        gap, grow = float(self.config.get("same_spot_sec", 5.0)), float(self.config.get("same_spot_grow", 0.5))
        for tid, spot in list(self.fired.items()):
            if tid == person.tid or tid in visible or t - spot["seen"] > gap:
                continue
            x1, y1, x2, y2 = spot["box"]
            g = max(x2 - x1, y2 - y1) * grow
            if _yt_intersection(person.box, [x1 - g, y1 - g, x2 + g, y2 + g]) > 0:
                self.fired[person.tid] = dict(spot, box=[float(v) for v in person.box[:4]], seen=t)
                del self.fired[tid]
                logger.info(f"[YT ZONE] cam={camera_key} 사람 tid={person.tid}는 {t - spot['seen']:.1f}초 전 사라진 tid={tid}"
                            f"(알람 {t - spot['t']:.0f}초 전) 자리라 같은 사람으로 보고 쿨다운까지 알람 안 함")
                return True
        return False

    def danger_zones(self, snapshot):
        """감시 중인 YT마다 (YT 상태, 위험구역 [x1, y1, x2, y2]). 화면(Camera.draw)도 이 구역을 그립니다.
        PLC·CPS를 쓸 수 있으면 잠근 컨테이너가 그 YT 위에 매달려 있는 동안(unit["plc"]["over"])만 구역을 켭니다."""
        drop = snapshot.get("drop")
        if drop is not None:
            # PLC 낙하 위치 방식(plc_drop, 11/28): YT와 관계없이 낙하 바닥면 F를 hds_margin만큼 넓힌 구역(ground_* 키가 있으면
            # 바닥 높이 자리로 옮김, _plc_drop), 창이 열린 동안만
            where = {"uid": None, "cycle": drop["carry"], "chassis_box": drop["box"],
                     "plc": {k: drop[k] for k in ("kind", "T", "H", "lock_H", "spreader_length", "twin", "box",
                                                  "approach", "lane_t", "t_drop", "lane")}}
            zone = drop["hds_zone"]
            if drop.get("vision") is not None and drop.get("lane_box") is not None and drop["box"] is not None:
                # 영상 크레인 상태: 폭은 사람 진입 설정(hds_side_lanes·lane_px, 없으면 danger_zone_width_ratio)으로 다시 그림.
                # 감시는 헤드압착 설정을 읽어 216·226·236 카메라 설정 0.42로 좁게 나왔음(12/09 오버레이)
                zone = yt_danger_zone(drop["lane_box"], drop["lane_axis"],
                                      yt_vision_zone_ratio(self.config, drop.get("lane_px"), drop["lane_len"]),
                                      drop["lane_len"], drop["box"], float(self.config.get("hds_landing_margin_l", 0.15)))
            return [(where, zone)] if drop["hds_open"] else []
        ratio = float(self.config["danger_zone_width_ratio"])
        at_landing = bool(self.config.get("hds_at_landing", True))
        margin_l = float(self.config.get("hds_landing_margin_l", 0.15))
        return [(unit, yt_danger_zone(unit["chassis_box"], unit["axis"], ratio, unit.get("chassis_length"),
                                      ((unit.get("proxy") or {}).get("box") if at_landing else None), margin_l))
                for unit in snapshot.get("units", [])
                # 스프레더 방식이면 스프레더 바닥면이 그 YT 자리에 닿아 있는 동안만(spreader_over, 방식을 안 쓰면 None)
                if unit["armed"] and (unit["plc"] is None or unit["plc"]["over"]) and unit.get("spreader_over") is not False]

    def driver_zones(self, snapshot, zones):
        """운전자 하차 구역(driver_zone_ratio): 위험구역(zones = danger_zones)이 켜진 동안, 헤드를 본 감시 중 YT마다
        헤드 상자를 x축 양쪽으로 헤드 폭 × driver_zone_ratio씩, y축 앞뒤로 헤드 길이 × driver_zone_len_ratio씩 키운 구역
        (YT 상태 + hds_kind "driver", [x1, y1, x2, y2]). 앞뒤 1.5배(12/02 사용자 결정): 감시 중인 YT의 헤드 자리는 고정이라
        다시 세는 기준(샤시 길이의 depart_move_ratio) 미만으로 움직이면 어긋나는데, 좌우 띠만으로는 실제 헤드 옆이 비어
        운전자 하차를 놓쳤습니다(12/02 11:00:32, 52px 전진).
        PLC 낙하 위치 방식이면 낙하 바닥면 F가 샤시에 걸린 YT만(옆 차선에 세워 둔 YT 빼기), 아니면 위험구역이 켜진 YT만 봅니다.
        shortcut: 진행 방향을 따지지 않아 조수석 쪽 사람도 하차로 봅니다(11/30 사용자 결정). x축이라 세로 차선 카메라용입니다."""
        ratio = float(self.config["driver_zone_ratio"])
        if ratio <= 0 or not zones:
            return []
        drop = snapshot.get("drop")
        if drop is not None and drop.get("vision") is not None:
            # 영상 크레인 상태: 감시 켠 YT 대신 상태가 기억한 그 차선 헤드
            units = [{"uid": None, "cycle": drop["carry"], "chassis_box": drop["box"], "head_box": hb,
                      "chassis_source": "detected", "plc": None} for hb in drop.get("driver_heads") or []]
        else:
            units = [u for u in snapshot.get("units", []) if u["armed"] and _yt_intersection(u["chassis_box"], drop["box"]) > 0] \
                if drop is not None else [u for u, _ in zones]
        out = []
        for unit in units:
            if unit["chassis_source"] == "chassis_only":
                continue   # 헤드를 못 본 YT(헤드 상자 = 샤시 상자)
            x1, y1, x2, y2 = yt_unit_head(unit)
            grow, grow_len = (x2 - x1) * ratio, (y2 - y1) * float(self.config["driver_zone_len_ratio"])
            out.append((dict(unit, hds_kind="driver"), [x1 - grow, y1 - grow_len, x2 + grow, y2 + grow_len]))
        return out

    def zone_shapes(self, snapshot):
        """판정·화면에 쓰는 구역 [(YT 상태, 다각형)]. 작업·하차는 같은 YT의 작업 차선 폭을 씁니다."""
        if snapshot.get("spreader_roi_active") is False:
            return []
        if snapshot.get("grid_zones") is not None:
            # 격자 칸 구역(YTGridZones): 켜는 시점·하차·차 진행 차로까지 정해 둠. 지도에 없는 차선의 YT만 예전 구역을 더함(_nomap_units)
            rest = [u for u in snapshot["units"] if u.get("nomap")]
            return snapshot["grid_zones"] + (self.zone_shapes({"units": rest, "lane_dir": snapshot.get("lane_dir")}) if rest else [])
        zones = self.danger_zones(snapshot)
        lane = snapshot.get("lane_dir")
        return ([(where, yt_lane_polygon(zone, lane, where.get("hds_band"))) for where, zone in zones]
                + [(where, yt_lane_polygon(zone, None, where.get("hds_band"))) for where, zone in self.driver_zones(snapshot, zones)])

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
        visible = {person.tid for person in persons}
        if t is not None:
            self._t = t
            cool = float(self.config.get("cooldown_sec", 600))
            self.fired = {tid: s for tid, s in self.fired.items() if t - s["t"] < cool}   # 쿨다운 지난 기억은 버림
            for person in persons:
                if person.tid in self.fired:
                    self.fired[person.tid].update(box=[float(v) for v in person.box[:4]], seen=t)
                else:   # 구역·머무름과 관계없이 바로 옮김(번호가 짧게 여러 번 바뀌어도 자리가 이어지게)
                    self._same_as_fired(person, t, visible, kwargs.get('camera_key'))
        if t is None or not zones:
            self._log_left(kwargs.get('camera_key'), list(self.inside_since), "감시가 끝남")
            self.inside_since, self.missed, self.last_inside = {}, {}, {}
            return _yt_reported_events(self, YT_ZONE_PERSON_EVENT, frame, fid, kwargs)
        hold = float(self.config["person_hold_sec"])
        triggered, inside = _yt_reported_events(self, YT_ZONE_PERSON_EVENT, frame, fid, kwargs), set()
        frame_copy = None
        full = bool(self.config.get("grid_person_full_inside", True))
        center = bool(self.config.get("grid_person_center", False))
        for person in persons:
            x1, y1, x2, y2 = person.box[:4]
            # 격자 구역(작업·하차·차로)은 사람 상자 네 모서리가 모두 안이어야(12/10 사용자), 격자가 아닌 구역은 조금만 겹쳐도 안.
            # 차 진행 차로(차선 2열)는 비스듬히 봐서 사람 상자도 머리 쪽이 lean 쪽으로 밀리니, 발이 있는 반대쪽 절반만 봄(12/10 236
            # 20:30:02·246 04:03:57: 차 앞 같은 차선에 선 사람 상자가 기우는 쪽 차선 경계를 2~6px 넘어 빠지던 것)
            def corners(unit):
                lean = unit.get("lean") or 0
                a = (x1 + x2) / 2 if lean < 0 else x1
                b = (x1 + x2) / 2 if lean > 0 else x2
                return ((a, y1), (b, y1), (b, y2), (a, y2))
            # (grid_person_center, 기본 끔) 작업·하차 칸은 사람 상자 가운데 점 하나가 안이면 안. 차로와 격자가 아닌 구역은 아래 규칙 그대로
            hits = [(unit, zone) for unit, zone in zones
                    if (point_in_polygon(zone, (x1 + x2) / 2, (y1 + y2) / 2) if center and unit.get("grid") in ("work", "driver")
                        else all(point_in_polygon(zone, x, y) for x, y in corners(unit)) if full and unit.get("grid")
                        else _yt_box_touches_polygon(person.box, zone))]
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
            # (226은 위험구역이 옆 차선까지 넓어 헤드 옆 대부분이 위험구역 안이라, 위험구역을 먼저 보면 하차가 거의 안 남음).
            # grid_driver_hds_first면 작업 구역(first)이 하차보다 먼저. 알람을 미루는 구역(wait)은 맨 뒤: 앞길 구역에도 있으면 그것으로 울림
            unit, zone = min(hits, key=lambda hit: (bool(hit[0].get("wait")), not hit[0].get("first"), hit[0].get("hds_kind") != "driver",
                                                    math.dist(_yt_center(person.box), _yt_center(hit[0]["chassis_box"]))))
            inside.add(person.tid)
            since = self.inside_since.setdefault(person.tid, t)
            self.last_inside[person.tid] = t
            if t - since < hold or unit.get("wait"):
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
                'same_person': person.tid in self.fired,   # 쿨다운 안에 알람 낸 사람(번호가 바뀐 경우 포함): Camera가 안 냄, 화면 표시는 함
                'decision_trace': {
                    'detector': 'YTZonePersonDetector',
                    'reason': 'driver_alighting_zone' if unit.get("hds_kind") == "driver" else 'person_in_discharge_danger_zone',
                    'unit': unit["uid"], 'cycle': unit["cycle"],
                    'danger_zone': [[float(x), float(y)] for x, y in zone],
                    'lane_dir': snapshot.get("lane_dir"),
                    'danger_zone_width_ratio': float(self.config["danger_zone_width_ratio"]),
                    'inside_sec': round(t - since, 2), 'person_hold_sec': hold,
                    'grid': unit.get("grid"), 'full_inside': bool(full and unit.get("grid")),
                    'plc': unit["plc"],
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


def yt_draw_zones(image, snapshot, shapes, scale=(1.0, 1.0), ui=1.0):
    """격자(진한 초록 선, 작업 칸 빨강 반투명)와 위험구역(노랑, WORK)·운전자 하차 구역(주황, DRIVER)·차 진행 차로(하늘, LANE)·
    낙하 예상 구역(자홍)을 반투명으로 칠하고, 구역마다 왼쪽 위 안쪽에 그 색 바탕 검은 글자 이름표를 답니다(12/15 사용자: 노랑 둘이 안 갈림).
    shapes는 YTZonePersonDetector.zone_shapes 결과(없으면 빈 목록). GUI 화면(Camera.draw)과 관제 사진(12/10 사용자)이 같이 씁니다."""
    sx, sy = float(scale[0]), float(scale[1])

    def pt(x, y):
        return int(round(x * sx)), int(round(y * sy))

    for (x1, y1), (x2, y2) in snapshot.get("grid_view") or []:   # vision_map이 없는 카메라의 격자선
        cv2.line(image, pt(x1, y1), pt(x2, y2), (40, 140, 20), max(1, int(round(ui))))
    grid = snapshot.get("grid")
    if grid:
        lines, cols = grid.get("lines", []), grid.get("cols", [])
        for (x1, y1), (x2, y2) in lines:
            cv2.line(image, pt(x1, y1), pt(x2, y2), (40, 140, 20), max(1, int(round(ui))))
        # 작업 칸 빨강은 위험구역(노랑 D)과 다를 때만 따로 칠함. 같으면(12/10 하나로 합침) 노랑 하나만 보이게(겹쳐 칠하면 노랑이 묻혀 안 보였음)
        if grid.get("hds_on") and grid.get("W") and grid.get("W") != grid.get("D") and cols:
            c0, c1, r0, r1 = grid["W"]
            hh = cols[0][-1][1]
            y0, y1 = r0 * hh / 20.0, (r1 + 1) * hh / 20.0

            def xl(i, y):
                return float(np.interp(y, [p[1] for p in cols[i]], [p[0] for p in cols[i]]))
            poly = np.array([pt(xl(c0, y0), y0), pt(xl(c1 + 1, y0), y0), pt(xl(c1 + 1, y1), y1), pt(xl(c0, y1), y1)], np.int32)
            layer = image.copy()
            cv2.fillPoly(layer, [poly], (40, 40, 235))
            image[:] = cv2.addWeighted(image, 0.6, layer, 0.4, 0)
            cv2.polylines(image, [poly], True, (40, 40, 235), max(1, int(round(2 * ui))))
    kinds = {"driver": ((0, 140, 255), "DRIVER"), "traffic": ((255, 200, 0), "LANE")}
    polys = [(*kinds.get("driver" if where.get("hds_kind") == "driver" else where.get("grid"), ((0, 255, 255), "WORK")),
              np.array([pt(x, y) for x, y in zone], np.int32)) for where, zone in shapes]
    drop = snapshot.get("drop")
    if drop and drop.get("open") and drop.get("box") is not None:
        # 낙하 예상 구역(F, 자홍): 창이 열린 동안 반투명으로(12/10 사용자, 테두리 선만으로는 잘 안 보임)
        x1, y1, x2, y2 = drop["box"]
        polys.append(((255, 0, 255), None, np.array([pt(x1, y1), pt(x2, y1), pt(x2, y2), pt(x1, y2)], np.int32)))
    if polys:
        # grid_driver_hds_first: 하차 칸에서 작업 구역과 겹친 곳은 안 칠함
        cuts = [np.array([pt(x, y) for x, y in where["cut"]], np.int32) if where.get("cut") else None for where, _ in shapes]
        cuts += [None] * (len(polys) - len(cuts))

        def paint(img, poly, cut, draw):
            keep = img.copy() if cut is not None else None
            draw(img, [poly])
            if cut is not None:
                mask = cv2.fillPoly(np.zeros(img.shape[:2], np.uint8), [cut], 1) > 0
                img[mask] = keep[mask]

        layer = image.copy()
        for (color, _, poly), cut in zip(polys, cuts):
            paint(layer, poly, cut, lambda im, p: cv2.fillPoly(im, p, color))
        image[:] = cv2.addWeighted(image, 0.7, layer, 0.3, 0)
        for (color, _, poly), cut in zip(polys, cuts):
            paint(image, poly, cut, lambda im, p: cv2.polylines(im, p, True, color, max(1, int(round(2 * ui)))))
        fs, tk, h, w = 0.4 * ui, max(1, int(round(ui))), image.shape[0], image.shape[1]
        for color, tag, poly in polys:
            if tag:
                (tw, tht), base = cv2.getTextSize(tag, cv2.FONT_HERSHEY_SIMPLEX, fs, tk)
                bw, bh = tw + 4 * tk, tht + base + 2 * tk
                x0 = min(max(0, int(poly[:, 0].min()) + 2 * tk), w - bw)
                y0 = min(max(0, int(poly[:, 1].min()) + 2 * tk), h - bh)
                cv2.rectangle(image, (x0, y0), (x0 + bw, y0 + bh), color, -1)
                cv2.putText(image, tag, (x0 + 2 * tk, y0 + tk + tht), cv2.FONT_HERSHEY_SIMPLEX, fs, (0, 0, 0), tk, cv2.LINE_AA)
    return image


def yt_event_overlay(image, snapshot, event_name, trace, ui=1.0):
    """관제 이벤트 사진용 칠하기(12/10 사용자 "드로우에 필요한 것 외에 상자가 너무 많다"): 격자 선과 알람을 낸 구역만.
    사람 진입은 그 사람이 들어간 구역(decision_trace danger_zone, 하차 구역이면 주황, 차 진행 차로면 하늘) 하나, 헤드압착은 낙하 예상 구역(자홍)만.
    다른 YT의 구역·작업 칸 빨강은 단말 화면(yt_draw_zones)에만 그립니다."""
    snap = dict(snapshot or {})
    if snap.get("grid"):
        snap["grid"] = {**snap["grid"], "hds_on": False}
    shapes = []
    if event_name in (YT_ZONE_PERSON_EVENT, APRON_BACKREACH_EVENT):
        snap.pop("drop", None)
        zone = (trace or {}).get("danger_zone")
        if zone:
            shapes = [({"hds_kind": "driver"} if trace.get("reason") == "driver_alighting_zone" else {"grid": trace.get("grid")}, zone)]
    return yt_draw_zones(image, snap, shapes, ui=ui)


def yt_overlay_units(snapshot, topdown_tracks, min_cover=0.2):
    """화면에 그릴 YT 감시 표시만 남긴 스냅샷(12/10 사용자): 감시 중(armed)이고 지금 프레임에 그 자리(샤시·헤드 상자)를
    사람이 아닌 topdown 물체가 상자 넓이의 min_cover 넘게 덮은 YT만. 대기 YT("YT n WAIT" 글자)는 그리지 않습니다.
    4-2 12/10 클립 6개: 감시 중 표시의 9.5%, 대기 표시의 41%가 물체 없이 남았음(스프레더로 만든 YT는 길게 24초). 감시·판정은 그대로."""
    snapshot = snapshot or {}
    person = TOPDOWN_CLASS_NAMES.index("PERSON")
    boxes = [t[:4] for t in (topdown_tracks if topdown_tracks is not None else []) if int(t[6]) != person]

    def seen(box):
        if not box:
            return False
        area = max(1.0, _yt_box_area(box))
        return any(_yt_intersection(box, b) >= min_cover * area for b in boxes)

    units = [u for u in snapshot.get("units", []) if u.get("armed") and (seen(u.get("chassis_box")) or seen(u.get("head_box")))]
    return dict(snapshot, units=units)


def yt_draw_overlay(image, snapshot, scale=(1.0, 1.0), ui=1.0):
    """감시 중인 YT의 적재영역(빨강), 하락 예측 바닥면(초록/자홍), 이탈 시간을 BGR 이미지에 그립니다.
    작업 차선 ROI(초록)는 사용자가 그린 ROI라 Camera.draw가 항상 그리고, 격자·위험구역(노랑)은 Camera.draw가
    yt_draw_zones로 칠합니다(YTZonePersonDetector.zone_shapes).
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
    drop = snapshot.get("drop")
    if drop is not None and drop["open"] and drop.get("box") is not None:
        # PLC 낙하 바닥면(plc_drop, 자홍). 위험구역(노랑)은 Camera.draw가 danger_zones로 그립니다.
        # 격자 구역(YTGridZones)은 스프레더가 높아 예상 착지 상자가 없어도 켬(12/10 1-2 GUI가 이 None 상자에 멈춤)
        rect(drop["box"], (255, 0, 255), 2)
        label(f"DROP {drop['size']}", drop["box"], (255, 0, 255), 0.45)
    vision = (drop or {}).get("vision")
    if vision is not None:
        # 영상 크레인 상태(글꼴이 한글을 못 그려 영어로): 상태·차선·s, 화면 왼쪽 위
        s = "-" if vision["s"] is None else f"{vision['s']:.2f}"
        flow = " DISCHARGE IN PROGRESS" if (snapshot.get("grid") or {}).get("flow") == "양하 진행중" else ""   # 양하작업(grid_op_from_yt)
        cv2.putText(image, f"CRANE {vision['state']} lane {vision['lane']} s {s}{flow}", (th(10), th(24)),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.6 * ui, (255, 0, 255), th(2))
    grid = snapshot.get("grid") or {}
    if grid.get("entry") is not None:
        # 차선별 차량진입(grid_entry_state)과 마지막 양하작업 해제 까닭, 그 아래 줄
        hms = lambda x: time.strftime("%H:%M:%S", time.localtime(x))
        txt = " | ".join(f"L{k} ON {hms(v)}" if v is not None else f"L{k} OFF" for k, v in grid["entry"].items()) or "-"
        end = grid.get("flow_end")
        cv2.putText(image, f"ENTRY {txt}" + (f" | FLOW END {end[1]} {hms(end[0])}" if end else ""), (th(10), th(48)),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.6 * ui, (255, 0, 255), th(2))
    return image
# ============================================================================
# [YT 헤드압착 모듈 끝]
# ============================================================================


EVENT_REGISTRY = {
    BACKREACH_EVENT: BackreachDetector,
    APRON_BACKREACH_EVENT: ApronBackreachDetector,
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
                    if n == 1:
                        print("6.Apron Backreach (1번 YT 카메라에는 자동 추가, 초록 작업 차선 ROI 사용)")
                    evts = guarded_input(f"[{ip}] 이벤트 선택 (예: 1,4): ")
                    events = []

                    selected_events = {s.strip() for s in evts.split(',') if s.strip()}

                    if '1' in selected_events: events.append(BACKREACH_EVENT)
                    if '2' in selected_events: events.append(SPEEDING_EVENT)
                    if '4' in selected_events: events.append(YT_HEAD_CRUSH_EVENT)
                    if '5' in selected_events: events.append(YT_ZONE_PERSON_EVENT)
                    if n == 1 and ('6' in selected_events or any(e in events for e in YT_EVENTS)):
                        events.append(APRON_BACKREACH_EVENT)

                    roi_p = []

                    if BACKREACH_EVENT in events:
                        # Backreach는 다각형 ROI가 반드시 필요합니다. ESC로 취소하면 이 카메라는 기존 설정을 유지합니다.
                        roi_p = get_roi_points_scaled(frames[local_idx], f"Backreach Polygon - CAM: {ip}", required=True)
                        if polygon_contour(roi_p) is None:
                            logger.info(f"[CAM:{ip}] Backreach ROI 설정을 취소했습니다. 기존 설정을 유지합니다.")
                            continue
                    elif YT_HEAD_CRUSH_EVENT in events or APRON_BACKREACH_EVENT in events:
                        # YT 작업 차선 ROI(초록, 선택): 있으면 그 안의 YT만 감시하고, 없으면 화면 전체를 감시합니다.
                        if guarded_input("YT 작업 차선 ROI(초록)를 설정하시겠습니까? (없으면 화면 전체 감시) [y/N]: ").strip().lower() == 'y':
                            roi_p = get_roi_points_scaled(frames[local_idx], f"YT Work Lane (green) - CAM: {ip}")
                    elif SPEEDING_EVENT in events:
                        roi_p = get_roi_points_scaled(frames[local_idx], f"Polygon - CAM: {ip}")
                    # YT 위험구역(5번, 노랑)은 그리지 않습니다. 감시가 시작되면 빈 샤시로 자동으로 만듭니다.
                    old_conf = configs.get(ip) or {}

                    # 다시 정한 카메라는 예전 설정 위에 덧쓰지 않고 새로 씁니다.
                    # 관제 전송 켜짐·꺼짐(receiver_event_status, 사람이 적는 값)은 새로 고른 이벤트 것만 남깁니다.
                    old_status = (configs.get(ip) or {}).get("receiver_event_status")
                    configs[ip] = {
                        "url": url,
                        "events": events,
                        "roi_poly_norm": roi_p,
                        "roi_lines_norm": []
                    }
                    event_cfg = wizard_event_config(events, old_conf)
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
    """카메라 1대의 원본 H.264/HEVC 세그먼트 링버퍼.
    FFmpeg와 GStreamer 모두 디코딩 전의 압축 영상을 보관하고 수신 프레임과 같은 PTS로 목록을 기록합니다."""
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
        """재접속하면 PTS 기준이 달라지므로 연결마다 디렉터리를 새로 씁니다."""
        self.gen += 1
        self.root.mkdir(parents=True, exist_ok=True)
        self._cleanup()
        # 설정 변경으로 같은 카메라의 수신기가 새로 만들어져도 추출을 기다리는 이전 세대를 보존합니다.
        gen_dir = self.root / f"{os.getpid()}_{time.monotonic_ns()}_{self.gen:04d}"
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

    @staticmethod
    def copy_segments(gen_dir, segs, tmp):
        """원본 조각을 이어 쓰고 복사 중 덮어쓴 것으로 의심되는 파일 이름을 돌려줍니다.
        최초 저장과 재현 구간 확장의 교체 조건은 호출자가 각각 결정합니다.
        """
        with open(tmp, "wb") as dst:
            for name, _, _ in segs:
                with open(gen_dir / name, "rb") as src:
                    shutil.copyfileobj(src, dst)
        listed = {(name, start) for name, start, _ in PacketRing.read_list(gen_dir)}
        return [name for name, start, _ in segs if (name, start) not in listed]


MPEGTS_PTS_WRAP_SEC = 2 ** 33 / 90000.0  # mpegts 시각(33비트, 90kHz)이 한 바퀴 도는 시간: 약 95443.7초(26.5시간)


_GST_INIT_LOCK = threading.Lock()
_GST = None


def get_gst():
    """FFmpeg 정상 수신 중에는 GStreamer를 불러오지 않습니다."""
    global _GST
    with _GST_INIT_LOCK:
        if _GST is None:
            # RTSP는 카메라에 직접 접속합니다. 일부 단말기에서 libproxy 자동 탐색 중
            # 네이티브 모듈이 비정상 종료되므로 명시적인 GIO 설정이 없을 때만 끕니다.
            os.environ.setdefault("GIO_USE_PROXY_RESOLVER", "dummy")
            import gi
            gi.require_version("Gst", "1.0")
            from gi.repository import Gst
            Gst.init(None)
            _GST = Gst
    return _GST


def gst_decoder(codec, use_hw):
    """카메라와 원본 파일에 같은 디코더를 씁니다. GPU가 안 되면 독립적인 CPU 디코더부터 찾습니다."""
    Gst = get_gst()
    if codec not in ("h264", "h265"):
        raise ValueError(f"지원하지 않는 영상 코덱: {codec}")
    if use_hw:
        choices = [f"va{codec}dec", f"vaapi{codec}dec"]
    else:
        choices = ["libde265dec" if codec == "h265" else "openh264dec", f"avdec_{codec}"]
    return next((name for name in choices if Gst.ElementFactory.find(name)), None)


class GstPacketStream:
    """RTSP의 영상 트랙 하나를 원본 보관과 추론으로 나눕니다. FFmpeg와 ffprobe를 실행하지 않습니다."""

    def __init__(self, reader, use_hw):
        self.reader = reader
        self.use_hw = use_hw
        self.mode = "gstreamer_vaapi_pipe" if use_hw else "gstreamer_cpu_pipe"
        self.sink = self.parser = self.error = None
        self.codec = self.decoder = None
        self.ring_dir = None
        self.starts = {}
        self.closed = deque(maxlen=reader.packet_ring.wrap - 1 if reader.packet_ring else 1)
        self.last_pts = None

    def _location(self, mux, number, sample):
        # 첫 압축 프레임의 PTS가 디코더와 같은 기준입니다. TS 먹서의 시각 오프셋은 쓰지 않습니다.
        Gst = get_gst()
        path = self.ring_dir / f"gst_{self.codec}_{number:09d}.ts"
        buf = sample.get_buffer()
        if buf.pts == Gst.CLOCK_TIME_NONE:
            self.error = "원본 세그먼트의 시작 PTS가 없습니다."
        else:
            self.starts[path.name] = buf.pts / Gst.SECOND
        return str(path)

    def _closed_segment(self, message):
        Gst = get_gst()
        name = Path(message.get_string("location")).name
        start = self.starts.pop(name)
        end = message.get_value("running-time") / Gst.SECOND
        if self.closed:
            last, prev, _ = self.closed[-1]
            if start <= prev:
                raise ValueError("GStreamer 원본 구간의 PTS가 역행했습니다.")
            self.closed[-1] = (last, prev, start)
        self.closed.append((name, start, max(end, start)))
        tmp = self.ring_dir / ".list.tmp"
        tmp.write_text("".join(f"{n},{t0:.9f},{t1:.9f}\n" for n, t0, t1 in self.closed), encoding="utf-8")
        tmp.replace(self.ring_dir / PacketRing.LIST_NAME)

    def _on_pad(self, src, pad, pipeline):
        """rtspsrc가 알려준 RTP 형식을 사용합니다. 주소는 파이프라인 문자열에 넣지 않습니다."""
        Gst = get_gst()
        try:
            caps = pad.get_current_caps().get_structure(0)
            if self.codec or caps.get_string("media") != "video":
                return
            self.codec = (caps.get_string("encoding-name") or "").lower()
            self.decoder = gst_decoder(self.codec, self.use_hw)
            if not self.decoder:
                raise RuntimeError(f"{self.mode} {self.codec} 디코더가 없습니다.")
            # PTS를 새로 매기는 videorate 대신 표시용 결과에서만 장수를 제한합니다.
            # 원본은 키프레임부터 독립적으로 풀 수 있도록 매 IDR에 파라미터 세트를 넣습니다.
            # H.264는 RTP 송신기가 슬라이스마다 SPS/PPS를 반복해도 한 프레임으로 묶어서 파서에 넘깁니다.
            caps_filter = "video/x-h264,stream-format=avc,alignment=au ! " if self.codec == "h264" else ""
            desc = (f"rtp{self.codec}depay name=depay ! {caps_filter}{self.codec}parse name=parser config-interval=-1 "
                    f"! video/x-{self.codec},stream-format=byte-stream,alignment=au ! tee name=t "
                    f"t. ! queue ! {self.decoder} ! videoscale "
                    f"! video/x-raw,width=(int)[1,{int(self.reader.source_max_width)}],pixel-aspect-ratio=1/1 "
                    "! videoconvert ! video/x-raw,format=BGR "
                    "! appsink name=frames sync=false max-buffers=2 drop=true wait-on-eos=false ")
            if self.ring_dir:
                desc += (f"t. ! queue ! splitmuxsink name=ring muxer=mpegtsmux max-size-time={Gst.SECOND} "
                         f"max-size-bytes=0 max-files={self.reader.packet_ring.wrap} async-finalize=false")
            branch = Gst.parse_bin_from_description(desc, False)
            branch.add_pad(Gst.GhostPad.new("sink", branch.get_by_name("depay").get_static_pad("sink")))
            if self.ring_dir:
                branch.get_by_name("ring").connect("format-location-full", self._location)
            self.parser = branch.get_by_name("parser")
            pipeline.add(branch)
            if pad.link(branch.get_static_pad("sink")) != Gst.PadLinkReturn.OK:
                raise RuntimeError("RTSP 영상 연결 실패")
            if not branch.sync_state_with_parent():
                raise RuntimeError("GStreamer 영상 분기 시작 실패")
            self.sink = branch.get_by_name("frames")
        except Exception as e:
            self.error = str(e)

    def _messages(self, bus, timeout=0):
        Gst = get_gst()
        msg = bus.timed_pop(timeout)
        while msg:
            if msg.type == Gst.MessageType.ERROR:
                raise RuntimeError(msg.parse_error()[0].message)
            if msg.type == Gst.MessageType.EOS:
                return False
            if msg.type == Gst.MessageType.ELEMENT:
                fields = msg.get_structure()
                if fields and fields.get_name() == "splitmuxsink-fragment-closed":
                    self._closed_segment(fields)
            msg = bus.pop()
        return True

    def frames(self):
        Gst = get_gst()
        reader = self.reader
        cfg = reader.decode_cfg
        pipeline = Gst.Pipeline.new(None)
        src = Gst.ElementFactory.make("rtspsrc", None)
        if not src:
            raise RuntimeError("GStreamer rtspsrc 플러그인이 없습니다.")
        src.set_property("location", reader.url)
        Gst.util_set_object_arg(src, "protocols", str(cfg["gstreamer_protocols"] or "tcp"))
        src.set_property("latency", int(cfg["gstreamer_latency_ms"]))
        src.set_property("tcp-timeout", 3000000)
        src.set_property("drop-on-latency", False)
        if reader.packet_ring:
            self.ring_dir = reader.packet_ring.new_generation()
        pipeline.add(src)
        handle = src.connect("pad-added", self._on_pad, pipeline)
        bus = pipeline.get_bus()
        count = 0
        started = time.monotonic()
        deadline = started + 10.0
        last_slot = info = None
        try:
            if pipeline.set_state(Gst.State.PLAYING) == Gst.StateChangeReturn.FAILURE:
                raise RuntimeError("GStreamer 재생 시작 실패")
            while reader.running:
                if self.error:
                    raise RuntimeError(self.error)
                if not self._messages(bus, 0 if self.sink else 50 * Gst.MSECOND):
                    raise RuntimeError("GStreamer 스트림 종료")
                if time.monotonic() > deadline:
                    raise TimeoutError("GStreamer 프레임 수신 시간 초과")
                if not self.sink:
                    continue
                sample = self.sink.emit("try-pull-sample", 200 * Gst.MSECOND)
                if sample is None:
                    continue
                buf = sample.get_buffer()
                if buf.pts == Gst.CLOCK_TIME_NONE:
                    continue
                pts = buf.pts / Gst.SECOND
                if reader.max_fps:
                    slot = int(pts * reader.max_fps)
                    if slot == last_slot:
                        continue
                    last_slot = slot
                if info is None:
                    caps = self.parser.get_static_pad("src").get_current_caps().get_structure(0)
                    info = (caps.get_value("width"), caps.get_value("height"), self.codec)
                    if not info[0] or not info[1]:
                        raise ValueError("원본 영상 해상도를 확인할 수 없습니다.")
                    logger.info(f"[CAM:{reader.ip}] GStreamer 독립 수신 decoder={self.decoder} codec={self.codec}")
                raw = sample.get_caps().get_structure(0)
                w, h = raw.get_value("width"), raw.get_value("height")
                data = buf.extract_dup(0, buf.get_size())
                frame = np.ndarray((h, w, 3), dtype=np.uint8, buffer=data, strides=((w * 3 + 3) & ~3, 3, 1))
                target = reader._scaled_output_shape(*info[:2])
                if (w, h) != target:
                    frame = cv2.resize(frame, target, interpolation=cv2.INTER_AREA)
                self.last_pts = pts
                deadline = time.monotonic() + WATCHDOG_TIMEOUT
                count += 1
                yield frame, pts, None, self.mode, info, self.ring_dir
        finally:
            # 마지막 조각도 닫고 목록에 싣습니다. 고장 난 스트림을 무한정 기다리지는 않습니다.
            try:
                if count and self.ring_dir and pipeline.send_event(Gst.Event.new_eos()):
                    until = time.monotonic() + 1.0
                    while time.monotonic() < until and self._messages(bus, 50 * Gst.MSECOND):
                        pass
            except Exception as e:
                logger.warning(f"[CAM:{reader.ip}] GStreamer 마지막 원본 정리 실패: {reader._short_external_output(e)}")
            src.disconnect(handle)
            pipeline.set_state(Gst.State.NULL)
            logger.info(f"[CAM:{reader.ip}] {self.mode} 종료 {time.monotonic()-started:.1f}초 동안 {count}장 수신")


class FullResExtractor:
    """이벤트 구간 [t0, t1]의 원본 프레임을 링버퍼 세그먼트에서 디코딩해 이벤트 폴더에 저장합니다.
    카메라마다 워커 1개로 직렬 처리합니다(카메라끼리는 동시에). 한 건에 약 10~13초라, 워커 하나를 모든 카메라가
    나눠 쓰면 이벤트가 몰릴 때 대기 중 링버퍼가 덮어써져 번호판을 놓칩니다."""
    _SHOWINFO_PTS_RE = re.compile(r"Parsed_showinfo.*?\bn:\s*\d+\s+pts:\s*(-?\d+)\s+pts_time:\s*(-?[\d.]+)")

    def __init__(self, cfg):
        self.cfg = cfg
        self._workers = {}  # (카메라 ip, 영상만 저장하는지) -> (요청 큐, 워커 스레드)
        self._lock = threading.Lock()

    def request(self, job):
        # 원본 영상은 뒤 30초를 기다립니다. 같은 카메라의 번호판 판독은 그동안에도 처리합니다.
        key = (str(job.get("ip")), job.get("video_only", False))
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

    def _wait_segments(self, gen_dir, t0, t1, event_pts, deadline=None):
        """t1까지 담긴 세그먼트가 닫힐 때까지 기다립니다. 재접속 등으로 끝내 안 오면 있는 것만 씁니다."""
        if deadline is None:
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

        video_only = job.get("video_only", False)
        segs, complete = self._wait_segments(gen_dir, t0, t1, job["event_pts"], job.get("deadline"))
        waited = time.monotonic() - started
        out_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not segs:
            meta["status"] = "no_segments"
            self._write_meta(out_dir, meta)
            logger.warning(f"[FULLRES] 링버퍼에 해당 구간이 없습니다. event_id={job['event_id']} window=[{t0:.3f},{t1:.3f}] ring={gen_dir}")
            if not video_only:
                self._file_without_plate(out_dir, meta)
            return

        # 링이 덮어쓰기 전에 이벤트 폴더로 이어 붙여 고정합니다(mpegts는 바이트 연결로 이어집니다).
        clip = out_dir / "clip.ts"
        tmp = out_dir / ".clip.tmp"
        try:
            overwritten = PacketRing.copy_segments(gen_dir, segs, tmp)
            tmp.replace(clip)
        finally:
            tmp.unlink(missing_ok=True)
        meta.update({"clip": clip.name, "segments": [list(e) for e in segs],
                     "covered": [segs[0][1], segs[-1][2]], "complete": complete,
                     "ring_overwrite_suspect": overwritten})

        if segs[0][0].startswith("gst_"):
            job["gst_codec"] = segs[0][0].split("_")[1]
            job["clip_start_pts"] = segs[0][1]
            meta["transport"] = "gstreamer"

        if video_only:
            # 단말 분석용 구간을 키프레임 단위로 보관합니다. 번호판 인식이나 업로드는 하지 않습니다.
            complete = complete and segs[0][1] <= t0 and not overwritten
            meta.update(status="ok" if complete else "partial", complete=complete, video_only=True)
            self._write_meta(out_dir, meta)
            log = logger.info if complete else logger.warning
            log(f"[ORIGINAL] event_id={job['event_id']} status={meta['status']} "
                f"window=[{t0:.3f},{t1:.3f}] covered=[{segs[0][1]:.3f},{segs[-1][2]:.3f}] clip={clip}")
            return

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
                    self._move_unsent_files(out_dir, meta, kind)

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
        self._move_unsent_files(out_dir, meta, kind)

    @staticmethod
    def _move_unsent_files(out_dir, meta, kind):
        try:
            gdir = move_no_vehicle_event(meta, out_dir, kind)
            logger.info(f"{NO_VEHICLE_LOG_TAG[kind]} 사진·원본을 옮겼습니다. event_id={meta.get('event_id')} dir={gdir}",
                        stacklevel=2)
        except Exception as e:
            logger.error(f"{NO_VEHICLE_LOG_TAG[kind]} 사진·원본 옮기기 실패 event_id={meta.get('event_id')}: {e}",
                         stacklevel=2)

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
                # 재현용 확장 중에 링이 덮어써졌다면 처음 저장한 clip.ts를 유지합니다.
                if not PacketRing.copy_segments(gen_dir, segs, tmp):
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

    def _decode_gst(self, clip, job, frames_dir, use_hw):
        """GStreamer로 원본 TS를 열어 판정 구간의 JPEG를 저장합니다. 시각은 링버퍼와 같은 PTS입니다."""
        pipeline = None
        frames = []
        try:
            Gst = get_gst()
            codec = job["gst_codec"]
            decoder = gst_decoder(codec, use_hw)
            if not decoder:
                return []
            h, w = job["full_shape"][:2]
            quality = int(self.cfg["jpeg_quality"])
            # jpegenc에 제한 범위 YUV를 그대로 넘기면 검정이 회색으로 뜹니다. RGB로 변환해 명암을 보존합니다.
            pipeline = Gst.parse_launch(
                f"filesrc name=source ! tsdemux latency=0 ! {codec}parse name=parser ! video/x-{codec},alignment=au "
                f"! {decoder} ! videoconvert ! video/x-raw,format=RGB,width={w},height={h} "
                f"! jpegenc quality={quality} ! appsink name=out sync=false max-buffers=2 drop=false"
            )
            pipeline.get_by_name("source").set_property("location", str(clip))
            sink, bus = pipeline.get_by_name("out"), pipeline.get_bus()

            # tsdemux가 파일 안에서 PTS의 기준점을 바꿉니다. 디코더가 첫 장을 놓쳐도 그다음 장을
            # 첫 장으로 잘못 맞추지 않도록, 디코딩 전 첫 영상 패킷에 원래 세그먼트의 시작 시각을 대응시킵니다.
            first_pts = None
            def remember_first(_pad, info):
                nonlocal first_pts
                buf = info.get_buffer()
                if buf.pts == Gst.CLOCK_TIME_NONE:
                    return Gst.PadProbeReturn.OK
                first_pts = buf.pts
                return Gst.PadProbeReturn.REMOVE

            pipeline.get_by_name("parser").get_static_pad("src").add_probe(Gst.PadProbeType.BUFFER, remember_first)
            if pipeline.set_state(Gst.State.PLAYING) == Gst.StateChangeReturn.FAILURE:
                raise RuntimeError("디코더 시작 실패")
            last = None
            selected = 0
            tick = 1.0 / 90000.0
            while True:
                sample = sink.emit("try-pull-sample", 10 * Gst.SECOND)
                if sample is None:
                    err = bus.pop_filtered(Gst.MessageType.ERROR)
                    if err:
                        raise RuntimeError(err.parse_error()[0].message)
                    if sink.get_property("eos"):
                        break
                    raise TimeoutError("원본 디코딩 시간 초과")
                buf = sample.get_buffer()
                if first_pts is None or buf.pts == Gst.CLOCK_TIME_NONE or buf.pts < first_pts:
                    raise ValueError("원본 영상 PTS를 확인할 수 없습니다")
                pts = job["clip_start_pts"] + (buf.pts - first_pts) / Gst.SECOND
                if last is not None and pts <= last:
                    raise ValueError(f"원본 영상 PTS 역행 또는 중복: {last} → {pts}")
                last = pts
                if pts > job["t1"] + tick:
                    break
                if pts < job["t0"] - tick:
                    continue
                selected += 1
                if (selected - 1) % job["every_n"]:
                    continue
                index = len(frames)
                name = f"frame_{index:03d}.jpg"
                (frames_dir / name).write_bytes(buf.extract_dup(0, buf.get_size()))
                frames.append({"index": index, "file": f"frames/{name}", "pts": pts,
                               "dt_from_event": round(pts - job["event_pts"], 4)})
            return frames
        except Exception as e:
            logger.warning(f"[FULLRES] GStreamer 원본 추출 실패 event_id={job.get('event_id')} hw={use_hw}: {e}")
            return []
        finally:
            if pipeline is not None:
                pipeline.set_state(Gst.State.NULL)

    def _decode(self, clip, job, frames_dir, use_hw):
        if job.get("gst_codec"):
            return self._decode_gst(clip, job, frames_dir, use_hw)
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


FULLRES_EXTRACTOR = FullResExtractor(SYS_CFG["fullres_capture"])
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


def request_original_video(cam, event_name, event_id, event_fid, bbox, inference_shape):
    """일반 이벤트의 실제 판정 프레임을 중심으로 카메라가 보낸 원본 구간을 예약합니다."""
    if not SYS_CFG["video_record"]["save_original"]:
        return None
    meta = cam.reader.get_frame_meta(event_fid)
    if not meta or meta.get("pts") is None or not meta.get("ring_dir") or not meta.get("source_shape"):
        logger.warning(f"[ORIGINAL] 원본 PTS 또는 임시 저장소가 없습니다. event_id={event_id} fid={event_fid}")
        return None
    pts = float(meta["pts"])
    pre, post = analysis_pre_sec(), float(SYS_CFG["REC_POST_SEC"])
    w, h = meta["source_shape"]
    out_dir = fullres_out_dir(cam, event_name, event_id)
    job = {
        "video_only": True, "event_id": event_id, "event_name": event_name, "cam_id": cam.cam_id, "ip": cam.ip,
        "fid": int(event_fid), "event_pts": pts, "t0": pts - pre, "t1": pts + post,
        "deadline": meta["recv_monotonic"] + post + 10.0, "every_n": 1,
        "ring_dir": meta["ring_dir"], "out_dir": out_dir, "event_bbox": int_box(bbox),
        "inference_shape": list(inference_shape[:2]), "full_shape": [h, w],
    }
    return out_dir if FULLRES_EXTRACTOR.request(job) else None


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
    if event_name != SPEEDING_EVENT:
        return request_original_video(cam, event_name, event_id, event_fid, bbox, inference_shape)
    if not fullres_enabled(event_name):
        return None
    cfg = SYS_CFG["fullres_capture"]
    if not isinstance(cam.reader, SpeedFrameReader):
        logger.warning(f"[FULLRES] 이 수신기는 과속 번호판 추출을 지원하지 않습니다. event_id={event_id}")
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


PLATE_BAD_FORMAT_STATUS = "형식 불일치"     # 읽은 번호가 하나도 차량번호 형식에 안 맞음(finalize_plate)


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
       '형식 불일치'는 번호를 관제로 보내지 않고 ghost 폴더에 남깁니다(plate_number_missing_reason). 그 밖에는 상태와
       상관없이 고른 번호를 보냅니다. 후보별 표는 plr_meta.json final.candidates에 남깁니다."""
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
        status = PLATE_BAD_FORMAT_STATUS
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
    """관제로 보낼 차량번호가 없으면 그 까닭(형식 불일치: 읽었지만 차량번호 형식이 아님, ghost 폴더에서 확인(12/17),
    미인식: 번호판 모델이 못 찾음, 멀어지는 차: 읽힌 번호판이 멀어지는 차 것,
    차량 상자 없음: 차량 박스를 못 따라가 레이더 점 근처에서 고른 번호판(drop_boxless_plate),
    확인 필요·과속 대상 아님: 차량 상자가 없는 과속(NO_VEHICLE_STATUS), 시간초과: 번호판 읽기가 api_wait_sec 안에 안 끝남),
    있으면 None."""
    if (final or {}).get("text") and final.get("status") != PLATE_BAD_FORMAT_STATUS:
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
    regNo: 차량번호. 여러 장 다수결 번호를 넣습니다(못 읽었으면 "").
    plateStatus: 확정 / 불확실(finalize_plate). 형식 불일치·미인식·번호판 없음은 관제로 보내지 않습니다(plate_number_missing_reason).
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
#   "ghost": 그 밖에 안 보낸 것 전부(살펴봐야 할 것, 11/25). 차량 상자는 있었는데 보낼 차량번호가 없음: 읽은 번호가
#            차량번호 형식에 안 맞음(형식 불일치, 12/17)·번호판을 못 찾음(미인식,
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
HEAD_RANGE_RATIO = 1.5              # 컨테이너 상자에 붙은 점: 옆 트럭 헤드 박스의 지면 거리의 이 배수까지는 그 트럭의 점으로 봄
                                    # (head_box_ratio. 12/8~17 현장 41건 재생: 진짜 4건 1.12~1.34, 허상 0.49~0.58·2.0~2.07)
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
    if speeding_box_excluded(evidence) or speeding_in_off_hours(meta) or not plates_at_radar_point(result):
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
    return speeding_box_excluded(evidence)


def speeding_point_nearer_ghost(evidence):
    """과속을 낸 레이더 점이, 같은 방향으로 더 가까운 곳의 점보다 GHOST_FASTER_KMH 넘게 빨랐는지(GHOST_MIN_BOX_FRAMES 프레임
    이상). 그러면 그 느린 점이 진짜 차이고 이 점은 그 차의 허상입니다."""
    return int(evidence.get("nearer_slower_frames") or 0) >= GHOST_MIN_BOX_FRAMES


def speeding_point_far(evidence):
    """과속을 낸 레이더 점이 붙은 박스보다 GHOST_RANGE_RATIO배 넘게 멀리 찍혔는지(GHOST_MIN_BOX_FRAMES 프레임 이상)."""
    return (int(evidence.get("box_range_frames") or 0) >= GHOST_MIN_BOX_FRAMES
            and float(evidence.get("box_range_ratio") or 0.0) > GHOST_RANGE_RATIO)


def speeding_box_excluded(evidence):
    """차량 상자가 없다고 판정한 뒤 번호판과 무관하게 제외하는 공통 조건입니다."""
    beside = int(evidence.get("shared_box_frames") or 0) >= GHOST_MIN_BOX_FRAMES
    return bool(evidence.get("excluded_class") or beside or speeding_point_far(evidence)
                or speeding_point_nearer_ghost(evidence))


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
            elif plate_number_missing_reason(final) or event_id in RECEIVER_SKIPPED_EVENTS:
                # 차량 상자는 있었는데 보낼 차량번호가 없어 안 보내는 과속(읽은 번호가 형식 불일치·번호판 못 찾음·
                # 멀어지는 차·차량 상자 없음·읽기 실패, 또는 기다리다 시간이 지나 이미 안 보내기로 함): 규칙이 거른 것이 아니라 살펴봐야 할 것이라 ghost 폴더로 갑니다.
                mark_unsent_speeding(event_id, "ghost")
                missing = plate_number_missing_reason(final) or "시간초과"
                reason = (f"차량번호{' 형식이 안 맞아' if missing == PLATE_BAD_FORMAT_STATUS else '가 없어'}({missing}) "
                          f"관제로 보내지 않는 과속입니다")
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
    """모든 수신기에 공통인 프레임 전달과 연결 관리.

    실행 중 이벤트 목록이 비면 이 클래스의 GStreamer → FFmpeg VAAPI → OpenCV 경로를 쓸 수 있습니다.
    일반 이벤트와 과속은 각각 PacketFrameReader와 SpeedFrameReader의 수신 순서를 사용합니다.
    read(include_source)는 추론용 프레임, fid, 연결 여부 및 요청한 경우 축소 전 프레임을 돌려줍니다.
    """
    # OpenCV 대체 경로에서 프레임 PTS(CAP_PROP_POS_MSEC)도 기록할지. 과속 수신기만 켭니다.
    _OPENCV_PTS = False
    _FFMPEG_RETRY_SEC = None  # 원본 저장 수신기만 OpenCV에서 주기적으로 복귀합니다.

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
        수신 시각(recv_monotonic)은 항상 남깁니다. 원본 저장 수신기는 PTS와 링버퍼 위치도 기록합니다(_pts_meta)."""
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
                "source_shape": self.source_shape,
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
        extra += self._stream_stats_extra()
        logger.info(
            "[STREAM STATS] CAM:%s mode=%s decode_fps=%.1f read_fps=%.1f dropped=%d dropped_total=%d "
            "pending=%d reconnects=%d%s",
            self.ip, self._decode_mode, frames / elapsed, reads / elapsed, dropped, self._stats_dropped_total,
            pending, max(0, self._decode_restarts - 1), extra
        )
    def _stream_stats_extra(self):
        """[STREAM STATS] 줄 끝에 붙일 수신기별 값(없으면 빈 글자)."""
        return ""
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

    @staticmethod
    def _ffmpeg_tools_available():
        return bool(shutil.which("ffmpeg") and shutil.which("ffprobe"))

    def _vaapi_device_available(self):
        mode = str(self.decode_cfg["hw_acceleration"]).strip().lower()
        if mode not in ("auto", "vaapi") or not sys.platform.startswith("linux"):
            return False
        hw_device = str(self.decode_cfg["hw_device"]).strip()
        return bool(hw_device) and os.path.exists(hw_device)

    def _should_use_ffmpeg_vaapi_pipe(self):
        backend = str(self.decode_cfg["backend"]).strip().lower()
        if backend in ("opencv", "cv2", "ffmpeg_opencv", "gstreamer", "gst", "gst_vaapi"):
            return False
        return self._vaapi_device_available() and self._ffmpeg_tools_available()

    def _should_use_gstreamer_pipe(self):
        backend = str(self.decode_cfg["backend"]).strip().lower()
        if backend not in ("auto", "gstreamer", "gst", "gst_vaapi"):
            return False

        # 첫 프레임이 연속으로 안 나오면 5분 동안 GStreamer를 건너뜁니다.
        if time.time() < self._gst_skip_until:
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
            "-show_entries", "stream=width,height,codec_name,r_frame_rate",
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
            # 카메라가 보내는 초당 장수(수신 시작 로그용). 못 읽으면 None.
            try:
                num, _, den = str(stream.get("r_frame_rate") or "").partition("/")
                self._source_fps = float(num) / float(den or 1)
            except (ValueError, ZeroDivisionError):
                self._source_fps = None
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

        decoder = self._first_gst_element(hw_candidates) if allow_hw else None
        if decoder is None:
            decoder = self._first_gst_element(cpu_candidates)
        if decoder is None:
            return None

        return depay, parser, decoder

    def _gstreamer_cmd(self, codec, out_w, out_h):
        """기본 수신기의 GStreamer 명령을 만듭니다. 쓸 수 있는 디코더가 없으면 None입니다."""
        decoder_info = self._select_gstreamer_decoder(codec)
        if decoder_info is None:
            return None
        depay, parser, decoder = decoder_info
        latency_ms = int(self.decode_cfg["gstreamer_latency_ms"] or 50)
        protocols = str(self.decode_cfg["gstreamer_protocols"] or "tcp").strip().lower()

        # drop-on-latency는 끕니다(12/16): 켜면 latency보다 길게 몰려 온 패킷을 버려, 4K 키프레임(약 0.7MB)마다 그림이 깨졌습니다
        # (1호기 1번 카메라 85초에 456개). TCP라 늦게 온 패킷도 순서대로 다 오고, 그림은 뒤의 1장짜리 대기 칸에서만 버립니다.
        cmd = [
            "gst-launch-1.0", "-q",
            "rtspsrc", f"location={self.url}", f"protocols={protocols}",
            f"latency={latency_ms}", "drop-on-latency=false", "tcp-timeout=3000000",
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
        return cmd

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
        cmd = self._gstreamer_cmd(codec, out_w, out_h)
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
            self._stop_pipe_process(proc)

            if gst_stderr_thread is not None:
                try:
                    gst_stderr_thread.join(timeout=0.2)
                except Exception:
                    pass

    @staticmethod
    def _stop_pipe_process(proc):
        """기본 수신기가 시작한 외부 디코더의 종료를 2초까지 기다립니다."""
        if proc is None:
            return
        try:
            proc.terminate()
            proc.wait(timeout=2)
        except Exception:
            try:
                proc.kill()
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
            self._stop_pipe_process(proc)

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
                if self._FFMPEG_RETRY_SEC and time.monotonic() - self._pipeline_started_mono >= self._FFMPEG_RETRY_SEC:
                    logger.info(f"[CAM:{self.ip}] OpenCV 예비 수신을 종료하고 FFmpeg 직접 연결을 재시도합니다.")
                    break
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


class PacketFrameReader(FrameReader):
    """과속과 일반 이벤트에서 함께 쓰는 원본 수신기.
    RTSP 연결 하나에서 압축 패킷은 그대로 보관하고, 추론용 화면에만 크기·초당 장수 제한을 적용합니다.
    직접 연결이 실패하면 GStreamer에서 수신·디코딩·원본 보관을 모두 처리합니다.
    """
    _SHOWINFO_RE = re.compile(r"Parsed_showinfo.*?\bn:\s*(\d+)\s+pts:\s*(-?\d+)\s+pts_time:\s*(-?[\d.]+).*?\biskey:(\d)")
    _HEVC_PARAM_SET_RE = re.compile(r"VPS \d+ does not exist|PPS id out of range|Error parsing NAL unit|Invalid data found when processing input")
    _VAAPI_FAIL_RE = re.compile(r"(?i)vaapi|hwaccel|hardware device|Device creation failed|Failed to (initialise|create|map|transfer)|scale_vaapi|hwdownload")
    _SPEED_READER = False
    _FFMPEG_RETRY_SEC = 60.0

    def __init__(self, url, ip, max_fps=None, source_max_width=720, inference_size=None, *, mixed_events=False):
        if self._SPEED_READER and inference_size is None:
            inference_size = (640, 640)
        super().__init__(url, ip, max_fps=max_fps, source_max_width=source_max_width,
                         inference_size=inference_size, start=False)
        fullres_cfg = SYS_CFG["fullres_capture"]
        save_original = SYS_CFG["video_record"]["save_original"]
        if save_original:
            # 일반 이벤트는 뒤 구간까지 다 받은 뒤 앞 구간을 복사합니다. 과속과 겸용이면 더 긴 쪽을 씁니다.
            # 과속 전용 카메라는 기존 번호판 구간과 메모리 사용량을 유지합니다.
            pre = float(SYS_CFG["REC_PRE_SEC"]) if self._SPEED_READER and not mixed_events else analysis_pre_sec()
            keep = pre + float(SYS_CFG["REC_POST_SEC"]) + 15.0
            fullres_cfg = dict(fullres_cfg, ring_sec=max(keep, float(fullres_cfg["ring_sec"])) if self._SPEED_READER else keep)
        save_plates = self._SPEED_READER and fullres_cfg["enabled"]
        self.packet_ring = PacketRing(ip, fullres_cfg) if save_original or save_plates else None
        self._ring_gen_dir = None
        self._pts_window = deque(maxlen=PTS_SMOOTH_WINDOW)
        self._pts_offset_min = None
        self._vaapi_disabled_reason = None
        self._last_attempt_mono = time.monotonic()
        self._connected_since = None   # 지금 연결이 첫 프레임을 받은 시각(monotonic)
        self.capture_in_progress = lambda: False

        threading.Thread(target=self._run, daemon=True).start()
    def _set_decode_pipeline(self, mode, ring_dir=None):
        with self.lock:
            super()._set_decode_pipeline(mode)
            self._ring_gen_dir = ring_dir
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
        """프레임 PTS·평활 PTS·간격·누적 지연과 이 프레임 원본이 든 링버퍼 디렉터리(같은 연결 = 같은 PTS 기준).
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
    def _stream_stats_extra(self):
        """연결 유지 시간(up_sec)과 카메라가 실제로 보낸 양(src_kbps, 최근 30초 원본 조각 크기로 계산)."""
        since, ring_dir = self._connected_since, self._ring_gen_dir
        if since is None:
            return ""
        up = time.monotonic() - since
        text = f" up_sec={up:.0f}"
        if ring_dir is None or up < 40.0:
            return text
        try:
            now = time.time()
            size = sum(e.stat().st_size for e in os.scandir(ring_dir)
                       if e.name.endswith(".ts") and 1.0 <= now - e.stat().st_mtime < 31.0)
            text += f" src_kbps={size * 8 / 30.0 / 1000:.0f}"
        except OSError:
            pass
        return text
    def _should_use_ffmpeg_pipe(self):
        # 기존 단말기의 backend가 gstreamer여도 모든 이벤트 카메라는 FFmpeg 직접 연결이 우선입니다.
        return self._ffmpeg_tools_available()

    def _ffmpeg_vaapi_enabled(self):
        return self._vaapi_disabled_reason is None and self._vaapi_device_available()

    def _should_use_gstreamer_pipe(self):
        if not self.url.lower().startswith(("rtsp://", "rtsps://")):
            return False
        try:
            Gst = get_gst()
            return Gst.ElementFactory.find("rtspsrc") is not None
        except Exception as e:
            logger.warning(f"[CAM:{self.ip}] GStreamer 초기화 실패: {e}")
            return False

    def _gst_frames(self):
        hw = str(self.decode_cfg["hw_acceleration"]).lower() in ("auto", "vaapi")
        for use_hw in ([True, False] if hw else [False]):
            if not self.running:
                return
            self._last_attempt_mono = time.monotonic()
            stream = GstPacketStream(self, use_hw)
            try:
                yield from stream.frames()
                return
            except Exception as e:
                logger.warning(f"[CAM:{self.ip}] {stream.mode} 수신 실패: {self._short_external_output(e)}")
                if not self.running or not use_hw or stream.codec not in ("h264", "h265") or stream.last_pts is not None:
                    return
                logger.info(f"[CAM:{self.ip}] GStreamer CPU 디코더로 재시도합니다.")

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
    @staticmethod
    def _stop_packet_process(proc):
        if proc is None:
            return
        try:
            proc.stdout.close()
            proc.terminate()
            proc.wait(timeout=2)
        except (OSError, subprocess.TimeoutExpired):
            proc.kill()
            proc.wait()

    def _ffmpeg_frames(self):
        """복귀 확인 중에는 기존 연결과 별개의 프로세스와 원본 폴더를 사용합니다."""
        info = self._probe_stream_info()
        if info is None or not self.running:
            return
        in_w, in_h, _ = info
        out_w, out_h = self._scaled_output_shape(in_w, in_h)
        frame_size = out_w * out_h * 3 // 2
        use_vaapi = self._ffmpeg_vaapi_enabled()
        ring_dir = None
        if self.packet_ring is not None:
            try:
                ring_dir = self.packet_ring.new_generation()
            except Exception as e:
                logger.warning(f"[CAM:{self.ip}] 원본 링버퍼 디렉터리 준비 실패: {e}")
                return
        cmd = self._build_ffmpeg_cmd(in_w, in_h, out_w, out_h, use_vaapi, ring_dir=ring_dir)
        frame_info = {}
        cond = threading.Condition()
        state = {"frames": 0, "use_vaapi": use_vaapi, "vaapi_error": None, "last_runtime_warn_log": 0.0}
        error_lines = deque(maxlen=20)
        proc = stderr_thread = None
        mode = "ffmpeg_vaapi_pipe" if use_vaapi else "ffmpeg_cpu_pipe"
        done = threading.Event()
        started = time.monotonic()

        # FFmpeg 출력 파이프에서 read()가 막혀도 빠져나옵니다.
        def watch_input():
            while not done.wait(1.0):
                if not self.running or time.monotonic() > deadline:
                    if self.running:
                        logger.warning(f"[CAM:{self.ip}] {mode} 프레임 수신 시간 초과")
                    proc.kill()
                    break

        try:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, bufsize=frame_size * 2)
            stderr_thread = threading.Thread(
                target=self._drain_ffmpeg_stderr, args=(proc.stderr, frame_info, cond, state, error_lines), daemon=True
            )
            stderr_thread.start()
            deadline = time.monotonic() + 10.0
            threading.Thread(target=watch_input, daemon=True).start()
            while self.running:
                raw = proc.stdout.read(frame_size)
                if len(raw) != frame_size:
                    break
                deadline = time.monotonic() + WATCHDOG_TIMEOUT
                index = state["frames"]
                with cond:
                    cond.wait_for(lambda: index in frame_info or proc.poll() is not None, timeout=0.2)
                    pts, is_key = frame_info.pop(index, (None, None))
                    for stale in [k for k in frame_info if k < index]:
                        del frame_info[stale]
                state["frames"] += 1

                yuv_img = np.frombuffer(raw, dtype=np.uint8).reshape((out_h * 3 // 2, out_w))
                source_fr = cv2.cvtColor(yuv_img, cv2.COLOR_YUV2BGR_NV12)
                yield source_fr, pts, is_key, mode, info, ring_dir

            # 여기까지 오면 수신이 스스로 끝난 것입니다(프로그램 종료·연결 교체로 닫을 때는 오지 않음).
            stderr_thread.join(timeout=0.5)
            if state["frames"] and self.running:
                # 잘 받다가 끊긴 경우: 얼마나 받았는지와 FFmpeg가 남긴 마지막 오류를 남깁니다.
                try:
                    rc = proc.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    rc = None
                reason = " | ".join(list(error_lines)[-2:]) or "-"
                logger.warning(f"[CAM:{self.ip}] {mode} 수신이 끊겼습니다. {time.monotonic() - started:.0f}초 동안 "
                               f"{state['frames']}장 수신, 종료코드={rc}, 마지막 오류: {reason}")
            if state["frames"] == 0 and use_vaapi and state["vaapi_error"] and self.running:
                # VAAPI 초기화 실패: 같은 FFmpeg 경로의 SW 디코딩으로 전환합니다.
                self._vaapi_disabled_reason = state["vaapi_error"]
                logger.warning(
                    f"[CAM:{self.ip}] VAAPI 디코딩 초기화 실패 → FFmpeg SW 디코딩으로 폴백합니다. "
                    f"reason={self._vaapi_disabled_reason}"
                )
                return
            if state["frames"] == 0 and error_lines:
                logger.warning(f"[CAM:{self.ip}] FFmpeg 수신 실패: {' | '.join(error_lines)}")
        except Exception as e:
            logger.warning(f"[CAM:{self.ip}] {mode} 수신 실패: {self._short_external_output(e)}")
        finally:
            done.set()
            self._stop_packet_process(proc)
            if stderr_thread is not None:
                stderr_thread.join(timeout=0.5)

    def _run_packet_stream(self, via_gst):
        """예비 수신을 계속 처리하면서 직접 연결의 첫 프레임과 PTS가 확인된 경우에만 교체합니다."""
        max_lag_sec = max(1.0, float(self.decode_cfg["max_pts_lag_sec"]))
        stream = self._gst_frames() if via_gst else self._ffmpeg_frames()
        candidate = pending = pool = None
        received = False
        try:
            frame = next(stream, None)
            retry_at = time.monotonic() + self._FFMPEG_RETRY_SEC
            first = True
            while self.running and frame is not None:
                source_fr, pts, is_key, mode, info, ring_dir = frame
                if first:
                    self.source_shape = info[:2]
                    self._set_decode_pipeline(mode, ring_dir)
                    self.connected = True
                    first = False
                    self._connected_since = time.monotonic()
                    fps = None if via_gst else getattr(self, "_source_fps", None)
                    logger.info(f"[CAM:{self.ip}] 수신 시작 mode={mode} 카메라={info[2]} {info[0]}x{info[1]} "
                                f"{f'{fps:g}' if fps else '?'}fps pts={pts} ring={ring_dir}")
                self._publish_frame(self._inference_frame(source_fr), source_fr, pts=pts, is_key=is_key)
                received = True
                lag = self.frame_meta.get("pts_lag")
                if lag is not None and lag > max_lag_sec:
                    logger.warning(f"[CAM:{self.ip}] 수신 지연 {lag:.1f}s 누적 ({mode}) → 재접속합니다.")
                    break
                if (via_gst and pending is None and time.monotonic() >= retry_at
                        and not self.capture_in_progress()):
                    retry_at = time.monotonic() + self._FFMPEG_RETRY_SEC
                    if not self._should_use_ffmpeg_pipe():
                        logger.warning(f"[CAM:{self.ip}] FFmpeg 실행 파일이 없어 GStreamer를 유지합니다.")
                        frame = next(stream, None)
                        continue
                    logger.info(f"[CAM:{self.ip}] GStreamer 수신 중 FFmpeg 직접 연결을 재시도합니다.")
                    pool = pool or concurrent.futures.ThreadPoolExecutor(max_workers=1)
                    probe_hw = self._ffmpeg_vaapi_enabled()
                    candidate = self._ffmpeg_frames()
                    pending = pool.submit(next, candidate, None)
                if pending is not None and pending.done():
                    try:
                        ready = pending.result()
                    except Exception as e:
                        logger.warning(f"[CAM:{self.ip}] FFmpeg 복귀 확인 오류: {self._short_external_output(e)}")
                        ready = None
                    pending = None
                    has_pts = ready is not None and ready[1] is not None
                    if has_pts and self.capture_in_progress():
                        # 연결을 바꾸면 원본 폴더와 PTS가 바뀌므로 진행 중인 이벤트 구간을 먼저 마칩니다.
                        candidate.close()
                        candidate = None
                        retry_at = time.monotonic()
                        logger.info(f"[CAM:{self.ip}] 이벤트 원본 구간을 확보한 뒤 FFmpeg 복귀를 재시도합니다.")
                    elif has_pts:
                        stream.close()
                        stream, frame, candidate = candidate, ready, None
                        pool.shutdown(wait=False)
                        pool = None
                        via_gst, first = False, True
                        logger.info(f"[CAM:{self.ip}] FFmpeg 직접 연결 복구, 예비 수신을 종료합니다.")
                        continue
                    else:
                        candidate.close()
                        candidate = None
                        if probe_hw and self._vaapi_disabled_reason is not None:
                            # 복귀 확인 중에도 GPU 초기화가 실패하면 다음 프레임부터 CPU로 다시 확인합니다.
                            retry_at = time.monotonic()
                        else:
                            logger.warning(f"[CAM:{self.ip}] FFmpeg 직접 연결 실패, GStreamer 수신을 유지합니다.")
                frame = next(stream, None)
            return received
        except Exception as e:
            logger.warning(f"[CAM:{self.ip}] 원본 영상 수신 오류: {self._short_external_output(e)}")
            return False
        finally:
            self.connected = False
            self._ring_gen_dir = None
            self._connected_since = None
            stream.close()
            if pool is not None:
                pool.shutdown(wait=True)
            if candidate is not None:
                candidate.close()

    def _run_ffmpeg_pipe(self):
        return self._run_packet_stream(via_gst=False)

    def _run_gstreamer_pipe(self):
        return self._run_packet_stream(via_gst=True)

    _FFMPEG_CONNECT_RETRIES = 3
    _FFMPEG_CONNECT_DELAY = 5.0

    def _wait_ffmpeg_retry(self):
        """단말기 종료나 카메라 설정 변경 시 대기를 바로 끝냅니다."""
        until = time.monotonic() + self._FFMPEG_CONNECT_DELAY
        while self.running:
            remaining = until - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.2, remaining))

    def _run(self):
        retries = 0
        while self.running:
            self._last_attempt_mono = time.monotonic()
            available = self._should_use_ffmpeg_pipe()
            if available:
                previous_error = self._vaapi_disabled_reason
                received = self._run_ffmpeg_pipe()
                if self._stopping():
                    return
                if previous_error is None and self._vaapi_disabled_reason is not None:
                    # VAAPI 초기화 오류는 재접속 횟수에 넣지 않고 즉시 FFmpeg CPU로 다시 엽니다.
                    continue
                if received:
                    # 한두 장만 받고 끊기는 연결은 복구로 세지 않습니다. 정상 수신 뒤에는 즉시 재접속합니다.
                    uptime = self.frame_meta["recv_monotonic"] - self._pipeline_started_mono
                    if uptime >= self._FFMPEG_CONNECT_DELAY:
                        retries = 0
                        continue

            fallback = self.decode_cfg["fallback_to_cpu"]
            if not fallback or (available and retries < self._FFMPEG_CONNECT_RETRIES):
                retries += 1
                attempt = f"{retries}/{self._FFMPEG_CONNECT_RETRIES}" if fallback else f"{retries}회, 예비 수신 꺼짐"
                logger.warning(f"[CAM:{self.ip}] FFmpeg 연결 실패. {self._FFMPEG_CONNECT_DELAY:g}초 후 재시도({attempt})")
                self._wait_ffmpeg_retry()
                continue

            reason = f"FFmpeg 재시도 {retries}회 실패" if available else "ffmpeg 또는 ffprobe 없음"
            retries = 0
            if self.running and self._should_use_gstreamer_pipe():
                logger.warning(f"[CAM:{self.ip}] {reason}. GStreamer 수신을 시도합니다.")
                received = self._run_gstreamer_pipe()
                if self._stopping():
                    return
                if received:
                    continue
                reason = "GStreamer 수신 실패"
            if self.running:
                logger.warning(f"[CAM:{self.ip}] {reason}. OpenCV 예비 수신 중에는 원본 영상 저장이 불가능합니다.")
                self._run_opencv()


class SpeedFrameReader(PacketFrameReader):
    """과속은 모든 프레임의 시각을 레이더와 맞추고, 예비 수신 중 1분마다 직접 연결을 확인합니다."""
    _SPEED_READER = True
    _OPENCV_PTS = True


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
                 det_topdown=None, radar_provider=None, backreach_gate=None):
        self.ip = ip
        self._draw_error_logged = -float("inf")   # 화면 그리기 오류를 마지막으로 남긴 시각(draw_safe)
        self.camera_key = ip
        self.conf = conf
        self.cam_id = cam_id
        self.events = camera_events(cam_id, conf)
        self.backreach_gate = backreach_gate if backreach_gate is not None else HatchBackreachGate()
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

        # 과속은 메인 모델 V2(speeding.dxnn: 승용차·트럭·컨테이너·리치스태커·야드트럭), YT는 topdown, Backreach는 backreach를 씁니다.
        # 추론은 메인 루프(run_camera_inference)에서 하고, 여기서는 수신기 크기를 정하는 데만 씁니다.
        self.det_main_v2 = det_main_v2
        self.det_face = det_face
        self.det_plate = det_plate
        # 감시 OFF 때 캐시한 BACKREACH 결과로 다음 감시 구간의 경보를 내지 않습니다.
        self._backreach_at_infer = None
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
        if str(cam_id) == "1":
            CAM1_RECORDER["rec"] = self.recorder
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
        # 과속: (카메라 시각, 레이더 id, 옆 차량 박스 tid, 레이더 점 거리 ÷ 그 박스의 지면 거리). 컨테이너 상자에 붙은 점이
        # 그 컨테이너를 실은 트럭의 점인지 가름(head_box_ratio)
        self.assoc_head = deque(maxlen=4000)
        self.radar_range_hist = {}                 # 과속: 레이더 id -> deque[(레이더 도착 시각, 거리 m)] 다가오는 속도(radar_approach_kmh)
        self.track_boxes = {}                      # 과속: tid -> deque[[pts, 박스]] 번호판 촬영 시점 고르기용
        self._track_ring_dir = None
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

    def _rebuild_handlers(self):
        self.handlers = {}

        for ename in self.events:
            if ename in EVENT_REGISTRY:
                # 카메라별 event_config가 있으면 공통 설정 위에 덮어씁니다(예: Backreach 카메라별 cooldown).
                config = deep_merge_dict(
                    SYS_CFG["event_config"].get(ename, {}),
                    (self.conf.get("event_config") or {}).get(ename, {}),
                )
                handler = self.handlers[ename] = EVENT_REGISTRY[ename](config, self.roi_poly, self.roi_lines)
                model_key = "MAIN_V2" if ename == SPEEDING_EVENT else person_pass_model(self.events)
                handler.class_conf = event_class_conf(ename, model_key, config.get("class_conf"))
                names = model_class_names(model_key)
                logger.info(f"[EVENT] CAM:{self.cam_id}({self.ip}) {ename} 점수 기준({model_key} 모델 기준에 더함): " + (", ".join(
                    f"{names.get(k, k)}={v:g}" for k, v in sorted(handler.class_conf.items())) or "없음"))
        # YT 두 이벤트는 카메라의 양하 감시 상태 하나를 같이 봅니다. 둘 중 하나만 켜도 감시 상태는 돌고,
        # 판단 설정은 헤드압착(yt_head_crush) 설정을 우선합니다(사람 진입만 켜면 그 설정).
        yt_handlers = [self.handlers[name] for name in YT_EVENTS if name in self.handlers]
        self.yt_class_conf = yt_handlers[0].class_conf if yt_handlers else {}
        self.yt_monitor = YTDischargeMonitor(yt_handlers[0].config, f"CAM:{self.cam_id}({self.ip})") \
            if yt_handlers else None
        if self.cam_id == 1:
            apron = self.handlers.get(APRON_BACKREACH_EVENT)
            self.backreach_gate.bind(apron.transfer if apron is not None else None)
        self._backreach_at_infer = None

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
            self.events = camera_events(self.cam_id, new_conf)
            if APRON_BACKREACH_EVENT in old_events or APRON_BACKREACH_EVENT in self.events:
                self._last_backreach_infer = self.last_topdown_res = None
                self._clear_apron_alarms()
            reader_cls, max_fps, max_width = self._reader_spec()
            if (type(self.reader) is not reader_cls or self.reader.max_fps != max_fps
                    or self.reader.source_max_width != max_width
                    or (reader_cls is SpeedFrameReader and (len(old_events) > 1) != (len(self.events) > 1))):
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
    # 1번 TOPDOWN의 해치 운반 상태 공유
    # ------------------------------------------------------------------
    def _read_backreach_state(self, now=None):
        """(감시 ON 1·OFF 0, 운반 구간 번호). Backreach가 없는 카메라는 (None, None)입니다."""
        if BACKREACH_EVENT not in self.handlers:
            return None, None
        return self.backreach_gate.read_state(now)

    def _clear_backreach_alarms(self):
        self.visual_alarms = {tid: info for tid, info in self.visual_alarms.items() if info['evt'] != BACKREACH_EVENT}

    def _clear_apron_alarms(self):
        self.visual_alarms = {tid: info for tid, info in self.visual_alarms.items() if info['evt'] != APRON_BACKREACH_EVENT}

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
        - 수신기: 과속은 SpeedFrameReader, 일반 이벤트는 저장 여부와 관계없이 PacketFrameReader
        - 초당 장수: 하나라도 전부(None)를 원하면 전부, 아니면 가장 큰 값
        - 원본 가로: 가장 큰 값(Backreach 1280, 그 밖 720)"""
        specs = [EVENT_REGISTRY[e].stream_spec() for e in self.events if e in EVENT_REGISTRY] or [BaseEventDetector.stream_spec()]
        own = [name for name, _, _ in specs if name != "FrameReader"]
        if len(set(own)) > 1:
            logger.warning(f"[CAM:{self.ip}] 이벤트마다 다른 전용 수신기를 원합니다({sorted(set(own))}) → {own[0]}을 씁니다.")
        rates = [fps for _, fps, _ in specs]
        max_fps = None if any(fps is None for fps in rates) else max(rates)
        reader_cls = globals()[own[0]] if own else FrameReader
        if reader_cls is FrameReader and self.events:
            reader_cls = PacketFrameReader
        return reader_cls, max_fps, max(width for _, _, width in specs)

    def backreach_inference_due(self, now=None):
        """해치 운반 후보를 확인 중인 1번, 감시 ON, YT 양하 감시 중에는 매 프레임 추론합니다.
        그 외에는 idle_infer_fps(기본 3, 0이면 제한 없음)로 줄입니다. 캐시로 해치 시간을 누적하지 않습니다.
        """
        now = time.monotonic() if now is None else now
        handler = self.handlers.get(BACKREACH_EVENT)
        idle_fps = float((handler.config if handler is not None else {}).get("idle_infer_fps", 3.0) or 0.0)
        yt_armed = self.yt_monitor is not None and self.yt_monitor.armed()
        apron = self.handlers.get(APRON_BACKREACH_EVENT)
        state = self._read_backreach_state(now)
        due = (state[0] == 1 or (apron is not None and apron.transfer.needs_inference) or yt_armed or idle_fps <= 0
               or self._last_backreach_infer is None or now - self._last_backreach_infer >= 1.0 / idle_fps)
        if due:
            self._backreach_at_infer = state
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
        options = {"mixed_events": len(self.events) > 1} if reader_cls is SpeedFrameReader else {}
        reader = reader_cls(url, self.ip, max_fps=max_fps, source_max_width=max_width,
                            inference_size=self._reader_inference_size, **options)
        if isinstance(reader, PacketFrameReader):
            # 과속과 일반 이벤트가 같이 있는 카메라는 두 녹화 구간을 모두 보호합니다.
            reader.capture_in_progress = lambda: bool(self.plr_follow or self.recorder.clips)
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
            # Backreach 카메라의 감시 ON(1)·OFF(0, 1번 해치 운반으로 정함)와 운반 구간 번호입니다. 그 외 카메라는 null입니다.
            "backreach_on": backreach_on,
            "signal_generation": signal_generation,
            **({"apron_backreach": self.handlers[APRON_BACKREACH_EVENT].transfer.direction or "OFF",
                "apron_on": int(self.handlers[APRON_BACKREACH_EVENT].transfer.apron_on)}
               if APRON_BACKREACH_EVENT in self.handlers else {}),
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
            # YT 양하 감시 상태(정차 초·감시 여부·적재영역·하락 예측·이탈 시간)를 프레임마다 남겨 분석 구간을 숫자로
            # 다시 볼 수 있게 합니다(그 이벤트가 없는 카메라는 없음).
            **({"yt": to_json_safe(self.yt_monitor.snapshot)} if self.yt_monitor is not None else {}),
            **({"crane": dict(PLC_CPS_LATEST["crane"])}
               if self.yt_monitor is not None and PLC_CPS_LATEST["crane"] is not None else {}),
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
                    if int(track_map_main[int(tid)]) in SPEEDING_EXCLUDED_CLASSES:
                        # 대상이 아닌 상자(컨테이너)에 붙은 점: 바로 옆(gate 안) 차량 박스(그 컨테이너를 실은 트럭 헤드)와의
                        # 거리 비율을 적습니다. 헤드 박스는 막 잡혀 아직 '움직임' 판정 전일 수 있어 전체 박스에서 찾습니다.
                        uv = project(row['x_m'], row['y_m'])
                        heads = [(box_point_distance(x, uv[0], uv[1]), int(x[4]), x) for x in (t_main if uv is not None else [])
                                 if track_map_main.get(int(x[4])) in TARGET_VEHICLES and (roi is None or box_band_in_roi(x, roi))]
                        heads = [h for h in heads if h[0] <= gate]
                        if heads:
                            _, head_tid, head_box = min(heads, key=lambda h: h[:2])
                            head_range = box_ground_range(head_box, fr.shape, rc)
                            if head_range:
                                self.assoc_head.append((camera_time, int(row['radar_id']), head_tid,
                                                        math.hypot(row['x_m'], row['y_m']) / max(1.0, head_range)))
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
            'radar_head_votes': self.assoc_head,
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
        if meta.get("ring_dir") != self._track_ring_dir:
            # 연결마다 PTS가 다시 시작하므로 이전 연결의 박스를 새 번호판 구간에 섞지 않습니다.
            self.track_boxes.clear()
            self._track_ring_dir = meta.get("ring_dir")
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
        t_speed = self.trk_speed.update(keep_class_conf(d_main_res, self.handlers[SPEEDING_EVENT].class_conf)) \
            if SPEEDING_EVENT in self.handlers else np.empty((0, 7))
        t_speed = t_speed if len(t_speed) else np.empty((0, 7))
        # topdown 추적은 프레임마다 한 번만 하고, topdown을 쓰는 이벤트가 이 결과(t_topdown)를 같이 받습니다.
        t_topdown = None
        if d_topdown is not None:
            tracks = self.trk_topdown.update(d_topdown)
            t_topdown = tracks if len(tracks) else np.empty((0, 7))
        # YT 양하 감시 상태는 프레임마다 한 번 갱신하고, YT 두 이벤트가 그 결과(yt_snapshot)를 같이 받습니다.
        # 관제에서 YT 이벤트를 꺼도 화면 표시와 추론 빈도 판단을 위해 상태는 계속 갱신합니다.
        if self.yt_monitor is not None:
            # 트랙은 이벤트들이 같이 쓰고, 점수는 이벤트마다 자기 기준(class_conf)으로 거릅니다.
            plc_now = plc_cps_now()
            yt_snapshot = self.yt_monitor.update(fid, now_t, keep_class_conf(t_topdown, self.yt_class_conf), self.roi_poly,
                                                 self.roi_frame_shape[::-1] if self.roi_frame_shape else None,
                                                 plc_now["plc"], plc_now["lane"])
            self.yt_monitor.check_grid(now_t, fr)   # 격자 구역 카메라 밀림 확인(설정 주기마다)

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
                # 추론 전후에 1번이 새 감시 구간을 시작했다면 다음 BACKREACH 추론부터 사용합니다.
                if self._backreach_at_infer != br_state:
                    continue
                kwargs = {
                    'privacy_tracks': topdown_privacy_tracks(t_topdown),
                    # backreach 모델은 추론 때 모델 클래스 이름으로 이미 거름(run_camera_inference)
                    'topdown_tracks': (t_topdown if person_pass_model(self.events) == BACKREACH_MODEL
                                       else keep_class_conf(t_topdown, handler.class_conf)),
                    'person_model': person_pass_model(self.events),   # 이벤트 기록용(backreach 검출도 topdown 번호로 바꿔 받음)
                    'backreach_on': br_state[0],
                    'signal_generation': br_state[1],
                    'infer_time': self._last_backreach_infer,
                }
            elif ename == APRON_BACKREACH_EVENT:
                if not TOPDOWN_HAS_HATCH:
                    continue
                kwargs = {
                    'privacy_tracks': topdown_privacy_tracks(t_topdown),
                    'topdown_tracks': keep_class_conf(t_topdown, handler.class_conf),
                    'infer_time': self._last_backreach_infer,
                }
            elif ename in YT_EVENTS:
                kwargs = handler.frame_inputs(self, FrameContext(fr, fid, t_main, keep_class_conf(t_topdown, handler.class_conf), yt_snapshot))

            try:
                # 핸들러 실행 (내부에서 과거 시점의 privacy_tracks를 저장하고 ev에 담아 반환해야 함)
                triggered = handler.process(handler_tracks, handler_track_map, fr, fid, **kwargs)
                if ename == APRON_BACKREACH_EVENT:
                    self.backreach_gate.publish(handler.transfer)
                    if not handler.transfer.apron_on:
                        self._clear_apron_alarms()
            except Exception as e:
                if ename == APRON_BACKREACH_EVENT:
                    handler.transfer.reset("TOPDOWN 판정 실패")
                    self.backreach_gate.publish(handler.transfer)
                    self._clear_apron_alarms()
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
                # 두 Backreach의 사람·차량은 같은 프레임에서도 서로의 경보를 막지 않습니다.
                group = ev.get('cooldown_group')
                alert_key = (ename, group) if group is not None else ename
                already = handler.alarm_once_per_object and alert_key in self.alerted.get(tid, ())
                cool_key = (ename, tid) if handler.cooldown_per_object else alert_key
                if not already and not ev.get('same_person') and (now - self.last_evt_t.get(cool_key, 0) >= cooldown):
                    if ename == YT_ZONE_PERSON_EVENT:
                        handler.on_fired(ev)   # 알람을 낸 사람을 기억해 추적 번호가 바뀌어도 중복 알람 방지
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
                        # YT 관제 사진: 그 순간 격자와 알람을 낸 구역만 반투명으로(12/10 사용자, yt_event_overlay)
                        api_overlay=(lambda im, snap=self.yt_monitor.snapshot, en=ename, trace=decision_trace:
                                     yt_event_overlay(im, snap, en, trace, ui=max(1.0, im.shape[1] / 720.0)))
                        if ename in (*YT_EVENTS, APRON_BACKREACH_EVENT) and self.yt_monitor is not None else None,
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
                    self.alerted.setdefault(tid, set()).add(alert_key)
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
                    reason = "alerted" if already else "same_person" if ev.get('same_person') else "cooldown"
                    # 같은 객체가 ROI에 머무는 동안 프레임마다 같은 줄이 반복되므로, 객체마다 이유가 바뀔 때만 남깁니다.
                    if self._suppress_logged.get((alert_key, tid)) != reason:
                        if len(self._suppress_logged) > 2000:
                            self._suppress_logged.clear()
                        self._suppress_logged[(alert_key, tid)] = reason
                        logger.debug(
                            f"[EVENT SUPPRESSED] cam={self.cam_id} ip={self.ip} event={ename} tid={tid} "
                            f"fid={int(ev.get('fid', fid))} reason={reason} alerted={alert_key in self.alerted.get(tid, ())} "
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

    def yt_zone_shapes(self):
        """지금 YT 위험구역·운전자 하차 구역 [(YT 상태, 네 점)]. 사람 진입(5번)을 안 켠 카메라는 빈 목록."""
        zone_handler = self.handlers.get(YT_ZONE_PERSON_EVENT)
        return zone_handler.zone_shapes(self.yt_monitor.snapshot) if zone_handler is not None else []

    def draw_safe(self, fr, *args, **kwargs):
        """draw에서 오류가 나면 상자·구역 없는 그림을 그대로 냅니다. 화면 때문에 감시·녹화가 멈추지 않게 합니다."""
        try:
            return self.draw(None if fr is None else fr.copy(), *args, **kwargs)
        except Exception as e:
            if time.monotonic() - self._draw_error_logged >= 10.0:
                self._draw_error_logged = time.monotonic()
                logger.error(f"[화면 그리기 오류, 계속 실행] CAM:{self.cam_id}({self.ip}) {e}\n{traceback.format_exc()}")
            return np.zeros((360, 640, 3), dtype=np.uint8) if fr is None else fr.copy()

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
            apron_roi = self.yt_monitor is not None or APRON_BACKREACH_EVENT in self.handlers
            roi_color = (0, 255, 0) if apron_roi and BACKREACH_EVENT not in self.handlers else (0, 255, 255)
            cv2.polylines(fr, [(np.asarray(self.roi_poly) * scale).astype(np.int32)], True, roi_color, th(2))
        if self.yt_monitor is not None:
            # 격자와 YT 위험구역(5번, 노랑, 차선과 나란한 사변형)·운전자 하차 구역(주황): 반투명으로 칠하고 테두리를 그립니다.
            yt_draw_zones(fr, self.yt_monitor.snapshot, self.yt_zone_shapes(), scale=scale, ui=ui)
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
            name = topdown_label(cls_id, person_pass_model(self.events))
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
            # YT 양하 감시: 적재영역(빨강)·하락 예측 바닥면(정상 초록, 이탈 자홍)(위험구역 노랑은 위에서 그림). 화면에는 지금 그 자리에
            # 물체가 보이는 감시 중 YT만 그립니다(대기 YT 글자 빼고, 떠난 YT 표시 숨김, 12/10 사용자). 감시·판정은 그대로
            yt_draw_overlay(fr, yt_overlay_units(self.yt_monitor.snapshot, t_topdown), scale=scale, ui=ui)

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
            # Backreach 감시 ON·OFF(ON = 1번 해치 운반 중이고 관제 전송 켜짐)
            hud_text(f"BACKREACH {'ON' if monitoring else 'OFF'}", (px(10), hud_y),
                     (0, 255, 0) if monitoring else (0, 200, 255), 0.5)
            hud_y += px(24)

        if APRON_BACKREACH_EVENT in self.handlers:
            active = self.handlers[APRON_BACKREACH_EVENT].transfer.apron_on
            hud_text(f"APRON BACKREACH {'ON' if active else 'OFF'}", (px(10), hud_y),
                     (0, 255, 0) if active else (0, 200, 255), 0.5)
            hud_y += px(24)

        if self.yt_monitor is not None:
            # 화면에 그린 감시 중 YT 수(물체가 보이는 것만, 위 yt_overlay_units와 같은 기준, 12/10)
            armed = len(yt_overlay_units(self.yt_monitor.snapshot, t_topdown)["units"])
            hud_text(f"YT DISCHARGE: {armed}", (px(10), hud_y),
                     (0, 255, 0) if armed else (0, 200, 255), 0.5)
            hud_y += px(24)

        crane = PLC_CPS_LATEST["crane"]
        if for_record and crane is not None and any(evt in PLC_HUD_EVENTS for evt in self.events):
            # 크레인 상태와 PLC 값(12/03 사용자 요청: 녹화 영상에만, 화면에는 안 그림). 글꼴이 한글을 못 그려 영어로 씁니다.
            # 주황 = HDS·헤드압착을 켜는 상태(3단계에서 판정에 씀), 회색 = 모름
            text = f"CRANE {crane['state']}"
            text += f" lane {crane['lane']}" if crane["lane"] else ""
            text += f" #{crane['lock_id']} {LOCK_KIND_EN.get(crane['lock_kind'], '')}" if crane["lock_kind"] else ""
            text += " GANTRY" if crane["gantry_moving"] else ""
            state = crane["state"]
            hud_text(text, (px(10), hud_y), (160, 160, 160) if state == CraneState.UNKNOWN else (0, 165, 255)
                     if state in CraneState.HDS_ZONE | CraneState.HEAD_CRUSH else (0, 255, 0), 0.5)
            hud_y += px(22)
            now_plc = plc_cps_now()
            plc = now_plc["plc"]
            if plc is not None:
                size = "TWIN" if plc["spreader_twinMode"] or plc["spreader_length"] == 400 else f"{plc['spreader_length']}ft"
                text = (f"PLC T={plc['trolley_pos']} H={plc['hoist_pos']} LOCK {'Y' if plc['spreader_twistLock'] else 'N'}"
                        f" PIN {'Y' if plc['spreader_landPin'] else 'N'} {size}")
            else:
                why = now_plc["why"].get("plc", "")
                text = "PLC -- " + next((en for key, en in (("use_for_events", "OFF"), ("새 값", "NO DATA"),
                                                             ("안 바뀜", "STALE"), ("값 이상", "BAD")) if key in why), "N/A")
            hud_text(text, (px(10), hud_y), (255, 255, 255) if plc is not None else (160, 160, 160), 0.45)
            hud_y += px(22)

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
            if evt in (BACKREACH_EVENT, APRON_BACKREACH_EVENT) and not TOPDOWN_HAS_HATCH:
                color, prefix = (160, 160, 160), "[NO HATCH] "
            elif (self.receiver_event_status.get(evt, True) is False or not receiver_send_enabled(self.cam_id)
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
                        # 이벤트 설정 상태입니다. 해치 운반 감시 ON·OFF나 현재 검출 유무와는 별개입니다.
                        enabled = name in cam.handlers and cam.receiver_event_status.get(name, True) is not False
                        if name in (BACKREACH_EVENT, APRON_BACKREACH_EVENT) and not TOPDOWN_HAS_HATCH:
                            enabled = False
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
                # RING: 원본 임시 보관 자리(fullres_capture.ring_dir가 있는 곳)의 사용/전체. 가득 차면 수신이 죽습니다.
                try:
                    ring_root = Path(SYS_CFG["fullres_capture"]["ring_dir"])
                    usage = shutil.disk_usage(ring_root if ring_root.exists() else ring_root.parent)
                    ring_text = f"{usage.used / 1e9:.2f}/{usage.total / 1e9:.1f}GB"
                except OSError:
                    ring_text = "-"
                logger.info(
                    f"📊 [SYSTEM STATUS] API:{api_status} | CAM:{active_cams}/{total_cams} (Zombie:{zombie_cams}) | "
                    f"CPU:{cpu:.1f}% | MEM:{mem:.1f}% | DISK:{disk_free_gb:.1f}/{disk_total_gb:.1f}GB | "
                    f"TEMP(Sys/NPU):{sys_temp:.1f}'C/{npu_temp:.1f}'C | NPU:{npu_util_text} | NPU_MEM:{npu_mem_text} | "
                    f"RING:{ring_text}"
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
    # YT: topdown, Backreach: backreach(event_model_keys).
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
            apply_class_confidences(event_models[key], key)

    def configured_camera_events(configs):
        # 모델 선택도 판정과 같은 CSV 카메라 번호를 사용합니다. 2·3번의 BACKREACH 설정을 보호합니다.
        for cam_id, rtsp in enumerate(rtsp_list, 1):
            conf = configs.get(extract_ip(rtsp))
            if isinstance(conf, dict):
                yield camera_events(cam_id, conf)

    configured_events = {evt for events in configured_camera_events(camera_configs) for evt in events}
    try:
        logger.info(f"DeepX 모델을 NPU 메모리로 할당 중... (설정된 이벤트: {sorted(configured_events)})")
        for events in configured_camera_events(camera_configs):
            load_event_models(events)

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

    backreach_gate = HatchBackreachGate()

    def make_camera(ip, conf, cam_id):
        events = camera_events(cam_id, conf)
        return Camera(
            ip, conf,
            event_models.get("MAIN_V2") if "MAIN_V2" in event_model_keys(events) else None,
            d_face, d_plate, cam_id=cam_id,
            det_topdown=event_models.get(person_pass_model(events)) if person_pass_model(events) else None,
            backreach_gate=backreach_gate,
        )

    cams = []
    for i, rtsp in enumerate(rtsp_list):
        ip = extract_ip(rtsp)
        conf = camera_configs.get(ip)

        if not conf or not camera_events(i + 1, conf):
            continue
        conf['url'] = rtsp
        cams.append(make_camera(ip, conf, i + 1))
        # 카메라 이름(변수 ip)은 IP가 아니라 RTSP 주소로 만든 이름(예: 173_cam1)입니다.
        logger.info(
            f"[CAMERA LOADED] cam={i+1} name={ip} events={','.join(cams[-1].events) or '-'} "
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
    plc_cps = PlcCpsPoller(SYS_CFG["plc_cps"])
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
    threading.Thread(target=speaker_ping_watch, name='speaker-ping-watch', daemon=True).start()


    def run_camera_inference(cam, fr):
        """카메라에 설정된 이벤트가 쓰는 모델만 추론합니다. 과속: 메인 모델 V2, YT: topdown, Backreach: backreach.
        topdown 검출은 topdown 이벤트가 없는 카메라(또는 모델을 못 올렸을 때) None입니다."""
        d_main_res = np.empty((0, 6))
        d_topdown = None
        h, w = fr.shape[:2]
        if SPEEDING_EVENT in cam.events and "MAIN_V2" in event_models:
            # 과속은 메인 V2(speeding.dxnn) 하나에서 승용차·트럭·컨테이너·리치스태커·야드트럭을 모두 가져옵니다.
            # 점수 기준은 model_confidences.MAIN_V2(클래스별)이고 infer가 클래스마다 거릅니다.
            d_main_res = filter_speed_main_detections(event_models["MAIN_V2"].infer(fr),
                                                      max_area_threshold=(h * w) * SPEEDING_MAX_BOX_AREA_FRAC,
                                                      frame_h=h, frame_w=w)
        if any(name in cam.events for name in PERSON_TOPDOWN_EVENTS):
            # 해치 운반 후보와 감시 중인 이벤트가 없으면 초당 idle_infer_fps장만 추론하고,
            # 그 사이 프레임은 직전 검출을 다시 씁니다(Camera.backreach_inference_due).
            if cam.backreach_inference_due():
                key = person_pass_model(cam.events)
                model = event_models.get(key)
                if model is None:
                    cam.last_topdown_res = None
                else:
                    cam.last_topdown_res = detection_array(model.infer(fr))
                    if key == BACKREACH_MODEL:
                        if BACKREACH_EVENT in cam.handlers:
                            cam.last_topdown_res = keep_class_conf(cam.last_topdown_res, cam.handlers[BACKREACH_EVENT].class_conf)
                        cam.backreach_gate.observe(cam.cam_id, backreach_spreader(cam.last_topdown_res, w, h))
                        cam.last_topdown_res = backreach_rows(cam.last_topdown_res)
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
                    d_main_res, d_topdown = run_camera_inference(self.cam, fr)
                    t_main, t_topdown, alarms, new_events = self.cam.run_logic(fr, fid, d_main_res, d_topdown)
                    infer_meta = self.cam.build_inference_log(fid, fr, d_main_res, d_topdown, t_main, t_topdown, alarms, new_events)
                    # 원본 영상을 같은 프레임으로 재현할 수 있게 받은 시각과 원본 PTS를 남깁니다.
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

        loop_error_logged = 0.0
        while True:
            try:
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
                            for events in configured_camera_events(new_configs):
                                load_event_models(events)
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
                        # 카메라 연결 재시도 중에는 워커에 새 프레임이 오지 않습니다. 시도가 멎으면 기존 감시를 적용합니다.
                        if (not c.reader.connected and time.monotonic() - getattr(c.reader, "_last_attempt_mono", -float("inf"))
                                < WATCHDOG_TIMEOUT):
                            last_worker_active_times[c.ip] = now_time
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
                            display_fr = c.draw_safe(None, [], None, {}, False)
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
                            display_fr = c.draw_safe(display_source, t_main, t_topdown, alarms, True, inference_shape=inference_shape)
                        if infer_meta:
                            record_fr = c.draw_safe(display_source, t_main, t_topdown, alarms, True,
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
            except Exception as e:
                # 24시간 감시라 한 바퀴의 오류로 프로그램을 끄지 않고 다음 바퀴를 계속합니다. 같은 오류는 10초에 한 번만 남깁니다.
                if time.time() - loop_error_logged >= 10.0:
                    loop_error_logged = time.time()
                    logger.error(f"[메인 루프 오류, 계속 실행] {e}\n{traceback.format_exc()}")
                time.sleep(0.05)

    except KeyboardInterrupt:
        logger.info("[종료] 사용자에 의해 시스템이 중단되었습니다.")
    except Exception as e:
        logger.error(f"[치명적 오류] {e}\n{traceback.format_exc()}")
        sys.exit(1)   # 오류로 끝난 것을 알려 자동 재시작이 다시 켜게 합니다.
    finally:
        health_daemon.stop()
        plc_cps.stop()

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
