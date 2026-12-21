"""과속 판정용 레이더 좌표 투영, 차량 상자 연결과 판정 구간 집계."""

import math
from collections import deque

import numpy as np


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
