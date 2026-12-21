"""번호판 펴기, OCR 판독 결과 선택, 원본에서 찾은 번호판과 레이더 점의 위치 비교."""

import math
import re

import cv2
import numpy as np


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


PLR_OCR_TOP_K = 5          # OCR할 장수(가까운 순)
PLR_SHARP_MIN_FRAC = 0.35  # 가장 또렷한 번호판 선명도의 이 비율보다 흐린 장은 뺌
PLR_EDGE_FRAC = 0.005      # 번호판이 원본 화면 끝에서 가로의 이 비율 안에 닿으면 잘린 것으로 봄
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
