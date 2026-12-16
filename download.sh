#!/bin/bash
# 항만 AI CCTV(multi_event_hjit.py) 모델 받기 스크립트.
#   bash download.sh : 허깅페이스 HudatersU/port의 모델(.dxnn, .onnx)을 이 폴더(multi_event_hjit.py 옆)에 받습니다.
# 공개 저장소라 로그인은 필요 없습니다. 받을 목록과 sha256은 허깅페이스에서 읽으므로, 모델을 바꿔 올려도 이 파일은 그대로 씁니다.
# 이미 같은 파일(sha256 같음)이 있으면 건너뜁니다. 내용이 다르면 옛 파일을 <이름>_bak_<YYYYMMDD>.<확장자>로 남기고 허깅페이스
# 것으로 바꿉니다(예: plate.dxnn → plate_bak_20261213.dxnn). 같은 날 백업이 이미 있으면 그 백업은 덮지 않습니다.
# 받기가 실패해도 설정이 가리키는 모델이 없으면 경고합니다. system_config.json의 models와 plr에서
# 생략한 값은 multi_event_hjit.py의 기본값으로 확인합니다. 과속과 번호판 인식용 모델도 포함합니다.
#   HF_REPO=다른/저장소 HF_REVISION=브랜치 bash download.sh : 다른 저장소·브랜치에서 받습니다.

set -u

HF_REPO="${HF_REPO:-HudatersU/port}"
HF_REVISION="${HF_REVISION:-main}"
PROJECT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
API_URL="https://huggingface.co/api/models/$HF_REPO/tree/$HF_REVISION"
FILE_URL="https://huggingface.co/$HF_REPO/resolve/$HF_REVISION"
TODAY=$(date +%Y%m%d)

# 설정이 가리키는 모델 가운데 이 폴더에 없는 것을 경고로 찍습니다(종료 코드는 그대로). 앱처럼 기본값 위에 파일 값을 덮어 봅니다.
# 기본값은 multi_event_hjit.py를 글자로만 읽습니다(import하면 앱이 system_config.json을 다시 씀).
check_config_models() {
    command -v python3 > /dev/null 2>&1 || return 0
    python3 - "$PROJECT_DIR" << 'PY' || true
import ast
import json
import os
import sys

project_dir = sys.argv[1]


def default_models():
    with open(os.path.join(project_dir, "multi_event_hjit.py"), encoding="utf-8") as f:
        tree = ast.parse(f.read())
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "default_config" for t in node.targets):
            sections = {k.value: v for k, v in zip(node.value.keys, node.value.values) if isinstance(k, ast.Constant)}
            return ast.literal_eval(sections["models"]), ast.literal_eval(sections["plr"])
    raise ValueError("default_config를 찾지 못함")


try:
    models, plr = default_models()
except Exception as exc:
    models, plr = {}, {}
    print(f"⚠️ multi_event_hjit.py에서 기본 모델 목록을 읽지 못했습니다: {exc}")
try:
    with open(os.path.join(project_dir, "system_config.json"), encoding="utf-8") as f:
        config = json.load(f)
    for key, defaults in (("models", models), ("plr", plr)):
        if isinstance(config.get(key), dict):
            defaults.update(config[key])
except FileNotFoundError:
    pass
except Exception as exc:
    print(f"⚠️ system_config.json을 읽지 못했습니다: {exc}")

if plr.get("enabled", True):
    for key in ("pose_model", "ocr_cpu_model"):
        models[f"plr.{key}"] = plr.get(key)
missing = [f"{key}={value}" for key, value in sorted(models.items())
           if value and not os.path.isfile(os.path.join(project_dir, str(value)))]
if missing:
    print("⚠️ 설정이 가리키는데 이 폴더에 없는 모델: " + ", ".join(missing))
    print("   허깅페이스에 없는 모델은 download.sh로 받을 수 없습니다. 다른 단말에서 옮겨 넣으세요.")
PY
}
trap check_config_models EXIT

for cmd in curl python3 sha256sum; do
    if ! command -v "$cmd" > /dev/null 2>&1; then
        echo "❌ '$cmd' 명령이 없습니다. 먼저 설치하세요(예: sudo apt install -y $cmd)."
        exit 1
    fi
done

echo "====================================================="
echo " 모델 받기: $HF_REPO ($HF_REVISION) → $PROJECT_DIR"
echo "====================================================="

# 허깅페이스 파일 목록에서 모델(.dxnn, .onnx)만: "이름 sha256 크기" 한 줄씩
if ! LISTING=$(curl -fsSL --retry 3 --connect-timeout 20 "$API_URL"); then
    echo "❌ 허깅페이스 목록을 읽지 못했습니다. 인터넷 연결과 저장소 이름($HF_REPO)을 확인하세요."
    exit 1
fi
MODELS=$(printf '%s' "$LISTING" | python3 -c '
import json, sys
for f in json.load(sys.stdin):
    lfs = f.get("lfs") or {}
    if f.get("type") == "file" and lfs.get("oid") and f["path"].endswith((".dxnn", ".onnx")):
        print(f["path"], lfs["oid"], lfs["size"])
')
if [ -z "$MODELS" ]; then
    echo "❌ $HF_REPO 에 모델 파일(.dxnn, .onnx)이 없습니다."
    exit 1
fi

SKIPPED=0
DOWNLOADED=0
FAILED=()
tmp=""
# Ctrl+C 등으로 멈춰도 받던 임시 파일(.part)은 남겨 둡니다. 다시 실행하면 받은 데서 이어 받습니다.
trap 'echo; echo "⚠️ 중단했습니다. 받던 데까지는 .part로 남겨 뒀습니다. 다시 실행하면 이어 받습니다."; exit 130' INT TERM
while read -r name sha size; do
    target="$PROJECT_DIR/$name"
    if [ -f "$target" ] && [ "$(sha256sum "$target" | cut -d' ' -f1)" = "$sha" ]; then
        echo "-> $name: 이미 같은 파일이 있어 건너뜁니다."
        SKIPPED=$((SKIPPED + 1))
        continue
    fi
    if [ -f "$target" ]; then
        echo "-> $name: 내용이 달라 허깅페이스 것으로 바꿉니다. ($((size / 1048576))MB)"
    else
        echo "-> $name: 받습니다. ($((size / 1048576))MB)"
    fi
    mkdir -p "$(dirname "$target")"
    # 임시 파일(.part)로 받고 sha256이 맞을 때만 바꿉니다(중간에 끊기거나 깨져도 기존 파일은 그대로).
    # 연결이 끊기면 받은 데서 이어 받습니다(-C -). 크기가 다 찰 때까지 최대 50번 다시 붙습니다.
    tmp="$target.part"
    if [ -f "$tmp" ] && [ "$(stat -c %s "$tmp")" -gt "$size" ]; then
        rm -f "$tmp"
    fi
    if [ -f "$tmp" ]; then
        echo "   이어 받기: $(( $(stat -c %s "$tmp") / 1048576 ))MB부터"
    fi
    for attempt in $(seq 1 50); do
        [ -f "$tmp" ] && [ "$(stat -c %s "$tmp")" -eq "$size" ] && break
        curl -fL -C - --retry 5 --retry-delay 5 --connect-timeout 20 --speed-limit 1 --speed-time 60 \
            --progress-bar -o "$tmp" "$FILE_URL/$name" && break
        echo "   끊겼습니다. 5초 뒤 이어 받습니다($attempt/50)."
        sleep 5
    done
    if [ -f "$tmp" ] && [ "$(sha256sum "$tmp" | cut -d' ' -f1)" = "$sha" ]; then
        # 바꾸기 전에 옛 파일을 남깁니다. 오늘 백업이 이미 있으면 그대로 둡니다(그날 처음 것이 바꾸기 전 원본).
        if [ -f "$target" ]; then
            backup="${target%.*}_bak_$TODAY.${target##*.}"
            if [ -e "$backup" ]; then
                echo "   오늘 백업이 이미 있어 덮지 않습니다: $(basename "$backup")"
            elif cp -p "$target" "$backup"; then
                echo "   옛 파일을 남겼습니다: $(basename "$backup")"
            else
                rm -f "$backup"  # 쓰다 만 백업이 다음 실행에서 "이미 있음"으로 보이지 않게
                echo "   ❌ $name: 옛 파일을 남기지 못해 바꾸지 않았습니다(받은 파일은 .part로 남겨 둠)."
                FAILED+=("$name")
                continue
            fi
        fi
        if mv -f "$tmp" "$target"; then
            DOWNLOADED=$((DOWNLOADED + 1))
        else
            echo "   ❌ $name 교체 실패. 받은 파일은 .part로 남겨 둡니다."
            FAILED+=("$name")
        fi
    else
        if [ -f "$tmp" ] && [ "$(stat -c %s "$tmp")" -ge "$size" ]; then
            rm -f "$tmp"  # 다 받았는데 sha256이 다르면 깨진 파일이라 지웁니다
        fi
        echo "   ❌ $name 받기 실패(연결이 끊겼거나 sha256이 맞지 않음). 기존 파일은 그대로 둡니다."
        FAILED+=("$name")
    fi
done <<< "$MODELS"

echo "-----------------------------------------------------"
echo " 받음 $DOWNLOADED개, 건너뜀 $SKIPPED개, 실패 ${#FAILED[@]}개"
if [ ${#FAILED[@]} -gt 0 ]; then
    echo " 실패: ${FAILED[*]} (다시 실행하면 실패한 것만 다시 받습니다)"
    exit 1
fi
echo " ✅ 허깅페이스 모델을 모두 받았습니다."
