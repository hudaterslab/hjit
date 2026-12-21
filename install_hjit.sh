#!/bin/bash
# 항만 AI CCTV(multi_event_hjit.py) 단말기 설치 스크립트. 다시 돌려도 이미 된 것은 건너뜁니다.
#   bash install_hjit.sh                 : 전체 설치(패키지, NPU 드라이버·펌웨어, 설정, 모델, 서비스). 크레인 ID를 묻습니다.
#   bash install_hjit.sh --config-only   : 관제 설정만 다시 합니다(크레인 ID, cameras.csv → cctv 번호). 카메라를 바꾼 뒤에 씁니다.
#   CRANE_ID=1 bash install_hjit.sh      : 크레인 ID를 묻지 않고 이 값으로 넣습니다.
# cctv 번호는 묻지 않습니다. 프로그램이 cameras.csv 줄 순서대로 1, 2, 3...을 붙이므로, 그 번호를 모두 관제 전송 대상으로 넣습니다.
# 모델은 download.sh로 허깅페이스(HudatersU/port)에서 받습니다(6단계, 같은 파일은 건너뜀). 허깅페이스에 없는 현장 모델은
# 6단계가 이름을 경고로 찍으니 다른 단말에서 옮겨 넣으세요.
# 설치가 끝나면 AI 프로그램이 부팅 때마다 서비스(port_cctv_ai.service, 8단계)로 켜져 단말 화면(:0)에 GUI 창을 띄웁니다
# (system_config.json gui.display ":0". 화면에 못 붙으면 화면 없이 돕니다. 서비스 ExecStart에는 --gui가 없습니다).
#   상태: systemctl status port_cctv_ai     출력 보기: journalctl -u port_cctv_ai -f
#   손으로(--gui) 직접 실행하려면 먼저 멈추세요: sudo systemctl stop port_cctv_ai (같이 돌면 NPU 메모리가 넘칩니다)
#
# 앱 서비스와 GUI 대기 파일은 기존 설정을 보존합니다. 프로그램만 갱신할 때는 설치 스크립트를 다시 실행하지 않습니다.
# 이전 cctv_ai.service는 중지하고 기존 인천 서비스 이름 port_cctv_ai.service를 사용합니다.
# numpy는 1.26.4로 고정합니다. NPU 버전을 확인하지 못했거나 다르면 펌웨어 업데이트를 시도합니다.
# download.sh가 모델을 교체하기 전에 기존 파일을 날짜별로 백업합니다.

# ---- 사용자·경로 ----
ACTUAL_USER=${SUDO_USER:-$USER}
USER_HOME=$(getent passwd "$ACTUAL_USER" | cut -d: -f6)
# 스크립트가 있는 폴더(어디서 실행해도 같음)
PROJECT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

SYSTEMD_DIR="/etc/systemd/system"
AI_SERVICE_NAME="port_cctv_ai.service"
OLD_AI_SERVICE_NAMES="cctv_ai.service"
NIC_STABILITY_SERVICE_NAME="hai-nic-stability.service"
NIC_STABILITY_SCRIPT_PATH="/usr/local/sbin/hai-nic-stability.sh"
POWER_LIMIT_SERVICE_NAME="hai-power-limit.service"
POWER_LIMIT_SCRIPT_PATH="/usr/local/sbin/hai-power-limit.sh"
CAM_CONFIG_FILE="$PROJECT_DIR/cameras.json"
CAM_CSV_FILE="$PROJECT_DIR/cameras.csv"
SYS_CONFIG_FILE="$PROJECT_DIR/system_config.json"
TARGET_SCRIPT="$PROJECT_DIR/multi_event_hjit.py"
DX_DIR="$USER_HOME/dx-runtime"
NUMPY_VERSION="1.26.4"
DX_FW_TAG="v2.5.6"
DX_FW_VERSION="2.5.6"
DX_FW_DIR="$DX_DIR/dx_fw"
NETWORK_TUNING_FILE="/etc/sysctl.d/99-network-tuning.conf"
GRUB_FILE="/etc/default/grub"
APT_PACKAGES=(
    x11-xserver-utils curl git wget python3-pip
    ssh ethtool                                   # 원격 접속(openssh-server 포함), 랜카드 설정
    ffmpeg intel-media-va-driver-non-free vainfo  # 영상 변환·VAAPI(무료 빌드에는 GPU 크기 조절 커널이 없음)
    python3-gi gir1.2-gstreamer-1.0 gir1.2-gst-plugins-base-1.0
    gstreamer1.0-tools gstreamer1.0-plugins-base gstreamer1.0-plugins-good gstreamer1.0-plugins-bad
    gstreamer1.0-plugins-ugly gstreamer1.0-libav gstreamer1.0-vaapi libgstreamer1.0-0 libgstreamer-plugins-base1.0-0
)
UNITS_CHANGED=0   # 서비스 파일을 하나라도 바꿨으면 1(daemon-reload를 끝에 한 번만)

step() {
    echo "-----------------------------------------------------"
    echo " $*"
    echo "-----------------------------------------------------"
}

# sudo로 실행했으면 원래 사용자로, 아니면 그대로 실행합니다(설정 파일 소유자를 사용자로 유지).
as_user() {
    if [ "$(id -u)" -eq 0 ] && [ "$ACTUAL_USER" != "root" ]; then
        sudo -u "$ACTUAL_USER" "$@"
    else
        "$@"
    fi
}

# 표준 입력 내용을 root 파일로 씁니다. 내용이 이미 같으면 쓰지 않고 1을 돌려줍니다(바뀌었으면 0).
write_root_file() {
    local path=$1 mode=$2 tmp
    tmp=$(mktemp)
    cat > "$tmp"
    if sudo cmp -s "$tmp" "$path"; then
        rm -f "$tmp"
        return 1
    fi
    if ! sudo install -D -m "$mode" "$tmp" "$path"; then
        rm -f "$tmp"
        echo "[오류] 설치 실패: $path" >&2
        exit 1
    fi
    rm -f "$tmp"
    return 0
}

# 서비스 파일을 쓰고, 바뀌었으면 UNITS_CHANGED=1. 반환은 write_root_file과 같음(바뀌었으면 0).
write_unit() {
    if write_root_file "$SYSTEMD_DIR/$1" 0644; then
        UNITS_CHANGED=1
        echo "-> $1 서비스 파일을 썼습니다."
        return 0
    fi
    echo "-> $1 서비스 파일이 이미 같습니다."
    return 1
}

# 표준 입력 내용을 사용자 소유 파일로 씁니다. 이미 있으면 내용이 달라도 그대로 둡니다. 끝났을 때 파일이 있으면 0.
write_user_file_if_absent() {
    local path=$1 mode=$2
    if [ -e "$path" ]; then
        cat > /dev/null
        echo "-> $path 가 이미 있어 그대로 둡니다."
        return 0
    fi
    if as_user mkdir -p "$(dirname "$path")" && as_user tee "$path" > /dev/null && as_user chmod "$mode" "$path"; then
        echo "-> $path 를 만들었습니다."
        return 0
    fi
    echo "⚠️ $path 를 만들지 못했습니다."
    return 1
}

pip_install() {
    python -m pip install "$@" || python -m pip install "$@" --break-system-packages
}

numpy_version() {
    python -c 'import numpy; print(numpy.__version__)' 2>/dev/null
}

# 단말 NPU 펌웨어 버전(dxrt-cli -s의 "FW version : v2.5.6" 줄). 못 읽으면 빈 값.
npu_fw_version() {
    command -v dxrt-cli > /dev/null 2>&1 || return 0
    dxrt-cli -s 2>/dev/null | sed -n 's/.*FW version *: *v\{0,1\}\([0-9][0-9.]*\).*/\1/p' | head -1
}

# system_config.json이 없으면 통합본을 import해 기본값으로 만듭니다(load_system_config(), 카메라 처리는 시작하지 않음).
# 앱이 import될 때 설정 파일을 쓰는 성질에 기댑니다. 앱이 그때 파일을 쓰지 않게 바뀌면 이 함수도 같이 고쳐야 합니다.
# 아래 configure_receiver는 설정 키 crane_id, receiver.cctv_ids, receiver.enabled를 씁니다(이름을 바꾸면 같이 고칠 것).
ensure_system_config() {
    if [ ! -f "$SYS_CONFIG_FILE" ]; then
        echo "-> multi_event_hjit.py 기본값으로 system_config.json을 만듭니다..."
        (cd "$PROJECT_DIR" && as_user python3 -c 'import multi_event_hjit' > /dev/null 2>&1) || true
    fi
    if [ ! -f "$SYS_CONFIG_FILE" ]; then
        echo "⚠️ system_config.json을 만들지 못했습니다. multi_event_hjit.py를 한 번 직접 실행해 주세요."
        return 1
    fi
    echo "-> system_config.json: $SYS_CONFIG_FILE"
}

# 관제 전송 설정: 크레인 ID(crane_id)를 묻고, cctv 번호(receiver.cctv_ids)는 cameras.csv에서 자동으로 채웁니다.
# 둘 다 있으면 관제 전송(receiver.enabled)을 켜고, 하나라도 없으면 끕니다. 바뀌면 원래 파일을 .bak.날짜로 남깁니다.
configure_receiver() {
    [ -f "$SYS_CONFIG_FILE" ] || return 1
    local current_crane crane
    current_crane=$(python3 -c 'import json, sys; print(str(json.load(open(sys.argv[1], encoding="utf-8")).get("crane_id") or ""))' "$SYS_CONFIG_FILE" 2>/dev/null)
    crane="${CRANE_ID:-}"
    if [ -z "$crane" ] && [ -t 0 ]; then
        read -r -p ">> 이 단말기의 크레인 ID(crane_id)를 입력하세요 (예: 1) [현재: ${current_crane:-없음}, 엔터=그대로]: " crane
    fi
    crane="${crane:-$current_crane}"
    as_user python3 - "$SYS_CONFIG_FILE" "$CAM_CSV_FILE" "$crane" << 'PY'
import json
import os
import re
import shutil
import sys
import time

cfg_path, csv_path, crane = sys.argv[1], sys.argv[2], sys.argv[3].strip()
with open(cfg_path, encoding="utf-8") as f:
    cfg = json.load(f)
before = json.dumps(cfg, sort_keys=True, ensure_ascii=False)

# cameras.csv 읽기: multi_event_hjit.py의 load_rtsp_list_from_csv와 같은 규칙입니다
# (빈 줄·# 줄·제목 줄 제외, 첫 칸, 공백·비ASCII 제거, 중복 제거). 프로그램은 이 순서로 cctv 번호 1, 2, 3...을 붙입니다.
urls = []
if os.path.exists(csv_path):
    with open(csv_path, encoding="utf-8-sig") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            first = line.split(",")[0].strip()
            if first.lower() in ("url", "rtsp", "rtsp_url", "camera_url"):
                continue
            url = re.sub(r"\s+", "", first.encode("ascii", "ignore").decode("ascii").strip())
            if url and url not in urls:
                urls.append(url)
else:
    print(f"⚠️ cameras.csv가 없어 cctv 번호를 채우지 못했습니다: {csv_path}")
    print("   cameras.csv를 만든 뒤 'bash install_hjit.sh --config-only'를 실행하세요.")

receiver = cfg.get("receiver")
if not isinstance(receiver, dict):
    receiver = cfg["receiver"] = {}
cfg["crane_id"] = crane
if os.path.exists(csv_path):
    receiver["cctv_ids"] = list(range(1, len(urls) + 1))
cctv_ids = receiver.get("cctv_ids") or []
receiver["enabled"] = bool(crane) and bool(cctv_ids)

if json.dumps(cfg, sort_keys=True, ensure_ascii=False) != before:
    backup = f"{cfg_path}.bak.{time.strftime('%Y%m%d_%H%M%S')}"
    shutil.copy2(cfg_path, backup)
    tmp = cfg_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=4, ensure_ascii=False)
    os.replace(tmp, cfg_path)
    print(f"-> system_config.json 관제 설정을 저장했습니다 (이전 파일: {os.path.basename(backup)})")
else:
    print("-> system_config.json 관제 설정이 이미 같습니다.")

def masked(url):
    return re.sub(r"//([^:/@]+):[^@/]*@", r"//\1:***@", url)

print(f"   crane_id: {crane or '(비어 있음)'}")
for number, url in enumerate(urls, 1):
    print(f"   cctv {number}: {masked(url)}")
print(f"   receiver.cctv_ids: {cctv_ids}")
if receiver["enabled"]:
    print("   관제 전송: 켜짐")
else:
    print("⚠️ 관제 전송: 꺼짐 (크레인 ID와 cameras.csv 카메라가 모두 있어야 켜집니다)")
PY
}

# ---- 1. 시스템 패키지·파이썬 패키지 ----
step_packages() {
    step "1. 시스템 패키지·파이썬 패키지"
    sudo apt-get update
    # 커널이 든 non-free VAAPI 드라이버는 multiverse 저장소에 있습니다(무료 빌드는 scale_vaapi·vaapipostproc가 실패해
    # 카메라 영상이 CPU 디코딩으로 넘어감, 2026-10-20 i3-1215U 확인). 설치하면 무료 빌드는 자동으로 빠집니다.
    if ! apt-cache show intel-media-va-driver-non-free > /dev/null 2>&1; then
        echo "-> multiverse 저장소를 켭니다 (intel-media-va-driver-non-free)..."
        sudo add-apt-repository -y multiverse
        sudo apt-get update
    fi
    sudo apt-get install -y --no-upgrade "${APT_PACKAGES[@]}"

    # python 명령을 python3로 연결
    sudo ln -sf /usr/bin/python3 /usr/bin/python

    # 없는 패키지만 설치합니다(설치된 것의 버전은 올리지 않음: 다시 돌려도 현장 버전이 바뀌지 않게).
    local missing=() mod pkg
    for pair in pytz:pytz psutil:psutil requests:requests cv2:opencv-python; do
        mod=${pair%%:*}; pkg=${pair#*:}
        python -c "import $mod" > /dev/null 2>&1 || missing+=("$pkg")
    done
    [ "$(numpy_version)" = "$NUMPY_VERSION" ] || missing+=("numpy==$NUMPY_VERSION")
    if [ ${#missing[@]} -gt 0 ]; then
        echo "-> 파이썬 패키지 설치: ${missing[*]}"
        pip_install "${missing[@]}"
    else
        echo "-> 파이썬 패키지(numpy==$NUMPY_VERSION, pytz, psutil, requests, opencv-python)가 이미 있습니다."
    fi

    if command -v gst-inspect-1.0 > /dev/null 2>&1; then
        gst-inspect-1.0 rtspsrc > /dev/null 2>&1 || echo "[GStreamer] rtspsrc plugin missing"
        gst-inspect-1.0 rtph264depay > /dev/null 2>&1 || echo "[GStreamer] rtph264depay plugin missing"
        gst-inspect-1.0 avdec_h264 > /dev/null 2>&1 || echo "[GStreamer] avdec_h264 plugin missing"
        gst-inspect-1.0 vaapih264dec > /dev/null 2>&1 || gst-inspect-1.0 vah264dec > /dev/null 2>&1 || \
            echo "[GStreamer] VAAPI H264 decoder missing; CPU decoder fallback will be used"
    fi
    # GPU 크기 조절(VAAPI VideoProc) 확인: 실패하면 카메라 영상이 CPU 디코딩으로 동작합니다.
    if command -v ffmpeg > /dev/null 2>&1 && [ -e /dev/dri/renderD128 ]; then
        if LIBVA_DRIVER_NAME=iHD ffmpeg -hide_banner -nostdin -loglevel error \
            -init_hw_device vaapi=va:/dev/dri/renderD128 -filter_hw_device va \
            -f lavfi -i testsrc=size=640x360:rate=30 \
            -vf "format=nv12,hwupload,scale_vaapi=w=320:h=180,hwdownload,format=nv12" \
            -frames:v 5 -f null - > /dev/null 2>&1; then
            echo "-> [VAAPI] GPU 크기 조절(scale_vaapi) 확인: OK"
        else
            echo "[경고] VAAPI GPU 크기 조절(scale_vaapi)이 실패했습니다. 카메라 영상이 CPU 디코딩으로 동작합니다."
            echo "       intel-media-va-driver-non-free 설치 상태를 확인하세요 (dpkg -l | grep intel-media)."
        fi
    fi
    sudo usermod -aG render,video "$ACTUAL_USER" 2>/dev/null || true
}

# ---- 2. 네트워크 커널 조정·PCIe 절전 끄기 ----
step_network() {
    step "2. 네트워크 커널 조정·PCIe 절전(ASPM) 끄기"
    if write_root_file "$NETWORK_TUNING_FILE" 0644 << 'EOL'
# Network interface backlog queue and socket buffer limits.
net.core.netdev_max_backlog = 65536
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.ipv4.tcp_rmem = 4096 87380 16777216
net.ipv4.tcp_wmem = 4096 65536 16777216
EOL
    then
        if sudo sysctl -p "$NETWORK_TUNING_FILE" > /dev/null 2>&1; then
            echo "-> 네트워크 커널 조정을 적용했습니다."
        else
            echo "[경고] 네트워크 커널 조정을 적용하지 못했습니다."
        fi
    else
        echo "-> 네트워크 커널 조정이 이미 같습니다(부팅 때 적용됨)."
    fi

    if [ -f "$GRUB_FILE" ] && command -v update-grub > /dev/null 2>&1; then
        if ! grep -q '^GRUB_CMDLINE_LINUX_DEFAULT=' "$GRUB_FILE"; then
            echo "[경고] GRUB_CMDLINE_LINUX_DEFAULT가 없어 ASPM 설정을 건너뜁니다."
        elif grep -q 'pcie_aspm=off' "$GRUB_FILE"; then
            echo "-> pcie_aspm=off가 이미 있습니다."
        else
            sudo sed -i 's/^\(GRUB_CMDLINE_LINUX_DEFAULT="[^"]*\)"/\1 pcie_aspm=off"/' "$GRUB_FILE"
            sudo update-grub > /dev/null 2>&1
            echo "-> pcie_aspm=off는 다음 재부팅 뒤 적용됩니다."
        fi
    else
        echo "-> GRUB(update-grub)이 없어 ASPM 설정을 건너뜁니다."
    fi
}

# ---- 3. DeepX NPU 드라이버·런타임 ----
step_npu_runtime() {
    step "3. DeepX NPU 드라이버·런타임"
    local engine_ready=false cli_ready=false
    if python3 -c 'import dx_engine' > /dev/null 2>&1; then engine_ready=true; echo "-> dx_engine import: OK"; else echo "-> dx_engine import: 없음"; fi
    if command -v dxrt-cli > /dev/null 2>&1; then cli_ready=true; echo "-> dxrt-cli: OK ($(command -v dxrt-cli))"; else echo "-> dxrt-cli: 없음"; fi
    if systemctl is-active --quiet dxrt.service 2>/dev/null; then echo "-> dxrt.service: active"; else echo "-> dxrt.service: 꺼짐 또는 없음"; fi

    if [ "$engine_ready" != "true" ]; then
        echo "-> 'dx_engine'이 없어 공식 패키지를 받습니다..."
        local dl="$USER_HOME/Downloads"
        sudo -u "$ACTUAL_USER" mkdir -p "$dl"
        sudo -u "$ACTUAL_USER" wget -q --show-progress -P "$dl" https://github.com/DEEPX-AI/dx_rt_npu_linux_driver/raw/refs/heads/main/release/2.4.0/dxrt-driver-dkms_2.4.0-2_all.deb
        sudo -u "$ACTUAL_USER" wget -q --show-progress -P "$dl" https://github.com/DEEPX-AI/dx_rt/raw/refs/heads/main/release/3.3.2/libdxrt_3.3.2_all.deb
        sudo apt-get install -y "$dl/dxrt-driver-dkms_2.4.0-2_all.deb"
        sudo apt-get install -y "$dl/libdxrt_3.3.2_all.deb"
        sudo systemctl restart dxrt.service 2>/dev/null || true   # 설치 직후 장치 인식
    else
        echo "✅ dx_engine(런타임)이 이미 설치되어 있습니다."
    fi

    if [ ! -d "$DX_DIR" ]; then
        echo "-> 펌웨어·라이브러리용 dx-runtime 저장소를 받습니다(서브모듈 포함)..."
        sudo -u "$ACTUAL_USER" git clone --recurse-submodules https://github.com/DEEPX-AI/dx-runtime.git "$DX_DIR"
    else
        echo "-> 기존 dx-runtime 저장소를 씁니다: $DX_DIR"
        sudo -u "$ACTUAL_USER" git -C "$DX_DIR" submodule update --init --recursive || true
    fi
    if [ "$engine_ready" != "true" ] || [ "$cli_ready" != "true" ]; then
        echo "-> dx-runtime 내장 설치 스크립트(install.sh)로 빠진 것을 채웁니다..."
        (cd "$DX_DIR" && sudo bash install.sh)
    else
        echo "-> dx_engine과 dxrt-cli가 있어 dx-runtime install.sh를 건너뜁니다."
    fi

    # dx-runtime 설치가 numpy를 바꿀 수 있어 버전이 다를 때만 다시 고정합니다.
    if [ "$(numpy_version)" != "$NUMPY_VERSION" ]; then
        echo "-> numpy를 $NUMPY_VERSION 로 고정합니다 (지금: $(numpy_version || echo 없음))..."
        pip_install "numpy==$NUMPY_VERSION"
    fi
    if [ "$(numpy_version)" != "$NUMPY_VERSION" ]; then
        echo "[오류] numpy $NUMPY_VERSION 고정에 실패했습니다 (지금: $(numpy_version || echo 없음))."
        exit 1
    fi
    echo "[numpy] version verified: $NUMPY_VERSION"
}

# ---- 4. NPU 펌웨어 ----
step_npu_firmware() {
    step "4. NPU 펌웨어 $DX_FW_VERSION"
    local current
    current=$(npu_fw_version)
    if [ "$current" = "$DX_FW_VERSION" ]; then
        echo "-> 단말 펌웨어가 이미 v$DX_FW_VERSION 입니다. 플래시를 건너뜁니다."
    else
        echo "-> 단말 펌웨어: ${current:-읽지 못함} → v$DX_FW_VERSION 로 올립니다."
        if [ ! -d "$DX_FW_DIR" ]; then
            echo "[오류] dx_fw 서브모듈 경로를 찾을 수 없습니다: $DX_FW_DIR"
            exit 1
        fi
        if [ "$(sudo -u "$ACTUAL_USER" git -C "$DX_FW_DIR" describe --tags --exact-match 2>/dev/null)" != "$DX_FW_TAG" ]; then
            if ! sudo -u "$ACTUAL_USER" git -C "$DX_FW_DIR" fetch --tags --force; then
                echo "[오류] dx_fw 태그 정보를 가져오지 못했습니다."
                exit 1
            fi
            if ! sudo -u "$ACTUAL_USER" git -C "$DX_FW_DIR" checkout --detach "$DX_FW_TAG"; then
                echo "[오류] dx_fw $DX_FW_TAG 고정에 실패했습니다."
                exit 1
            fi
        fi
        if [ ! -f "$DX_FW_DIR/m1/$DX_FW_VERSION/mdot2/fw.bin" ] || [ ! -f "$DX_FW_DIR/m1m/$DX_FW_VERSION/mdot2/fw.bin" ]; then
            echo "[오류] dx_fw $DX_FW_VERSION 펌웨어 파일을 찾을 수 없습니다."
            exit 1
        fi
        if command -v dxrt-cli > /dev/null 2>&1; then
            echo "-> M.2 / PCIe 펌웨어 $DX_FW_VERSION 업데이트를 시도합니다..."
            dxrt-cli -u "$DX_FW_DIR/m1/$DX_FW_VERSION/mdot2/fw.bin" || echo "⚠️ [안내] 펌웨어 업데이트 건너뜀 (동일 버전이거나 재부팅 필요)"
            dxrt-cli -u "$DX_FW_DIR/m1m/$DX_FW_VERSION/mdot2/fw.bin" > /dev/null 2>&1 || true
        else
            echo "⚠️ 'dxrt-cli' 명령어를 찾을 수 없어 펌웨어 업데이트를 건너뜁니다."
        fi
    fi

    if ! python3 -c 'import dx_engine' > /dev/null 2>&1; then
        echo "❌ [에러] 드라이버 설치 후에도 dx_engine을 불러올 수 없습니다(NPU 장치가 커널에 등록되지 않음)."
        echo "   >> 'sudo reboot'로 재부팅한 뒤 이 스크립트를 다시 실행해 주세요."
        exit 1
    fi
    echo "✅ dx_engine을 불러올 수 있습니다."
}

# ---- 5. system_config.json·관제 설정 ----
step_config() {
    step "5. system_config.json 준비·관제 설정(크레인 ID, cctv 번호)"
    if ensure_system_config; then
        configure_receiver
    fi
}

# ---- 6. 모델 받기·확인 ----
step_models() {
    step "6. 모델 받기·확인"
    # 허깅페이스(HudatersU/port)에서 받습니다(download.sh). 같은 파일(sha256)은 건너뛰고, 내용이 다르면 옛 파일을 <이름>_bak_<날짜>로
    # 남기고 허깅페이스 것으로 바꿉니다. 설정(models)이 가리키는데 폴더에 없는 모델은 download.sh가 끝날 때 경고로 찍습니다
    # (받기가 실패해도 찍음. 허깅페이스에 없는 현장 모델은 다른 단말에서 옮겨 넣어야 합니다).
    if [ -f "$PROJECT_DIR/download.sh" ]; then
        as_user bash "$PROJECT_DIR/download.sh" || echo "⚠️ 모델 받기가 끝나지 않았습니다. 인터넷 연결을 확인하고 $PROJECT_DIR 에서 bash download.sh 를 다시 실행하세요."
    else
        echo "⚠️ download.sh가 없어 모델을 받지도 확인하지도 않았습니다: $PROJECT_DIR/download.sh"
    fi
    # 인천은 과속 이벤트의 번호판 펴기와 문자 인식에 ONNX 모델을 씁니다.
    if { [ -f "$PROJECT_DIR/pose_plate.onnx" ] || [ -f "$PROJECT_DIR/plate_ocr.onnx" ]; } &&
       ! python -c 'import onnxruntime' > /dev/null 2>&1; then
        echo "-> 번호판 모델에 필요한 onnxruntime을 설치합니다."
        pip_install onnxruntime "numpy==$NUMPY_VERSION"
    fi
}

# ---- 7. 단말 안정화 서비스(랜카드·CPU 전력) ----
write_support_services() {
    step "7. 단말 안정화 서비스(랜카드 NIC, CPU 전력 한도)"
    NIC_CHANGED=0
    POWER_CHANGED=0
    write_root_file "$NIC_STABILITY_SCRIPT_PATH" 0755 << 'EOL' && NIC_CHANGED=1
#!/bin/bash
set -u

ETHTOOL_BIN="$(command -v ethtool || true)"

if [ -z "$ETHTOOL_BIN" ]; then
    echo "[hai-nic-stability] ethtool is not installed"
    exit 0
fi

for DEVICE_PATH in /sys/class/net/*; do
    IFACE="$(basename "$DEVICE_PATH")"

    case "$IFACE" in
        lo|docker*|br-*|veth*|virbr*|tailscale*|tun*|tap*)
            continue
            ;;
    esac

    # Only handle physical Ethernet interfaces. This excludes Wi-Fi and virtual adapters.
    if [ ! -e "$DEVICE_PATH/device" ] || [ -e "$DEVICE_PATH/wireless" ]; then
        continue
    fi

    if [ "$(cat "$DEVICE_PATH/type" 2>/dev/null || true)" != "1" ]; then
        continue
    fi

    "$ETHTOOL_BIN" -G "$IFACE" rx 4096 tx 4096 \
        && echo "[hai-nic-stability] $IFACE ring: RX/TX 4096" \
        || echo "[hai-nic-stability] $IFACE ring setting skipped or unsupported"

    "$ETHTOOL_BIN" -K "$IFACE" tso off gso off gro off \
        && echo "[hai-nic-stability] $IFACE TSO/GSO/GRO: disabled" \
        || echo "[hai-nic-stability] $IFACE offload setting skipped or unsupported"

    "$ETHTOOL_BIN" --set-eee "$IFACE" eee off \
        && echo "[hai-nic-stability] $IFACE EEE: disabled" \
        || echo "[hai-nic-stability] $IFACE EEE setting skipped or unsupported"
done
EOL
    write_unit "$NIC_STABILITY_SERVICE_NAME" << EOL && NIC_CHANGED=1
[Unit]
Description=HAI Ethernet NIC stability settings
After=NetworkManager.service

[Service]
Type=oneshot
ExecStart=$NIC_STABILITY_SCRIPT_PATH

[Install]
WantedBy=multi-user.target
EOL

    # 일부 미니PC(PL64 등)는 RAPL MMIO 쪽 단기 전력 한도(PL2)가 0W로 들어가 있어, 부하가 걸려도 CPU가 최저 400MHz에 묶입니다.
    # MMIO PL2를 MSR 쪽 PL2와 같은 값(없으면 39W)으로 올리고, 부팅 때마다 다시 적용합니다(재부팅하면 원래 값으로 돌아가기 때문).
    write_root_file "$POWER_LIMIT_SCRIPT_PATH" 0755 << 'EOL' && POWER_CHANGED=1
#!/bin/bash
set -u

MMIO=/sys/class/powercap/intel-rapl-mmio:0
MSR=/sys/class/powercap/intel-rapl:0
DEFAULT_PL2_UW=39000000

if [ ! -d "$MMIO" ]; then
    echo "[hai-power-limit] RAPL MMIO not found; nothing to do"
    exit 0
fi

TARGET="$(cat "$MSR/constraint_1_power_limit_uw" 2>/dev/null || echo 0)"
[ "${TARGET:-0}" -gt 0 ] || TARGET=$DEFAULT_PL2_UW
CUR="$(cat "$MMIO/constraint_1_power_limit_uw" 2>/dev/null || echo 0)"

if [ "${CUR:-0}" -lt "$TARGET" ]; then
    echo "$TARGET" > "$MMIO/constraint_1_power_limit_uw" \
        && echo "[hai-power-limit] MMIO PL2: $((CUR / 1000000))W -> $((TARGET / 1000000))W" \
        || echo "[hai-power-limit] MMIO PL2 setting failed"
else
    echo "[hai-power-limit] MMIO PL2 already $((CUR / 1000000))W; unchanged"
fi
EOL
    write_unit "$POWER_LIMIT_SERVICE_NAME" << EOL && POWER_CHANGED=1
[Unit]
Description=HAI CPU power limit unlock (RAPL MMIO PL2)

[Service]
Type=oneshot
ExecStart=$POWER_LIMIT_SCRIPT_PATH

[Install]
WantedBy=multi-user.target
EOL
}

# ---- 8. AI 프로그램 자동 실행 서비스 ----
# 부팅 때마다 multi_event_hjit.py를 실행하고, 꺼지면 15초 뒤 다시 켭니다. system_config.json gui.display(기본 ":0")
# 화면에 붙을 수 있으면 그 화면에 GUI 창을 띄우고, 못 붙으면 화면 없이 돕니다(gui.conf가 시작 전에 wait_x.sh로 화면을 기다림).
# 시작 질문(CLI 디버그 출력, 설정 다시 하기)에는 ExecStart의 yes ""가 엔터(기본값 = 아니오)를 넣습니다. 앱이 터미널이 아닐 때
# 묻지 않게 바뀐 뒤에도, 묻던 옛 코드로 되돌렸을 때 켜지도록 남겨 둡니다.
# 카메라 설정 마법사는 화면이 필요하므로, cameras.json이 없으면 서비스가 시작하지 않습니다(먼저 --gui로 직접 실행해 마법사로 만드세요).
# 프로그램 로그는 CCTV_EVENT_ALERT/logs와 journalctl -u port_cctv_ai에서 확인합니다.
write_app_service() {
    step "8. AI 프로그램 자동 실행 서비스 ($AI_SERVICE_NAME)"
    APP_CHANGED=0
    OLD_REMOVED=""
    local old wait_ok gui_conf="$SYSTEMD_DIR/$AI_SERVICE_NAME.d/gui.conf"
    for old in $OLD_AI_SERVICE_NAMES; do
        [ -f "$SYSTEMD_DIR/$old" ] || continue
        # 예전 HAI 설치의 서비스와 함께 돌면 NPU 메모리가 넘칩니다.
        sudo systemctl disable --now "$old" 2>/dev/null || true
        sudo rm -f "$SYSTEMD_DIR/$old"
        UNITS_CHANGED=1
        OLD_REMOVED="$OLD_REMOVED $old"
        echo "-> 예전 자동 실행 서비스($old)를 지웠습니다."
    done

    if [ -f "$SYSTEMD_DIR/$AI_SERVICE_NAME" ]; then
        echo "-> $AI_SERVICE_NAME 이 이미 있어 건드리지 않습니다(손으로 넣은 서비스 보존)."
    else
        write_app_unit && APP_CHANGED=1
    fi

    if [ -z "$USER_HOME" ] || [ ! -d "$USER_HOME" ]; then
        echo "⚠️ 사용자 홈 폴더를 찾지 못해 wait_x.sh·gui.conf를 넣지 않았습니다."
        return 0
    fi
    write_user_file_if_absent "$USER_HOME/wait_x.sh" 0755 << 'EOL'
#!/bin/bash
# 서비스 시작 전에 단말 화면(:0)이 뜰 때까지 최대 90초 기다립니다(12/10). 부팅 직후 화면보다 앱이 먼저 켜지면 화면 없이 떠서.
# 못 붙어도 0으로 끝나 서비스는 켜집니다(앱이 화면 없이 돎).
for i in $(seq 1 45); do
    DISPLAY=:0 XAUTHORITY=$HOME/.Xauthority xset -q >/dev/null 2>&1 && exit 0
    sleep 2
done
exit 0
EOL
    wait_ok=$?

    if [ -f "$gui_conf" ]; then
        echo "-> gui.conf가 이미 있어 그대로 둡니다."
    elif [ "$wait_ok" != 0 ]; then
        # ExecStartPre가 없는 파일을 가리키면 서비스가 켜지지 않습니다.
        echo "⚠️ wait_x.sh가 없어 gui.conf를 넣지 않았습니다(부팅 직후 화면보다 앱이 먼저 켜지면 화면 없이 돕니다)."
    # graphical.target과의 순서 의존성 없이 다음 시작부터 화면을 기다립니다.
    elif write_root_file "$gui_conf" 0644 << EOL
[Service]
ExecStartPre=/bin/bash $USER_HOME/wait_x.sh
TimeoutStartSec=180
EOL
    then
        UNITS_CHANGED=1
        echo "-> gui.conf를 넣었습니다(시작 전에 화면을 기다림, 다음 시작부터 적용)."
    fi
}

write_app_unit() {
    write_unit "$AI_SERVICE_NAME" << EOL
[Unit]
Description=HJIT AI CCTV event detection (multi_event_hjit.py)
Requires=dxrt.service
After=network-online.target dxrt.service
Wants=network-online.target
ConditionPathExists=$TARGET_SCRIPT
ConditionPathExists=$CAM_CSV_FILE
ConditionPathExists=$CAM_CONFIG_FILE

[Service]
Type=simple
User=$ACTUAL_USER
WorkingDirectory=$PROJECT_DIR
Environment=PYTHONUNBUFFERED=1 LANG=ko_KR.UTF-8
# NPU·랜카드가 자리 잡을 때까지 잠깐 기다립니다.
ExecStartPre=/bin/sleep 15
ExecStart=/bin/bash -c 'yes "" | exec /usr/bin/python3 -u $TARGET_SCRIPT'
Restart=always
RestartSec=15
TimeoutStopSec=30
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOL
}

# 서비스 파일을 다 쓴 뒤: daemon-reload 한 번, 켜기(enable), 바뀐 것만 다시 시작.
start_services() {
    step "9. 서비스 켜기"
    if [ "$UNITS_CHANGED" = 1 ]; then
        sudo systemctl daemon-reload
    fi
    local old
    for old in $OLD_REMOVED; do sudo systemctl reset-failed "$old" 2>/dev/null || true; done
    sudo systemctl enable "$NIC_STABILITY_SERVICE_NAME" "$POWER_LIMIT_SERVICE_NAME" > /dev/null 2>&1
    if [ "$NIC_CHANGED" = 1 ]; then sudo systemctl start "$NIC_STABILITY_SERVICE_NAME"; echo "-> 랜카드 설정을 적용했습니다."; fi
    if [ "$POWER_CHANGED" = 1 ]; then sudo systemctl start "$POWER_LIMIT_SERVICE_NAME"; fi
    if [ -r /sys/class/powercap/intel-rapl-mmio:0/constraint_1_power_limit_uw ]; then
        echo "-> CPU 단기 전력 한도(MMIO PL2): $(( $(cat /sys/class/powercap/intel-rapl-mmio:0/constraint_1_power_limit_uw) / 1000000 ))W"
    fi

    sudo systemctl enable "$AI_SERVICE_NAME" > /dev/null 2>&1
    if pgrep -u "$ACTUAL_USER" -f "python3? .*multi_event_hjit\.py" > /dev/null && ! systemctl is-active --quiet "$AI_SERVICE_NAME"; then
        # 직접 실행한 프로그램이 돌고 있으면 지금은 켜지 않습니다(같이 돌면 NPU 메모리가 넘칩니다). 다음 부팅부터 자동 실행.
        echo "⚠️ 직접 실행한 multi_event_hjit.py가 돌고 있어 서비스는 지금 켜지 않았습니다(다음 부팅부터 자동 실행)."
        echo "   바로 서비스로 바꾸려면 직접 실행한 프로그램을 끈 뒤: sudo systemctl start $AI_SERVICE_NAME"
    elif [ ! -f "$CAM_CONFIG_FILE" ]; then
        echo "⚠️ cameras.json이 없어 서비스가 시작하지 않습니다. 먼저 화면으로 직접 실행해 카메라 설정 마법사를 마치세요:"
        echo "   cd $PROJECT_DIR && python3 multi_event_hjit.py --gui"
        echo "   마법사가 끝나면 프로그램을 끄고: sudo systemctl start $AI_SERVICE_NAME"
    elif [ "$APP_CHANGED" = 1 ] || ! systemctl is-active --quiet "$AI_SERVICE_NAME"; then
        sudo systemctl restart "$AI_SERVICE_NAME"
        echo "-> $AI_SERVICE_NAME 을 켰습니다(부팅 때마다 자동 실행)."
    else
        echo "-> $AI_SERVICE_NAME 이 이미 돌고 있고 서비스 파일을 새로 쓰지 않아 다시 시작하지 않습니다."
        echo "   코드를 바꿨으면 앱만 다시 켜세요: sudo systemctl restart $AI_SERVICE_NAME"
    fi
    echo "   상태: systemctl status $AI_SERVICE_NAME   출력: journalctl -u $AI_SERVICE_NAME -f"
    echo "   손으로(--gui) 직접 실행할 때는 먼저 멈추세요: sudo systemctl stop $AI_SERVICE_NAME"

    sudo systemctl enable --now ssh > /dev/null 2>&1 || true
}

main() {
    if [ "${1:-}" = "--config-only" ]; then
        step "관제 설정만 다시 합니다 (크레인 ID, cameras.csv → cctv 번호)"
        ensure_system_config || exit 1
        configure_receiver
        exit $?
    fi
    if [ ! -f "$TARGET_SCRIPT" ]; then
        echo "❌ [설치 중단] 이 폴더에 'multi_event_hjit.py' 파일이 없습니다: $PROJECT_DIR"
        exit 1
    fi
    echo "====================================================="
    echo " 항만 AI CCTV 단말 설치 (multi_event_hjit.py)"
    echo "====================================================="
    step_packages
    step_network
    step_npu_runtime
    step_npu_firmware
    step_config
    step_models
    write_support_services
    write_app_service
    start_services
    echo "====================================================="
    echo " 🎉 설치 완료"
    echo " ※ AI 추론이 정상 동작하지 않으면 PC를 한 번 껐다 켜 주세요(Cold Boot 권장)."
    echo " ※ PCIe 절전 끄기(pcie_aspm=off)와 render/video 그룹은 재부팅 후 적용됩니다."
    echo " ※ 카메라(cameras.csv)를 바꾸면 'bash install_hjit.sh --config-only'로 cctv 번호를 다시 맞추세요."
    echo "====================================================="
}

# source install_hjit.sh 로 불러오면 함수만 정의합니다(시험용).
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
    main "$@"
fi
