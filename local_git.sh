#!/bin/bash
# 인터넷이 없는 인천 1~5호기 단말기에 코드·음성·모델을 넣는 스크립트. 인터넷이 되는 과속 단말기에서 실행합니다.
#   bash local_git.sh                : GitLab의 최신 main과 모델을 받아 1~5호기의 ~/hjit에 넣습니다. 연결되지 않는 호기는 건너뜁니다.
#   bash local_git.sh 1 2            : 1호기와 2호기에만 넣습니다.
#   bash local_git.sh --code-only    : 모델은 빼고 코드와 음성만 넣습니다.
# 이미 같은 코드·모델은 다시 보내지 않으므로, 코드만 고쳤을 때도 똑같이 실행하면 됩니다.
# 과속 단말기의 ~/hjit 폴더 하나만 씁니다. 코드는 GitLab의 최신 main을 바로 보내므로, 과속 프로그램의 코드는 바뀌지 않습니다.
# 모델은 download.sh로 이 폴더에 받아서 보냅니다(내용이 다른 모델은 옛 파일을 _bak_으로 남기고 바꿈).
# 단말기의 설정(cameras.json 등)과 이벤트 기록은 저장소에 없는 파일이라 그대로 남습니다.
# 단말기에서 고친 코드가 있으면 덮지 않고 멈춥니다. 프로그램을 다시 켜지도 않습니다.
# 라이브러리(파이썬 패키지, NPU 드라이버)는 넣지 않고, 빠진 것이 있으면 이름을 알려줍니다.
# 단말기마다 비밀번호를 한 번 묻습니다(SSH 키가 등록돼 있으면 묻지 않음).

set -u

GIT_URL="${HJIT_GIT_URL:-http://100.123.1.173/hudaters_lab1/hjit.git}"
# 이 파일이 있는 폴더(과속 단말기의 ~/hjit). 새 버전으로 다시 실행될 때는 HJIT_DIR로 넘겨받습니다.
PROJECT_DIR="${HJIT_DIR:-$( cd "$( dirname "${BASH_SOURCE[0]:-.}" )" && pwd )}"
CODE=""   # 보낼 커밋(GitLab의 최신 main)
DEVICE_USER="${HJIT_DEVICE_USER:-hudaters}"
TODAY=$(date +%Y%m%d)
DEVICES=()

usage() {
    sed -n '2,13s/^# \{0,1\}//p' "${BASH_SOURCE[0]}"
}

# 1호기 172.16.69.16, 2호기 172.16.69.26 ... 5호기 172.16.69.56
device_ip() {
    echo "172.16.69.${1}6"
}

# 단말기의 SSH 포트가 열려 있는지 봅니다(비밀번호를 묻지 않음). $1=호기
is_reachable() {
    timeout 5 bash -c "exec 3<>/dev/tcp/$(device_ip "$1")/22" 2> /dev/null
}

# GitLab의 최신 main을 가져옵니다. git 기록만 받고, 이 폴더의 코드 파일은 바꾸지 않습니다.
fetch_code() {
    echo "-> GitLab에서 최신 코드를 받습니다: $GIT_URL"
    if [ ! -e "$PROJECT_DIR/.git" ]; then
        echo "❌ $PROJECT_DIR 은 git으로 받은 폴더가 아닙니다. ~/hjit에서 실행하세요."
        return 1
    fi
    git -C "$PROJECT_DIR" fetch -q "$GIT_URL" main || return 1
    CODE=$(git -C "$PROJECT_DIR" rev-parse -q --verify FETCH_HEAD) || return 1
    echo "   $(git -C "$PROJECT_DIR" log -1 --format='%h %s' "$CODE")"
}

# 이 폴더의 local_git.sh가 GitLab 것과 다르면 GitLab 것으로 다시 실행합니다(옛 버전으로 보내지 않게).
run_latest_script() {
    local latest
    [ -z "${HJIT_DIR:-}" ] || return 0
    latest=$(git -C "$PROJECT_DIR" show "$CODE:local_git.sh") || return 0
    [ "$latest" != "$(cat "${BASH_SOURCE[0]}")" ] || return 0
    echo "   local_git.sh도 GitLab의 새 버전으로 실행합니다."
    HJIT_DIR="$PROJECT_DIR" exec bash -c "$latest" local_git.sh "$@"
}

# 단말기에 코드를 넣습니다. $1=접속 대상(사용자@주소)
send_code() {
    local target="$1"

    # 넣어도 되는 상태인지 먼저 봅니다. 폴더가 없으면 빈 저장소를 만듭니다.
    ssh "${SSH_OPTS[@]}" "$target" 'bash -s' << 'EOF' || return 1
dir="$HOME/hjit"
if ! command -v git > /dev/null 2>&1; then
    echo "   ❌ 단말기에 git이 없습니다."
    exit 1
fi
if [ -e "$dir/.git" ]; then
    branch=$(git -C "$dir" symbolic-ref -q --short HEAD || echo "브랜치 없음")
    if [ "$branch" != "main" ]; then
        echo "   ❌ ~/hjit가 main이 아니라 '$branch' 상태입니다. 바꾸지 않았습니다."
        exit 1
    fi
    changed=$(git -C "$dir" status --porcelain --untracked-files=no) || exit 1
    if [ -n "$changed" ]; then
        echo "   ❌ 단말기에서 고친 코드가 있어 덮지 않았습니다:"
        echo "$changed" | sed 's/^/      /'
        exit 1
    fi
elif [ -d "$dir" ] && [ -n "$(ls -A "$dir")" ]; then
    echo "   ❌ ~/hjit 폴더가 있는데 git 저장소가 아닙니다. 바꾸지 않았습니다."
    exit 1
else
    git init -q "$dir" && git -C "$dir" symbolic-ref HEAD refs/heads/main || exit 1
fi
EOF

    # 작업 중인 브랜치가 아니라 relay/main에 올린 뒤, 단말기에서 앞으로 감기만 합니다.
    GIT_SSH_COMMAND="ssh ${SSH_OPTS[*]}" git -C "$PROJECT_DIR" push -q "$target:hjit" \
        "+$CODE:refs/remotes/relay/main" || return 1

    ssh "${SSH_OPTS[@]}" "$target" 'bash -s' << 'EOF'
cd "$HOME/hjit" || exit 1
old=$(git rev-parse -q --verify --short HEAD || echo "없음")
if ! git merge -q --ff-only refs/remotes/relay/main; then
    echo "   ❌ 단말기의 코드가 GitLab과 갈라졌거나 같은 이름의 파일이 있어 바꾸지 않았습니다."
    exit 1
fi
if [ "$(git rev-parse HEAD)" != "$(git rev-parse refs/remotes/relay/main)" ]; then
    echo "   ❌ 단말기에 GitLab에 없는 커밋이 있습니다. 바꾸지 않았습니다."
    exit 1
fi
echo "   코드: $old → $(git log -1 --format='%h %s')"
EOF
}

# 단말기에 모델을 넣습니다. 같은 파일은 건너뛰고, 다르면 옛 파일을 <이름>_bak_<날짜>로 남깁니다.
send_models() {
    local target="$1" file name sha result failed=0
    for file in "$PROJECT_DIR"/*.dxnn "$PROJECT_DIR"/*.onnx; do
        [ -f "$file" ] || continue
        name=$(basename "$file")
        [[ "$name" == *_bak_* ]] && continue
        sha=$(sha256sum "$file" | cut -d' ' -f1)
        if ssh -n "${SSH_OPTS[@]}" "$target" "cd ~/hjit && echo '$sha  $name' | sha256sum -c --status 2> /dev/null"; then
            echo "   모델 $name: 이미 같은 파일이 있어 건너뜁니다."
            continue
        fi
        echo "   모델 $name: 보냅니다. ($(( $(stat -c %s "$file") / 1048576 ))MB)"
        # 임시 파일(.part)로 보내고 sha256이 맞을 때만 바꿉니다.
        result="cd ~/hjit && cat > '$name.part' && echo '$sha  $name.part' | sha256sum -c --status"
        result+=" && { [ ! -e '$name' ] || [ -e '${name%.*}_bak_$TODAY.${name##*.}' ]"
        result+=" || cp -p '$name' '${name%.*}_bak_$TODAY.${name##*.}'; } && mv -f '$name.part' '$name'"
        if ! ssh "${SSH_OPTS[@]}" "$target" "$result" < "$file"; then
            echo "   ❌ 모델 $name 보내기 실패. 기존 파일은 그대로입니다."
            failed=1
        fi
    done
    return $failed
}

# 단말기에 프로그램 실행에 필요한 것이 깔려 있는지 보고, 빠진 것을 알려줍니다(설치는 하지 않음).
check_libraries() {
    ssh "${SSH_OPTS[@]}" "$1" 'bash -s' << 'EOF'
missing=()
for mod in numpy cv2 requests pytz psutil PIL onnxruntime dx_engine; do
    python3 -c "import $mod" > /dev/null 2>&1 || missing+=("$mod")
done
for cmd in ffmpeg dxrt-cli; do
    command -v "$cmd" > /dev/null 2>&1 || missing+=("$cmd")
done
# GStreamer 예비 수신(FFmpeg가 안 될 때)에 필요합니다. 없으면 OpenCV로 넘어가 원본 저장·과속 전송이 안 됩니다.
python3 -c 'import gi; gi.require_version("Gst", "1.0"); from gi.repository import Gst' > /dev/null 2>&1 \
    || missing+=("gir1.2-gstreamer-1.0·gir1.2-gst-plugins-base-1.0(GStreamer 예비 수신)")
if [ ${#missing[@]} -gt 0 ]; then
    echo "   ⚠️ 빠진 라이브러리·프로그램: ${missing[*]} (따로 설치해야 합니다)"
else
    echo "   라이브러리: 필요한 것이 모두 있습니다."
fi
EOF
}

main() {
    local models=1 all=0 arg n target
    local ok=() failed=() skipped=()
    for arg in "$@"; do
        case "$arg" in
            --code-only) models=0 ;;
            -h|--help) usage; return 0 ;;
            [1-5]) DEVICES+=("$arg") ;;
            *) echo "❌ 알 수 없는 값: $arg (호기는 1~5)"; echo; usage; return 1 ;;
        esac
    done
    if [ ${#DEVICES[@]} -eq 0 ]; then
        DEVICES=(1 2 3 4 5)
        all=1
    fi

    fetch_code || { echo "❌ GitLab에서 코드를 받지 못했습니다. 단말기는 바꾸지 않았습니다."; return 1; }
    run_latest_script "$@"
    if [ $models -eq 1 ]; then
        bash "$PROJECT_DIR/download.sh" || { echo "❌ 모델을 받지 못했습니다. 단말기는 바꾸지 않았습니다. 코드만 넣으려면 --code-only를 붙이세요."; return 1; }
    fi

    # 한 번 연 SSH 연결을 같이 써서 비밀번호를 단말기마다 한 번만 묻습니다.
    SSH_DIR=$(mktemp -d) || return 1
    SSH_OPTS=(-o ConnectTimeout=10 -o ControlMaster=auto -o "ControlPath=$SSH_DIR/%C" -o ControlPersist=300)
    trap 'for n in "${DEVICES[@]}"; do ssh "${SSH_OPTS[@]}" -O exit "$DEVICE_USER@$(device_ip "$n")" 2> /dev/null; done; rm -rf "$SSH_DIR"' EXIT

    for n in "${DEVICES[@]}"; do
        target="$DEVICE_USER@$(device_ip "$n")"
        echo "-> ${n}호기($(device_ip "$n"))에 넣습니다."
        if ! is_reachable "$n"; then
            # 호기를 직접 적었으면 실패로, 전부 보낼 때는 건너뜀으로 봅니다(3~5호기처럼 아직 설치 안 된 단말기).
            if [ $all -eq 1 ]; then
                echo "   연결되지 않아 건너뜁니다."
                skipped+=("${n}호기")
            else
                echo "   ❌ 연결되지 않습니다. 전원과 네트워크를 확인하세요."
                failed+=("${n}호기")
            fi
            continue
        fi
        if send_code "$target" && { [ $models -eq 0 ] || send_models "$target"; }; then
            check_libraries "$target"
            ok+=("${n}호기")
        else
            echo "   ❌ ${n}호기에 다 넣지 못했습니다."
            failed+=("${n}호기")
        fi
    done

    echo "-----------------------------------------------------"
    [ ${#ok[@]} -gt 0 ] && echo " ✅ 완료: ${ok[*]} (프로그램을 다시 켜야 새 코드가 적용됩니다)"
    [ ${#skipped[@]} -gt 0 ] && echo " ⏭️ 연결 안 돼 건너뜀: ${skipped[*]}"
    if [ ${#failed[@]} -gt 0 ]; then
        echo " ❌ 실패: ${failed[*]}"
        return 1
    fi
    # 하나도 넣지 못했으면 실패입니다.
    [ ${#ok[@]} -gt 0 ]
}

# 실행 중에 이 파일이 새 버전으로 바뀌어도 문제없도록, 끝까지 읽은 뒤 시작합니다.
main "$@"
exit $?
