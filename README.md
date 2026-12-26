# hjit

HJIT 항만 AI CCTV 단말기 프로그램입니다. 단말기(DeepX NPU 미니PC)가 카메라 영상을 받아 이벤트를 판정하고, 관제 서버로 사진·영상을 보내며 현장 IP 스피커로 경고 음성을 냅니다.

## 이벤트

| 이벤트 | 설정 이름 | 관제 번호 | 모델 | 음성 |
|---|---|---|---|---|
| 위험구역 사람 진입 | `yt_zone_person` | 10 QC_APRON_HDS | topdown | `01_hds_person_zone.wav` |
| YT 헤드압착 | `yt_head_crush` | 11 YT_HEAD_CRUSH | topdown | `02_yt_head_crush.wav` |
| Backreach | `backreach` | 12 BACKREACH_OBSTACLE | backreach | `05_qc_backreach.wav` |
| 과속 | `speeding` | 13 SPEED_VIOLATION | speeding + 레이더 | `06_speeding.wav` |

### 점수 기준(conf) 바꾸기

`system_config.json`의 두 곳에서 정합니다. 바꾼 뒤 프로그램을 다시 켜야 적용됩니다.

| 자리 | 하는 일 |
|---|---|
| `model_confidences.<모델>` | 모델이 찾은 상자 중 이 값 이상만 씁니다. 그 모델을 쓰는 모든 이벤트에 적용됩니다. |
| `event_config.<이벤트>.class_conf` | 위 기준을 지난 상자를 그 이벤트만 한 번 더 거릅니다. |

```json
"event_config": {
    "yt_zone_person":  { "class_conf": { "PERSON": 0.4 } },
    "apron_backreach": { "class_conf": { "PERSON": 0.5, "VEHICLE": 0.6 } },
    "backreach":       { "class_conf": { "person": 0.6 } }
}
```

- 적지 않은 클래스는 모델 기준 그대로입니다.
- 모델 기준보다 낮은 값은 효과가 없고, 시작 로그에 경고가 남습니다. 모델 기준을 먼저 낮춥니다.
- 클래스 이름은 그 이벤트가 쓰는 모델의 이름입니다: `speeding`은 `MAIN_V2`, 2·3번 카메라 `backreach`는 `BACKREACH`, 1번 카메라 이벤트들은 `TOPDOWN`.
- `yt_zone_person`에는 `PERSON`만 적습니다. YT·스프레더·컨테이너 값은 `yt_head_crush`에 적으면 두 YT 이벤트에 같이 적용됩니다.
- 시작 로그의 `[EVENT] CAM:… 점수 기준` 줄에서 적용된 값을 확인합니다.

## 파일

| 파일 | 하는 일 |
|---|---|
| `multi_event_hjit.py` | 단말기 프로그램 본체 |
| `install_hjit.sh` | 단말기 설치(NPU 드라이버, 패키지, 모델 받기, 자동 실행 서비스 등록) |
| `download.sh` | 모델 파일(`.dxnn`, `.onnx`) 받기 |
| `setup_remote.sh` | 원격 접속 설정(Tailscale, VNC, 자동 로그인) |
| `local_git.sh` | 인터넷이 없는 1~5호기에 코드·음성·모델 넣기(과속 단말기에서 실행) |
| `test_hjit.py` | 과속 판정 재현 시험 |
| `plate_dict.txt` | 번호판 글자 사전 |
| `sounds/` | 경고 음성 |

카메라 설정(`cameras.csv`, `cameras.json`), 시스템 설정(`system_config.json`), 모델 파일, 이벤트 기록(`CCTV_EVENT_ALERT/`)은 단말기마다 달라 저장소에 올리지 않습니다.

## 설치

```bash
git clone http://192.168.1.173/hudaters_lab1/hjit.git
cd hjit
bash install_hjit.sh
```

- 크레인 ID를 묻습니다. `CRANE_ID=1 bash install_hjit.sh`처럼 주면 묻지 않습니다.
- 카메라 주소는 `cameras.csv`에 한 줄에 하나씩 적습니다. 줄 순서가 관제의 cctv 번호(1, 2, 3...)입니다.
- 카메라를 바꾼 뒤에는 `bash install_hjit.sh --config-only`로 cctv 번호를 다시 맞춥니다.
- `cameras.json`이 없으면 자동 실행 서비스가 시작하지 않습니다. 먼저 화면으로 한 번 실행해 설정 마법사(이벤트 고르기, ROI 그리기)를 마칩니다.
- 재설치 시 이미 설치된 Python 패키지와 버전이 일치하는 NPU 펌웨어는 건너뜁니다. NumPy는 1.26.4로 맞춥니다.
- `bash download.sh`는 중단된 모델 다운로드를 이어 받습니다. SHA-256을 확인한 뒤 기존 모델을 날짜별로 백업하고 교체합니다. 끝날 때 설정에 지정된 모델이 없으면 경고합니다.
- 인천의 TOPDOWN 모델은 `topdown_hjit.dxnn`(15클래스)입니다. `topdown.dxnn`은 평택 모델이라 인천에서 쓰지 않습니다. 예전에 만든 `system_config.json`에는 `models.TOPDOWN`이 `topdown.dxnn`으로 남아 있으니 `topdown_hjit.dxnn`으로 바꿉니다. 클래스 수는 시작 로그의 `[MODEL] topdown 클래스`에 나옵니다. 13클래스로 교체할 때 기존 `model_confidences.TOPDOWN`에 `GRAB_SPREADER_20FT`, `GRAB_SPREADER_40FT`, `GRAB_SPREADER_TWIN`이 없으면 `SPREADER`와 같은 점수로 추가합니다. `FLOOR_CONE_GROUP`은 제외합니다.

## 인터넷이 없는 1~5호기에 넣기

1~5호기 단말기는 인터넷이 없어 `git clone`이 되지 않습니다. 인터넷이 되는 과속 단말기가 GitLab에서 받아 현장망으로 넘겨줍니다.

과속 단말기의 `~/hjit`에서 실행합니다. 다른 폴더는 만들지 않습니다.

```bash
cd ~/hjit
bash local_git.sh              # 1~5호기 전부(연결되지 않는 호기는 건너뜀)
bash local_git.sh 1 2          # 1·2호기에만
bash local_git.sh --code-only  # 모델은 빼고 코드와 음성만
```

- 코드는 GitLab의 최신 `main`을 보냅니다. 과속 단말기에서 먼저 `git pull`하지 않아도 되고, 과속 프로그램의 코드도 바뀌지 않습니다. 코드만 고쳤을 때도 똑같이 실행합니다.
- 모델은 `download.sh`로 과속 단말기의 `~/hjit`에 받아서 보냅니다. 내용이 다른 모델은 옛 파일을 `_bak_<날짜>`로 남기고 바꾸므로, 과속 프로그램도 다음에 켤 때 새 모델을 씁니다. 이미 같은 모델은 다시 보내지 않습니다.
- 단말기에서 고친 코드가 있으면 덮지 않고 멈춥니다. 설정과 이벤트 기록은 그대로 남습니다.
- 프로그램을 다시 켜지는 않습니다. 새 코드는 단말기에서 프로그램을 다시 켜야 적용됩니다.
- NPU 드라이버와 우분투·파이썬 패키지는 넣지 않고, 빠진 것이 있으면 이름을 알려줍니다.

## 실행

부팅 시 `port_cctv_ai.service`가 화면 준비를 최대 90초 기다립니다. 새 설정의 `gui.display` 기본값은 `:0`입니다. 연결할 화면이 없으면 화면 없이 실행합니다. 기존 `system_config.json`에서 이 값이 빈 문자열이면 화면 없이 실행하므로, 자동으로 Monitor 창을 띄우려면 `":0"`으로 바꿉니다.

```bash
systemctl status port_cctv_ai        # 상태
journalctl -u port_cctv_ai -f        # 화면 출력
sudo systemctl restart port_cctv_ai  # 다시 켜기
```

화면으로 직접 실행할 때는 서비스를 먼저 멈춥니다(같이 돌면 NPU 메모리가 넘칩니다).

```bash
sudo systemctl stop port_cctv_ai
python3 multi_event_hjit.py --gui
```

로그와 이벤트 사진·영상은 `CCTV_EVENT_ALERT/`에 남습니다.

## 현장 스피커

`cameras.json`의 카메라마다 적습니다. 고치면 프로그램을 다시 켜지 않아도 반영됩니다.

| 키 | 뜻 |
|---|---|
| `speaker_enable` | `true`일 때만 방송 |
| `ip_speaker` | 스피커 주소 |
| `sound` | 음성 파일 이름(`sounds/` 안) |
| `sound_by_event` | 이벤트마다 다른 음성을 쓸 때 `{"이벤트": "파일"}` |

`sounds/`에 든 음성:

| 파일 | 문장 |
|---|---|
| `01_hds_person_zone.wav` | 작업 차선에 진입하였습니다. 다른 차선으로 이동해주세요. |
| `02_yt_head_crush.wav` | 야드트럭이 헤드압착될 위험이 발생하였습니다. 주의 해주세요. |
| `03_cone_departure.wav` | 콘 장착이 해지되지 않았습니다. 다시한번 확인해주세요. |
| `04_seaside_fall.wav` | 해안 추락위험이 감지되었습니다. 안전구역으로 이동해주세요. |
| `05_qc_backreach.wav` | 해치커버 압착 위험이 감지되었습니다. 위험 구역을 벗어나주세요. |
| `06_speeding.wav` | 과속이 감지되었습니다. |
| `07_no_safety_gear.wav` | 안전장구 미착용을 감지했습니다. 안전장구를 착용해 주세요. |
| `08_early_depart.wav` | 정지! 정지! 컨테이너 작업이 끝나지 않았습니다. 차량을 멈추십시오. |

## 과속 재현 시험

단말기에 저장된 과속 이벤트 폴더(영상 `clip.ts`와 레이더 기록 `radar.jsonl`)를 `test_videos/`에 넣고 실행하면, 같은 입력을 프로그램에 다시 넣어 판정이 같은지 봅니다. 관제로는 보내지 않고 스피커도 끕니다.

```bash
python3 test_hjit.py
```

결과는 `test_results/<이벤트>/summary.txt`에 생깁니다. 단말기에서 돌릴 때는 실행 중인 프로그램을 먼저 끕니다.
