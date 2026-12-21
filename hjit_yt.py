"""YT 양하 감시 기본값, 차선과 위험구역 계산, 정차 차량과 고정 물체의 상태."""

import copy
import logging
import math
from dataclasses import dataclass

import cv2
import numpy as np

logger = logging.getLogger("CCTV_SYSTEM")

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
    # 영상 크레인 상태의 HDS 위험구역 폭(사람 진입 설정): 작업 차선(YT가 선 차선) 전체 + 좌우로 이 차선 수만큼(12/09 사용자: 작업 차선과
    # 좌우 차선 절반씩). 차선 폭은 vision_map 차선의 lane_px(녹화에서 옆 차선 YT 간격으로 잼, 착지 높이 px). lane_px가 없으면
    # danger_zone_width_ratio(40ft 길이 비율)를 씁니다. 바닥 흰 점선은 차선이 아니라 약 2.5m 눈금입니다(12/05).
    "hds_side_lanes": 0.5,
    # 격자 구역(12/09 사용자 설계·판독, YTGridZones): 카메라별 바닥 흰 점선 10칸을 grid_col_split개씩 나눈 열 × 화면 20행.
    # vision_map과 같이 있어야 씀. vision_grid에는 실제 흰 점선 11줄만 적음(나눈 선은 코드가 칸 가운데에 그음).
    # {"ref_w", "ref_h", "rows", "flip", "offset_px", "bounds": [{"x", "slope"} × 11]}(x = x + slope × (y − ref_h/2), 왼쪽부터)
    "vision_grid": None,
    "grid_col_split": 2,         # 흰 점선 칸 하나를 몇 열로 나눌지(12/10 사용자 "20×20": 2 → 20열 반 칸, 1이면 예전 10열)
    # 옆 위험구역: 작업 칸 열 ± 이 열·행 ± 이 행. 12/10 18시 사용자 "위험구역이랑 착지 지역을 따로 가져가지 말자" → 0(HDS 구역 = 작업 칸,
    # 화면도 한 구역). 그 전에는 1열(반 칸)·2행
    "grid_side_cols": 0,
    # 영상 방식 HDS 작업 칸 열 = 실제 작업 차선(점선 한 칸 = 2열, _ground_lane: 높이로 밀리지 않는 쪽 착지 상자 끝이 든 차선) ± 이 열
    # (12/10 21:42 사용자, 236 관제 사진 "작업 차선의 좌우로 1칸씩으로 하면 될텐데 우측으로만 2칸을 만들더라고"). 전에는 착지 컨테이너
    # 상자가 걸친 열이라 비스듬히 보는 카메라에서 높은 쪽(236 오른쪽)으로 2열 밀렸음. None이면 예전(착지 상자 열). PLC 방식(226)은 그대로
    "grid_work_lane_pad_cols": 1,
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
    # 격자 구역(작업+옆 위험구역·운전자 하차·차 진행 차로)은 사람 상자 전체가 들어와야 안으로 봄(12/10 사용자 "사람 객체가
    # 다 들어왔을 때", 이어서 "전부 완전 진입"). False면 예전처럼 조금만 겹쳐도 안. 격자가 아닌 구역(PLC·스프레더 방식)은 늘 조금만 겹쳐도 안.
    "grid_person_full_inside": True,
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
    # 작업 차선 ROI(초록, 카메라 roi_poly_norm)가 있으면 그 안에 중심이 있는 YT만 감시합니다. 없으면 화면 전체입니다.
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

    def check_drop(self, drop, t, cfg):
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
                if ioa >= need:
                    hit = {"reason": "head_under_load", "box": list(box), "ioa": round(ioa, 3), "source": source}
            elif _yt_intersection(self.chassis_box, F) > 0:
                # shortcut: 세로 차선(226)만 봅니다(F와 같음). 가로 차선 카메라에 쓰려면 x 끝으로 바꿉니다.
                # head_end(plc_drop): 헤드가 붙는 샤시 끝만 봄("top" 화면 위, "bottom" 아래, 없으면 양쪽). 226은 헤드가 늘 위쪽이라
                # "top"(11/29 재생 746/746). 양쪽을 보면 40ft 샤시 뒤에 내린 20ft가 샤시 뒤쪽을 가려 샤시가 짧게 잡힐 때 뒤 끝으로
                # 오알람(11/29 02:45). 반대 방향 YT가 나오면 다시 봄(사용자 11/29).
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
