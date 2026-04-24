# ============================================================
# PUBG(스팀 PC) 일반(TPP) 솔로/듀오/스쿼드 결과 자동 추적 -> Discord Webhook 업로드
# - PUBG API: playerName -> playerId(account.*) -> match -> participant stats
# - Discord: 예쁜 임베드 (치킨/순위/킬/딜량/생존/모드/맵/시간)
# - 상태 저장: state.json (player_id_cache, last_match, last_seen_at)
# ============================================================

import os
import json
import time
import requests
from dotenv import load_dotenv
from datetime import datetime
from zoneinfo import ZoneInfo

# ----------------------------
# 기본 설정
# ----------------------------
KST = ZoneInfo("Asia/Seoul")
load_dotenv()

PUBG_API_KEY = os.getenv("PUBG_API_KEY", "").strip()
WEBHOOK_URL = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "1800"))
SHARD = os.getenv("SHARD", "steam").strip()  # ✅ Steam(PC)

PLAYERS_FILE = "players.json"
STATE_FILE = "state.json"

BASE_URL = "https://api.pubg.com"
HEADERS = {
    "Authorization": f"Bearer {PUBG_API_KEY}",
    "Accept": "application/vnd.api+json",
}

# ✅ “일반 + 3인칭(TPP) + 솔/듀/스쿼드”만 추적
TRACK_GAME_MODES = {"solo", "duo", "squad"}  # TPP
# FPP는 {"solo-fpp","duo-fpp","squad-fpp"}

# ✅ 레이트리밋 보호용 (PUBG 기본 분당 10회라 빡빡함)
#    - 호출 사이에 최소 딜레이를 줘서 429 위험을 줄임
MIN_API_GAP_SEC = 0.35


MAP_NAME_MAP = {
    "Baltic_Main": "에란겔",
    "erangel_main": "에란겔",
    "desert_main": "미라마",
    "savage_main": "사녹",
    "dihorotok_main": "비켄디",
    "Tiger_Main": "태이고",
    "heaven_main": "파라모",
    "kiki_main": "데스턴",
    "neon_main": "론도",
}

def pretty_map_name(raw_name: str) -> str:
    return MAP_NAME_MAP.get(raw_name, raw_name)



# ----------------------------
# 파일 유틸
# ----------------------------
def load_json(path: str, default):
    """✅ JSON 로드(없으면 default)"""
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def save_json(path: str, data):
    """✅ JSON 저장"""
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


# ----------------------------
# HTTP 유틸 (429 대응)
# ----------------------------
def http_get(url: str, params=None, max_retry=3, timeout=10):
    """✅ GET 요청(429 레이트리밋 기본 대응)"""
    for _ in range(max_retry):
        r = requests.get(url, headers=HEADERS, params=params, timeout=timeout)

        if r.status_code == 200:
            time.sleep(MIN_API_GAP_SEC)
            return r.json()

        if r.status_code == 429:
            # PUBG는 헤더에 재시도 힌트가 있을 수 있어 보수적으로 대기
            retry_after = float(r.headers.get("Retry-After", "5"))
            time.sleep(retry_after)
            continue

        raise RuntimeError(f"GET 실패: {r.status_code} / {r.text}")

    raise RuntimeError("GET이 재시도 후에도 실패했습니다.")


def http_post_webhook(payload: dict, max_retry=3, timeout=10):
    """✅ Discord Webhook 전송(429 retry_after 대응)"""
    for _ in range(max_retry):
        r = requests.post(WEBHOOK_URL, json=payload, timeout=timeout)

        if r.status_code in (200, 204):
            return

        if r.status_code == 429:
            try:
                retry_after = float(r.json().get("retry_after", 1.5))
            except Exception:
                retry_after = 1.5
            time.sleep(retry_after)
            continue

        raise RuntimeError(f"Webhook 실패: {r.status_code} / {r.text}")

    raise RuntimeError("Webhook이 재시도 후에도 실패했습니다.")


# ----------------------------
# 시간/표기 유틸
# ----------------------------
def kst_from_iso(iso_str: str | None) -> datetime | None:
    """✅ PUBG createdAt(ISO) -> KST datetime"""
    if not iso_str:
        return None
    # 예: "2026-02-12T03:12:34Z"
    dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    return dt.astimezone(KST)


def fmt_kst(dt: datetime | None) -> str:
    """✅ datetime -> 'YYYY-MM-DD HH:MM'"""
    if not dt:
        return "-"
    return dt.strftime("%Y-%m-%d %H:%M")


def fmt_duration(seconds: int | None) -> str:
    """✅ seconds -> 'MM분 SS초'"""
    if not seconds:
        return "-"
    mm = seconds // 60
    ss = seconds % 60
    return f"{mm}분 {ss:02d}초"


def pretty_mode(game_mode: str) -> str:
    """✅ gameMode 문자열을 보기 좋은 텍스트로 변환"""
    if game_mode == "solo":
        return "일반 · 솔로(TPP)"
    if game_mode == "duo":
        return "일반 · 듀오(TPP)"
    if game_mode == "squad":
        return "일반 · 스쿼드(TPP)"
    return game_mode


# ----------------------------
# PUBG API
# ----------------------------
def get_player_id_by_name(player_name: str) -> str | None:
    """
    ✅ playerName -> playerId(account.*)
    GET /shards/{shard}/players?filter[playerNames]={name}
    """
    url = f"{BASE_URL}/shards/{SHARD}/players"
    data = http_get(url, params={"filter[playerNames]": player_name})
    arr = data.get("data") or []
    if not arr:
        return None
    return arr[0].get("id")


def get_player(player_id: str) -> dict:
    """✅ player 상세 (matches 목록 포함)"""
    url = f"{BASE_URL}/shards/{SHARD}/players/{player_id}"
    return http_get(url)


def get_match(match_id: str) -> dict:
    """✅ match 상세"""
    url = f"{BASE_URL}/shards/{SHARD}/matches/{match_id}"
    return http_get(url)


def extract_recent_match_ids_from_player(player_obj: dict, limit: int = 10) -> list[str]:
    """
    ✅ player 응답에서 최근 matchId 목록 추출
    - data.relationships.matches.data: [{type:"match", id:"..."}]
    """
    rel = (((player_obj.get("data") or {}).get("relationships") or {}).get("matches") or {})
    items = rel.get("data") or []
    ids = []
    for it in items[:limit]:
        mid = it.get("id")
        if mid:
            ids.append(mid)
    return ids

def get_telemetry_url(match: dict) -> str | None:
    """✅ match 응답에서 telemetry URL 추출"""
    for obj in match.get("included") or []:
        if obj.get("type") == "asset":
            url = (obj.get("attributes") or {}).get("URL")
            if url:
                return url
    return None


def fetch_telemetry(url: str, timeout=15) -> list[dict]:
    """✅ telemetry JSON 다운로드 (크기가 클 수 있음)"""
    r = requests.get(url, timeout=timeout)
    r.raise_for_status()
    return r.json()


def extract_kill_weapons_from_telemetry(telemetry: list[dict], player_name: str) -> str | None:
    """
    ✅ 텔레메트리에서 '내가 킬 낸 무기' 집계
    - LogPlayerKill 이벤트의 killer + killerWeapon 사용
    """
    from collections import Counter

    cnt = Counter()
    p = player_name.lower()

    for e in telemetry:
        if e.get("_T") != "LogPlayerKill":
            continue

        killer = (e.get("killer") or {}).get("name") or ""
        if killer.lower() != p:
            continue

        w = e.get("killerWeapon") or ""
        if w:
            cnt[w] += 1

    if not cnt:
        return None

    # 상위 3개만 예쁘게
    top = cnt.most_common(3)
    return ", ".join([f"{name}×{c}" for name, c in top])

# ----------------------------
# Match 파싱
# ----------------------------
def parse_match_for_player(match: dict, player_name: str, want_weapons: bool = True) -> dict | None:
    """
    ✅ match JSON에서 해당 player_name 참가자 stats 추출
    - 조건: 일반 + TPP 솔/듀/스쿼드만
    - 커스텀 매치 제외(isCustomMatch)
    - (옵션) Telemetry로 킬 무기 요약
    """
    data = match.get("data") or {}
    attr = data.get("attributes") or {}

    if bool(attr.get("isCustomMatch")):
        return None

    game_mode = (attr.get("gameMode") or "").lower()
    if game_mode not in TRACK_GAME_MODES:
        return None

    created_at = kst_from_iso(attr.get("createdAt"))
    duration = int(attr.get("duration") or 0)
    map_name = attr.get("mapName") or "Unknown"

    included = match.get("included") or []

    # 1) participant에서 내 이름 찾기
    me = None
    for obj in included:
        if obj.get("type") != "participant":
            continue
        p_attr = obj.get("attributes") or {}
        stats = (p_attr.get("stats") or {})
        name = (stats.get("name") or "")
        if name.lower() == player_name.lower():
            me = stats
            break

    if not me:
        return None

    win_place = int(me.get("winPlace") or 0)
    kills = int(me.get("kills") or 0)
    assists = int(me.get("assists") or 0)
    damage = float(me.get("damageDealt") or 0.0)
    time_survived = float(me.get("timeSurvived") or 0.0)

    is_win = (win_place == 1)

    # ✅ Telemetry로 “킬 무기” 요약 (원할 때만)
    weapon_summary = None
    if want_weapons:
        try:
            t_url = get_telemetry_url(match)
            if t_url:
                tel = fetch_telemetry(t_url)
                weapon_summary = extract_kill_weapons_from_telemetry(tel, player_name)
        except Exception:
            # 텔레메트리 실패해도 메인 기능은 계속
            weapon_summary = None

    return {
        "player_name": player_name,
        "created_at_kst": created_at,
        "created_at_str": fmt_kst(created_at),
        "duration_str": fmt_duration(duration),
        "map_name": map_name,
        "map_str": pretty_map_name(map_name),  # ✅ 한글 맵명 미리 만들어둠
        "game_mode": game_mode,
        "mode_str": pretty_mode(game_mode),
        "win_place": win_place,
        "is_win": is_win,
        "kills": kills,
        "assists": assists,
        "damage": damage,
        "survival": fmt_duration(int(time_survived)),
        "weapon_summary": weapon_summary,       # ✅ 킬 무기 요약
    }



def build_embed(result: dict, match_id: str) -> dict:
    is_win = result["is_win"]
    badge = "🍗 치킨!" if is_win else "🪂 종료"
    color = 0x2ecc71 if is_win else 0xe67e22

    title = f"{result['player_name']} · {result['mode_str']}"
    summary = f"**{badge}** · **#{result['win_place']}** · **{result['kills']}킬** · **딜 {result['damage']:.0f}**"

    fields = [
        {"name": "🗓️ 게임 시각(KST)", "value": f"`{result['created_at_str']}`", "inline": True},
        {"name": "⏱️ 게임 시간", "value": f"`{result['duration_str']}`", "inline": True},
        {"name": "🗺️ 맵", "value": f"`{result['map_str']}`", "inline": True},
        {"name": "🎯 킬 / 어시", "value": f"`{result['kills']} / {result['assists']}`", "inline": True},
        {"name": "💥 딜량", "value": f"`{result['damage']:.0f}`", "inline": True},
        {"name": "🕒 생존", "value": f"`{result['survival']}`", "inline": True},
    ]

    # ✅ 무기 요약(킬 무기) 있으면 표시
    if result.get("weapon_summary"):
        fields.append({"name": "🔫 킬 무기(상위)", "value": f"`{result['weapon_summary']}`", "inline": False})

    embed = {
        "title": title,
        "description": summary,
        "color": color,
        "fields": fields,
        "footer": {"text": f"match={match_id} · PUBG 자동 전적 로그"},
    }

    dt = result.get("created_at_kst")
    if dt:
        embed["timestamp"] = dt.isoformat()

    return embed


# ----------------------------
# 메인
# ----------------------------
def main():
    # ✅ 필수 환경변수 체크
    if not PUBG_API_KEY:
        raise RuntimeError("PUBG_API_KEY가 비어있습니다.")
    if not WEBHOOK_URL:
        raise RuntimeError("DISCORD_WEBHOOK_URL이 비어있습니다.")

    # ✅ 설정/상태 로드
    players_cfg = load_json(PLAYERS_FILE, {"players": []})
    state = load_json(STATE_FILE, {})

    player_id_cache = state.get("player_id_cache", {})  # name -> account.*
    last_match = state.get("last_match", {})            # name -> matchId

    MAX_GAMES_PER_POLL = int(os.getenv("MAX_GAMES_PER_POLL", "5"))

    print("✅ PUBG Tracker 시작")
    print(f"✅ shard={SHARD} / poll={POLL_SECONDS}s / modes={sorted(TRACK_GAME_MODES)} / max_games={MAX_GAMES_PER_POLL}")

    while True:
        try:
            for p in players_cfg.get("players", []):
                name = (p.get("name") or "").strip()
                if not name:
                    continue

                # 1) playerId 캐시 준비
                pid = player_id_cache.get(name)
                if not pid:
                    pid = get_player_id_by_name(name)
                    if not pid:
                        print(f"⚠️ 플레이어를 찾지 못함: {name}")
                        continue
                    player_id_cache[name] = pid

                # 2) player 조회 -> 최근 matchId 후보들
                player_obj = get_player(pid)
                match_ids = extract_recent_match_ids_from_player(player_obj, limit=20)

                if not match_ids:
                    continue

                # 3) 최근 match를 훑어서 "새 경기" 최대 5개 모으기
                new_embeds = []
                newest_uploaded_mid = None

                for mid in match_ids:
                    # ✅ 중복 업로드 방지: 마지막으로 올린 matchId에 도달하면 stop
                    if last_match.get(name) == mid:
                        break

                    m = get_match(mid)
                    parsed = parse_match_for_player(m, name, want_weapons=True)
                    if not parsed:
                        continue

                    # ✅ embed dict만 추가
                    new_embeds.append(build_embed(parsed, mid))

                    # 첫 번째로 잡힌 게 "가장 최신 경기"
                    if newest_uploaded_mid is None:
                        newest_uploaded_mid = mid

                    if len(new_embeds) >= MAX_GAMES_PER_POLL:
                        break

                if not new_embeds:
                    # 조건(일반 TPP 솔/듀/스쿼드, 커스텀 제외)에 맞는 새 경기가 없으면 패스
                    continue

                # 4) 디스코드 업로드 (한 번에 5개)
                payload = {
                    "username": "AI Lab PUBG Tracker",
                    # 보기 좋게 오래된 경기부터 쌓이게 역순
                    "embeds": new_embeds[::-1],
                }
                http_post_webhook(payload)

                # 5) 상태 저장 (가장 최신 matchId로 갱신)
                if newest_uploaded_mid:
                    last_match[name] = newest_uploaded_mid
                    state["player_id_cache"] = player_id_cache
                    state["last_match"] = last_match
                    state["last_seen_at"] = datetime.now(KST).isoformat()
                    save_json(STATE_FILE, state)

                # 6) 호출 간격 (사람 많을수록 중요)
                time.sleep(1.0)

        except Exception as e:
            print(f"⚠️ 루프 오류: {e}")

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
