from __future__ import annotations

import os
import json
import time
import logging
import tempfile
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Any, Dict, Optional, List, Set, Tuple

import requests
from dotenv import load_dotenv


# ============================================================
# ✅ 설정/상수
# ============================================================

KST = ZoneInfo("Asia/Seoul")

ACCOUNT_HOST = "https://asia.api.riotgames.com"
DDRAGON_VERSIONS_URL = "https://ddragon.leagueoflegends.com/api/versions.json"

PLAYERS_FILE = "players.json"
STATE_FILE = "state.json"

TRACK_QUEUES: Dict[str, int] = {
    "칼바람": 450,
    "랭크대전": 420,
    "빠른대전": 490,
}

# ✅ 사용자별/큐별 matchId를 여러 개 가져올 개수 (너무 크면 레이트리밋 위험)
FETCH_PER_QUEUE = 5

# ✅ 타임라인으로 올릴 최대 개수
POST_LIMIT = 10


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("lol-tracker")


# ============================================================
# ✅ 데이터 구조
# ============================================================

@dataclass(frozen=True)
class EnvConfig:
    riot_api_key: str
    webhook_url: str
    poll_seconds: int
    region_routing: str

    @property
    def match_host(self) -> str:
        return f"https://{self.region_routing}.api.riotgames.com"

    @property
    def riot_headers(self) -> Dict[str, str]:
        return {"X-Riot-Token": self.riot_api_key}


@dataclass
class TrackerState:
    puuid_cache: Dict[str, str]
    dd_version: Optional[str] = None

    # ✅ 이미 디스코드에 올린 matchId 저장(중복 방지)
    seen_matches: Set[str] = None

    @staticmethod
    def from_dict(d: Dict[str, Any]) -> "TrackerState":
        seen = d.get("seen_matches", []) or []
        return TrackerState(
            puuid_cache=d.get("puuid_cache", {}) or {},
            dd_version=d.get("dd_version"),
            seen_matches=set(seen),
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "puuid_cache": self.puuid_cache,
            "dd_version": self.dd_version,
            "seen_matches": sorted(self.seen_matches) if self.seen_matches else [],
        }


@dataclass(frozen=True)
class MatchResult:
    riot_name: str
    win: bool
    champion: str
    k: int
    d: int
    a: int
    kda_value: float
    queue_id: int
    queue_name: str
    game_time_str: str
    duration_str: str
    # ✅ 정렬용 timestamp (ms)
    end_ms: int
    timestamp_iso: Optional[str]


# ============================================================
# ✅ 파일 유틸 (안정 저장)
# ============================================================

def load_json(path: str, default: Any) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default
    except json.JSONDecodeError:
        log.warning("⚠️ JSON 파싱 실패(%s). default로 복구합니다.", path)
        return default


def save_json_atomic(path: str, data: Any) -> None:
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)

    fd, tmp_path = tempfile.mkstemp(prefix=".tmp_", suffix=".json", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, path)
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except Exception:
                pass


# ============================================================
# ✅ 시간 포맷
# ============================================================

def fmt_kst_mdhm(ms: Optional[int]) -> str:
    if not ms:
        return "-"
    dt = datetime.fromtimestamp(ms / 1000, tz=KST)
    return dt.strftime("%Y년 %m월 %d일 %H:%M")


def iso_kst(ms: Optional[int]) -> Optional[str]:
    if not ms:
        return None
    dt = datetime.fromtimestamp(ms / 1000, tz=KST)
    return dt.isoformat()


def fmt_duration(seconds: int) -> str:
    mm = seconds // 60
    ss = seconds % 60
    return f"{mm}분 {ss:02d}초"


# ============================================================
# ✅ HTTP 클라이언트
# ============================================================

class HttpClient:
    def __init__(self, timeout: int = 10, max_retry: int = 3):
        self.timeout = timeout
        self.max_retry = max_retry
        self.session = requests.Session()

    def get_json(self, url: str, *, headers: Optional[Dict[str, str]] = None, params: Optional[Dict[str, Any]] = None) -> Any:
        for attempt in range(1, self.max_retry + 1):
            r = self.session.get(url, headers=headers, params=params, timeout=self.timeout)

            if r.status_code == 200:
                return r.json()

            if r.status_code == 429:
                retry_after = float(r.headers.get("Retry-After", "1.5"))
                log.warning("⏳ 429 레이트리밋: %.2fs 대기 후 재시도(%d/%d)", retry_after, attempt, self.max_retry)
                time.sleep(retry_after)
                continue

            raise RuntimeError(f"GET 실패: {r.status_code} / {r.text}")

        raise RuntimeError(f"GET 재시도 초과: {url}")

    def post_json(self, url: str, *, payload: Dict[str, Any]) -> None:
        for attempt in range(1, self.max_retry + 1):
            r = self.session.post(url, json=payload, timeout=self.timeout)

            if r.status_code in (200, 204):
                return

            if r.status_code == 429:
                try:
                    retry_after = float(r.json().get("retry_after", 1.5))
                except Exception:
                    retry_after = 1.5
                log.warning("⏳ Discord 429: %.2fs 대기 후 재시도(%d/%d)", retry_after, attempt, self.max_retry)
                time.sleep(retry_after)
                continue

            raise RuntimeError(f"Webhook 실패: {r.status_code} / {r.text}")

        raise RuntimeError("Webhook 재시도 초과")


# ============================================================
# ✅ Riot API
# ============================================================

class RiotApi:
    def __init__(self, cfg: EnvConfig, http: HttpClient):
        self.cfg = cfg
        self.http = http

    def riot_id_to_puuid(self, riot_id: str) -> str:
        if "#" not in riot_id:
            raise ValueError(f"riot_id 형식이 아닙니다: {riot_id} (예: name#KR1)")
        game_name, tag_line = riot_id.split("#", 1)
        url = f"{ACCOUNT_HOST}/riot/account/v1/accounts/by-riot-id/{game_name}/{tag_line}"
        data = self.http.get_json(url, headers=self.cfg.riot_headers)
        return data["puuid"]

    def get_match(self, match_id: str) -> Dict[str, Any]:
        url = f"{self.cfg.match_host}/lol/match/v5/matches/{match_id}"
        return self.http.get_json(url, headers=self.cfg.riot_headers)

    def get_match_ids_by_queue(self, puuid: str, queue_id: int, count: int) -> List[str]:
        """✅ 특정 큐의 최근 matchId들을 여러 개 가져오기"""
        url = f"{self.cfg.match_host}/lol/match/v5/matches/by-puuid/{puuid}/ids"
        ids = self.http.get_json(
            url,
            headers=self.cfg.riot_headers,
            params={"start": 0, "count": count, "queue": queue_id},
        )
        return ids or []


# ============================================================
# ✅ Data Dragon
# ============================================================

class DataDragon:
    def __init__(self, http: HttpClient):
        self.http = http

    def get_latest_version(self) -> str:
        versions = self.http.get_json(DDRAGON_VERSIONS_URL)
        return versions[0]

    @staticmethod
    def champion_icon_url(dd_version: str, champion_key: str) -> str:
        return f"https://ddragon.leagueoflegends.com/cdn/{dd_version}/img/champion/{champion_key}.png"


# ============================================================
# ✅ 파싱 / 임베드
# ============================================================

def queue_id_to_name(queue_id: int) -> str:
    for name, qid in TRACK_QUEUES.items():
        if qid == queue_id:
            return name
    return f"queue {queue_id}"


def parse_result(match: Dict[str, Any], puuid: str) -> MatchResult:
    info = match.get("info", {})
    queue_id = int(info.get("queueId", -1))
    qname = queue_id_to_name(queue_id)

    participants = info.get("participants", [])
    me = next((p for p in participants if p.get("puuid") == puuid), None)
    if not me:
        raise RuntimeError("participants에서 대상 puuid를 찾지 못했습니다.")

    win = bool(me.get("win"))
    k = int(me.get("kills", 0))
    d = int(me.get("deaths", 0))
    a = int(me.get("assists", 0))

    champion = me.get("championName", "Unknown")
    riot_name = me.get("riotIdGameName") or me.get("summonerName") or "Unknown"

    duration_sec = int(info.get("gameDuration", 0))
    game_creation_ms = int(info.get("gameCreation") or 0)
    game_end_ms = int(info.get("gameEndTimestamp") or 0)

    # ✅ 정렬은 endTimestamp를 우선으로, 없으면 creation 사용
    end_ms = game_end_ms if game_end_ms > 0 else game_creation_ms

    kda_value = (k + a) / (d if d > 0 else 1)

    return MatchResult(
        riot_name=riot_name,
        win=win,
        champion=champion,
        k=k, d=d, a=a,
        kda_value=kda_value,
        queue_id=queue_id,
        queue_name=qname,
        game_time_str=fmt_kst_mdhm(game_creation_ms),
        duration_str=fmt_duration(duration_sec),
        end_ms=end_ms,
        timestamp_iso=iso_kst(game_end_ms) or iso_kst(game_creation_ms),
    )


def build_discord_payload(
    result: MatchResult,
    *,
    match_id: str,
    dd_version: str,
) -> Dict[str, Any]:
    is_win = result.win
    badge = "✅ 승리" if is_win else "❌ 패배"
    color = 0x2ecc71 if is_win else 0xe74c3c

    summary = f"**{badge}** · **{result.champion}** · **{result.k}/{result.d}/{result.a}** (KDA **{result.kda_value:.2f}**)"
    qid = result.queue_id

    embed: Dict[str, Any] = {
        "title": f"{result.riot_name} · {result.queue_name}",
        "description": summary,
        "color": color,
        "thumbnail": {"url": DataDragon.champion_icon_url(dd_version, result.champion)},
        "fields": [
            {"name": "🎮 모드", "value": f"`{result.queue_name}` (queueId `{qid}`)", "inline": False},
            {"name": "🗓️ 게임 시각", "value": f"`{result.game_time_str}`", "inline": True},
            {"name": "⏱️ 게임 시간", "value": f"`{result.duration_str}`", "inline": True},
            {"name": "🎯 K / D / A", "value": f"`{result.k} / {result.d} / {result.a}`", "inline": True},
            {"name": "🧠 KDA", "value": f"`{result.kda_value:.2f}`", "inline": True},
        ],
        "footer": {"text": f"matchId={match_id} · 타임라인 자동 전적 로그"},
    }

    if result.timestamp_iso:
        embed["timestamp"] = result.timestamp_iso

    return {
        "username": "AI Lab LoL Tracker",
        "embeds": [embed],
    }


# ============================================================
# ✅ 트래커 (타임라인 방식)
# ============================================================

class LolTracker:
    def __init__(self, cfg: EnvConfig):
        self.cfg = cfg
        self.http = HttpClient(timeout=10, max_retry=3)
        self.riot = RiotApi(cfg, self.http)
        self.dd = DataDragon(self.http)

        self.players_cfg = load_json(PLAYERS_FILE, {"players": []})
        self.state = TrackerState.from_dict(load_json(STATE_FILE, {}))

    def _save_state(self) -> None:
        save_json_atomic(STATE_FILE, self.state.to_dict())

    def ensure_dd_version(self) -> str:
        if self.state.dd_version:
            return self.state.dd_version
        v = self.dd.get_latest_version()
        self.state.dd_version = v
        self._save_state()
        return v

    def _get_riot_ids(self) -> List[str]:
        riot_ids: List[str] = []
        for p in (self.players_cfg.get("players", []) or []):
            rid = (p.get("riot_id") or "").strip()
            if rid:
                riot_ids.append(rid)
        return riot_ids

    def _get_or_fetch_puuid(self, riot_id: str) -> str:
        puuid = self.state.puuid_cache.get(riot_id)
        if puuid:
            return puuid
        puuid = self.riot.riot_id_to_puuid(riot_id)
        self.state.puuid_cache[riot_id] = puuid
        self._save_state()
        return puuid

    def collect_candidate_match_ids(self, riot_ids: List[str]) -> Set[Tuple[str, str]]:
        """
        ✅ (riot_id, match_id) 후보를 넉넉히 수집
        - 사용자/모드별로 최근 N개씩 가져와서 합집합
        """
        candidates: Set[Tuple[str, str]] = set()

        for riot_id in riot_ids:
            try:
                puuid = self._get_or_fetch_puuid(riot_id)
            except Exception as e:
                log.warning("⚠️ PUUID 조회 실패: %s / err=%s", riot_id, e)
                continue

            for _, queue_id in TRACK_QUEUES.items():
                try:
                    ids = self.riot.get_match_ids_by_queue(puuid, queue_id, FETCH_PER_QUEUE)
                    for mid in ids:
                        # ✅ 이미 업로드한 match는 상세 조회 전에도 제외 가능
                        if mid in self.state.seen_matches:
                            continue
                        candidates.add((puuid, mid))
                except Exception as e:
                    log.warning("⚠️ match ids 수집 실패: %s / queue=%s / err=%s", riot_id, queue_id, e)
                    continue

        return candidates

    def build_timeline_new_matches(self, candidates: Set[Tuple[str, str]]) -> List[Tuple[str, MatchResult]]:
        """
        ✅ 후보 match들을 상세 조회해서:
        - TRACK_QUEUES에 속하는지 필터
        - end_ms 기준 정렬 가능한 MatchResult 생성
        반환: (match_id, result) 리스트
        """
        timeline: List[Tuple[str, MatchResult]] = []

        for puuid, match_id in candidates:
            if match_id in self.state.seen_matches:
                continue

            try:
                match = self.riot.get_match(match_id)
                result = parse_result(match, puuid)

                # ✅ 우리가 원하는 큐만 통과
                if result.queue_id not in TRACK_QUEUES.values():
                    continue

                timeline.append((match_id, result))

                # ✅ 레이트리밋 완화(상세 조회 연속 타격 방지)
                time.sleep(0.2)

            except Exception as e:
                log.warning("⚠️ match 상세/파싱 실패: matchId=%s / err=%s", match_id, e)
                continue

        # ✅ 시간 오름차순(오래된 → 최신) 정렬 = 최신이 디스코드에서 아래로 감
        timeline.sort(key=lambda x: x[1].end_ms)
        return timeline

    def post_timeline(self, timeline: List[Tuple[str, MatchResult]], dd_version: str) -> int:
        """
        ✅ 타임라인을 오래된 것부터 업로드
        - 최대 POST_LIMIT개
        - 올린 matchId는 seen_matches에 저장
        """
        # ✅ 가장 최근 10개만 남기되, 업로드 순서는 오래된→최신 유지
        if len(timeline) > POST_LIMIT:
            timeline = timeline[-POST_LIMIT:]

        posted = 0
        for match_id, result in timeline:
            try:
                payload = build_discord_payload(result, match_id=match_id, dd_version=dd_version)
                self.http.post_json(self.cfg.webhook_url, payload=payload)

                # ✅ 중복 방지 기록
                self.state.seen_matches.add(match_id)
                posted += 1

                # ✅ 디스코드 연속 호출 완화
                time.sleep(0.8)

            except Exception as e:
                log.warning("⚠️ 업로드 실패: matchId=%s / err=%s", match_id, e)
                continue

        if posted > 0:
            self._save_state()
        return posted

    def run_forever(self) -> None:
        dd_version = self.ensure_dd_version()
        riot_ids = self._get_riot_ids()

        log.info("✅ 추적 인원: %d명", len(riot_ids))
        log.info("✅ 폴링: %ss / region=%s / queues=%s", self.cfg.poll_seconds, self.cfg.region_routing, list(TRACK_QUEUES.values()))
        log.info("✅ DataDragon 버전: %s", dd_version)

        while True:
            try:
                candidates = self.collect_candidate_match_ids(riot_ids)
                timeline = self.build_timeline_new_matches(candidates)
                posted = self.post_timeline(timeline, dd_version)

                if posted > 0:
                    log.info("📌 타임라인 업로드: %d개", posted)

            except Exception as e:
                log.error("⚠️ 루프 오류: %s", e)

            time.sleep(self.cfg.poll_seconds)


# ============================================================
# ✅ 엔트리포인트
# ============================================================

def load_env_config() -> EnvConfig:
    load_dotenv()

    riot_api_key = (os.getenv("RIOT_API_KEY") or "").strip()
    webhook_url = (os.getenv("DISCORD_WEBHOOK_URL") or "").strip()
    poll_seconds = int(os.getenv("POLL_SECONDS", "60"))
    region_routing = (os.getenv("REGION_ROUTING", "asia") or "asia").strip()

    if not riot_api_key:
        raise RuntimeError("RIOT_API_KEY가 비어있습니다.")
    if not webhook_url:
        raise RuntimeError("DISCORD_WEBHOOK_URL이 비어있습니다.")

    log.info("🔎 RIOT_API_KEY 앞 10글자: %s", riot_api_key[:10])
    log.info("🔎 RIOT_API_KEY 길이: %d", len(riot_api_key))

    return EnvConfig(
        riot_api_key=riot_api_key,
        webhook_url=webhook_url,
        poll_seconds=poll_seconds,
        region_routing=region_routing,
    )


def main() -> None:
    cfg = load_env_config()
    LolTracker(cfg).run_forever()


if __name__ == "__main__":
    main()