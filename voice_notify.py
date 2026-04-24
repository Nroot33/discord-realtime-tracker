import os
import requests
import discord
from dotenv import load_dotenv
from datetime import datetime
from zoneinfo import ZoneInfo  # ✅ Python 3.9+

load_dotenv()

BOT_TOKEN = os.getenv("DISCORD_BOT_TOKEN")
WEBHOOK_URL = os.getenv("DISCORD_WEBHOOK_URL")

# ✅ 쉼표로 구분된 채널 ID 3개(또는 그 이상) 지원
_raw_ids = os.getenv("WATCH_VOICE_CHANNEL_IDS", "").strip()
WATCH_IDS = set()
if _raw_ids:
    for x in _raw_ids.split(","):
        x = x.strip()
        if x.isdigit():
            WATCH_IDS.add(int(x))

KST = ZoneInfo("Asia/Seoul")

intents = discord.Intents.default()
intents.voice_states = True
intents.guilds = True

# ✅ [추가] 서버(길드) 입장/퇴장 감지에 필요
intents.members = True

client = discord.Client(intents=intents)


def now_kst_hhmm() -> str:
    """✅ 현재시간(KST) HH:MM 반환"""
    return datetime.now(KST).strftime("%H:%M")


def send_webhook_message(text: str):
    """✅ 웹훅으로 채팅 채널에 메시지 보내기"""
    if not WEBHOOK_URL:
        print("⚠️ WEBHOOK_URL이 없습니다.")
        return

    payload = {
        "username": "AI Lab Voice Notifier",
        "content": text,
    }
    r = requests.post(WEBHOOK_URL, json=payload, timeout=10)
    if r.status_code not in (200, 204):
        print(f"❌ 웹훅 전송 실패: {r.status_code} / {r.text}")


def ch_name(ch: discord.VoiceChannel | None) -> str:
    """채널 객체를 보기 좋은 이름으로 변환"""
    return ch.name if ch else "(없음)"


@client.event
async def on_ready():
    print(f"✅ 로그인됨: {client.user}")
    print(f"🎯 감시 채널 개수: {len(WATCH_IDS)} / IDs={sorted(WATCH_IDS)}")
    print(f"🔗 WEBHOOK 설정됨? {bool(WEBHOOK_URL)}")
    print("ℹ️ 서버 입장/퇴장 감지가 안 되면, 디스코드 개발자 포털에서 'SERVER MEMBERS INTENT'를 켜야 합니다.")


# ✅ [추가] 서버(길드) 입장 감지
@client.event
async def on_member_join(member: discord.Member):
    t = now_kst_hhmm()
    user = member.display_name
    guild = member.guild.name
    send_webhook_message(f"🕒 {t} | ✅ **{user}** 님이 **{guild}** 서버에 입장했어요!")


# ✅ [추가] 서버(길드) 퇴장 감지 (탈퇴/킥/밴 모두 포함될 수 있음)
@client.event
async def on_member_remove(member: discord.Member):
    t = now_kst_hhmm()
    user = member.display_name
    guild = member.guild.name
    send_webhook_message(f"🕒 {t} | ❌ **{user}** 님이 **{guild}** 서버에서 나갔어요.")


@client.event
async def on_voice_state_update(member, before, after):
    """
    ✅ 누군가 음성채널 입장/퇴장/이동 시 호출
    - before.channel / after.channel 로 판단
    """

    before_ch = before.channel
    after_ch = after.channel

    # ✅ 같은 채널 내 상태변화(마이크/헤드셋/서버 mute 등)면 무시
    if before_ch == after_ch:
        return

    t = now_kst_hhmm()
    user = member.display_name

    before_id = before_ch.id if before_ch else None
    after_id = after_ch.id if after_ch else None

    # 1) 입장: None -> 어떤 채널
    if before_ch is None and after_ch is not None:
        if after_id in WATCH_IDS:
            send_webhook_message(f"{t} | 🔊 **{user}** 입장 → **{ch_name(after_ch)}**")
        return

    # 2) 퇴장: 어떤 채널 -> None
    if before_ch is not None and after_ch is None:
        if before_id in WATCH_IDS:
            send_webhook_message(f"{t} | 👋 **{user}** 퇴장 ← **{ch_name(before_ch)}**")
        return

    # 3) 이동: 채널A -> 채널B
    if before_ch is not None and after_ch is not None:
        # 감시 대상에 걸리는 경우만 알림 (A 또는 B가 감시 대상이면)
        if (before_id in WATCH_IDS) or (after_id in WATCH_IDS):
            send_webhook_message(
                f"{t}| **{user}** 이동:  **{ch_name(before_ch)}**   →   **{ch_name(after_ch)}**"
            )
        return


client.run(BOT_TOKEN)
