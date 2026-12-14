import os
import re
import asyncio
import logging
from datetime import datetime, timedelta, timezone, date
from zoneinfo import ZoneInfo

from aiohttp import web
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import UpdateOne
from telethon import TelegramClient, events, Button
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError, MessageNotModifiedError
from telethon.tl.functions.bots import SetBotCommandsRequest
from telethon.tl.functions.messages import GetScheduledHistoryRequest
from telethon.tl.types import BotCommand, BotCommandScopeDefault, Message

# ================= LOGGING =================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("HotLankaController")

# ================= ENVIRONMENT VARIABLES (ZERO HARDCODED SECRETS) =================
def get_env_required(key: str) -> str:
    val = os.environ.get(key, "").strip()
    if not val:
        raise RuntimeError(f"Missing required environment variable: {key}")
    return val

ADMIN_BOT_TOKEN = get_env_required("ADMIN_BOT_TOKEN")
ADMIN_ID = int(get_env_required("ADMIN_ID"))
STORAGE_CHANNEL_ID = int(get_env_required("STORAGE_CHANNEL_ID"))
API_ID = int(get_env_required("API_ID"))
API_HASH = get_env_required("API_HASH")
STRING_SESSION = get_env_required("STRING_SESSION")
MONGODB_URI = get_env_required("MONGODB_URI")

FILE_STORE_BOT = os.environ.get("FILE_STORE_BOT", "LankaFile_bot").strip().lstrip("@")
POST_BOT = os.environ.get("POST_BOT", "HotLanka_Bot").strip().lstrip("@")
PORT = int(os.environ.get("PORT", "10000"))

COLOMBO_TZ = ZoneInfo("Asia/Colombo")
DEFAULT_CAPTION_INIT = "🔥Hot Lanka Exclusive 🔥"
LOW_QUEUE_THRESHOLD = 20

# ================= GLOBAL REFERENCES (INITIALIZED INSIDE RUNNING LOOP) =================
mongo_client = None
db = None
queue_col = None
config_col = None
sched_log_col = None
user_client: TelegramClient | None = None
bot_client: TelegramClient | None = None

batch_lock = asyncio.Lock()
admin_input_state = {}      # {user_id: {"mode": ..., "panel_msg_id": ...}}
media_group_buffer = {}     # {grouped_id: {"photo": msg, "video": msg, "task": asyncio.Task}}

# ================= DATABASE INDEXES & HELPERS =================
async def ensure_db_indexes():
    """Creates compound and unique indexes on MongoDB collections for instant queries."""
    try:
        await queue_col.create_index("video_msg_id", unique=True, background=True)
        await queue_col.create_index(
            [("status", 1), ("priority_order", 1), ("video_msg_id", 1)],
            background=True
        )
        await sched_log_col.create_index("msg_id", unique=True, background=True)
        logger.info("MongoDB indexes verified.")
    except Exception as e:
        logger.warning(f"Index creation warning: {e}")

async def get_config() -> dict:
    cfg = await config_col.find_one({"_id": "main_config"})
    if not cfg:
        cfg = {
            "_id": "main_config",
            "active": True,
            "batch_size": 10,
            "schedule_time": "15:30",
            "default_caption": DEFAULT_CAPTION_INIT,
            "next_trigger_date": "",
            "last_low_queue_alert_date": "",
            "last_manual_warn_date": ""
        }
        await config_col.insert_one(cfg)
    return cfg

async def update_config(fields: dict):
    await config_col.update_one(
        {"_id": "main_config"},
        {"$set": fields},
        upsert=True
    )

async def get_queue_count() -> int:
    """Instant indexed count query without fetching full documents."""
    return await queue_col.count_documents({"status": "pending"})

async def get_ordered_queue(limit: int = 500) -> list:
    cursor = queue_col.find({"status": "pending"}).sort([
        ("priority_order", 1),
        ("video_msg_id", 1)
    ]).limit(limit)
    return await cursor.to_list(length=limit)

# ================= STORAGE CHANNEL MEDIA GROUP SYNC =================
async def finalize_media_group(grouped_id: int):
    await asyncio.sleep(3.5)
    entry = media_group_buffer.pop(grouped_id, None)
    if not entry:
        return

    photo_msg = entry.get("photo")
    video_msg = entry.get("video")

    if not photo_msg or not video_msg:
        logger.warning(f"Incomplete Media Group {grouped_id} skipped")
        return

    raw_caption = (photo_msg.raw_text or video_msg.raw_text or "").strip()
    file_name = raw_caption if raw_caption else f"video_{video_msg.id}.mp4"
    if video_msg.file and video_msg.file.name and not raw_caption:
        file_name = video_msg.file.name

    size_bytes = video_msg.file.size if (video_msg.file and video_msg.file.size) else 0
    size_mb = f"{size_bytes / (1024 * 1024):.1f} MB"

    doc = {
        "grouped_id": grouped_id,
        "photo_msg_id": photo_msg.id,
        "video_msg_id": video_msg.id,
        "file_name": file_name,
        "size_mb": size_mb,
        "priority_order": video_msg.id,
        "status": "pending",
        "created_at": datetime.now(timezone.utc)
    }

    await queue_col.update_one(
        {"video_msg_id": video_msg.id},
        {"$setOnInsert": doc},
        upsert=True
    )
    logger.info(f"Synced Media Group {grouped_id}: {file_name} ({size_mb})")

async def sync_missing_from_channel(scan_limit: int = 40):
    """
    Fast batch sync: fetches recent messages from Storage Channel and performs
    a single bulk write instead of N sequential queries.
    """
    try:
        groups = {}
        async for msg in user_client.iter_messages(STORAGE_CHANNEL_ID, limit=scan_limit):
            if not msg.grouped_id:
                continue
            gid = msg.grouped_id
            if gid not in groups:
                groups[gid] = {}
            if msg.photo:
                groups[gid]["photo"] = msg
            elif msg.video or (msg.document and msg.document.mime_type and msg.document.mime_type.startswith("video/")):
                groups[gid]["video"] = msg

        valid_pairs = [
            (gid, pair["photo"], pair["video"])
            for gid, pair in groups.items()
            if "photo" in pair and "video" in pair
        ]
        if not valid_pairs:
            return

        ops = []
        now_utc = datetime.now(timezone.utc)
        for gid, p_msg, v_msg in valid_pairs:
            raw_caption = (p_msg.raw_text or v_msg.raw_text or "").strip()
            file_name = raw_caption if raw_caption else f"video_{v_msg.id}.mp4"
            size_bytes = v_msg.file.size if (v_msg.file and v_msg.file.size) else 0
            size_mb = f"{size_bytes / (1024 * 1024):.1f} MB"
            doc = {
                "grouped_id": gid,
                "photo_msg_id": p_msg.id,
                "video_msg_id": v_msg.id,
                "file_name": file_name,
                "size_mb": size_mb,
                "priority_order": v_msg.id,
                "status": "pending",
                "created_at": now_utc
            }
            ops.append(UpdateOne({"video_msg_id": v_msg.id}, {"$setOnInsert": doc}, upsert=True))

        if ops:
            await queue_col.bulk_write(ops, ordered=False)
    except Exception as e:
        logger.error(f"Channel sync error: {e}")

# ================= SCHEDULE INSPECTION & AUTO-FILL LOGIC =================
async def get_post_bot_schedule_breakdown(schedule_time_str: str, quota: int) -> dict:
    tracked_docs = await sched_log_col.find({}, {"msg_id": 1, "_id": 0}).to_list(length=500)
    tracked_auto_ids = {d["msg_id"] for d in tracked_docs if "msg_id" in d}

    raw_days = {}
    try:
        peer = await user_client.get_input_entity(POST_BOT)
        history = await user_client(GetScheduledHistoryRequest(peer=peer, hash=0))
        sched_msgs = getattr(history, "messages", []) or []

        for m in sched_msgs:
            if not isinstance(m, Message):
                continue
            msg_date = getattr(m, "date", None)
            if not msg_date:
                continue
            if msg_date.tzinfo is None:
                msg_date = msg_date.replace(tzinfo=timezone.utc)

            dt_lk = msg_date.astimezone(COLOMBO_TZ)
            day_key = dt_lk.strftime("%Y-%m-%d")
            hhmm = dt_lk.strftime("%H:%M")

            if day_key not in raw_days:
                raw_days[day_key] = {"tracked_auto": 0, "untracked_same_slot": 0, "other_slot": 0}

            if m.id in tracked_auto_ids:
                raw_days[day_key]["tracked_auto"] += 1
            elif hhmm == schedule_time_str:
                raw_days[day_key]["untracked_same_slot"] += 1
            else:
                raw_days[day_key]["other_slot"] += 1
    except Exception as e:
        logger.error(f"Error reading scheduled history from {POST_BOT}: {e}")

    breakdown = {}
    for day_key, counts in raw_days.items():
        t_auto = counts["tracked_auto"]
        u_same = counts["untracked_same_slot"]
        other = counts["other_slot"]

        remaining_auto_cap = max(0, quota - t_auto)
        adopted_normal = min(u_same, remaining_auto_cap)
        overflow_manual = max(0, u_same - adopted_normal)

        breakdown[day_key] = {
            "auto": t_auto + adopted_normal,
            "manual": other + overflow_manual
        }

    return breakdown

async def wait_for_file_bot_link(last_bot_msg_id: int, timeout_sec: int = 40) -> str | None:
    for _ in range(timeout_sec):
        await asyncio.sleep(1.0)
        try:
            messages = await user_client.get_messages(FILE_STORE_BOT, limit=4)
            for m in messages:
                if not m.out and m.id > last_bot_msg_id:
                    txt = m.raw_text or ""
                    match = re.search(r"https?://t\.me/[^\s]+", txt)
                    if match:
                        return match.group(0).strip()
        except FloodWaitError as fw:
            await asyncio.sleep(fw.seconds + 1)
        except Exception as e:
            logger.error(f"Error polling {FILE_STORE_BOT}: {e}")
    return None

async def process_single_queue_item(
    item: dict,
    default_caption: str,
    schedule_dt_utc: datetime | None,
    target_day_str: str | None = None
) -> str:
    """
    Returns:
      - "ok"      : Successfully processed and scheduled/posted.
      - "missing" : Message already removed from Storage Channel (deleted from DB; caller can pick backup item).
      - "failed"  : Temporary failure or timeout (item remains in queue for retry).
    """
    video_msg_id = item["video_msg_id"]
    photo_msg_id = item["photo_msg_id"]

    try:
        msgs = await user_client.get_messages(STORAGE_CHANNEL_ID, ids=[photo_msg_id, video_msg_id])
        photo_msg, video_msg = msgs[0], msgs[1]

        if not photo_msg or not video_msg:
            logger.warning(f"Item {video_msg_id} missing in channel. Marking removed.")
            await queue_col.delete_one({"_id": item["_id"]})
            return "missing"

        file_link = None
        for attempt in range(2):
            last_bot_msg_id = 0
            recent = await user_client.get_messages(FILE_STORE_BOT, limit=3)
            for m in recent:
                if not m.out:
                    last_bot_msg_id = m.id
                    break

            await user_client.send_file(
                entity=FILE_STORE_BOT,
                file=video_msg.media,
                caption="HotLanka"
            )

            file_link = await wait_for_file_bot_link(last_bot_msg_id, timeout_sec=40)
            if file_link:
                break
            if attempt == 0:
                logger.warning(f"Retrying link fetch for video {video_msg_id} after 5s...")
                await asyncio.sleep(5.0)

        if not file_link:
            logger.error(f"Failed getting link after retry for video {video_msg_id}")
            return "failed"

        post_payload = f"{default_caption}\n\n{file_link}"
        sent_msg = await user_client.send_file(
            entity=POST_BOT,
            file=photo_msg.media,
            caption=post_payload,
            schedule=schedule_dt_utc
        )

        if schedule_dt_utc and sent_msg and target_day_str:
            await sched_log_col.update_one(
                {"msg_id": sent_msg.id},
                {"$set": {
                    "msg_id": sent_msg.id,
                    "day_str": target_day_str,
                    "created_at": datetime.now(timezone.utc)
                }},
                upsert=True
            )

        await user_client.delete_messages(STORAGE_CHANNEL_ID, [photo_msg_id, video_msg_id])
        await queue_col.delete_one({"_id": item["_id"]})
        logger.info(f"Processed & cleaned up item: {item.get('file_name')}")
        return "ok"

    except FloodWaitError as fw:
        logger.warning(f"FloodWait {fw.seconds}s during item {video_msg_id}. Sleeping...")
        await asyncio.sleep(fw.seconds + 2)
        return "failed"
    except Exception as e:
        logger.error(f"Failed processing item {video_msg_id}: {e}")
        return "failed"

async def post_single_now() -> tuple[bool, str]:
    if batch_lock.locked():
        return False, "Another task is currently running."

    async with batch_lock:
        cfg = await get_config()
        default_caption = cfg.get("default_caption", DEFAULT_CAPTION_INIT)
        while True:
            items = await get_ordered_queue(limit=1)
            if not items:
                return False, "Queue is empty!"

            target = items[0]
            status = await process_single_queue_item(target, default_caption, schedule_dt_utc=None)
            if status == "ok":
                return True, f"Posted: {target.get('file_name', 'Video')}"
            if status == "missing":
                continue
            return False, "Failed to post item. Check logs."

async def run_rolling_7day_topup() -> dict:
    """
    Fills missing auto posts for Day +1 to Day +7.
    Uses a resilient slot-filling loop: if an item is missing or temporarily fails,
    pulls the next available backup item from the queue so every needed slot is filled
    as long as queue items remain.
    """
    if batch_lock.locked():
        return {"locked": True, "scheduled": 0, "needed": 0, "remaining_queue": 0}

    async with batch_lock:
        cfg = await get_config()
        quota = cfg.get("batch_size", 10)
        s_time = cfg.get("schedule_time", "15:30")
        default_caption = cfg.get("default_caption", DEFAULT_CAPTION_INIT)
        hours, minutes = map(int, s_time.split(":"))

        breakdown = await get_post_bot_schedule_breakdown(s_time, quota)
        now_lk = datetime.now(COLOMBO_TZ)

        plan = []
        for offset in range(1, 8):
            day_lk = now_lk + timedelta(days=offset)
            day_str = day_lk.strftime("%Y-%m-%d")
            existing_auto = breakdown.get(day_str, {}).get("auto", 0)
            missing = max(0, quota - existing_auto)
            if missing > 0:
                target_lk = day_lk.replace(hour=hours, minute=minutes, second=0, microsecond=0)
                target_utc = target_lk.astimezone(timezone.utc).replace(tzinfo=None)
                for _ in range(missing):
                    plan.append((day_str, target_utc))

        needed_total = len(plan)
        if needed_total == 0:
            rem_count = await get_queue_count()
            return {"locked": False, "scheduled": 0, "needed": 0, "remaining_queue": rem_count}

        # Fetch extra buffer items in case a few items were deleted or time out
        candidate_items = await get_ordered_queue(limit=needed_total + 15)
        cand_idx = 0
        slot_idx = 0
        scheduled_ok = 0

        while slot_idx < needed_total and cand_idx < len(candidate_items):
            item = candidate_items[cand_idx]
            cand_idx += 1
            day_str, target_utc = plan[slot_idx]

            status = await process_single_queue_item(
                item=item,
                default_caption=default_caption,
                schedule_dt_utc=target_utc,
                target_day_str=day_str
            )

            if status == "ok":
                scheduled_ok += 1
                slot_idx += 1
                if slot_idx < needed_total and cand_idx < len(candidate_items):
                    await asyncio.sleep(4.0)
            elif status == "missing":
                # Item was manually deleted from channel; immediately pick next backup without advancing slot_idx
                continue
            else:
                # Temporary link timeout; advance candidate to fill this slot with next video
                await asyncio.sleep(2.0)

        rem_count = await get_queue_count()
        return {
            "locked": False,
            "scheduled": scheduled_ok,
            "needed": needed_total,
            "remaining_queue": rem_count
        }

# ================= SINGLE-MESSAGE ADMIN PANEL UI (FAST INDEXED QUERIES) =================
def format_next_run_label(next_trigger_str: str, s_time: str) -> str:
    if not next_trigger_str:
        return f"Today | ⏰ {s_time}"
    try:
        d_obj = date.fromisoformat(next_trigger_str)
        return f"{d_obj.strftime('%b %d %a')} | ⏰ {s_time}"
    except Exception:
        return f"{next_trigger_str} | ⏰ {s_time}"

async def build_main_panel():
    cfg, q_len = await asyncio.gather(
        get_config(),
        get_queue_count()
    )
    b_size = cfg.get("batch_size", 10)
    s_time = cfg.get("schedule_time", "15:30")
    active = cfg.get("active", True)
    cap = cfg.get("default_caption", DEFAULT_CAPTION_INIT)
    next_trig = cfg.get("next_trigger_date", "")

    days_est = round(q_len / b_size, 1) if b_size > 0 else 0
    status_str = "🟢 ACTIVE" if active else "🔴 PAUSED"
    cap_preview = f"{cap[:35]}..." if len(cap) > 35 else cap
    next_run_str = format_next_run_label(next_trig, s_time)

    text = (
        f"⚙️ **HOT LANKA CONTROL PANEL**\n\n"
        f"• **Status:** {status_str}\n"
        f"• **Queue:** {q_len} Items (~{days_est} Days)\n"
        f"• **Batch:** {b_size} | ⏰ {s_time}\n"
        f"• **Next Run:** {next_run_str}\n"
        f"• **Caption:** {cap_preview}"
    )

    buttons = [
        [
            Button.inline("⚡ Run Immediately", b"panel_run_now_confirm")
        ],
        [
            Button.inline("🚀 Post Now", b"panel_post_confirm"),
            Button.inline("🗓 Schedule", b"panel_schedule")
        ],
        [
            Button.inline(f"📦 Batch: {b_size}", b"menu_batch"),
            Button.inline(f"⏰ Time: {s_time}", b"menu_time")
        ],
        [
            Button.inline("📝 Caption", b"menu_caption"),
            Button.inline(f"{'🟢 Active' if active else '🔴 Paused'}", b"toggle_status")
        ],
        [
            Button.inline("🔄 Refresh", b"panel_refresh")
        ]
    ]
    return text, buttons

async def build_schedule_view():
    cfg = await get_config()
    b_size = cfg.get("batch_size", 10)
    s_time = cfg.get("schedule_time", "15:30")
    breakdown = await get_post_bot_schedule_breakdown(s_time, b_size)
    now_lk = datetime.now(COLOMBO_TZ)

    lines = ["🗓 **WEEK SCHEDULE**\n"]
    for offset in range(1, 8):
        day_lk = now_lk + timedelta(days=offset)
        day_str = day_lk.strftime("%Y-%m-%d")
        label = day_lk.strftime("%b %d %a")

        day_info = breakdown.get(day_str, {})
        a_cnt = day_info.get("auto", 0)
        m_cnt = day_info.get("manual", 0)

        if a_cnt >= b_size and m_cnt > 0:
            icon = "✅"
        elif a_cnt > 0 or m_cnt > 0:
            icon = "⚠️"
        else:
            icon = "❌"

        manual_part = f"+{m_cnt} Manual" if m_cnt > 0 else "No Manual"
        lines.append(f"{icon} {label} — Auto: {a_cnt}/{b_size} | {manual_part}")

    buttons = [[Button.inline("⬅️ Back", b"panel_back")]]
    return "\n".join(lines), buttons

# ================= REGISTER EVENT HANDLERS =================
def is_admin(event) -> bool:
    return event.sender_id == ADMIN_ID

def register_handlers():
    @bot_client.on(events.NewMessage(pattern=r"^/(start|admin)$"))
    async def cmd_admin(event):
        if not is_admin(event):
            return
        admin_input_state.pop(event.sender_id, None)
        text, buttons = await build_main_panel()
        await event.respond(text, buttons=buttons)

    @bot_client.on(events.NewMessage(pattern=r"^/status$"))
    async def cmd_status(event):
        if not is_admin(event):
            return
        text, buttons = await build_main_panel()
        await event.respond(text, buttons=buttons)

    @bot_client.on(events.NewMessage(pattern=r"^/reset_cycle$"))
    async def cmd_reset_cycle(event):
        if not is_admin(event):
            return
        today_str = datetime.now(COLOMBO_TZ).strftime("%Y-%m-%d")
        await update_config({"next_trigger_date": today_str})
        text, buttons = await build_main_panel()
        await event.respond(f"✅ Next trigger date reset to Today ({today_str}).\n\n{text}", buttons=buttons)

    @bot_client.on(events.NewMessage(pattern=r"^/cancel$"))
    async def cmd_cancel(event):
        if not is_admin(event):
            return
        state = admin_input_state.pop(event.sender_id, None)
        await event.delete()
        if state and state.get("panel_msg_id"):
            text, buttons = await build_main_panel()
            await bot_client.edit_message(event.chat_id, state["panel_msg_id"], text, buttons=buttons)

    @bot_client.on(events.NewMessage())
    async def handle_admin_text_input(event):
        if not is_admin(event) or not event.raw_text or event.raw_text.startswith("/"):
            return

        state = admin_input_state.get(event.sender_id)
        if not state:
            return

        mode = state.get("mode")
        panel_msg_id = state.get("panel_msg_id")
        val = event.raw_text.strip()
        await event.delete()

        if mode == "awaiting_batch":
            if val.isdigit() and 1 <= int(val) <= 50:
                await update_config({"batch_size": int(val)})
        elif mode == "awaiting_time":
            if re.match(r"^([01]?\d|2[0-3]):[0-5]\d$", val):
                hh, mm = val.split(":")
                formatted = f"{int(hh):02d}:{int(mm):02d}"
                await update_config({"schedule_time": formatted})
        elif mode == "awaiting_caption":
            if len(val) > 0:
                await update_config({"default_caption": val})

        admin_input_state.pop(event.sender_id, None)
        text, buttons = await build_main_panel()
        await bot_client.edit_message(event.chat_id, panel_msg_id, text, buttons=buttons)

    @bot_client.on(events.CallbackQuery())
    async def handle_callbacks(event):
        if not is_admin(event):
            await event.answer("Unauthorized", alert=True)
            return

        data = event.data.decode("utf-8")

        try:
            if data == "panel_refresh":
                await event.answer("Syncing...")
                await sync_missing_from_channel(scan_limit=40)
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)

            elif data == "panel_run_now_confirm":
                if batch_lock.locked():
                    await event.answer("Task is already running!", alert=True)
                    return
                q_len = await get_queue_count()
                if q_len == 0:
                    await event.answer("Queue is empty!", alert=True)
                    return
                cfg = await get_config()
                s_time = cfg.get("schedule_time", "15:30")
                b_size = cfg.get("batch_size", 10)
                buttons = [
                    [Button.inline("✅ Confirm & Run", b"panel_run_now_exec"), Button.inline("❌ Cancel", b"panel_back")]
                ]
                warn_msg = (
                    f"⚠️ **Run 7-Day Auto-Schedule Immediately?**\n\n"
                    f"• This will fill missing auto posts ({b_size}/day) for the next 7 days at **{s_time}** and advance the 3-day cycle.\n"
                    f"• Queue Available: **{q_len}** items"
                )
                await event.edit(warn_msg, buttons=buttons)

            elif data == "panel_run_now_exec":
                if batch_lock.locked():
                    await event.answer("Task is already running!", alert=True)
                    return
                await event.answer("Starting scheduler...")
                await event.edit("⏳ **Running 7-Day Auto-Schedule now... Please wait.**", buttons=None)

                now_lk = datetime.now(COLOMBO_TZ)
                today_date = now_lk.date()
                today_str = today_date.strftime("%Y-%m-%d")
                upcoming_trigger = today_date + timedelta(days=3)
                await update_config({"next_trigger_date": upcoming_trigger.strftime("%Y-%m-%d")})

                res = await run_rolling_7day_topup()

                if res.get("remaining_queue", 0) < LOW_QUEUE_THRESHOLD:
                    cfg = await get_config()
                    if cfg.get("last_low_queue_alert_date") != today_str:
                        await bot_client.send_message(
                            ADMIN_ID,
                            f"⚠️ Low queue: only {res['remaining_queue']} videos left."
                        )
                        await update_config({"last_low_queue_alert_date": today_str})

                text, buttons = await build_main_panel()
                if res["needed"] == 0:
                    prefix = "✅ All 7 days are already full!"
                else:
                    prefix = f"✅ Scheduled {res['scheduled']}/{res['needed']} posts!"
                await event.edit(f"{prefix}\n\n{text}", buttons=buttons)

            elif data == "panel_schedule":
                await event.answer("Checking schedule...")
                text, buttons = await build_schedule_view()
                await event.edit(text, buttons=buttons)

            elif data == "toggle_status":
                cfg = await get_config()
                new_state = not cfg.get("active", True)
                await update_config({"active": new_state})
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)
                await event.answer("Active" if new_state else "Paused")

            elif data == "menu_batch":
                buttons = [
                    [Button.inline("5", b"set_batch_5"), Button.inline("10", b"set_batch_10"), Button.inline("15", b"set_batch_15")],
                    [Button.inline("20", b"set_batch_20"), Button.inline("✏️ Custom", b"custom_batch")],
                    [Button.inline("⬅️ Back", b"panel_back")]
                ]
                await event.edit("📦 **Select Daily Quota:**", buttons=buttons)

            elif data.startswith("set_batch_"):
                num = int(data.split("_")[-1])
                await update_config({"batch_size": num})
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)
                await event.answer(f"Quota set to {num}")

            elif data == "custom_batch":
                admin_input_state[event.sender_id] = {"mode": "awaiting_batch", "panel_msg_id": event.message_id}
                await event.edit("✏️ Send daily quota number (1 - 50) or /cancel:", buttons=[[Button.inline("⬅️ Back", b"panel_back")]])

            elif data == "menu_time":
                buttons = [
                    [Button.inline("12:00", b"set_time_12:00"), Button.inline("15:30", b"set_time_15:30")],
                    [Button.inline("18:00", b"set_time_18:00"), Button.inline("21:00", b"set_time_21:00")],
                    [Button.inline("✏️ Type HH:MM", b"custom_time")],
                    [Button.inline("⬅️ Back", b"panel_back")]
                ]
                await event.edit("⏰ **Select Schedule Time (SL Time):**", buttons=buttons)

            elif data.startswith("set_time_"):
                t_str = data.replace("set_time_", "")
                await update_config({"schedule_time": t_str})
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)
                await event.answer(f"Time set to {t_str}")

            elif data == "custom_time":
                admin_input_state[event.sender_id] = {"mode": "awaiting_time", "panel_msg_id": event.message_id}
                await event.edit("✏️ Send 24h time (e.g. 16:45) or /cancel:", buttons=[[Button.inline("⬅️ Back", b"panel_back")]])

            elif data == "menu_caption":
                cfg = await get_config()
                cur = cfg.get("default_caption", DEFAULT_CAPTION_INIT)
                buttons = [
                    [Button.inline("✏️ Edit Caption", b"custom_caption")],
                    [Button.inline("⬅️ Back", b"panel_back")]
                ]
                await event.edit(f"📝 **Current Default Caption:**\n\n{cur}", buttons=buttons)

            elif data == "custom_caption":
                admin_input_state[event.sender_id] = {"mode": "awaiting_caption", "panel_msg_id": event.message_id}
                await event.edit("✏️ Send new default caption or /cancel:", buttons=[[Button.inline("⬅️ Back", b"panel_back")]])

            elif data == "panel_back":
                admin_input_state.pop(event.sender_id, None)
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)

            elif data == "panel_post_confirm":
                if batch_lock.locked():
                    await event.answer("Task is already running!", alert=True)
                    return
                items = await get_ordered_queue(limit=1)
                if not items:
                    await event.answer("Queue is empty!", alert=True)
                    return
                next_name = items[0].get("file_name", "Next video")
                buttons = [
                    [Button.inline("✅ Post Now", b"panel_post_run"), Button.inline("❌ Cancel", b"panel_back")]
                ]
                await event.edit(f"🚀 **Post next video immediately?**\n\n• {next_name}", buttons=buttons)

            elif data == "panel_post_run":
                await event.answer("Posting now...")
                await event.edit("⏳ **Posting next video to Post Bot...**", buttons=None)
                ok, info_msg = await post_single_now()
                text, buttons = await build_main_panel()
                prefix = f"✅ {info_msg}" if ok else f"⚠️ {info_msg}"
                await event.edit(f"{prefix}\n\n{text}", buttons=buttons)

        except MessageNotModifiedError:
            await event.answer()
        except Exception as e:
            logger.error(f"Callback error ({data}): {e}")
            await event.answer("Error occurred", alert=True)

    @user_client.on(events.NewMessage(chats=STORAGE_CHANNEL_ID))
    async def on_storage_channel_post(event):
        msg = event.message
        if not msg or not msg.grouped_id:
            return

        gid = msg.grouped_id
        if gid not in media_group_buffer:
            media_group_buffer[gid] = {}

        if msg.photo:
            media_group_buffer[gid]["photo"] = msg
        elif msg.video or (msg.document and msg.document.mime_type and msg.document.mime_type.startswith("video/")):
            media_group_buffer[gid]["video"] = msg

        old_task = media_group_buffer[gid].get("task")
        if old_task and not old_task.done():
            old_task.cancel()

        media_group_buffer[gid]["task"] = asyncio.create_task(finalize_media_group(gid))

# ================= 3-DAY CYCLE AUTO-SCHEDULER & SILENT ALERTS =================
async def auto_scheduler_loop():
    await asyncio.sleep(10)
    while True:
        try:
            cfg = await get_config()
            if cfg.get("active", True) and not batch_lock.locked():
                now_lk = datetime.now(COLOMBO_TZ)
                today_date = now_lk.date()
                today_str = today_date.strftime("%Y-%m-%d")

                quota = cfg.get("batch_size", 10)
                s_time = cfg.get("schedule_time", "15:30")
                hh, mm = map(int, s_time.split(":"))
                trigger_dt_today = now_lk.replace(hour=hh, minute=mm, second=0, microsecond=0)

                next_trigger_str = cfg.get("next_trigger_date", "")
                if not next_trigger_str:
                    next_trigger_str = today_str
                    await update_config({"next_trigger_date": next_trigger_str})

                next_trigger_date = date.fromisoformat(next_trigger_str)

                should_run = (
                    (today_date > next_trigger_date)
                    or (today_date == next_trigger_date and now_lk >= trigger_dt_today)
                )

                if should_run:
                    q_before = await get_queue_count()
                    if q_before == 0:
                        # Do not skip 3-day cycle on an empty queue; alert once per day and wait for uploads
                        if cfg.get("last_low_queue_alert_date") != today_str:
                            await bot_client.send_message(
                                ADMIN_ID,
                                "⚠️ Queue empty: upload videos to schedule."
                            )
                            await update_config({"last_low_queue_alert_date": today_str})
                    else:
                        upcoming_trigger = today_date + timedelta(days=3)
                        await update_config({"next_trigger_date": upcoming_trigger.strftime("%Y-%m-%d")})
                        logger.info(f"Running 3-day rolling 7-day top-up. Next trigger: {upcoming_trigger}")

                        res = await run_rolling_7day_topup()

                        # Only send low-queue warning when remaining queue is genuinely below threshold (< 20)
                        if res["remaining_queue"] < LOW_QUEUE_THRESHOLD:
                            if cfg.get("last_low_queue_alert_date") != today_str:
                                await bot_client.send_message(
                                    ADMIN_ID,
                                    f"⚠️ Low queue: only {res['remaining_queue']} videos left."
                                )
                                await update_config({"last_low_queue_alert_date": today_str})

                if now_lk.hour >= 20 and cfg.get("last_manual_warn_date") != today_str:
                    await update_config({"last_manual_warn_date": today_str})
                    breakdown = await get_post_bot_schedule_breakdown(s_time, quota)
                    tmr_lk = now_lk + timedelta(days=1)
                    tmr_str = tmr_lk.strftime("%Y-%m-%d")
                    tmr_label = tmr_lk.strftime("%b %d")
                    if breakdown.get(tmr_str, {}).get("manual", 0) == 0:
                        await bot_client.send_message(
                            ADMIN_ID,
                            f"⚠️ Tomorrow ({tmr_label}) manual post missing."
                        )

        except Exception as e:
            logger.error(f"Auto scheduler loop error: {e}")

        await asyncio.sleep(30)

# ================= WEB SERVER FOR RENDER & UPTIMEROBOT =================
async def handle_ping(request):
    return web.Response(text="OK", status=200)

async def handle_root(request):
    return web.Response(text="HotLanka Controller Running", status=200)

async def start_services():
    global mongo_client, db, queue_col, config_col, sched_log_col, user_client, bot_client

    mongo_client = AsyncIOMotorClient(MONGODB_URI)
    db = mongo_client["hotlanka_scheduler"]
    queue_col = db["storage_queue"]
    config_col = db["bot_config"]
    sched_log_col = db["scheduled_log"]

    await ensure_db_indexes()

    user_client = TelegramClient(
        StringSession(STRING_SESSION),
        API_ID,
        API_HASH,
        connection_retries=5,
        retry_delay=2
    )

    bot_client = TelegramClient(
        "admin_bot_session",
        API_ID,
        API_HASH,
        connection_retries=5,
        retry_delay=2
    )

    register_handlers()

    await user_client.start()
    logger.info("Telethon User Client connected.")

    await bot_client.start(bot_token=ADMIN_BOT_TOKEN)
    logger.info("Admin Controller Bot connected.")

    await bot_client(SetBotCommandsRequest(
        scope=BotCommandScopeDefault(),
        lang_code="en",
        commands=[
            BotCommand(command="admin", description="Open Control Panel"),
            BotCommand(command="status", description="Check Queue Status"),
            BotCommand(command="reset_cycle", description="Trigger Auto-Schedule Today"),
            BotCommand(command="cancel", description="Cancel Input")
        ]
    ))

    asyncio.create_task(sync_missing_from_channel(scan_limit=200))
    asyncio.create_task(auto_scheduler_loop())

    app = web.Application()
    app.router.add_get("/", handle_root)
    app.router.add_get("/ping", handle_ping)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    logger.info(f"Web health server listening on port {PORT}")

    await asyncio.gather(
        user_client.run_until_disconnected(),
        bot_client.run_until_disconnected()
    )

if __name__ == "__main__":
    asyncio.run(start_services())
