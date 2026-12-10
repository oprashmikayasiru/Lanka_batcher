import os
import re
import time
import asyncio
import logging
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from aiohttp import web
from motor.motor_asyncio import AsyncIOMotorClient
from telethon import TelegramClient, events, Button
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError, MessageNotModifiedError
from telethon.tl.functions.bots import SetBotCommandsRequest
from telethon.tl.types import BotCommand, BotCommandScopeDefault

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

# ================= GLOBAL REFERENCES (INITIALIZED INSIDE RUNNING LOOP) =================
mongo_client = None
db = None
queue_col = None
config_col = None
user_client: TelegramClient | None = None
bot_client: TelegramClient | None = None

batch_lock = asyncio.Lock()
admin_input_state = {}      # {user_id: {"mode": ..., "panel_msg_id": ...}}
media_group_buffer = {}     # {grouped_id: {"photo": msg, "video": msg, "task": asyncio.Task}}
viewer_state = {}           # {msg_id: {"index": 0, "show_video": False}}

# ================= DATABASE HELPERS =================
async def get_config() -> dict:
    cfg = await config_col.find_one({"_id": "main_config"})
    if not cfg:
        cfg = {
            "_id": "main_config",
            "active": True,
            "batch_size": 10,
            "schedule_time": "15:30",
            "default_caption": DEFAULT_CAPTION_INIT,
            "last_auto_run_date": ""
        }
        await config_col.insert_one(cfg)
    return cfg

async def update_config(fields: dict):
    await config_col.update_one(
        {"_id": "main_config"},
        {"$set": fields},
        upsert=True
    )

async def get_ordered_queue() -> list:
    cursor = queue_col.find({"status": "pending"}).sort([
        ("priority_order", 1),
        ("video_msg_id", 1)
    ])
    return await cursor.to_list(length=500)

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

async def sync_missing_from_channel():
    try:
        groups = {}
        async for msg in user_client.iter_messages(STORAGE_CHANNEL_ID, limit=200):
            if not msg.grouped_id:
                continue
            gid = msg.grouped_id
            if gid not in groups:
                groups[gid] = {}
            if msg.photo:
                groups[gid]["photo"] = msg
            elif msg.video or (msg.document and msg.document.mime_type and msg.document.mime_type.startswith("video/")):
                groups[gid]["video"] = msg

        for gid, pair in groups.items():
            if "photo" in pair and "video" in pair:
                p_msg = pair["photo"]
                v_msg = pair["video"]
                exists = await queue_col.find_one({"video_msg_id": v_msg.id})
                if not exists:
                    raw_caption = (p_msg.raw_text or v_msg.raw_text or "").strip()
                    file_name = raw_caption if raw_caption else f"video_{v_msg.id}.mp4"
                    size_bytes = v_msg.file.size if (v_msg.file and v_msg.file.size) else 0
                    size_mb = f"{size_bytes / (1024 * 1024):.1f} MB"
                    await queue_col.insert_one({
                        "grouped_id": gid,
                        "photo_msg_id": p_msg.id,
                        "video_msg_id": v_msg.id,
                        "file_name": file_name,
                        "size_mb": size_mb,
                        "priority_order": v_msg.id,
                        "status": "pending",
                        "created_at": datetime.now(timezone.utc)
                    })
    except Exception as e:
        logger.error(f"Channel sync error: {e}")

# ================= SEQUENTIAL PROCESSING PIPELINE =================
async def wait_for_file_bot_link(last_bot_msg_id: int, timeout_sec: int = 35) -> str | None:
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

async def process_single_queue_item(item: dict, default_caption: str, schedule_dt_utc: datetime | None) -> bool:
    video_msg_id = item["video_msg_id"]
    photo_msg_id = item["photo_msg_id"]

    try:
        msgs = await user_client.get_messages(STORAGE_CHANNEL_ID, ids=[photo_msg_id, video_msg_id])
        photo_msg, video_msg = msgs[0], msgs[1]

        if not photo_msg or not video_msg:
            logger.warning(f"Item {video_msg_id} missing in channel. Marking removed.")
            await queue_col.delete_one({"_id": item["_id"]})
            return False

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

        file_link = await wait_for_file_bot_link(last_bot_msg_id, timeout_sec=35)
        if not file_link:
            logger.error(f"Timeout waiting for link on video {video_msg_id}")
            return False

        post_payload = f"{default_caption}\n\n{file_link}"
        await user_client.send_file(
            entity=POST_BOT,
            file=photo_msg.media,
            caption=post_payload,
            schedule=schedule_dt_utc
        )

        await user_client.delete_messages(STORAGE_CHANNEL_ID, [photo_msg_id, video_msg_id])
        await queue_col.delete_one({"_id": item["_id"]})
        logger.info(f"Processed & cleaned up item: {item.get('file_name')}")
        return True

    except FloodWaitError as fw:
        logger.warning(f"FloodWait {fw.seconds}s during item {video_msg_id}. Sleeping...")
        await asyncio.sleep(fw.seconds + 2)
        return False
    except Exception as e:
        logger.error(f"Failed processing item {video_msg_id}: {e}")
        return False

def compute_next_schedule_utc(time_str: str) -> datetime:
    hours, minutes = map(int, time_str.split(":"))
    now_lk = datetime.now(COLOMBO_TZ)
    target_lk = now_lk.replace(hour=hours, minute=minutes, second=0, microsecond=0)
    if target_lk <= now_lk:
        target_lk += timedelta(days=1)
    return target_lk.astimezone(timezone.utc).replace(tzinfo=None)

async def run_batch_pipeline(limit_count: int | None = None, specific_item_id=None, progress_callback=None) -> tuple[int, int]:
    if batch_lock.locked():
        return 0, 0

    async with batch_lock:
        cfg = await get_config()
        default_caption = cfg.get("default_caption", DEFAULT_CAPTION_INIT)
        schedule_time_str = cfg.get("schedule_time", "15:30")

        if specific_item_id:
            item = await queue_col.find_one({"_id": specific_item_id})
            items = [item] if item else []
            base_schedule_utc = None
        else:
            count = limit_count or cfg.get("batch_size", 10)
            all_items = await get_ordered_queue()
            items = all_items[:count]
            base_schedule_utc = compute_next_schedule_utc(schedule_time_str)

        if not items:
            return 0, 0

        success_count = 0
        total = len(items)

        for idx, item in enumerate(items, start=1):
            if progress_callback:
                await progress_callback(idx, total, item.get("file_name", ""))

            item_sched = None
            if base_schedule_utc:
                item_sched = base_schedule_utc + timedelta(seconds=(idx - 1) * 2)

            ok = await process_single_queue_item(item, default_caption, item_sched)
            if ok:
                success_count += 1

            if idx < total:
                await asyncio.sleep(4.0)

        return success_count, total

# ================= SINGLE-MESSAGE ADMIN PANEL UI =================
async def build_main_panel():
    cfg = await get_config()
    items = await get_ordered_queue()
    q_len = len(items)
    b_size = cfg.get("batch_size", 10)
    s_time = cfg.get("schedule_time", "15:30")
    active = cfg.get("active", True)
    cap = cfg.get("default_caption", DEFAULT_CAPTION_INIT)

    days_est = round(q_len / b_size, 1) if b_size > 0 else 0
    status_str = "🟢 ACTIVE" if active else "🔴 PAUSED"

    text = (
        f"⚙️ **HOT LANKA CONTROL PANEL**\n\n"
        f"• **Status:** {status_str}\n"
        f"• **Queue:** `{q_len}` Items (~{days_est} Days)\n"
        f"• **Batch:** `{b_size}` | ⏰ `{s_time}`\n"
        f"• **Caption:** `{cap[:35]}{'...' if len(cap) > 35 else ''}`"
    )

    buttons = [
        [
            Button.inline("🚀 Post Now", b"panel_post_confirm"),
            Button.inline("🖼 View Queue", b"viewer_open")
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

async def render_media_viewer(event, index: int, show_video: bool = False, replace_text_msg: bool = False):
    items = await get_ordered_queue()
    total = len(items)

    if total == 0:
        text, buttons = await build_main_panel()
        msg_text = "⚠️ **Queue is empty!** Upload videos via PC Uploader first.\n\n" + text
        if replace_text_msg:
            await event.edit(msg_text, buttons=buttons)
        else:
            await event.delete()
            await bot_client.send_message(event.chat_id, msg_text, buttons=buttons)
        return

    index = max(0, min(index, total - 1))
    item = items[index]

    target_msg_id = item["video_msg_id"] if show_video else item["photo_msg_id"]
    ch_msg = await user_client.get_messages(STORAGE_CHANNEL_ID, ids=target_msg_id)

    if not ch_msg or not ch_msg.media:
        await queue_col.delete_one({"_id": item["_id"]})
        await render_media_viewer(event, index, False, replace_text_msg=replace_text_msg)
        return

    ext = ".mp4" if show_video else ".jpg"
    tmp_path = f"/tmp/preview_{item['video_msg_id']}_{int(time.time())}{ext}"
    await user_client.download_media(ch_msg.media, file=tmp_path)

    media_type_label = "🎬 Video" if show_video else "🖼 Thumbnail"
    caption = (
        f"{media_type_label} — **Queue Item #{index + 1} of {total}**\n"
        f"📄 `{item['file_name']}` ({item['size_mb']})"
    )

    toggle_btn = Button.inline("🖼 Show Thumbnail", b"viewer_toggle_media") if show_video else Button.inline("🎬 Watch Video", b"viewer_toggle_media")

    buttons = [
        [
            Button.inline("⬅️ Prev", b"viewer_prev"),
            Button.inline(f"{index + 1} / {total}", b"viewer_noop"),
            Button.inline("Next ➡️", b"viewer_next")
        ],
        [toggle_btn],
        [Button.inline("🚀 Post This Now", b"viewer_post_this")],
        [
            Button.inline("⬆️ Move to Top", b"viewer_move_top"),
            Button.inline("🗑 Delete", b"viewer_delete")
        ],
        [Button.inline("⬅️ Back to Panel", b"viewer_back_panel")]
    ]

    try:
        if replace_text_msg:
            await event.delete()
            sent = await bot_client.send_file(event.chat_id, file=tmp_path, caption=caption, buttons=buttons)
            viewer_state[sent.id] = {"index": index, "show_video": show_video}
        else:
            await event.edit(caption, file=tmp_path, buttons=buttons)
            viewer_state[event.message_id] = {"index": index, "show_video": show_video}
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except Exception:
                pass

# ================= REGISTER EVENT HANDLERS =================
def is_admin(event) -> bool:
    return event.sender_id == ADMIN_ID

def register_handlers():
    @bot_client.on(events.NewMessage(pattern=r"^/(start|admin)$"))
    async def cmd_admin(event):
        if not is_admin(event):
            return
        admin_input_state.pop(event.sender_id, None)
        await sync_missing_from_channel()
        text, buttons = await build_main_panel()
        await event.respond(text, buttons=buttons)

    @bot_client.on(events.NewMessage(pattern=r"^/status$"))
    async def cmd_status(event):
        if not is_admin(event):
            return
        text, buttons = await build_main_panel()
        await event.respond(text, buttons=buttons)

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
                await sync_missing_from_channel()
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)
                await event.answer("Refreshed")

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
                await event.edit("📦 **Select Daily Batch Size:**", buttons=buttons)

            elif data.startswith("set_batch_"):
                num = int(data.split("_")[-1])
                await update_config({"batch_size": num})
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)
                await event.answer(f"Batch set to {num}")

            elif data == "custom_batch":
                admin_input_state[event.sender_id] = {"mode": "awaiting_batch", "panel_msg_id": event.message_id}
                await event.edit("✏️ Send batch number (1 - 50) or /cancel:", buttons=[[Button.inline("⬅️ Back", b"panel_back")]])

            elif data == "menu_time":
                buttons = [
                    [Button.inline("12:00", b"set_time_12:00"), Button.inline("15:30", b"set_time_15:30")],
                    [Button.inline("18:00", b"set_time_18:00"), Button.inline("21:00", b"set_time_21:00")],
                    [Button.inline("✏️ Type HH:MM", b"custom_time")],
                    [Button.inline("⬅️ Back", b"panel_back")]
                ]
                await event.edit("⏰ **Select Daily Schedule Time (SL Time):**", buttons=buttons)

            elif data.startswith("set_time_"):
                t_str = data.replace("set_time_", "")
                await update_config({"schedule_time": t_str})
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)
                await event.answer(f"Time set to {t_str}")

            elif data == "custom_time":
                admin_input_state[event.sender_id] = {"mode": "awaiting_time", "panel_msg_id": event.message_id}
                await event.edit("✏️ Send 24h time (e.g. `16:45`) or /cancel:", buttons=[[Button.inline("⬅️ Back", b"panel_back")]])

            elif data == "menu_caption":
                cfg = await get_config()
                cur = cfg.get("default_caption", DEFAULT_CAPTION_INIT)
                buttons = [
                    [Button.inline("✏️ Edit Caption", b"custom_caption")],
                    [Button.inline("⬅️ Back", b"panel_back")]
                ]
                await event.edit(f"📝 **Current Default Caption:**\n\n`{cur}`", buttons=buttons)

            elif data == "custom_caption":
                admin_input_state[event.sender_id] = {"mode": "awaiting_caption", "panel_msg_id": event.message_id}
                await event.edit("✏️ Send new default caption or /cancel:", buttons=[[Button.inline("⬅️ Back", b"panel_back")]])

            elif data == "panel_back":
                admin_input_state.pop(event.sender_id, None)
                text, buttons = await build_main_panel()
                await event.edit(text, buttons=buttons)

            elif data == "panel_post_confirm":
                if batch_lock.locked():
                    await event.answer("Batch is already running!", alert=True)
                    return
                cfg = await get_config()
                b_size = cfg.get("batch_size", 10)
                s_time = cfg.get("schedule_time", "15:30")
                buttons = [
                    [Button.inline("✅ Confirm", b"panel_post_run"), Button.inline("❌ Cancel", b"panel_back")]
                ]
                await event.edit(f"🚀 **Schedule next `{b_size}` videos for `{s_time}`?**", buttons=buttons)

            elif data == "panel_post_run":
                await event.answer("Starting batch...")

                async def prog_cb(idx, total, fname):
                    try:
                        await event.edit(f"⏳ **Processing `{idx}/{total}`...**\n📄 `{fname}`")
                    except Exception:
                        pass

                ok_cnt, tot_cnt = await run_batch_pipeline(progress_callback=prog_cb)
                text, buttons = await build_main_panel()
                await event.edit(f"✅ **Done: {ok_cnt}/{tot_cnt} scheduled!**\n\n" + text, buttons=buttons)

            elif data == "viewer_open":
                await event.answer("Loading queue...")
                await render_media_viewer(event, index=0, show_video=False, replace_text_msg=True)

            elif data == "viewer_noop":
                await event.answer()

            elif data == "viewer_prev":
                st = viewer_state.get(event.message_id, {"index": 0, "show_video": False})
                items = await get_ordered_queue()
                if items:
                    new_idx = (st["index"] - 1) % len(items)
                    await render_media_viewer(event, index=new_idx, show_video=False, replace_text_msg=False)

            elif data == "viewer_next":
                st = viewer_state.get(event.message_id, {"index": 0, "show_video": False})
                items = await get_ordered_queue()
                if items:
                    new_idx = (st["index"] + 1) % len(items)
                    await render_media_viewer(event, index=new_idx, show_video=False, replace_text_msg=False)

            elif data == "viewer_toggle_media":
                st = viewer_state.get(event.message_id, {"index": 0, "show_video": False})
                await event.answer("Loading media...")
                await render_media_viewer(event, index=st["index"], show_video=not st["show_video"], replace_text_msg=False)

            elif data == "viewer_move_top":
                st = viewer_state.get(event.message_id, {"index": 0, "show_video": False})
                items = await get_ordered_queue()
                if items and 0 <= st["index"] < len(items):
                    target = items[st["index"]]
                    min_order = items[0].get("priority_order", items[0]["video_msg_id"])
                    await queue_col.update_one(
                        {"_id": target["_id"]},
                        {"$set": {"priority_order": min_order - 1}}
                    )
                    await event.answer("Moved to #1!")
                    await render_media_viewer(event, index=0, show_video=False, replace_text_msg=False)

            elif data == "viewer_delete":
                st = viewer_state.get(event.message_id, {"index": 0, "show_video": False})
                items = await get_ordered_queue()
                if items and 0 <= st["index"] < len(items):
                    target = items[st["index"]]
                    await user_client.delete_messages(
                        STORAGE_CHANNEL_ID,
                        [target["photo_msg_id"], target["video_msg_id"]]
                    )
                    await queue_col.delete_one({"_id": target["_id"]})
                    await event.answer("Deleted from Storage!")
                    await render_media_viewer(event, index=st["index"], show_video=False, replace_text_msg=False)

            elif data == "viewer_post_this":
                if batch_lock.locked():
                    await event.answer("Another task is running!", alert=True)
                    return
                st = viewer_state.get(event.message_id, {"index": 0, "show_video": False})
                items = await get_ordered_queue()
                if items and 0 <= st["index"] < len(items):
                    target = items[st["index"]]
                    await event.answer("Posting this item now...")
                    await event.edit(f"⏳ **Posting `{target['file_name']}` now...**", buttons=None)
                    ok_cnt, _ = await run_batch_pipeline(specific_item_id=target["_id"])
                    if ok_cnt > 0:
                        await event.answer("Posted successfully!")
                    else:
                        await event.answer("Failed to post!", alert=True)
                    await render_media_viewer(event, index=st["index"], show_video=False, replace_text_msg=False)

            elif data == "viewer_back_panel":
                viewer_state.pop(event.message_id, None)
                await event.delete()
                text, buttons = await build_main_panel()
                await bot_client.send_message(event.chat_id, text, buttons=buttons)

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

# ================= DAILY AUTO-SCHEDULER BACKGROUND LOOP =================
async def daily_auto_scheduler_loop():
    await asyncio.sleep(10)
    while True:
        try:
            cfg = await get_config()
            if cfg.get("active", True) and not batch_lock.locked():
                now_lk = datetime.now(COLOMBO_TZ)
                today_str = now_lk.strftime("%Y-%m-%d")
                current_hhmm = now_lk.strftime("%H:%M")
                target_hhmm = cfg.get("schedule_time", "15:30")
                last_run = cfg.get("last_auto_run_date", "")

                if current_hhmm == target_hhmm and last_run != today_str:
                    await update_config({"last_auto_run_date": today_str})
                    logger.info(f"Triggering daily auto-batch at {current_hhmm} SL time")

                    ok_cnt, tot_cnt = await run_batch_pipeline()
                    rem_items = await get_ordered_queue()

                    if tot_cnt == 0:
                        await bot_client.send_message(
                            ADMIN_ID,
                            "⚠️ **Daily Auto-Schedule Alert:**\nStorage Channel queue is empty! Please upload more videos."
                        )
                    else:
                        await bot_client.send_message(
                            ADMIN_ID,
                            f"✅ **Daily Auto-Schedule Completed!**\n\n"
                            f"• Scheduled: `{ok_cnt}/{tot_cnt}` videos\n"
                            f"• Remaining Queue: `{len(rem_items)}` items"
                        )
        except Exception as e:
            logger.error(f"Auto scheduler loop error: {e}")

        await asyncio.sleep(25)

# ================= WEB SERVER FOR RENDER & UPTIMEROBOT =================
async def handle_ping(request):
    return web.Response(text="OK", status=200)

async def handle_root(request):
    return web.Response(text="HotLanka Controller Running", status=200)

async def start_services():
    global mongo_client, db, queue_col, config_col, user_client, bot_client

    mongo_client = AsyncIOMotorClient(MONGODB_URI)
    db = mongo_client["hotlanka_scheduler"]
    queue_col = db["storage_queue"]
    config_col = db["bot_config"]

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
            BotCommand(command="cancel", description="Cancel Input")
        ]
    ))

    await sync_missing_from_channel()
    asyncio.create_task(daily_auto_scheduler_loop())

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
