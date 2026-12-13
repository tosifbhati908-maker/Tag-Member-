import asyncio
import json
import os
import random
import time
from collections import deque
from contextlib import asynccontextmanager
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from telethon import TelegramClient, events, functions, types
from telethon.errors import (
    FloodWaitError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
from telethon.tl.types import Channel, Chat

DATA_DIR = os.environ.get("DATA_DIR", "data")
os.makedirs(DATA_DIR, exist_ok=True)
CONFIG_FILE = os.path.join(DATA_DIR, "config.json")
SESSION_PATH = os.path.join(DATA_DIR, "userbot_session")

DEFAULT_CONFIG = {
    "api_id": "",
    "api_hash": "",
    "phone": "",
    "reply_text": "@tosifnetworkgc JOIN CHAT GROUP",
    "max_tags": 10,
    "cooldown_minutes": 30,
    "min_delay": 3.5,
    "max_delay": 6.5,
    "max_replies_per_minute": 14,
    "ignore_admins": True,
    "ignore_bots": True,
    "active_groups": [],  # list of int chat IDs
    "engine_running": False,
}


def load_config() -> dict:
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
                merged = {**DEFAULT_CONFIG, **saved}
                return merged
        except Exception:
            pass
    return DEFAULT_CONFIG.copy()


def save_config(cfg: dict) -> None:
    with open(CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2)


class BotState:
    def __init__(self):
        self.config = load_config()
        self.client: Optional[TelegramClient] = None
        self.phone_code_hash: Optional[str] = None
        self.me: Optional[dict] = None
        # Per-user state: user_id -> {"tags": int, "skip_next": bool, "cooldown_until": float, "name": str}
        self.user_states: Dict[int, dict] = {}
        # Admin cache: chat_id -> {"ids": set[int], "fetched_at": float}
        self.admin_cache: Dict[int, dict] = {}
        self.reply_timestamps: deque = deque(maxlen=100)
        self.logs: deque = deque(maxlen=120)
        self.flood_wait_until: float = 0.0
        self.send_lock = asyncio.Lock()
        self.total_replies_sent: int = 0
        self.total_skipped: int = 0

    def add_log(self, level: str, group_title: str, user_name: str, detail: str):
        self.logs.appendleft(
            {
                "ts": time.strftime("%H:%M:%S"),
                "level": level,  # TAG, SKIP, COOLDOWN, SYSTEM, WARN
                "group": group_title,
                "user": user_name,
                "detail": detail,
            }
        )


state = BotState()


def build_client(api_id: int, api_hash: str) -> TelegramClient:
    return TelegramClient(
        SESSION_PATH,
        api_id,
        api_hash,
        device_model="Samsung SM-S928B",
        system_version="Android 14",
        app_version="11.4.2",
        lang_code="en",
        system_lang_code="en-US",
    )


async def get_admin_ids(client: TelegramClient, chat_id: int) -> set:
    now = time.time()
    cached = state.admin_cache.get(chat_id)
    if cached and (now - cached["fetched_at"] < 600):
        return cached["ids"]

    admin_ids = set()
    try:
        async for user in client.iter_participants(
            chat_id, filter=types.ChannelParticipantsAdmins
        ):
            admin_ids.add(user.id)
    except Exception:
        pass

    state.admin_cache[chat_id] = {"ids": admin_ids, "fetched_at": now}
    return admin_ids


def pick_reply_variant(template: str) -> str:
    # Supports optional spintax {Option A|Option B} or newline-separated lines if prefixed with MULTI:
    text = template.strip()
    if text.startswith("MULTI:"):
        lines = [line.strip() for line in text[6:].splitlines() if line.strip()]
        if lines:
            return random.choice(lines)
    return text


async def attach_handlers(client: TelegramClient):
    @client.on(events.NewMessage(incoming=True))
    async def on_new_message(event):
        if not state.config.get("engine_running"):
            return
        if not (event.is_group or event.is_channel):
            return

        chat_id = event.chat_id
        active_groups = set(state.config.get("active_groups", []))
        if chat_id not in active_groups:
            return

        sender = await event.get_sender()
        if not sender:
            return

        # Ignore self
        if state.me and getattr(sender, "id", None) == state.me.get("id"):
            return

        # Ignore bots
        if state.config.get("ignore_bots", True) and getattr(sender, "bot", False):
            return

        user_id = getattr(sender, "id", None)
        if not user_id:
            return

        # Ignore channel posts / anonymous admins
        if isinstance(sender, (Channel, Chat)):
            return

        # Ignore group admins
        if state.config.get("ignore_admins", True):
            admins = await get_admin_ids(client, chat_id)
            if user_id in admins:
                return

        first = getattr(sender, "first_name", "") or ""
        last = getattr(sender, "last_name", "") or ""
        username = getattr(sender, "username", "")
        user_label = (f"{first} {last}".strip() or username or str(user_id))

        chat = await event.get_chat()
        group_title = getattr(chat, "title", str(chat_id))

        now = time.time()
        max_tags = int(state.config.get("max_tags", 10))
        cooldown_secs = int(state.config.get("cooldown_minutes", 30)) * 60

        ustate = state.user_states.get(user_id)
        if not ustate:
            ustate = {
                "tags": 0,
                "skip_next": False,
                "cooldown_until": 0.0,
                "name": user_label,
            }
            state.user_states[user_id] = ustate
        else:
            ustate["name"] = user_label

        # Check active 30-min cooldown for THIS specific user
        if ustate["cooldown_until"] > now:
            rem = int(ustate["cooldown_until"] - now)
            mins, secs = divmod(rem, 60)
            state.total_skipped += 1
            state.add_log(
                "COOLDOWN",
                group_title,
                user_label,
                f"User on cooldown ({mins}m {secs}s left) — ignored",
            )
            return
        elif ustate["cooldown_until"] > 0 and ustate["cooldown_until"] <= now:
            # Cooldown expired -> reset cycle
            ustate["tags"] = 0
            ustate["skip_next"] = False
            ustate["cooldown_until"] = 0.0

        # Alternate message check (1st tag -> 2nd skip -> 3rd tag...)
        if ustate["skip_next"]:
            ustate["skip_next"] = False
            state.total_skipped += 1
            state.add_log(
                "SKIP",
                group_title,
                user_label,
                f"Alternate message ignored (Current count: {ustate['tags']}/{max_tags})",
            )
            return

        # Global FloodWait check
        if state.flood_wait_until > time.time():
            return

        # Serialize sends with human jitter & per-minute cap
        async with state.send_lock:
            now_send = time.time()
            if state.flood_wait_until > now_send:
                return

            # Enforce max replies per minute
            rpm_limit = int(state.config.get("max_replies_per_minute", 14))
            while (
                state.reply_timestamps
                and (now_send - state.reply_timestamps[0]) > 60
            ):
                state.reply_timestamps.popleft()

            if len(state.reply_timestamps) >= rpm_limit:
                wait_s = 60 - (now_send - state.reply_timestamps[0]) + 1.0
                if wait_s > 0:
                    await asyncio.sleep(min(wait_s, 15))

            min_d = float(state.config.get("min_delay", 3.5))
            max_d = float(state.config.get("max_delay", 6.5))
            jitter = random.uniform(min(min_d, max_d), max(min_d, max_d))
            await asyncio.sleep(jitter)

            reply_msg = pick_reply_variant(
                state.config.get("reply_text", "@bgmigroup JOIN CHAT GROUP")
            )

            try:
                await event.reply(reply_msg)
                state.reply_timestamps.append(time.time())
                ustate["tags"] += 1
                state.total_replies_sent += 1

                if ustate["tags"] >= max_tags:
                    ustate["cooldown_until"] = time.time() + cooldown_secs
                    ustate["skip_next"] = False
                    state.add_log(
                        "COOLDOWN",
                        group_title,
                        user_label,
                        f"Tag {ustate['tags']}/{max_tags} sent -> 30m cooldown activated",
                    )
                else:
                    ustate["skip_next"] = True
                    state.add_log(
                        "TAG",
                        group_title,
                        user_label,
                        f"Direct reply sent ({ustate['tags']}/{max_tags}) | Next msg will be skipped",
                    )

            except FloodWaitError as fw:
                state.flood_wait_until = time.time() + fw.seconds + 2
                state.add_log(
                    "WARN",
                    group_title,
                    "Anti-Ban Shield",
                    f"Telegram FloodWait triggered — pausing {fw.seconds}s automatically",
                )
            except Exception as err:
                state.add_log(
                    "WARN",
                    group_title,
                    user_label,
                    f"Reply skipped due to error: {str(err)[:80]}",
                )


async def restore_existing_session():
    cfg = state.config
    if cfg.get("api_id") and cfg.get("api_hash"):
        try:
            client = build_client(int(cfg["api_id"]), cfg["api_hash"])
            await client.connect()
            if await client.is_user_authorized():
                me = await client.get_me()
                state.client = client
                state.me = {
                    "id": me.id,
                    "first_name": me.first_name or "",
                    "username": me.username or "",
                    "phone": me.phone or cfg.get("phone", ""),
                }
                await attach_handlers(client)
                state.add_log(
                    "SYSTEM",
                    "Core Engine",
                    state.me["first_name"] or "Account",
                    "Existing Telegram session restored automatically",
                )
            else:
                await client.disconnect()
        except Exception as e:
            state.add_log("WARN", "Core Engine", "System", f"Session restore skipped: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await restore_existing_session()
    yield
    if state.client:
        await state.client.disconnect()


app = FastAPI(title="Telegram Smart Auto-Tagger", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class SendCodeReq(BaseModel):
    api_id: int
    api_hash: str
    phone: str


class VerifyCodeReq(BaseModel):
    code: str
    password: Optional[str] = None


class SettingsReq(BaseModel):
    reply_text: str
    max_tags: int = 10
    cooldown_minutes: int = 30
    min_delay: float = 3.5
    max_delay: float = 6.5
    max_replies_per_minute: int = 14
    ignore_admins: bool = True
    ignore_bots: bool = True


class GroupsReq(BaseModel):
    active_groups: List[int]


@app.get("/")
async def index():
    return FileResponse("static/index.html")


@app.get("/api/status")
async def get_status():
    now = time.time()
    active_cooldowns = []
    tracked_users = []

    for uid, u in state.user_states.items():
        rem = max(0, int(u["cooldown_until"] - now))
        item = {
            "user_id": uid,
            "name": u["name"],
            "tags": u["tags"],
            "skip_next": u["skip_next"],
            "cooldown_remaining": rem,
        }
        tracked_users.append(item)
        if rem > 0:
            active_cooldowns.append(item)

    tracked_users.sort(key=lambda x: (x["cooldown_remaining"] > 0, x["tags"]), reverse=True)

    return {
        "connected": bool(state.client and state.me),
        "me": state.me,
        "engine_running": state.config.get("engine_running", False),
        "config": {
            "reply_text": state.config.get("reply_text"),
            "max_tags": state.config.get("max_tags"),
            "cooldown_minutes": state.config.get("cooldown_minutes"),
            "min_delay": state.config.get("min_delay"),
            "max_delay": state.config.get("max_delay"),
            "max_replies_per_minute": state.config.get("max_replies_per_minute"),
            "ignore_admins": state.config.get("ignore_admins"),
            "ignore_bots": state.config.get("ignore_bots"),
            "active_groups": state.config.get("active_groups", []),
        },
        "stats": {
            "total_replies_sent": state.total_replies_sent,
            "total_skipped": state.total_skipped,
            "active_groups_count": len(state.config.get("active_groups", [])),
            "active_cooldowns_count": len(active_cooldowns),
            "flood_wait_remaining": max(0, int(state.flood_wait_until - now)),
        },
        "tracked_users": tracked_users[:30],
        "logs": list(state.logs),
    }


@app.post("/api/auth/send-code")
async def send_code(req: SendCodeReq):
    try:
        if state.client:
            await state.client.disconnect()

        client = build_client(req.api_id, req.api_hash)
        await client.connect()

        state.config["api_id"] = str(req.api_id)
        state.config["api_hash"] = req.api_hash.strip()
        state.config["phone"] = req.phone.strip()
        save_config(state.config)

        if await client.is_user_authorized():
            me = await client.get_me()
            state.client = client
            state.me = {
                "id": me.id,
                "first_name": me.first_name or "",
                "username": me.username or "",
                "phone": me.phone or req.phone,
            }
            await attach_handlers(client)
            return {"status": "authorized", "me": state.me}

        sent = await client.send_code_request(req.phone.strip())
        state.client = client
        state.phone_code_hash = sent.phone_code_hash
        return {"status": "code_sent"}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/auth/verify")
async def verify_code(req: VerifyCodeReq):
    if not state.client:
        raise HTTPException(status_code=400, detail="Send OTP code first.")

    phone = state.config.get("phone", "")
    try:
        try:
            await state.client.sign_in(
                phone=phone,
                code=req.code.strip(),
                phone_code_hash=state.phone_code_hash,
            )
        except SessionPasswordNeededError:
            if not req.password:
                return {"status": "2fa_required"}
            await state.client.sign_in(password=req.password)

        me = await state.client.get_me()
        state.me = {
            "id": me.id,
            "first_name": me.first_name or "",
            "username": me.username or "",
            "phone": me.phone or phone,
        }
        await attach_handlers(state.client)
        state.add_log(
            "SYSTEM",
            "Auth",
            state.me["first_name"] or "User",
            "Telegram account connected successfully",
        )
        return {"status": "authorized", "me": state.me}
    except PhoneCodeInvalidError:
        raise HTTPException(status_code=400, detail="Invalid OTP code.")
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/auth/logout")
async def logout():
    state.config["engine_running"] = False
    save_config(state.config)
    if state.client:
        try:
            await state.client.log_out()
        except Exception:
            await state.client.disconnect()
        state.client = None
    state.me = None
    return {"status": "logged_out"}


@app.get("/api/groups")
async def list_groups():
    if not (state.client and state.me):
        raise HTTPException(status_code=401, detail="Connect Telegram account first.")

    active_set = set(state.config.get("active_groups", []))
    groups = []
    async for dialog in state.client.iter_dialogs():
        if dialog.is_group:
            entity = dialog.entity
            groups.append(
                {
                    "id": dialog.id,
                    "title": dialog.title or "Untitled Group",
                    "members_count": getattr(entity, "participants_count", 0) or 0,
                    "username": getattr(entity, "username", None),
                    "active": dialog.id in active_set,
                }
            )
    return {"groups": groups}


@app.post("/api/groups")
async def update_groups(req: GroupsReq):
    state.config["active_groups"] = req.active_groups
    save_config(state.config)
    state.add_log(
        "SYSTEM",
        "Groups",
        "Config",
        f"Updated active target groups ({len(req.active_groups)} selected)",
    )
    return {"status": "saved", "count": len(req.active_groups)}


@app.post("/api/settings")
async def update_settings(req: SettingsReq):
    state.config.update(req.model_dump())
    save_config(state.config)
    state.add_log(
        "SYSTEM",
        "Rules",
        "Config",
        f"Rules updated: {req.max_tags} tags -> {req.cooldown_minutes}m cooldown ({req.min_delay}s-{req.max_delay}s delay)",
    )
    return {"status": "saved"}


@app.post("/api/engine/toggle")
async def toggle_engine():
    if not (state.client and state.me):
        raise HTTPException(status_code=401, detail="Connect Telegram account first.")
    new_val = not state.config.get("engine_running", False)
    state.config["engine_running"] = new_val
    save_config(state.config)
    state.add_log(
        "SYSTEM",
        "Engine",
        "Controller",
        "Auto-Tagger Engine STARTED" if new_val else "Auto-Tagger Engine PAUSED",
    )
    return {"engine_running": new_val}


@app.post("/api/cooldowns/reset")
async def reset_cooldowns():
    state.user_states.clear()
    state.add_log(
        "SYSTEM",
        "Cooldowns",
        "Controller",
        "All user counters and 30m cooldowns cleared",
    )
    return {"status": "cleared"}


app.mount("/static", StaticFiles(directory="static"), name="static")
