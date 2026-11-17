"""
Telegram self-forwarder + control bot.
- Forwarding runs on YOUR account (Telethon user session) -> destination only ever sees you.
- A private control bot (BOT_TOKEN) gives you a TeleFeed-style button menu to configure everything.
- Config is saved inside your Saved Messages, so Render's wiped disk doesn't matter.
"""
import asyncio, datetime, io, json, os, re, tempfile, threading, time
from http.server import BaseHTTPRequestHandler, HTTPServer
from zoneinfo import ZoneInfo
from telethon import TelegramClient, events, Button
from telethon.errors import FloodWaitError, MessageNotModifiedError
from telethon.sessions import StringSession

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION = os.environ["SESSION_STRING"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
OWNER = int(os.environ.get("OWNER_ID") or 0)          # defaults to your own account id
MAX_FILE_MB = int(os.environ.get("MAX_FILE_MB", "200"))
TZ_NAME = os.environ.get("TZ_NAME", "Asia/Kolkata")
TZ = ZoneInfo(TZ_NAME)

LOOP = asyncio.new_event_loop()          # Python 3.14+ no longer creates one automatically
asyncio.set_event_loop(LOOP)

user = TelegramClient(StringSession(SESSION), API_ID, API_HASH)
bot = TelegramClient(StringSession(), API_ID, API_HASH)
user.parse_mode = None
bot.parse_mode = None

IDS = {"me": 0, "bot": 0}
NEVER = {777000}   # Telegram service chat (login codes) is never forwarded
FILTER_TYPES = ["text", "forwards", "audio", "voice", "animation", "video", "photo", "caption",
                "sticker", "document", "polls", "reply", "urls", "hashtag"]
FILTER_NAMES = {"text": "Text", "forwards": "Forwards", "audio": "Audio", "voice": "Voicenotes", "animation": "Animations",
                "video": "Videos", "photo": "Photos", "caption": "Caption", "sticker": "Stickers", "document": "Document",
                "polls": "Polls", "reply": "Reply", "urls": "Urls", "hashtag": "Hashtag"}
CLEAN_TYPES = ["audio", "video", "voice", "animation", "photo", "sticker", "document", "text", "caption"]
ROUTE_DEFAULT = {"src": [], "dst": [], "private": False, "enabled": True,
                 "white": [], "black": [], "replace": [], "delay": 0, "skip": [], "sched": "",
                 "rmlines": [], "users": None, "wm": None, "clean": [], "topics": {}, "dst_topics": {}}
cfg = {"running": True, "outgoing": False, "sender": True, "routes": {}}
cfg_msg_id = None
MARK = "#TELEFEED_CFG\n"
save_lock = asyncio.Lock()
pending = {}

# ---------------------------------------------------------------- persistence
async def load_cfg():
    global cfg, cfg_msg_id
    async for m in user.iter_messages("me", search="#TELEFEED_CFG", limit=10):
        if m.out and (m.message or "").startswith(MARK):
            try:
                data = json.loads(m.message[len(MARK):])
                cfg.update(data)
                cfg["routes"] = {k: {**json.loads(json.dumps(ROUTE_DEFAULT)), **v} for k, v in cfg["routes"].items()}
                cfg_msg_id = m.id
                return
            except Exception as ex:
                print("config load error:", ex)

async def save():
    global cfg_msg_id
    async with save_lock:
        text = MARK + json.dumps(cfg, separators=(",", ":"))
        try:
            if cfg_msg_id:
                await user.edit_message("me", cfg_msg_id, text)
            else:
                cfg_msg_id = (await user.send_message("me", text)).id
        except MessageNotModifiedError:
            pass
        except Exception as ex:
            print("config save error:", ex)

# ---------------------------------------------------------------- forwarding logic
def msg_type(m):
    if m.gif: return "animation"
    if m.sticker: return "sticker"
    if m.voice: return "voice"
    if m.audio: return "audio"
    if m.video or m.video_note: return "video"
    if m.photo: return "photo"
    if m.document: return "document"
    return "text"

def match_list(text, items):
    for it in items:
        if len(it) > 1 and it.startswith('"') and it.endswith('"'):
            if it[1:-1].lower() in text.lower(): return True
        else:
            try:
                if re.search(it, text, re.I | re.S): return True
            except re.error:
                pass
    return False

def in_schedule(sched):
    m = re.match(r"\s*(\d{1,2}):(\d{2})\s*-\s*(\d{1,2}):(\d{2})\s*$", sched or "")
    if not m: return True
    a = datetime.time(int(m[1]), int(m[2])); b = datetime.time(int(m[3]), int(m[4]))
    now = datetime.datetime.now(TZ).time()
    return (a <= now <= b) if a <= b else (now >= a or now <= b)

URL_RE = re.compile(r"https?://|www\.|t\.me/", re.I)

def tags_of(m):
    t = {msg_type(m)}
    txt = m.message or ""
    if m.fwd_from: t.add("forwards")
    if m.is_reply: t.add("reply")
    if m.poll: t.add("polls"); t.discard("text")
    if txt and (m.photo or m.document): t.add("caption")
    if URL_RE.search(txt) or any(type(x).__name__ in ("MessageEntityUrl", "MessageEntityTextUrl") for x in (m.entities or [])):
        t.add("urls")
    if re.search(r"(?<!\w)#\w", txt): t.add("hashtag")
    return t

def topic_of(m):
    rt = m.reply_to
    if not rt or not getattr(rt, "forum_topic", False): return 1      # General topic
    return getattr(rt, "reply_to_top_id", None) or rt.reply_to_msg_id

def passes(r, m):
    text = m.message or ""
    if set(r["skip"]) & tags_of(m): return False
    wanted = (r.get("topics") or {}).get(str(m.chat_id))
    if wanted and topic_of(m) not in wanted: return False
    if r["white"] and not match_list(text, r["white"]): return False
    if r["black"] and match_list(text, r["black"]): return False
    return in_schedule(r["sched"])

def transform(r, text):
    for line in r["replace"]:
        m = re.fullmatch(r'"(.*)","(.*)"', line.strip())
        try:
            if m: text = text.replace(m[1], m[2])
            elif "=" in line:
                pat, rep_ = line.rsplit("=", 1)
                text = re.sub(pat, rep_, text)
        except re.error:
            pass
    return text

# ---- Remove Lines: a line is dropped if ALL comma-separated terms of ANY rule appear in it
def term_in(term, line):
    if term.lower().startswith("re:"):
        try: return bool(re.search(term[3:], line, re.I))
        except re.error: return False
    return term.lower() in line.lower()

def remove_lines(r, text):
    rules = r.get("rmlines") or []
    if not rules or not text: return text
    keep = []
    for line in text.split("\n"):
        drop = False
        for rule in rules:
            terms = [t.strip() for t in rule.split(",") if t.strip()]
            if terms and all(term_in(t, line) for t in terms):
                drop = True; break
        if not drop: keep.append(line)
    return "\n".join(keep)

# ---- Selectusers
perm_cache = {}
async def sender_ok(r, m):
    u = r.get("users")
    if not u: return True
    sid = m.sender_id
    is_bot = is_admin = False
    if sid is None or sid == m.chat_id:
        is_admin = True                      # channel post / anonymous admin
    else:
        if u["kind"] == "bots":
            try: is_bot = bool(getattr(await m.get_sender(), "bot", False))
            except Exception: pass
        if u["kind"] == "admins" and (m.is_group or m.is_channel):
            hit = perm_cache.get((m.chat_id, sid))
            if hit and time.time() - hit[0] < 300:
                is_admin = hit[1]
            else:
                try:
                    p = await user.get_permissions(m.chat_id, sid)
                    is_admin = bool(p and p.is_admin)
                except Exception:
                    is_admin = False
                perm_cache[(m.chat_id, sid)] = (time.time(), is_admin)
    in_kind = {"all": True, "bots": is_bot, "admins": is_admin}[u["kind"]]
    selected = in_kind and (not u["ids"] or sid in u["ids"])
    return selected if u["mode"] == "white" else not selected

# ---- Watermark (needs Pillow)
wm_cache = {}
async def get_logo(mid):
    if mid not in wm_cache:
        m = await user.get_messages("me", ids=mid)
        wm_cache[mid] = await user.download_media(m, file=bytes) if m else None
    return wm_cache[mid]

def is_wm_image(m):
    if m.photo: return True
    mime = getattr(m.document, "mime_type", "") or ""
    return bool(m.document and mime.startswith("image/") and not mime.endswith("gif") and not m.sticker and not m.gif)

def apply_wm(path, wm, logo_bytes):
    from PIL import Image, ImageDraw, ImageFont
    base = Image.open(path).convert("RGBA")
    w, h = base.size
    alpha = int(255 * wm["opacity"] / 100)
    if logo_bytes:
        tile = Image.open(io.BytesIO(logo_bytes)).convert("RGBA")
        lw = max(16, int(w * wm["scale"] / 100))
        tile = tile.resize((lw, max(1, int(tile.height * lw / tile.width))))
        tile.putalpha(tile.getchannel("A").point(lambda p: p * alpha // 255))
    else:
        fs = max(12, int(w * wm["scale"] / 400))
        try: font = ImageFont.load_default(size=fs)
        except TypeError: font = ImageFont.load_default()
        l, t, r_, b_ = ImageDraw.Draw(Image.new("RGBA", (1, 1))).textbbox((0, 0), wm["text"], font=font)
        tile = Image.new("RGBA", (r_ - l + 6, b_ - t + 6), (0, 0, 0, 0))
        dr = ImageDraw.Draw(tile)
        dr.text((3 - l, 3 - t), wm["text"], font=font, fill=(0, 0, 0, alpha))
        dr.text((2 - l, 2 - t), wm["text"], font=font, fill=(255, 255, 255, alpha))
    tw, th = tile.size
    mg = max(8, w // 50)
    x = {"tl": mg, "bl": mg, "tr": w - tw - mg, "br": w - tw - mg, "c": (w - tw) // 2}[wm["pos"]]
    y = {"tl": mg, "tr": mg, "bl": h - th - mg, "br": h - th - mg, "c": (h - th) // 2}[wm["pos"]]
    layer = Image.new("RGBA", base.size, (0, 0, 0, 0))
    layer.paste(tile, (x, y), tile)
    out = path + ".wm.jpg"
    Image.alpha_composite(base, layer).convert("RGB").save(out, "JPEG", quality=92)
    return out

# ---- sending
async def send_one(dst, msgs, text, ents, r=None):
    """By-reference re-send (no download). Watermarked images and protected-chat media are
    downloaded into a temp folder that is deleted automatically afterwards."""
    clean = set((r or {}).get("clean") or [])
    media = [m for m in msgs if (m.photo or m.document) and msg_type(m) not in clean]
    kw = {"formatting_entities": ents} if ents else {"parse_mode": None}
    dtopic = ((r or {}).get("dst_topics") or {}).get(str(dst))
    if dtopic and dtopic > 1: kw["reply_to"] = dtopic          # post inside that forum topic
    if not media:
        if text.strip(): await user.send_message(dst, text, **kw)
        return
    wm = (r or {}).get("wm")
    wm_on = bool(wm and (wm.get("text") or wm.get("img")))
    logo = await get_logo(wm["img"]) if wm_on and wm.get("img") else None
    loop = asyncio.get_running_loop()
    with tempfile.TemporaryDirectory() as tmp:
        files = []
        for m in media:
            if wm_on and is_wm_image(m):
                try:
                    p = await user.download_media(m, file=tmp + "/")
                    files.append(await loop.run_in_executor(None, apply_wm, p, wm, logo))
                    continue
                except Exception as ex:
                    print("watermark error:", ex)
            files.append(m.media)
        try:
            await user.send_file(dst, files if len(files) > 1 else files[0], caption=text, **kw)
        except FloodWaitError:
            raise
        except Exception:
            if any(m.file and m.file.size and m.file.size > MAX_FILE_MB * 1024 * 1024 for m in media):
                print("skipped: file larger than MAX_FILE_MB"); return
            files = [f if isinstance(f, str) else await user.download_media(m, file=tmp + "/")
                     for f, m in zip(files, media)]
            await user.send_file(dst, files if len(files) > 1 else files[0], caption=text, **kw)
    # tmp folder and every file in it are gone here

async def deliver(r, msgs, text0, prefix):
    if r["delay"]: await asyncio.sleep(r["delay"])
    clean = set(r.get("clean") or [])
    any_media = any(m.photo or m.document for m in msgs)
    has_media = any((m.photo or m.document) and msg_type(m) not in clean for m in msgs)
    body = transform(r, remove_lines(r, text0))
    if ("text" in clean and not any_media) or ("caption" in clean and any_media): body = ""
    text = (prefix + body) if (body.strip() or has_media) else ""
    ents = msgs[0].entities if text == text0 else None
    for dst in r["dst"]:
        for _ in range(2):
            try:
                await send_one(dst, msgs, text, ents, r); break
            except FloodWaitError as ex:
                await asyncio.sleep(ex.seconds + 1)
            except Exception as ex:
                print("send error:", ex); break

# ---- Clone (copy history oldest -> newest using the redirection's own rules)
clones = {}
CLONE_PAUSE = float(os.environ.get("CLONE_PAUSE", "1.5"))

async def clone_send(r, msgs, st):
    first = msgs[0]
    r2 = {**r, "sched": "", "delay": 0}
    if passes(r2, first) and await sender_ok(r2, first):
        await deliver(r2, msgs, first.message or "", "")
        st["done"] += 1
        await asyncio.sleep(CLONE_PAUSE)

async def run_clone(name, start, stop):
    st = clones[name]
    try:
        r = cfg["routes"][name]
        for src in r["src"]:
            buf = []
            async for m in user.iter_messages(src, reverse=True, min_id=max(start - 1, 0), max_id=(stop + 1 if stop else 0)):
                if st["stop"]: break
                if m.action: continue
                if buf and (m.grouped_id is None or m.grouped_id != buf[0].grouped_id):
                    await clone_send(r, buf, st); buf = []
                buf.append(m)
                if m.grouped_id is None:
                    await clone_send(r, buf, st); buf = []
            if buf and not st["stop"]: await clone_send(r, buf, st)
            if st["stop"]: break
        await bot.send_message(OWNER, f"Clone '{name}' {'stopped' if st['stop'] else 'finished'}: {st['done']} messages copied.")
    except Exception as ex:
        await bot.send_message(OWNER, f"Clone '{name}' failed: {ex}")
    finally:
        clones.pop(name, None)

def start_clone(name, start, stop):
    r = cfg["routes"][name]
    if name in clones: return "A clone is already running for this redirection."
    if not r["src"] or not r["dst"]:
        return "Needs at least one real source ID and a destination ('private' can't be cloned)."
    clones[name] = {"stop": False, "done": 0}
    clones[name]["task"] = asyncio.create_task(run_clone(name, start, stop))
    return "Clone started. I'll message you when it finishes."

async def process(msgs):
    if not cfg["running"]: return
    first = msgs[0]
    cid = first.chat_id
    if cid in (IDS["me"], IDS["bot"]) or cid in NEVER: return
    text0, kind = first.message or "", msg_type(first)
    jobs = []
    for r in cfg["routes"].values():
        if not r["enabled"] or cid in r["dst"]: continue
        hit = cid in r["src"] or (r["private"] and first.is_private and (cfg["outgoing"] or not first.out))
        if not hit or not passes(r, first) or not await sender_ok(r, first): continue
        prefix = ""
        if r["private"] and first.is_private and cid not in r["src"] and cfg["sender"]:
            chat = await first.get_chat()
            name = " ".join(filter(None, [getattr(chat, "first_name", ""), getattr(chat, "last_name", "")])) or "Unknown"
            prefix = f"[{name}] "
        jobs.append(deliver(r, msgs, text0, prefix))
    if jobs: await asyncio.gather(*jobs)

@user.on(events.NewMessage())
async def u_msg(e):
    if e.message.grouped_id: return
    await process([e.message])

@user.on(events.Album())
async def u_album(e):
    await process(list(e.messages))

# ---------------------------------------------------------------- control bot UI
WELCOME = ("Your personal Telegram forwarder.\n\n"
           "It reads with YOUR account and posts from YOUR account, so nobody sees a bot.\n"
           "Use the buttons below to set everything up. Start with Chats (to find IDs), then Redirection.")
GUIDE = ("Quick start\n\n"
         "1) Redirection -> Add. Browse chats by type (or type a name to search), tap to select sources,\n"
         "   then pick destinations and Confirm. Tick 'All private chats' to forward every private chat.\n"
         "   Settings -> pick a setup to open its menu (filters, cleaner, rename, delete...).\n"
         "3) Whitelist / Blacklist: one rule per line. \"word\" = contains word (case-insensitive); anything else = regex.\n"
         "4) Transformation: one rule per line.\n"
         "   \"old\",\"new\"   plain replace\n   pattern=replacement   regex replace\n"
         "5) Filters: tap a type to ignore it. Delay: seconds. Scheduler: 09:00 - 21:00.\n"
         "6) Remove Lines: delete whole lines containing words.  Select Users: allow/block by ID, admins or bots.\n"
         "7) Watermark: text or logo on photos/images.  Clone: copy old messages from sources to destination.\n"
         "8) Settings: turn forwarding ON/OFF, include your own messages, add sender names.")

def main_menu():
    B = Button.inline
    return [[B("Redirection", "f:redirection"), B("Transformation", "f:replace")],
            [B("Whitelist", "f:white"), B("Blacklist", "f:black")],
            [B("Remove Lines", "f:rmlines"), B("Select Users", "f:users")],
            [B("Delay", "f:delay"), B("Filters", "f:filters")],
            [B("Scheduler", "f:sched"), B("Watermark", "f:wm")],
            [B("Clone", "f:clone"), B("Chats", "chats")],
            [B("Config", "config"), B("Settings", "settings")],
            [B("Guide", "guide")]]

HOME = [Button.inline("« Menu", "home")]
TITLES = {"redirection": "Redirection", "white": "Whitelist", "black": "Blacklist",
          "replace": "Transformation", "delay": "Delay", "filters": "Filters", "sched": "Scheduler",
          "rmlines": "Remove Lines", "users": "Select Users", "wm": "Watermark", "clone": "Clone",
          "setup": "Settings", "edit": "Edit", "clean": "Cleaner"}
PROMPTS = {
    ("redirection", "add"): "Send a nickname for this redirection (letters, numbers, underscore; max 20 chars).",
    ("redirection", "newroute"): "Now send:  SOURCE - DESTINATION\n\nExamples:\n123,456 - -100789\nprivate - -100789\n\nKeep spaces around the separating dash. Use the word 'private' as source for all your private chats.",
    ("redirection", "change"): "Send the new:  SOURCE - DESTINATION\n\nExample:\n-100111,-100222 - -100333\nprivate - -100333",
    ("white", "add"): "Send rules, one per line. Only messages matching at least one are forwarded.\n\n\"sale\"  -> contains 'sale'\n@\\S+   -> regex",
    ("black", "add"): "Send rules, one per line. Messages matching any are ignored.\n\n\"spam\"  -> contains 'spam'\n(telegram\\.me|t\\.me)/\\w+   -> regex",
    ("replace", "add"): "Send rules, one per line.\n\n\"red\",\"blue\"   -> replace text\n\"red\",\"\"        -> remove text\n(@|www|https?)\\S+=@mychannel   -> regex",
    ("delay", "set"): "Send the delay in seconds (e.g. 30).",
    ("sched", "set"): f"Send the active window, e.g.  09:00 - 21:00   (timezone {TZ_NAME}).",
    ("rmlines", "add"): "Send rules, one per line. A LINE of the message is deleted if it contains ALL comma-separated words of any rule.\n\nExamples:\nadvertisement          -> drop lines containing 'advertisement'\njoin, channel          -> drop lines containing both 'join' and 'channel'\nre:https?://\\S+        -> regex rule (start with re:)",
    ("users", "set"): "Send the rule, one item per line. Keywords: WHITELIST or BLACKLIST (default WHITELIST), ADMINS or BOTS (default everyone), and/or user IDs.\n\nExamples:\nADMINS\nWHITELIST\n\nBLACKLIST\n125412124, 124124124\n\nADMINS\nBLACKLIST   (block all admins)",
    ("wm", "text"): "Send the watermark text.",
    ("setup", "rename"): "Send the new name (letters, numbers, underscore; max 20 chars).",
    ("wm", "img"): "Send your logo as an image. Send it as a FILE (not a compressed photo) to keep transparency.",
    ("clone", "range"): "Send:  START_ID STOP_ID   (message IDs; use 0 for no limit)\n\nExamples:\n0 1000   -> first messages up to ID 1000\n5000 6500   -> from ID 5000 to 6500\n5000   -> from ID 5000 to the end",
}

async def show(e, text, buttons=None):
    try: await e.edit(text, buttons=buttons)
    except MessageNotModifiedError: pass

def describe(r):
    src = (["ALL PRIVATE CHATS"] if r["private"] else []) + [nm(x) + (f" [{len(r['topics'][str(x)])} topics]" if r.get("topics", {}).get(str(x)) else "") for x in r["src"]]
    return f"From: {', '.join(src) or '-'}\nTo: {', '.join(nm(x) + (f" [topic {r['dst_topics'][str(x)]}]" if r.get('dst_topics', {}).get(str(x)) else '') for x in r['dst']) or '-'}"

PAGE = 12
KIND_ICON = {"channel": "📢", "user": "👤", "bot": "🤖", "group": "👥", "topics": "🗂"}
dlg = {"ts": 0, "items": [], "by": {}}
wiz = {}

def nm(i):
    x = dlg["by"].get(i)
    return f"{x[0]} ({i})" if x else str(i)

def cname(i):
    x = dlg["by"].get(i)
    return f"{KIND_ICON.get(x[1], '') if x else ''} {x[0] if x else i}".strip()

def dialog_kind(d):
    if d.is_user: return "bot" if getattr(d.entity, "bot", False) else "user"
    if d.is_group: return "topics" if getattr(d.entity, "forum", False) else "group"
    return "channel"

async def load_dialogs(force=False):
    if force or not dlg["items"] or time.time() - dlg["ts"] > 120:
        items = []
        async for d in user.iter_dialogs(limit=800):
            if d.id in NEVER or d.id == IDS["bot"]: continue
            items.append((d.id, d.name or str(d.id), dialog_kind(d)))
        dlg["items"] = items
        dlg["by"] = {i: (n, k) for i, n, k in items}
        dlg["ts"] = time.time()

async def get_topics(cid):
    from telethon.tl.functions.channels import GetForumTopicsRequest
    ent = await user.get_input_entity(cid)
    res = await user(GetForumTopicsRequest(channel=ent, offset_date=None, offset_id=0, offset_topic=0, limit=100))
    return [(t.id, t.title) for t in res.topics if hasattr(t, "title")]

def next_name():
    n = 1
    while f"guided_setup_{n}" in cfg["routes"]: n += 1
    return f"guided_setup_{n}"

def wiz_start(name=None):
    pending.pop(OWNER, None)
    r = cfg["routes"].get(name) if name else None
    wiz[OWNER] = {"name": name if r else next_name(), "step": "src",
                  "src": list(r["src"]) if r else [], "private": bool(r and r["private"]),
                  "dst": list(r["dst"]) if r else [], "view": None, "page": 0, "items": [],
                  "tfilter": {int(k): list(v) for k, v in (r or {}).get("topics", {}).items()},
                  "dtopic": {int(k): v for k, v in (r or {}).get("dst_topics", {}).items()},
                  "tpick": None, "tprev": None}

def set_view(w, kind=None, names=None):
    if kind:
        w["items"] = [x for x in dlg["items"] if x[2] == kind]; w["view"] = kind
    else:
        w["items"] = [x for x in dlg["items"] if any(n in x[1].lower() for n in names)]; w["view"] = "search"
    w["page"] = 0

def build_screen(w):
    B = Button.inline
    step = w["step"]; sel = w[step]
    if step == "src":
        head = "Select Source Chat\n\nSelect the source chat to forward FROM."
    else:
        srcs = (["All private chats"] if w["private"] else []) + [cname(i) for i in w["src"]]
        head = ("Select Destination Chat\n\nSelect the destination to forward TO.\n"
                "Messages from your source will be sent here.\n\nSource: " + ", ".join(srcs))
    def _lab(i):
        extra = ""
        if step == "src" and w["tfilter"].get(i): extra = f" — {len(w['tfilter'][i])} topic(s)"
        if step == "dst" and w["dtopic"].get(i): extra = f" — topic {w['dtopic'][i]}"
        return cname(i) + extra
    chosen = (["📥 All private chats"] if step == "src" and w["private"] else []) + [_lab(i) for i in sel]
    if w["view"] == "topics" and w.get("tpick"):
        tp = w["tpick"]
        cn = dlg["by"].get(tp["chat"], (str(tp["chat"]),))[0]
        text = f"Topics in {cn}\n\n" + ("Select topics to include:\n(Select none to include every topic.)" if step == "src"
                                         else "Select the topic to send into:")
        rows, row = [], []
        for idx, (tid, title) in enumerate(tp["topics"]):
            mark = "✅ " if step == "src" and tid in tp["sel"] else ""
            row.append(B(mark + title[:26], f"g:top:{idx}"))
            if len(row) == 2: rows.append(row); row = []
        if row: rows.append(row)
        rows.append([B("✅ Done" if step == "src" else "📌 Whole group (General)", "g:tdone")])
        rows.append([B("« Go back", "g:tback")])
        return text, rows
    sel_txt = (f"\n\nSelected ({len(chosen)}):\n" + "\n".join("• " + c for c in chosen)) if chosen else ""
    if w["view"]:
        items = w["items"]
        pages = max(1, -(-len(items) // PAGE))
        w["page"] = max(0, min(w["page"], pages - 1)); pg = w["page"]
        text = head + sel_txt + "\n\nTap to select/deselect." + ("" if items else "\n\nNo chats found.")
        rows, row = [], []
        for idx, (cid, name, kind) in enumerate(items[pg * PAGE:(pg + 1) * PAGE]):
            row.append(B(("✅ " if cid in sel else "") + name[:26], f"g:tog:{idx}"))
            if len(row) == 2: rows.append(row); row = []
        if row: rows.append(row)
        rows.append([B("« Prev", f"g:page:{pg - 1}") if pg > 0 else B("·", "g:noop"), B(f"{pg + 1}/{pages}", "g:noop"),
                     B("Next »", f"g:page:{pg + 1}") if pg < pages - 1 else B("·", "g:noop")])
        rows.append([B("« Go back", "g:home")])
        return text, rows
    tip = ""
    if chosen and step == "src": tip = "\n\nTap ✅ Select Destinations to proceed."
    if chosen and step == "dst": tip = "\n\nTap ✅ Confirm Selection to proceed.\nTap « Go Back to reselect sources.\nTap ❌ Cancel to cancel this command."
    text = head + sel_txt + tip + "\n\nSearch: Type a name or multiple names (comma-separated)\nExample: crypto, news, trading\n\nOr browse by type below."
    rows = []
    if chosen: rows.append([B(f"📋 Show Selected ({len(chosen)})", "g:home")])
    rows += [[B("📢 Channels", "g:type:channel"), B("👤 Users", "g:type:user"), B("🤖 Bots", "g:type:bot")],
             [B("👥 Groups", "g:type:group"), B("🗂 Groups with Topics", "g:type:topics")]]
    if step == "src":
        rows.append([B(("✅ " if w["private"] else "☐ ") + "All private chats", "g:priv")])
        rows.append([B("🔄 Refresh", "g:refresh")] + ([B("✅ Select Destinations →", "g:next")] if (w["src"] or w["private"]) else []))
    else:
        rows.append([B("🔄 Refresh", "g:refresh")])
        rows.append([B("❌ Cancel", "g:cancel")] + ([B("✅ Confirm Selection", "g:confirm")] if chosen else []))
    rows.append([B("« Go Back", "g:back")])
    return text, rows

async def wiz_cb(e, d):
    act = d[1]
    if act in ("new", "edit"):
        await load_dialogs()
        wiz_start(d[2] if act == "edit" else None)
        return await show(e, *build_screen(wiz[OWNER]))
    w = wiz.get(OWNER)
    if act == "noop": return
    if not w:
        return await show(e, "This setup session expired. Start again from Redirection.", [HOME])
    if act == "type": set_view(w, kind=d[2])
    elif act == "page": w["page"] = int(d[2])
    elif act == "tog":
        i = w["page"] * PAGE + int(d[2])
        if i < len(w["items"]):
            cid, _, kind = w["items"][i]; lst = w[w["step"]]
            if cid in lst:
                lst.remove(cid); w["tfilter"].pop(cid, None); w["dtopic"].pop(cid, None)
            elif kind == "topics":
                try: tps = await get_topics(cid)
                except Exception as ex:
                    print("topics error:", ex); tps = []
                if tps:
                    w["tpick"] = {"chat": cid, "topics": tps[:60], "sel": set(w["tfilter"].get(cid, []))}
                    w["tprev"] = w["view"]; w["view"] = "topics"
                else:
                    lst.append(cid)
            else:
                lst.append(cid)
    elif act in ("top", "tdone", "tback"):
        tp = w.get("tpick")
        if not tp:
            w["view"] = None
        elif act == "top":
            tid = tp["topics"][int(d[2])][0]
            if w["step"] == "src":
                tp["sel"].symmetric_difference_update({tid})
            else:
                if tp["chat"] not in w["dst"]: w["dst"].append(tp["chat"])
                w["dtopic"][tp["chat"]] = tid
                w["view"] = w["tprev"]; w["tpick"] = None
        elif act == "tdone":
            cid = tp["chat"]
            if cid not in w[w["step"]]: w[w["step"]].append(cid)
            if w["step"] == "src":
                if tp["sel"]: w["tfilter"][cid] = sorted(tp["sel"])
                else: w["tfilter"].pop(cid, None)
            else:
                w["dtopic"].pop(cid, None)
            w["view"] = w["tprev"]; w["tpick"] = None
        else:
            w["view"] = w["tprev"]; w["tpick"] = None
    elif act == "priv": w["private"] = not w["private"]
    elif act == "home": w["view"] = None
    elif act == "refresh":
        await load_dialogs(True)
        if w["view"] in KIND_ICON: set_view(w, kind=w["view"])
    elif act == "next":
        if not (w["src"] or w["private"]): return await e.answer("Select at least one source", alert=True)
        w["step"] = "dst"; w["view"] = None
    elif act == "back":
        if w["step"] == "dst": w["step"] = "src"; w["view"] = None
        else: wiz.pop(OWNER, None); return await pick_route(e, "redirection")
    elif act == "cancel":
        wiz.pop(OWNER, None); return await show(e, "Cancelled.", [HOME])
    elif act == "confirm":
        if not w["dst"]: return await e.answer("Select at least one destination", alert=True)
        if set(w["dst"]) & set(w["src"]): return await e.answer("A chat can't be both source and destination", alert=True)
        r = cfg["routes"].setdefault(w["name"], json.loads(json.dumps(ROUTE_DEFAULT)))
        r["src"], r["private"], r["dst"] = list(w["src"]), w["private"], list(w["dst"])
        r["topics"] = {str(k): v for k, v in w["tfilter"].items() if k in w["src"]}
        r["dst_topics"] = {str(k): v for k, v in w["dtopic"].items() if k in w["dst"]}
        wiz.pop(OWNER, None); await save()
        return await show(e, f"✅ Redirection '{w['name']}' saved.\n{describe(r)}\n\nOpen its setup menu to add filters, cleaner, transformations, watermark and more.",
                          [[Button.inline("⚙ Setup menu", f"r:setup:{w['name']}")], HOME])
    await show(e, *build_screen(w))

async def pick_route(e, feat):
    B = Button.inline
    if feat == "redirection":
        text = ("Redirection\n\nManage your message forwarding redirections:\n\n"
                "Add: Create a new forward between chats\nEdit: Change sources or destinations\n"
                "Settings: Rename, delete, or configure a redirection")
        return await show(e, text, [[B("📌 Add", "g:new"), B("✏️ Edit", "f:edit")],
                                    [B("« Go Back", "home"), B("⚙ Settings", "f:setup")]])
    rows = []
    for name, r in cfg["routes"].items():
        rows.append([B(("✅ " if r["enabled"] else "⏸ ") + name, f"g:edit:{name}" if feat == "edit" else f"r:{feat}:{name}")])
    rows.append([B("« Go Back", "f:redirection")] if feat in ("setup", "edit") else HOME)
    if not cfg["routes"]:
        return await show(e, "No redirections yet. Use Redirection → Add first.", rows)
    await show(e, f"{TITLES[feat]}: choose a redirection", rows)

async def route_menu(e, feat, name):
    r = cfg["routes"].get(name)
    if not r: return await show(e, "Redirection not found.", [HOME])
    back = Button.inline("« Back", f"r:setup:{name}")
    B = Button.inline
    if feat == "redirection":
        text = f"{name} ({'ON' if r['enabled'] else 'OFF'})\n{describe(r)}"
        rows = [[B("⏯ Turn " + ("OFF" if r["enabled"] else "ON"), f"a:redirection:{name}:toggle")],
                [B("✏️ Change source/dest", f"a:redirection:{name}:change"), B("🗑 Remove", f"a:redirection:{name}:remove")], [back]]
    elif feat in ("white", "black", "replace", "rmlines"):
        body = "\n".join(r[feat])[:3000] or "(empty)"
        text = f"{TITLES[feat]} for {name}:\n\n{body}"
        rows = [[B("➕ Add rules", f"a:{feat}:{name}:add"), B("🧹 Clear", f"a:{feat}:{name}:clear")], [back]]
    elif feat == "delay":
        text = f"Delay for {name}: {r['delay']} seconds"
        rows = [[B("Set", f"a:delay:{name}:set"), B("Remove", f"a:delay:{name}:clear")], [back]]
    elif feat == "sched":
        text = f"Schedule for {name}: {r['sched'] or 'always on'} ({TZ_NAME})"
        rows = [[B("Set", f"a:sched:{name}:set"), B("Remove", f"a:sched:{name}:clear")], [back]]
    elif feat == "users":
        u = r.get("users")
        desc = f"{u['mode'].upper()} | {u['kind'].upper()} | ids: {', '.join(map(str, u['ids'])) or '-'}" if u else "off (everyone allowed)"
        text = f"Select users for {name}: {desc}"
        rows = [[B("Set", f"a:users:{name}:set"), B("Remove", f"a:users:{name}:clear")], [back]]
    elif feat == "wm":
        wm = r.get("wm")
        desc = (("logo image" if wm.get("img") else "text: " + wm.get("text", "")) +
                f" | position {wm['pos']} | size {wm['scale']}% | opacity {wm['opacity']}%") if wm else "off"
        text = f"Watermark for {name}: {desc}\nApplies to photos and image files (not videos, GIFs or stickers)."
        rows = [[B("✍️ Set text", f"a:wm:{name}:text"), B("🖼 Set logo", f"a:wm:{name}:img")]]
        if wm:
            rows += [[B("↖", f"w:{name}:tl"), B("↗", f"w:{name}:tr"), B("⏺", f"w:{name}:c"), B("↙", f"w:{name}:bl"), B("↘", f"w:{name}:br")],
                     [B("Size −", f"w:{name}:small"), B("Size +", f"w:{name}:big"), B("Fainter", f"w:{name}:faint"), B("Bolder", f"w:{name}:vis")],
                     [B("🗑 Remove", f"a:wm:{name}:clear")]]
        rows.append([back])
    elif feat == "clone":
        st = clones.get(name)
        text = f"Clone {name}\n{describe(r)}\n\n" + (f"Running: {st['done']} copied so far" if st else
               "Copies old messages (oldest first) from each source to the destination, applying this redirection's filters and transformations. Sources must be real chat IDs.")
        rows = [[B("▶ Clone all", f"a:clone:{name}:all"), B("🔢 Clone range", f"a:clone:{name}:range")],
                [B("📊 Status", f"a:clone:{name}:status"), B("⏹ Stop", f"a:clone:{name}:stop")], [back]]
    elif feat == "setup":
        text = (f"Setup Menu: {name}\n{describe(r)}\nStatus: {'ON' if r['enabled'] else 'OFF'}\n\n"
                "Redirection: change sources/destinations.\nFilters: ignore messages by type.\n"
                "Cleaner: remove content from messages instead of ignoring them.")
        rows = [[B("Redirection »", f"g:edit:{name}"), B("Filters »", f"r:filters:{name}"), B("Cleaner »", f"r:clean:{name}")],
                [B("Transformation »", f"r:replace:{name}"), B("Remove Lines »", f"r:rmlines:{name}")],
                [B("Whitelist »", f"r:white:{name}"), B("Blacklist »", f"r:black:{name}")],
                [B("Select Users »", f"r:users:{name}"), B("Watermark »", f"r:wm:{name}")],
                [B("Delay »", f"r:delay:{name}"), B("Scheduler »", f"r:sched:{name}"), B("Clone »", f"r:clone:{name}")],
                [B("⏸ Disable" if r["enabled"] else "▶ Enable", f"a:setup:{name}:toggle"),
                 B("✏️ Rename", f"a:setup:{name}:rename"), B("🗑 Delete", f"a:setup:{name}:remove")],
                [B("« Go Back", "f:setup")]]
    elif feat == "clean":
        text = (f"Cleaner Menu: {name}\nInstead of filtering messages, this feature removes the content it matches "
                "and still forwards the rest.\n\nThis feature is active if it says On")
        rows, row = [], []
        for t in CLEAN_TYPES:
            row.append(B(f"{FILTER_NAMES[t]} {'On' if t in r['clean'] else 'Off'}", f"k:{name}:{t}"))
            if len(row) == 2: rows.append(row); row = []
        if row: rows.append(row)
        rows.append([back])
    else:  # filters
        text = (f"Filter Menu: {name}\nGives you the ability to choose between different filtering patterns. "
                "When you turn one filter On it will ignore the message if that particular filter exists on it.\n\n"
                "This feature is active if it says On")
        rows, row = [], []
        for t in FILTER_TYPES:
            row.append(B(f"{FILTER_NAMES[t]} {'On' if t in r['skip'] else 'Off'}", f"t:{name}:{t}"))
            if len(row) == 2: rows.append(row); row = []
        if row: rows.append(row)
        rows.append([back])
    await show(e, text, rows)

async def action(e, feat, name, act):
    r = cfg["routes"].get(name)
    if feat == "clone" and r:
        if act == "all":
            return await show(e, start_clone(name, 0, 0), [Button.inline("« Back", f"r:clone:{name}")])
        if act == "stop":
            if name in clones: clones[name]["stop"] = True
            return await e.answer("Stopping…" if name in clones else "Nothing is running", alert=True)
        if act == "status":
            st = clones.get(name)
            return await e.answer(f"Running: {st['done']} copied so far" if st else "No clone running", alert=True)
    if r and act == "toggle":
        r["enabled"] = not r["enabled"]; await save(); return await route_menu(e, feat, name)
    if r and act == "remove":
        del cfg["routes"][name]; await save(); return await pick_route(e, "redirection")
    if r and act == "clear":
        if feat in ("white", "black", "replace", "rmlines"): r[feat] = []
        elif feat == "users": r["users"] = None
        elif feat == "wm": r["wm"] = None
        elif feat == "delay": r["delay"] = 0
        elif feat == "sched": r["sched"] = ""
        await save(); return await route_menu(e, feat, name)
    wiz.pop(OWNER, None)
    pending[OWNER] = (feat, name, act)
    await show(e, PROMPTS[(feat, act)], [Button.inline("Cancel", "home")])

def settings_menu():
    B = Button.inline
    onoff = lambda v: "ON" if v else "OFF"
    return [[B(f"Forwarding: {onoff(cfg['running'])}", "s:running")],
            [B(f"Forward my own messages: {onoff(cfg['outgoing'])}", "s:outgoing")],
            [B(f"Add sender name (private chats): {onoff(cfg['sender'])}", "s:sender")], HOME]

def config_text():
    if not cfg["routes"]: return "No redirections configured."
    out = [f"Forwarding: {'ON' if cfg['running'] else 'OFF'}"]
    for n, r in cfg["routes"].items():
        out.append(f"\n{n} [{'ON' if r['enabled'] else 'OFF'}]\n{describe(r)}\n"
                   f"whitelist {len(r['white'])} | blacklist {len(r['black'])} | replace {len(r['replace'])}\n"
                   f"delay {r['delay']}s | ignored: {', '.join(r['skip']) or '-'} | schedule: {r['sched'] or 'always'}\n"
                   f"remove-lines {len(r['rmlines'])} | users {'on' if r['users'] else 'off'} | watermark {'on' if r['wm'] else 'off'}")
    return "\n".join(out)

async def send_chats(flt):
    lines = []
    async for d in user.iter_dialogs(limit=600):
        if d.is_user: kind = "bot" if getattr(d.entity, "bot", False) else "user"
        elif d.is_group: kind = "group"
        else: kind = "channel"
        if flt == "all" or flt == kind:
            lines.append(f"{d.id}  {d.name}  [{kind}]")
    if not lines: return await bot.send_message(OWNER, "No chats found.")
    chunk = ""
    for ln in lines:
        if len(chunk) + len(ln) > 3800:
            await bot.send_message(OWNER, chunk); chunk = ""
        chunk += ln + "\n"
    if chunk: await bot.send_message(OWNER, chunk)

@bot.on(events.CallbackQuery())
async def on_cb(e):
    if e.sender_id != OWNER:
        return await e.answer("Not allowed", alert=True)
    d = e.data.decode().split(":")
    k = d[0]
    try:
        if k == "home": pending.pop(OWNER, None); wiz.pop(OWNER, None); await show(e, WELCOME, main_menu())
        elif k == "guide": await show(e, GUIDE, [HOME])
        elif k == "f": await pick_route(e, d[1])
        elif k == "r": await route_menu(e, d[1], d[2])
        elif k == "a": await action(e, d[1], d[2], d[3])
        elif k == "t":
            r = cfg["routes"].get(d[1])
            if r:
                r["skip"].remove(d[2]) if d[2] in r["skip"] else r["skip"].append(d[2])
                await save()
            await route_menu(e, "filters", d[1])
        elif k == "s":
            cfg[d[1]] = not cfg[d[1]]; await save(); await show(e, "Settings", settings_menu())
        elif k == "w":
            r = cfg["routes"].get(d[1]); wm = r and r.get("wm")
            if wm:
                c = d[2]
                if c in ("tl", "tr", "bl", "br", "c"): wm["pos"] = c
                elif c == "big": wm["scale"] = min(60, wm["scale"] + 5)
                elif c == "small": wm["scale"] = max(5, wm["scale"] - 5)
                elif c == "vis": wm["opacity"] = min(100, wm["opacity"] + 10)
                elif c == "faint": wm["opacity"] = max(10, wm["opacity"] - 10)
                await save()
            await route_menu(e, "wm", d[1])
        elif k == "g": await wiz_cb(e, d)
        elif k == "k":
            r = cfg["routes"].get(d[1])
            if r:
                r["clean"].remove(d[2]) if d[2] in r["clean"] else r["clean"].append(d[2])
                await save()
            await route_menu(e, "clean", d[1])
        elif k == "settings": await show(e, "Settings", settings_menu())
        elif k == "config": await show(e, config_text(), [HOME])
        elif k == "chats":
            B = Button.inline
            await show(e, "Which chats?", [[B("All", "c:all"), B("Users", "c:user")],
                       [B("Groups", "c:group"), B("Channels", "c:channel")], [B("Bots", "c:bot")], HOME])
        elif k == "c":
            await e.answer("Fetching…"); await send_chats(d[1])
    except MessageNotModifiedError:
        pass
    except Exception as ex:
        print("callback error:", ex)
    try: await e.answer()
    except Exception: pass

def parse_srcdst(t):
    m = re.match(r"^\s*(.+?)\s+-\s+(.+?)\s*$", t)
    if not m: raise ValueError("Use the format:  SOURCE - DESTINATION  (spaces around the dash)")
    src, private = [], False
    for tok in m[1].split(","):
        tok = tok.strip()
        if tok.lower() == "private": private = True
        else: src.append(int(tok))
    dst = [int(x.strip()) for x in m[2].split(",")]
    if not (src or private): raise ValueError("Need at least one source")
    return src, private, dst

@bot.on(events.NewMessage())
async def on_msg(e):
    if e.sender_id != OWNER or not e.is_private: return
    t = (e.raw_text or "").strip()
    p0 = pending.get(OWNER)
    if p0 and p0[2] == "img" and (e.photo or e.document) and not t.startswith("/"):
        try:
            from PIL import Image
            data = await e.download_media(file=bytes)
            Image.open(io.BytesIO(data)).verify()
            f = io.BytesIO(data); f.name = "watermark.png"
            sm = await user.send_file("me", f, force_document=True)   # stored in Saved Messages
            r = cfg["routes"][p0[1]]
            old = r.get("wm") or {}
            r["wm"] = {"text": "", "img": sm.id, "pos": old.get("pos", "br"),
                       "scale": old.get("scale", 20), "opacity": old.get("opacity", 70)}
            wm_cache.pop(sm.id, None)
            pending.pop(OWNER, None); await save()
            await e.respond("Logo saved ✅", buttons=main_menu())
        except Exception as ex:
            await e.respond(f"❌ Couldn't use that image: {ex}")
        return
    if t.startswith("/"):
        cmd = t.split()[0].split("@")[0].lower()
        pending.pop(OWNER, None); wiz.pop(OWNER, None)
        if cmd == "/chats":
            B = Button.inline
            return await e.respond("Which chats?", buttons=[[B("All", "c:all"), B("Users", "c:user")],
                       [B("Groups", "c:group"), B("Channels", "c:channel")], [B("Bots", "c:bot")]])
        if cmd == "/config": return await e.respond(config_text(), buttons=[HOME])
        if cmd == "/guide": return await e.respond(GUIDE, buttons=[HOME])
        return await e.respond(WELCOME, buttons=main_menu())
    w = wiz.get(OWNER)
    if w and t:
        names = [x.strip().lower() for x in re.split(r"[,\n]", t) if x.strip()]
        await load_dialogs()
        set_view(w, names=names)
        text_, rows_ = build_screen(w)
        return await e.respond(text_, buttons=rows_)
    p = pending.get(OWNER)
    if not p: return await e.respond(WELCOME, buttons=main_menu())
    feat, name, act = p
    reply = "Saved ✅"
    try:
        if (feat, act) == ("setup", "rename"):
            if not re.fullmatch(r"[A-Za-z0-9_]{1,20}", t): raise ValueError("Letters, numbers, underscore only (max 20).")
            if t in cfg["routes"]: raise ValueError("That name already exists.")
            cfg["routes"][t] = cfg["routes"].pop(name)
            pending.pop(OWNER, None); await save()
            return await e.respond(f"Renamed to {t} ✅", buttons=main_menu())
        if (feat, act) == ("redirection", "add"):
            if not re.fullmatch(r"[A-Za-z0-9_]{1,20}", t): raise ValueError("Letters, numbers, underscore only (max 20).")
            if t in cfg["routes"]: raise ValueError("That nickname already exists.")
            pending[OWNER] = ("redirection", t, "newroute")
            return await e.respond(PROMPTS[("redirection", "newroute")], buttons=[Button.inline("Cancel", "home")])
        if feat == "redirection":   # newroute / change
            src, private, dst = parse_srcdst(t)
            r = cfg["routes"].setdefault(name, json.loads(json.dumps(ROUTE_DEFAULT)))
            r["src"], r["private"], r["dst"] = src, private, dst
        else:
            r = cfg["routes"][name]
            if feat in ("white", "black", "replace", "rmlines"):
                r[feat] += [ln.strip() for ln in t.splitlines() if ln.strip()]
            elif feat == "delay":
                r["delay"] = max(0, int(t))
            elif feat == "sched":
                if not re.fullmatch(r"\d{1,2}:\d{2}\s*-\s*\d{1,2}:\d{2}", t): raise ValueError("Use e.g. 09:00 - 21:00")
                r["sched"] = t
            elif feat == "users":
                mode, kind, ids = "white", "all", []
                for ln in t.splitlines():
                    k_ = ln.strip().upper()
                    if not k_: continue
                    if k_ in ("ADMINS", "BOTS"): kind = k_.lower()
                    elif k_ in ("WHITELIST", "BLACKLIST"): mode = "white" if k_ == "WHITELIST" else "black"
                    else:
                        found = re.findall(r"-?\d+", ln)
                        if not found: raise ValueError(f"Can't understand: {ln.strip()}")
                        ids += [int(x) for x in found]
                if kind == "all" and not ids: raise ValueError("Give some user IDs, or ADMINS / BOTS.")
                r["users"] = {"mode": mode, "kind": kind, "ids": ids}
            elif feat == "wm":
                if act != "text": raise ValueError("Please send an image (best as a file, to keep transparency).")
                old = r.get("wm") or {}
                r["wm"] = {"text": t, "img": 0, "pos": old.get("pos", "br"),
                           "scale": old.get("scale", 20), "opacity": old.get("opacity", 70)}
            elif feat == "clone":
                m = re.fullmatch(r"(\d+)(?:\s+(\d+))?", t)
                if not m: raise ValueError("Send like:  1000 5000   (start stop). Use 0 for no limit.")
                reply = start_clone(name, int(m[1]), int(m[2] or 0))
        pending.pop(OWNER, None)
        await save()
        await e.respond(reply, buttons=main_menu())
    except ValueError as ex:
        await e.respond(f"❌ {ex}\nTry again, or /start to cancel.")
    except KeyError:
        pending.pop(OWNER, None); await e.respond("Redirection no longer exists.", buttons=main_menu())

# ---------------------------------------------------------------- Render health endpoint + startup
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
    def log_message(self, *a): pass

async def main():
    global OWNER
    threading.Thread(target=lambda: HTTPServer(("0.0.0.0", int(os.environ.get("PORT", 10000))), H).serve_forever(),
                     daemon=True).start()
    await user.start()
    await bot.start(bot_token=BOT_TOKEN)
    IDS["me"] = (await user.get_me()).id
    IDS["bot"] = (await bot.get_me()).id
    OWNER = OWNER or IDS["me"]
    await load_cfg()
    await user.get_dialogs()          # cache chat entities so IDs resolve
    print("Running. Open your control bot and send /start")
    await asyncio.gather(user.run_until_disconnected(), bot.run_until_disconnected())

if __name__ == "__main__":
    LOOP.run_until_complete(main())
