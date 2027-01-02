"""
Telegram self-forwarder + control bot.
- Forwarding runs on YOUR account (Telethon user session) -> destination only ever sees you.
- A private control bot (BOT_TOKEN) gives you a TeleFeed-style button menu to configure everything.
- Config is saved inside your Saved Messages, so Render's wiped disk doesn't matter.
"""
import traceback, asyncio, base64, contextvars, datetime, hashlib, io, json, os, re, signal, tempfile, threading, time, subprocess, shutil
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo
from telethon import TelegramClient, events, Button
from cryptography.fernet import Fernet
from telethon.errors import (FloodWaitError, MessageNotModifiedError, PhoneCodeExpiredError,
                             PhoneCodeInvalidError, PhoneNumberInvalidError, SessionPasswordNeededError)
from telethon.sessions import StringSession
from telethon.tl.types import (DocumentAttributeAudio, DocumentAttributeVideo,
                               DocumentAttributeSticker, DocumentAttributeFilename,
                               InputStickerSetEmpty, InputDocument, InputMediaDocument)

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION = os.environ["SESSION_STRING"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
# Set a different BOT_INSTANCE_ID on each Render service (e.g. bot_a / bot_b).
# This namespaces Saved Messages config and multi-user registry records.
BOT_INSTANCE_ID = re.sub(r"[^A-Za-z0-9_-]", "_", os.environ.get("BOT_INSTANCE_ID", "default"))[:40] or "default"
OWNER = int(os.environ.get("OWNER_ID") or 0)          # defaults to your own account id
MAX_FILE_MB = int(os.environ.get("MAX_FILE_MB", "200"))
TZ_NAME = os.environ.get("TZ_NAME", "Asia/Kolkata")
TZ = ZoneInfo(TZ_NAME)

LOOP = asyncio.new_event_loop()          # Python 3.14+ no longer creates one automatically
asyncio.set_event_loop(LOOP)

bot = TelegramClient(StringSession(), API_ID, API_HASH)
bot.parse_mode = None
BOTID = {"id": 0}
MAX_USERS = int(os.environ.get("MAX_USERS", "10"))
NOTIFY_LIMIT = int(os.environ.get("NOTIFY_LIMIT", "30"))   # skip notices per 10 minutes before they are batched
START_DELAY = int(os.environ.get("START_DELAY", "25"))   # lets an old instance shut down before we connect
FERNET = Fernet(base64.urlsafe_b64encode(hashlib.sha256(((os.environ.get("ENC_SECRET") or BOT_TOKEN) + "|tf").encode()).digest()))

# Every connected person has their own Ctx (their Telegram client + settings + UI state).
# The names user / cfg / pending / wiz / ... below are proxies to the CURRENT person's Ctx.
_cur = contextvars.ContextVar("cur")

class Ctx:
    def __init__(self, uid, client):
        self.uid = uid
        self.client = client
        self.cfg = {"running": True, "outgoing": False, "sender": True, "routes": {}}
        self.cfg_msg_id = None
        self.lock = asyncio.Lock()
        self.pending, self.wiz, self.clones = {}, {}, {}
        self.dlg = {"ts": 0, "items": [], "by": {}}
        self.ids = {"me": 0, "bot": BOTID["id"]}
        self.perm_cache, self.wm_cache = {}, {}
        self.premium = False

class _P:
    def __init__(self, attr): object.__setattr__(self, "_attr", attr)
    def _t(self): return getattr(_cur.get(), object.__getattribute__(self, "_attr"))
    def __getattr__(self, n): return getattr(self._t(), n)
    def __getitem__(self, k): return self._t()[k]
    def __setitem__(self, k, v): self._t()[k] = v
    def __delitem__(self, k): del self._t()[k]
    def __contains__(self, k): return k in self._t()
    def __iter__(self): return iter(self._t())
    def __len__(self): return len(self._t())
    def __call__(self, *a, **k): return self._t()(*a, **k)

user = _P("client"); cfg = _P("cfg"); pending = _P("pending"); wiz = _P("wiz"); clones = _P("clones")
dlg = _P("dlg"); IDS = _P("ids"); perm_cache = _P("perm_cache"); wm_cache = _P("wm_cache")
ctxs = {}                                   # telegram user id -> Ctx (only connected people)
reg = {"allowed": [], "allow_msg": None, "sess": {}}   # registry, stored in the OWNER's Saved Messages
logins, last_req = {}, {}

def bind(ctx, fn):
    async def run(e):
        tok = _cur.set(ctx)
        try: await fn(e)
        finally: _cur.reset(tok)
    return run
NEVER = {777000}   # Telegram service chat (login codes) is never forwarded
FILTER_TYPES = ["text", "forwards", "audio", "voice", "animation", "video", "photo", "caption",
                "sticker", "document", "polls", "reply", "urls", "hashtag"]
FILTER_NAMES = {"text": "Text", "forwards": "Forwards", "audio": "Audio", "voice": "Voicenotes", "animation": "Animations",
                "video": "Videos", "photo": "Photos", "caption": "Caption", "sticker": "Stickers", "document": "Document",
                "polls": "Polls", "reply": "Reply", "urls": "Urls", "hashtag": "Hashtag"}
CLEAN_TYPES = ["audio", "video", "voice", "animation", "photo", "sticker", "document", "text", "caption"]
ROUTE_DEFAULT = {"src": [], "dst": [], "private": False, "enabled": True,
                 "white": [], "black": [], "replace": [], "delay": 0, "skip": [], "sched": "",
                 "rmlines": [], "users": None, "wm": None, "clean": [], "topics": {}, "dst_topics": {}, "footer": "", "thumb": None, "sender": None}
MARK = f"#TELEFEED_CFG_{BOT_INSTANCE_ID}\n"

# ---------------------------------------------------------------- persistence
MARK_FILE = f"#TELEFEED_CFG_FILE_{BOT_INSTANCE_ID}"

async def _cfg_candidates():
    """Every config message in Saved Messages, newest first (text version or file version)."""
    found = {}
    for q in ("#TELEFEED_CFG", "#TELEFEED_CFG_FILE"):
        try:
            async for m in user.iter_messages("me", search=q, limit=20):
                if m.out and (m.message or "").startswith("#TELEFEED_CFG"): found[m.id] = m
        except Exception as ex:
            print("config search error:", ex)
    if not found:                                   # search can miss -> scan recent history instead
        async for m in user.iter_messages("me", limit=300):
            if m.out and (m.message or "").startswith("#TELEFEED_CFG"): found[m.id] = m
    return [found[i] for i in sorted(found, reverse=True)]

async def load_cfg():
    c = _cur.get()
    for m in await _cfg_candidates():
        try:
            is_file = (m.message or "").startswith(MARK_FILE)
            if is_file: raw = (await user.download_media(m, file=bytes)).decode("utf-8")
            else: raw = m.message[len(MARK):] if m.message.startswith(MARK) else None
            if raw is None: continue
            data = json.loads(raw)
            cfg.update(data)
            cfg["routes"] = {k: {**json.loads(json.dumps(ROUTE_DEFAULT)), **v} for k, v in cfg["routes"].items()}
            c.cfg_msg_id, c.cfg_is_file = m.id, is_file
            print(f"[CONFIG] restored from Saved Messages msg={m.id}; routes={len(cfg.get('routes', {}))}; "
                  f"sender_filters={sum(1 for rr in cfg.get('routes', {}).values() if rr.get('users'))}", flush=True)
            return
        except Exception as ex:
            print("config load error (trying an older copy):", ex)

async def _drop_cfg_msg(c, keep_id):
    if c.cfg_msg_id and c.cfg_msg_id != keep_id:
        try: await c.client.delete_messages("me", c.cfg_msg_id)
        except Exception: pass

async def save():
    c = _cur.get()
    async with c.lock:
        body = json.dumps(c.cfg, separators=(",", ":"), ensure_ascii=False)      # ensure_ascii=False: fancy fonts/Hindi stay short
        try:
            if len(MARK + body) <= 3900:                                         # fits one Telegram message
                try:
                    if c.cfg_msg_id and not getattr(c, "cfg_is_file", False):
                        await c.client.edit_message("me", c.cfg_msg_id, MARK + body)
                        saved_id = c.cfg_msg_id
                    else:
                        new = await c.client.send_message("me", MARK + body)
                        await _drop_cfg_msg(c, new.id); c.cfg_msg_id, c.cfg_is_file = new.id, False
                        saved_id = new.id
                    # Read-after-write verification prevents silently claiming a save
                    # when Telegram did not retain the latest filter configuration.
                    check = await c.client.get_messages("me", ids=saved_id)
                    if not check or not (check.message or "").startswith(MARK):
                        raise RuntimeError("Saved Messages verification failed")
                    if json.loads(check.message[len(MARK):]) != c.cfg:
                        raise RuntimeError("Saved Messages contains an older configuration")
                    return
                except MessageNotModifiedError:
                    return
            f = io.BytesIO(body.encode("utf-8")); f.name = "telefeed_config.json"   # too long for a message -> store as a file
            new = await c.client.send_file("me", f, caption=MARK_FILE, force_document=True)
            await _drop_cfg_msg(c, new.id); c.cfg_msg_id, c.cfg_is_file = new.id, True
        except Exception as ex:
            print("config save error:", ex)
            try: await bot.send_message(c.uid, f"⚠️ Your settings could NOT be saved ({type(ex).__name__}: {ex}). They will be lost on restart.")
            except Exception: pass

# ---------------------------------------------------------------- forwarding logic
def is_sticker_message(m):
    """Recognize static, animated and WEBM video stickers from all Telegram markers."""
    if getattr(m, "sticker", None):
        return True
    doc = getattr(m, "document", None)
    attrs = getattr(doc, "attributes", None) or []
    for a in attrs:
        # Class-name/constructor fallback handles TL layer/version differences.
        cls = type(a).__name__.lower()
        constructor = getattr(a, "CONSTRUCTOR_ID", None)
        if isinstance(a, DocumentAttributeSticker) or "documentattributesticker" in cls or constructor == 0x6319d612:
            return True
    # Some Telethon versions expose the sticker flag on the media/document wrapper.
    for obj in (getattr(m, "media", None), doc):
        if obj is not None and (getattr(obj, "sticker", False) or getattr(obj, "is_sticker", False)):
            return True
    return False

def msg_type(m):
    # Sticker attribute must win over WEBM/video detection.
    if is_sticker_message(m): return "sticker"
    if m.gif: return "animation"
    if m.voice: return "voice"
    if m.audio: return "audio"
    if m.video or m.video_note: return "video"
    if m.photo: return "photo"
    if m.document: return "document"
    return "text"

def match_list(text, items):
    for it in items:
        it = it.translate(QUOTE_FIX).strip()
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

def skip_reason(r, m):
    """None = forward it. 'silent' = skip without telling the user. Otherwise a human-readable reason."""
    text = m.message or (poll_plain(m) if getattr(m, "poll", None) else "")
    hit = set(r["skip"]) & tags_of(m)
    if hit: return "filter is On for: " + ", ".join(sorted(hit))
    wanted = (r.get("topics") or {}).get(str(m.chat_id))
    if wanted and topic_of(m) not in wanted: return "silent"          # other topic of a forum group
    if r["white"] and not match_list(text, r["white"]): return "whitelist: no rule matched this message"
    if r["black"] and match_list(text, r["black"]): return "blacklist: a rule matched this message"
    if not in_schedule(r["sched"]): return "outside the scheduled time window"
    return None

def passes(r, m):
    return skip_reason(r, m) is None

INVISIBLE = re.compile("[\u200b\u200e\u200f\u2060\ufeff\u00ad\u202a-\u202e\u2066-\u2069]")   # zero-width / direction marks (ZWJ kept for emoji)
QUOTE_FIX = str.maketrans({"“": '"', "”": '"', "„": '"', "‟": '"', "«": '"', "»": '"'})
RULE_RE = re.compile(r'^\s*"(.*?)"\s*(?:,|->|=>|→)\s*"(.*)"\s*$')
ARROW_RE = re.compile(r"\s*(?:->|=>|→)\s*")
RULE_HELP = ('Use exactly one of these shapes:\n"old","new"\n"old","" (delete)\npattern=replacement (regex)\n\n'
             'Example:\n"Maverick","@Ashiji_07"\n\nSend only the rule - no notes after it.')

def parse_rule(line):
    """-> ("simple", old, new) | ("regex", pattern, replacement) | None (unreadable)."""
    line = line.translate(QUOTE_FIX).strip()
    m = RULE_RE.match(line)
    if m: return ("simple", m[1], m[2]) if m[1] else None
    if ARROW_RE.search(line):                       # old -> new   (quotes optional)
        old, new = ARROW_RE.split(line, 1)
        if "," in old and '"' not in line: return None   # looks like  old,new -> some note  (a mistake)
        old, new = old.strip().strip('"'), new.strip().strip('"')
        return ("simple", old, new) if old else None
    if "=" in line:                                  # regex rule
        pat, rep_ = line.rsplit("=", 1)
        try: re.compile(pat.strip())
        except re.error: return None
        return ("regex", pat.strip(), rep_.strip()) if pat.strip() else None
    if "," in line and '"' not in line and line.count(",") == 1:   # old,new
        old, new = (x.strip() for x in line.split(","))
        return ("simple", old, new) if old else None
    return None

def rules_summary(lines):
    out = []
    for ln in lines:
        p = parse_rule(ln)
        if p is None: out.append(f"⚠️ ignored (unreadable): {ln}")
        elif p[0] == "simple": out.append(f"• \"{p[1]}\" → \"{p[2]}\"" if p[2] else f"• delete \"{p[1]}\"")
        else: out.append(f"• regex {p[1]} → {p[2] or '(nothing)'}")
    return "\n".join(out)

def transform(r, text):
    for line in r["replace"]:
        p = parse_rule(line)
        if not p: continue
        try:
            if p[0] == "simple":   # plain, case-insensitive
                text = re.sub(re.escape(p[1]), lambda _m, rep_=p[2]: rep_, text, flags=re.I)
            else:
                text = re.sub(p[1], p[2], text)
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
async def sender_ok(r, m):
    u = r.get("users")
    if not u: return True

    sid = getattr(m, "sender_id", None)
    sender_ids = set()
    if sid is not None:
        try: sender_ids.add(int(sid))
        except (TypeError, ValueError): pass
    sender_obj = None
    try:
        sender_obj = await m.get_sender()
        sender_id = getattr(sender_obj, "id", None)
        if sender_id is not None: sender_ids.add(int(sender_id))
    except Exception as ex:
        print(f"[USER FILTER] sender lookup failed for message {m.id}: {ex}", flush=True)

    configured_ids = set()
    for value in (u.get("ids") or []):
        try: configured_ids.add(int(str(value).strip()))
        except (TypeError, ValueError): pass
    id_match = bool(sender_ids & configured_ids)
    post_author = (getattr(m, "post_author", None) or "").strip()
    from_peer = getattr(m, "from_id", None)
    authors = {str(x).strip().casefold() for x in (u.get("authors") or []) if str(x).strip()}
    author_match = bool(post_author and post_author.casefold() in authors)
    anonymous_sender = sid is None or (getattr(from_peer, "channel_id", None) is not None and not sender_ids)
    print(f"[USER FILTER DETAIL] chat={m.chat_id} msg={m.id} post_author={post_author!r} from_id={from_peer!r} anonymous={anonymous_sender}", flush=True)

    kind = u.get("kind", "all")
    is_bot = bool(getattr(sender_obj, "bot", False)) if sender_obj else False
    is_admin = False
    if kind == "admins" and sid is not None and (m.is_group or m.is_channel):
        cache_key = (m.chat_id, int(sid))
        hit = perm_cache.get(cache_key)
        if hit and time.time() - hit[0] < 300:
            is_admin = hit[1]
        else:
            try:
                perms = await user.get_permissions(m.chat_id, int(sid))
                is_admin = bool(perms and perms.is_admin)
            except Exception as ex:
                print(f"[USER FILTER] admin lookup failed for sender {sid}: {ex}", flush=True)
            perm_cache[cache_key] = (time.time(), is_admin)

    if configured_ids:
        selected = id_match or (anonymous_sender and author_match)
        # An anonymous sender has no user ID to compare. Under BLACKLIST, do not
        # silently allow an unresolved sender; use AUTHORS tags to permit/block
        # specific signatures, otherwise fail closed for anonymous posts.
        if anonymous_sender and not authors and u.get("mode", "black") == "black":
            selected = True
    elif authors:
        selected = author_match
    elif kind == "bots":
        selected = is_bot
    elif kind == "admins":
        selected = is_admin
    else:
        selected = False

    mode = u.get("mode", "black")
    allowed = (not selected) if mode == "black" else selected
    print(f"[USER FILTER] chat={m.chat_id} msg={m.id} sender_id={sid} resolved_ids={sorted(sender_ids)} configured_ids={sorted(configured_ids)} mode={mode} matched={selected} allowed={allowed}", flush=True)
    return allowed

# ---- Watermark (needs Pillow)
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
VIDEO_EXTS = {".mp4", ".m4v", ".mov", ".avi", ".mkv", ".webm", ".mpeg", ".mpg", ".3gp", ".ts"}

def is_video(m):
    """Recognize native videos and video documents using MIME, attributes or filename."""
    if getattr(m, "gif", False) or is_sticker_message(m):
        return False
    if getattr(m, "video", None) or getattr(m, "video_note", None):
        return True
    d = getattr(m, "document", None)
    if not d:
        return False
    mime = (getattr(d, "mime_type", "") or "").lower()
    if mime.startswith("video/"):
        return True
    attrs = getattr(d, "attributes", None) or []
    if any(isinstance(a, DocumentAttributeVideo) for a in attrs):
        return True
    filename = (getattr(getattr(m, "file", None), "name", "") or "").lower()
    return os.path.splitext(filename)[1] in VIDEO_EXTS or filename.startswith(("video_", "video-"))


def document_reference_media(message):
    """Build InputMediaDocument so Telegram copies the file server-side without re-uploading."""
    doc = getattr(message, "document", None)
    if not doc:
        return message.media
    return InputMediaDocument(
        id=InputDocument(id=doc.id, access_hash=doc.access_hash,
                         file_reference=doc.file_reference),
        ttl_seconds=None
    )


def probe_video(path):
    """Return video stream metadata using ffprobe, or None when this is not a video."""
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return None
    try:
        result = subprocess.run(
            [ffprobe, "-v", "error", "-show_entries",
             "stream=codec_type,width,height,duration:format=duration,format_name",
             "-of", "json", path], capture_output=True, text=True, timeout=45
        )
        if result.returncode != 0:
            return None
        data = json.loads(result.stdout or "{}")
        streams = data.get("streams", [])
        video = next((x for x in streams if x.get("codec_type") == "video"), None)
        if not video:
            return None
        duration = video.get("duration") or (data.get("format", {}) or {}).get("duration") or 0
        return {"duration": max(1, int(float(duration or 0))),
                "w": max(1, int(video.get("width") or 1)),
                "h": max(1, int(video.get("height") or 1)),
                "format": (data.get("format", {}) or {}).get("format_name", "")}
    except Exception as ex:
        print("video probe failed:", type(ex).__name__, ex, flush=True)
        return None


def make_playable_mp4(src, tmp):
    """Create a broadly playable MP4; use stream-copy first, H.264/AAC conversion if needed."""
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return src
    out = os.path.join(tmp, "playable_video.mp4")
    # Remux compatible streams without quality loss. If the source codecs/container
    # cannot be muxed into MP4, convert to H.264/AAC for Telegram's video player.
    cmd = [ffmpeg, "-y", "-v", "error", "-i", src, "-map", "0:v:0", "-map", "0:a?",
           "-c", "copy", "-movflags", "+faststart", out]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
    if r.returncode == 0 and os.path.exists(out) and os.path.getsize(out) > 0:
        return out
    try:
        if os.path.exists(out): os.remove(out)
    except Exception: pass
    cmd = [ffmpeg, "-y", "-v", "error", "-i", src, "-map", "0:v:0", "-map", "0:a?",
           "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
           "-c:a", "aac", "-b:a", "128k", "-pix_fmt", "yuv420p",
           "-movflags", "+faststart", out]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
    if r.returncode != 0 or not os.path.exists(out) or os.path.getsize(out) == 0:
        raise RuntimeError("Could not convert video to playable MP4: " + (r.stderr or "ffmpeg failed")[-700:])
    return out

AUDIO_EXTS = {".mp3", ".m4a", ".aac", ".ogg", ".oga", ".opus", ".flac", ".wav", ".wma", ".amr", ".aiff", ".aif"}
AUDIO_MIME_EXT = {"audio/mpeg": ".mp3", "audio/mp3": ".mp3", "audio/mp4": ".m4a", "audio/x-m4a": ".m4a", "audio/m4a": ".m4a",
                  "audio/aac": ".aac", "audio/ogg": ".ogg", "audio/opus": ".ogg", "audio/flac": ".flac",
                  "audio/wav": ".wav", "audio/x-wav": ".wav"}

def sniff_audio_file(path):
    """Detect common audio containers from file contents, even when the filename has no extension."""
    try:
        with open(path, "rb") as f:
            head = f.read(64)
    except Exception:
        return None
    if head.startswith(b"OggS"):
        return (".ogg", "audio/ogg")
    if head.startswith(b"ID3") or (len(head) > 1 and head[0] == 0xFF and (head[1] & 0xE0) == 0xE0):
        return (".mp3", "audio/mpeg")
    if head.startswith(b"fLaC"):
        return (".flac", "audio/flac")
    if head.startswith(b"RIFF") and head[8:12] == b"WAVE":
        return (".wav", "audio/wav")
    if len(head) >= 12 and head[4:8] == b"ftyp":
        # MP4 *videos* use the very same container, so only the real audio brands count.
        # Never guess for isom / mp41 / mp42 / avc1 ... (those are normally videos).
        if head[8:12] in (b"M4A ", b"M4B ", b"M4P ", b"F4A "):
            return (".m4a", "audio/mp4")
        return None
    if len(head) > 2 and head[0] == 0xFF and (head[1] & 0xF6) == 0xF0:
        return (".aac", "audio/aac")
    return None


def is_audio_file(m):
    """Recognize Telegram audio media and ordinary audio files sent as documents. Videos, GIFs, photos and stickers are never audio."""
    if not getattr(m, "document", None) or getattr(m, "voice", False):
        return False
    if (getattr(m, "video", None) or getattr(m, "video_note", None) or getattr(m, "gif", None)
            or getattr(m, "sticker", None) or getattr(m, "photo", None)):
        return False
    mime = (getattr(m.document, "mime_type", "") or "").lower()
    if mime.startswith(("video/", "image/")):
        return False
    filename = (m.file.name or "") if getattr(m, "file", None) else ""
    ext = os.path.splitext(filename)[1].lower()
    return bool(getattr(m, "audio", False) or mime.startswith("audio/") or ext in AUDIO_EXTS)


async def probe_is_audio(m):
    """Look at only the first 64 KB of a document (never the whole file) to see whether it is audio."""
    try:
        buf = b""
        async for chunk in user.iter_download(m.media, offset=0, limit=1, request_size=64 * 1024):
            buf = bytes(chunk)
            break
        if not buf:
            return False
        with tempfile.NamedTemporaryFile() as tf:
            tf.write(buf); tf.flush()
            return sniff_audio_file(tf.name) is not None
    except Exception as ex:
        print("audio peek failed:", type(ex).__name__, ex, flush=True)
        return False


async def needs_audio_fix(m):
    """True only for audio that Telegram would otherwise show as a plain file (no audio attributes).
    Real audio/voice messages keep being copied by reference; videos, PDFs, photos... are never touched."""
    d = getattr(m, "document", None)
    if not d or getattr(m, "voice", False) or getattr(m, "photo", None) or getattr(m, "video", None) \
            or getattr(m, "video_note", None) or getattr(m, "gif", None) or getattr(m, "sticker", None):
        return False
    if any(isinstance(a, DocumentAttributeAudio) for a in (getattr(d, "attributes", None) or [])):
        return False                                   # already a proper audio track / voice note
    mime = (getattr(d, "mime_type", "") or "").lower()
    if mime.startswith(("video/", "image/")):
        return False
    filename = (m.file.name or "") if getattr(m, "file", None) else ""
    ext = os.path.splitext(filename)[1].lower()
    if mime.startswith("audio/") or ext in AUDIO_EXTS:
        return True                                    # audio, but without the audio attribute
    size = (m.file.size or 0) if getattr(m, "file", None) else 0
    if mime in ("", "application/octet-stream") and ext == "" and 0 < size <= 30 * 1024 * 1024:
        return await probe_is_audio(m)                 # nameless generic file: peek at its first bytes
    return False


def _audio_duration_seconds(path):
    """Read duration with ffprobe first, then Mutagen as a fallback."""
    ffprobe = shutil.which("ffprobe")
    if ffprobe:
        try:
            result = subprocess.run(
                [ffprobe, "-v", "error", "-show_entries", "format=duration",
                 "-of", "default=noprint_wrappers=1:nokey=1", path],
                capture_output=True, text=True, timeout=30
            )
            if result.returncode == 0:
                return max(0, int(float(result.stdout.strip())))
        except Exception:
            pass
    try:
        from mutagen import File as MutagenFile
        info = MutagenFile(path)
        if info and getattr(info, "info", None):
            return max(0, int(info.info.length))
    except Exception:
        pass
    return 0


def _pack_5bit_waveform(values):
    """Pack Telegram voice waveform amplitudes (0..31) into 5-bit little-endian values."""
    out = bytearray()
    accumulator = 0
    bits = 0
    for value in values:
        accumulator |= (max(0, min(31, int(value))) & 31) << bits
        bits += 5
        while bits >= 8:
            out.append(accumulator & 0xFF)
            accumulator >>= 8
            bits -= 8
    if bits:
        out.append(accumulator & 0xFF)
    return bytes(out)


def _voice_waveform(path):
    """Create a compact 100-bar waveform using ffmpeg-decoded PCM."""
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return None
    try:
        result = subprocess.run(
            [ffmpeg, "-v", "error", "-i", path, "-ac", "1", "-ar", "8000",
             "-f", "s16le", "-"],
            capture_output=True, timeout=180
        )
        if result.returncode != 0 or len(result.stdout) < 2:
            return None
        import array
        pcm = array.array("h")
        pcm.frombytes(result.stdout[:len(result.stdout) // 2 * 2])
        count = len(pcm)
        bars = 100
        values = []
        for i in range(bars):
            left = i * count // bars
            right = max(left + 1, (i + 1) * count // bars)
            chunk = pcm[left:right]
            peak = max((abs(x) for x in chunk), default=0)
            values.append(round((peak / 32767) * 31))
        peak_all = max(values, default=1) or 1
        # Normalize gently so quiet but audible recordings still show a visible waveform.
        values = [max(1, min(31, round(v * 31 / peak_all))) for v in values]
        return _pack_5bit_waveform(values)
    except Exception as ex:
        print("voice waveform generation failed:", ex, flush=True)
        return None


def prepare_telegram_voice(path, tmp):
    """
    Prepare an audio file as a Telegram voice-note upload.
    Telegram voice bubbles require OGG/Opus plus DocumentAttributeAudio(voice=True).
    """
    ffmpeg = shutil.which("ffmpeg")
    ffprobe = shutil.which("ffprobe")
    final_path = path
    codec = None

    if ffprobe:
        try:
            probe = subprocess.run(
                [ffprobe, "-v", "error", "-select_streams", "a:0",
                 "-show_entries", "stream=codec_name", "-of", "default=noprint_wrappers=1:nokey=1", path],
                capture_output=True, text=True, timeout=30
            )
            if probe.returncode == 0:
                codec = probe.stdout.strip().splitlines()[0] if probe.stdout.strip() else None
        except Exception:
            pass

    # Keep existing OGG/Opus untouched; convert other codecs/containers when ffmpeg exists.
    is_ogg_opus = codec == "opus" and (path.lower().endswith((".ogg", ".oga", ".opus")) or
                                       (open(path, "rb").read(4) == b"OggS"))
    if not is_ogg_opus and ffmpeg:
        converted = os.path.join(tmp, "telegram_voice.ogg")
        try:
            result = subprocess.run(
                [ffmpeg, "-y", "-v", "error", "-i", path, "-vn", "-ac", "1",
                 "-ar", "48000", "-c:a", "libopus", "-b:a", "32k",
                 "-application", "voip", "-f", "ogg", converted],
                capture_output=True, timeout=300
            )
            if result.returncode == 0 and os.path.isfile(converted) and os.path.getsize(converted) > 0:
                final_path = converted
            else:
                print("audio-to-Opus conversion failed; will use regular audio upload:",
                      result.stderr.decode("utf-8", "replace")[-1200:], flush=True)
                return path, None, _audio_duration_seconds(path), False
        except Exception as ex:
            print("audio-to-Opus conversion failed:", ex, flush=True)
            return path, None, _audio_duration_seconds(path), False
    elif not is_ogg_opus and not ffmpeg:
        print("ffmpeg not installed; cannot convert this codec to Telegram voice-note format", flush=True)
        return path, None, _audio_duration_seconds(path), False

    duration = _audio_duration_seconds(final_path)
    waveform = _voice_waveform(final_path)
    return final_path, waveform, duration, True


def audio_document_attributes(m, file_path=None, voice=False, waveform=None, duration=None, force=False):
    """Build Telegram audio metadata; voice=True creates the compact voice-message bubble."""
    filename = (m.file.name or "") if getattr(m, "file", None) else ""
    title = os.path.splitext(os.path.basename(filename))[0] if filename else None
    if duration is None:
        duration = _audio_duration_seconds(file_path) if file_path else 0
    if voice:
        return [DocumentAttributeAudio(
            duration=max(0, int(duration or 0)),
            voice=True,
            waveform=waveform
        )]
    attrs = list(getattr(m.document, "attributes", None) or [])
    if any(isinstance(a, DocumentAttributeAudio) for a in attrs):
        return attrs
    if not force and not is_audio_file(m):      # force=True: the file's bytes proved it is audio even if Telegram didn't label it
        return attrs
    return [DocumentAttributeAudio(
        duration=max(0, int(duration or 0)),
        voice=False,
        title=title or None,
        performer=None
    )]

# ---- polls: re-created as a real poll (question, options, quiz/multiple choice/anonymous)
def _ptxt(x): return x if isinstance(x, str) else getattr(x, "text", "")

def _pmk(orig, new):
    """Poll texts are plain str on old Telethon and TextWithEntities on new ones."""
    if isinstance(orig, str): return new
    from telethon.tl.types import TextWithEntities
    return TextWithEntities(new, list(getattr(orig, "entities", None) or []) if new == orig.text else [])

def _flag(v): return True if v else None

def poll_plain(m):
    """Question + options as plain text, so Whitelist / Blacklist rules can match polls (they have no message text)."""
    try:
        p = m.poll.poll
        return "\n".join([_ptxt(p.question)] + [_ptxt(a.text) for a in p.answers])
    except Exception:
        return ""

def poll_media(m, r, prefix="", anonymous=False, regular=False):
    from telethon.tl.types import InputMediaPoll, Poll, PollAnswer
    mp = m.poll; p = mp.poll
    qtext = transform(r, _ptxt(p.question))
    q = ((prefix.strip() + " " + qtext) if prefix.strip() else qtext)[:255]
    answers = [PollAnswer(_pmk(a.text, transform(r, _ptxt(a.text))[:100]), a.option) for a in p.answers][:10]
    quiz, correct, sol, sol_ents = bool(p.quiz) and not regular, None, None, None
    if quiz:
        res = getattr(mp, "results", None)
        correct = [x.option for x in (getattr(res, "results", None) or []) if getattr(x, "correct", False)]
        if correct:
            sol, sol_ents = getattr(res, "solution", None), getattr(res, "solution_entities", None)
        else:
            quiz = False          # the right answer is only visible after voting -> copy it as a normal poll
    poll = Poll(id=0, question=_pmk(p.question, q), answers=answers, closed=None,
                public_voters=_flag(p.public_voters and not anonymous), multiple_choice=_flag(p.multiple_choice and not quiz),
                quiz=_flag(quiz))
    return InputMediaPoll(poll=poll, correct_answers=correct if quiz else None,
                          solution=(sol[:200] if quiz and sol else None), solution_entities=(sol_ents if quiz and sol else None))

def poll_text(m, r, prefix=""):
    p = m.poll.poll
    lines = [f"📊 {prefix.strip() + ' ' if prefix.strip() else ''}{transform(r, _ptxt(p.question))}"]
    lines += [f"{i}. {transform(r, _ptxt(a.text))}" for i, a in enumerate(p.answers, 1)]
    return "\n".join(lines)

async def send_poll(dst, m, r, prefix, kw, name=""):
    """Copy a poll. When 'Sender name' is on, the name goes in its own line ABOVE the poll (a polls can't have a caption):
    a short message '👤 Name' is sent first and the poll is attached to it as a reply, so they always stay together."""
    pkw = {k: v for k, v in kw.items() if k == "reply_to"}       # forum topic, if any
    header_sent, ppkw = False, dict(pkw)
    who = prefix.strip()                       # NOT 'name': that is the redirection's name, used in the notice below
    if who:
        if who.startswith("[") and who.endswith("]"): who = who[1:-1]
        try:
            hdr = await user.send_message(dst, f"↪️ {who}" if who.startswith("Forwarded from ") else f"👤 {who}", parse_mode=None, **pkw)
            ppkw, header_sent = {"reply_to": hdr.id}, True
        except FloodWaitError:
            raise
        except Exception as ex:
            print("poll sender line failed:", type(ex).__name__, ex, flush=True)
    last = first_err = None
    for anon, regular in ((False, False), (True, False), (True, True)):    # as is -> anonymous (channels) -> plain poll
        try:
            await user.send_file(dst, poll_media(m, r, "", anon, regular), **ppkw)
            return True
        except FloodWaitError:
            raise
        except Exception as ex:
            last = ex
            first_err = first_err or ex            # the first refusal is the most telling one
            print(f"poll copy failed (anonymous={anon}, plain={regular}): {type(ex).__name__}: {ex}", flush=True)
    await user.send_message(dst, poll_text(m, r, "" if header_sent else prefix) + f"\n\n(could not be copied as a real poll: {type(last).__name__})",
                            parse_mode=None, **ppkw)
    # tell the user WHY Telegram refused (e.g. the destination group doesn't let members send polls)
    why = f"{type(first_err).__name__}: {first_err}"
    hint = ""
    if any(k in why.upper() for k in ("POLL", "RIGHT", "FORBIDDEN", "PERMISSION", "ADMIN")):
        hint = " - check that your account is allowed to send polls in the destination chat"
    await notify_skip(name, [m], f"Telegram refused to create the poll ({why}){hint}. A text copy was sent instead.",
                      dst, title="⚠️ Poll sent as text")
    return True

def is_pdf(m):
    d = m.document
    if not d: return False
    name = (m.file.name or "") if m.file else ""
    return (getattr(d, "mime_type", "") or "") == "application/pdf" or name.lower().endswith(".pdf")

def make_thumb(data):
    from PIL import Image
    im = Image.open(io.BytesIO(data)).convert("RGB")
    im.thumbnail((320, 320))
    out = b""
    for q in (90, 80, 70, 60, 50, 40):
        buf = io.BytesIO(); im.save(buf, "JPEG", quality=q); out = buf.getvalue()
        if len(out) <= 30000: break
    return out

async def get_thumb_path(th, tmp):
    key = f"t{th['img']}"
    if key not in wm_cache:
        m = await user.get_messages("me", ids=th["img"])
        raw = await user.download_media(m, file=bytes) if m else None
        wm_cache[key] = await asyncio.get_running_loop().run_in_executor(None, make_thumb, raw) if raw else None
    if not wm_cache[key]: return None
    p = os.path.join(tmp, "thumb.jpg")
    with open(p, "wb") as f: f.write(wm_cache[key])
    return p

def max_mb():
    return cfg.get("max_mb") or MAX_FILE_MB

def too_big(m):
    return bool(m.file and m.file.size and m.file.size > max_mb() * 1024 * 1024)

class TransferCancelled(Exception):
    """You pressed the Cancel button on a download/upload status message."""

class SkipError(Exception):
    """A message that cannot be sent on purpose (e.g. file too large to re-upload)."""

async def msg_link(m):
    """Link to a message: t.me/username/id, or t.me/c/<id>[/<topic>]/<id> for private channels and groups."""
    try: chat = await m.get_chat()
    except Exception: chat = None
    cid = str(m.chat_id)
    un = getattr(chat, "username", None)
    topic = None
    if cid.startswith("-100"):
        t = topic_of(m); topic = t if t and t > 1 else None
    mid = f"{topic}/{m.id}" if topic else f"{m.id}"
    if un: return f"https://t.me/{un}/{mid}"
    if cid.startswith("-100"): return f"https://t.me/c/{cid[4:]}/{mid}"
    return None          # basic groups and private chats have no message links

async def notify_skip(name, msgs, reason, dst=None, title="⚠️ Message skipped"):
    """Tell the user which message was skipped: redirection, reason, source chat, link. Rate limited."""
    c = _cur.get(); now = time.time(); first = msgs[0]
    c.notes = [x for x in getattr(c, "notes", []) if now - x < 600]
    if len(c.notes) >= NOTIFY_LIMIT:
        c.muted = getattr(c, "muted", 0) + 1
        if not getattr(c, "mute_told", False):
            c.mute_told = True
            try: await bot.send_message(c.uid, "⚠️ Many messages were skipped. Extra notices are held back for a few minutes (a count will follow).")
            except Exception: pass
        return
    c.mute_told = False
    extra = getattr(c, "muted", 0); c.muted = 0
    c.notes.append(now)
    try: chat = await first.get_chat()
    except Exception: chat = None
    src = getattr(chat, "title", None) or " ".join(filter(None, [getattr(chat, "first_name", ""), getattr(chat, "last_name", "")])) or str(first.chat_id)
    link = await msg_link(first)
    snippet = (first.message or "").strip().replace("\n", " ")[:80]
    lines = [title, f"Redirection: {name or '-'}", f"Reason: {reason}", f"From: {src}"]
    if dst is not None: lines.append(f"To: {nm(dst)}")
    if extra: lines.append(f"ℹ️ {extra} other notice(s) were held back before this one")
    if len(msgs) > 1: lines.append(f"Album of {len(msgs)} items (link is to the first)")
    if snippet: lines.append(f"Message: {snippet}")
    lines.append(f"Link: {link}" if link else "Link: not available for this chat type (message id " + str(first.id) + ")")
    try:
        await bot.send_message(c.uid, "\n".join(lines), buttons=[[Button.url("🔗 Open message", link)]] if link else None)
    except Exception as ex:
        print("notify error:", ex)

async def note_big(m, name=""):
    """A thumbnail was skipped (file above the re-upload limit) - the message itself is still forwarded."""
    c = _cur.get()
    if time.time() - getattr(c, "last_note", 0) < 600: return
    c.last_note = time.time()
    mb = (m.file.size or 0) // (1024 * 1024)
    await notify_skip(name, [m], f"thumbnail skipped: file is {mb} MB, above your {max_mb()} MB re-upload limit "
                                 "(message was still forwarded). Raise it in Settings → Max re-upload size.",
                      title="⚠️ Thumbnail skipped")

PROGRESS_MIN_MB = float(os.environ.get("PROGRESS_MIN_MB", "5"))     # no live status for files smaller than this
PROGRESS_EVERY = float(os.environ.get("PROGRESS_EVERY", "3"))        # seconds between status updates

def fmt_size(b):
    b = float(b or 0)
    if b >= 1024 ** 3: return f"{b / 1024 ** 3:.2f} GB"
    return f"{b / 1024 ** 2:.1f} MB"

def fmt_time(sec):
    if sec is None: return "calculating..."
    sec = int(sec)
    h, rem = divmod(sec, 3600); m, s_ = divmod(rem, 60)
    return (f"{h}h " if h else "") + (f"{m}m " if h or m else "") + f"{s_}s"

TRANSFERS = {}      # id -> Progress, so the Cancel button can find its transfer

class Progress:
    """One live status message in your control-bot chat: phase, MB done / total, speed and ETA, plus a Cancel button."""
    def __init__(self, title):
        self.uid = _cur.get().uid; self.title = title
        self.id = os.urandom(4).hex(); self.cancelled = False; TRANSFERS[self.id] = self
        self.msg = None; self.phase = ""; self.speed = 0.0
        self.t0 = self.last_t = self.last_edit = 0.0; self.last_cur = 0
        # Parallel download workers share this Progress object. Serialize message creation/edits.
        self.update_lock = asyncio.Lock()

    def cb(self, phase, total=0):
        st = {"off": 0, "last": 0, "ltot": 0}
        async def _cb(cur, tot):
            if cur < st["last"]: st["off"] += st["ltot"]          # next file of an album started
            st["last"], st["ltot"] = cur, tot
            await self.update(phase, st["off"] + cur, total or tot)
        return _cb

    async def update(self, phase, cur, tot):
        # Multiple DL_WORKERS call this concurrently. Without the lock they can all
        # observe msg=None and each send a separate Telegram progress message.
        async with self.update_lock:
            if self.cancelled:
                raise TransferCancelled()
            if not tot or tot < PROGRESS_MIN_MB * 1024 * 1024:
                return

            now = time.time()
            if phase != self.phase:
                self.phase = phase
                self.t0 = self.last_t = now
                self.last_cur = 0
                self.speed = 0.0
                self.last_edit = 0.0

            if self.msg is not None and now - self.last_edit < PROGRESS_EVERY and cur < tot:
                return

            dt = now - self.last_t
            if dt > 0 and cur > self.last_cur:
                inst = (cur - self.last_cur) / dt
                self.speed = inst if not self.speed else 0.6 * self.speed + 0.4 * inst

            self.last_t = now
            self.last_cur = max(self.last_cur, cur)
            self.last_edit = now
            pct = min(100, int(cur * 100 / tot))
            bar = "█" * (pct // 10) + "░" * (10 - pct // 10)
            eta = ((tot - cur) / self.speed) if self.speed > 0 else None
            text = (f"{phase}\n{self.title}\n\n{bar} {pct}%\n{fmt_size(cur)} / {fmt_size(tot)}\n"
                    f"Speed: {fmt_size(self.speed)}/s\nETA: {fmt_time(eta)}   |   Elapsed: {fmt_time(now - self.t0)}")
            btn = [Button.inline("❌ Cancel", f"xc:{self.id}")]
            try:
                if self.msg is None:
                    # Assign immediately while holding the lock, so only one message is created.
                    self.msg = await bot.send_message(self.uid, text, buttons=btn)
                else:
                    await bot.edit_message(self.uid, self.msg.id, text, buttons=btn)
            except MessageNotModifiedError:
                pass
            except Exception as ex:
                # Progress UI failures must not break the underlying transfer.
                print(f"progress update error [{self.id}]: {type(ex).__name__}: {ex}", flush=True)

    async def close(self):
        TRANSFERS.pop(self.id, None)
        if self.msg:
            try: await bot.delete_messages(self.uid, self.msg)
            except Exception: pass
            self.msg = None

# ---- FLOOD_PREMIUM_WAIT_x: Telegram throttles file speed of non-Premium accounts. Telethon 1.36 doesn't retry it by itself.
FLOOD_PREMIUM_RE = re.compile(r"FLOOD_PREMIUM_WAIT_(\d+)")

def premium_wait(ex):
    m = FLOOD_PREMIUM_RE.search(f"{ex} {getattr(ex, 'message', '')}")
    return int(m[1]) if m else None

def patch_flood(client):
    """Wait and retry the SAME request (one file part) instead of failing the whole upload/download."""
    orig = getattr(client, "_call", None)
    if not orig or getattr(client, "_flood_patched", False): return
    async def _call(*a, **k):
        for _ in range(200):
            try: return await orig(*a, **k)
            except Exception as ex:
                w = premium_wait(ex)
                if w is None: raise
                await asyncio.sleep(min(w, 120) + 1)
        return await orig(*a, **k)
    client._call = _call
    client._flood_patched = True

# ---- parallel chunk download (several 512 KB requests in flight at once; falls back to the normal download on any problem)
DL_WORKERS = int(os.environ.get("DL_WORKERS", "6"))                  # parallel streams per file (1 = off)
PARALLEL_MIN_MB = float(os.environ.get("PARALLEL_MIN_MB", "20"))     # smaller files use the normal download
DL_CHUNK = 512 * 1024

def dl_cb(pr, phase, base, grand):
    async def _cb(cur, tot): await pr.update(phase, base + cur, grand or tot)
    return _cb

async def parallel_download(m, tmp, size, pr, base, grand):
    d = os.path.join(tmp, str(m.id)); os.makedirs(d, exist_ok=True)
    name = os.path.basename((m.file.name or "") if m.file else "") or ("file" + ((m.file.ext or "") if m.file else ""))
    path = os.path.join(d, name)
    nchunks = -(-size // DL_CHUNK)
    workers = max(1, min(DL_WORKERS, nchunks))
    per = -(-nchunks // workers)
    phase = f"⬇️ Downloading (fast, {workers} streams)"
    done = [0]
    with open(path, "wb") as fh:
        fh.truncate(size)
        async def part(k):
            first = k * per
            cnt = min(per, nchunks - first)
            if cnt <= 0: return
            pos, end = first * DL_CHUNK, min(size, (first + cnt) * DL_CHUNK)
            async for chunk in user.iter_download(m.media, offset=pos, limit=cnt, chunk_size=DL_CHUNK,
                                                  request_size=DL_CHUNK, file_size=size):
                chunk = chunk[:max(0, end - pos)]
                fh.seek(pos); fh.write(chunk); pos += len(chunk); done[0] += len(chunk)
                await pr.update(phase, base + done[0], grand or size)
                if pos >= end: break
            if pos != end: raise IOError(f"part {k} ended early ({pos} of {end})")
        tasks = [asyncio.create_task(part(k)) for k in range(workers)]
        try:
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=size / 100_000 + 180)   # stall guard (>= 100 KB/s overall)
        except BaseException:
            for t in tasks: t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
    if done[0] != size or os.path.getsize(path) != size:
        raise IOError(f"size mismatch: got {done[0]} of {size}")
    return path

async def fetch_media(m, tmp, pr, base, grand):
    """Download one message's media. Big documents use parallel chunks; any problem -> normal download."""
    size = (m.file.size or 0) if m.file else 0
    if m.document and DL_WORKERS > 1 and size >= PARALLEL_MIN_MB * 1024 * 1024:
        try:
            return await parallel_download(m, tmp, size, pr, base, grand)
        except (FloodWaitError, TransferCancelled):
            raise
        except Exception as ex:
            print("parallel download failed, using normal mode:", type(ex).__name__, ex)
    return await user.download_media(m, file=tmp + "/", progress_callback=dl_cb(pr, "⬇️ Downloading", base, grand))

async def is_protected(m):
    """True when the source chat has 'Restrict saving content' (noforwards) switched on."""
    if getattr(m, "noforwards", False): return True
    try: return bool(getattr(await m.get_chat(), "noforwards", False))
    except Exception: return False

async def send_plain(dst, f, ms, cap, tmp, extra, name=""):
    """Send by reference when possible; re-upload detected audio with proper Telegram audio attributes."""
    ms = ms if isinstance(ms, list) else [ms]
    send_extra = dict(extra)
    audio_probe_path = None
    audio_mime = None
    audio_ext = None
    force_audio_upload = False
    force_video_upload = False

    # A WEBM video sticker also contains a video attribute. Sticker identity has
    # absolute priority: do not probe, convert, or send it through MP4 handling.
    if len(ms) == 1 and is_sticker_message(ms[0]):
        sticker = ms[0]
        attrs = list(getattr(getattr(sticker, "document", None), "attributes", None) or [])
        if not any(isinstance(a, DocumentAttributeSticker) or "documentattributesticker" in type(a).__name__.lower() for a in attrs):
            attrs.append(DocumentAttributeSticker(alt="", stickerset=InputStickerSetEmpty()))
        sticker_path = await user.download_media(sticker, file=os.path.join(tmp, f"sticker_{sticker.id}.webm"))
        if not sticker_path:
            raise IOError("Could not download original WEBM sticker")
        await user.send_file(dst, sticker_path, caption=cap, force_document=False,
                             mime_type="video/webm", attributes=attrs,
                             supports_streaming=False, **send_extra)
        print(f"[STICKER DETECTED] uploaded as WEBM sticker (message={sticker.id})", flush=True)
        return

    # Telegram sometimes labels a video as a generic document (e.g. "video_918",
    # application/octet-stream). Download and inspect it, then send it with real
    # Telegram video attributes instead of forwarding it as a file attachment.
    source_doc = getattr(ms[0], "document", None) if len(ms) == 1 else None
    source_attrs = getattr(source_doc, "attributes", None) or []
    has_native_video_attribute = any(isinstance(a, DocumentAttributeVideo) for a in source_attrs)
    if (len(ms) == 1 and source_doc and is_video(ms[0])
            and not getattr(ms[0], "video", None)
            and not getattr(ms[0], "video_note", None)
            and not has_native_video_attribute):
        force_video_upload = True
        downloaded = await user.download_media(ms[0], file=tmp + "/")
        if not downloaded:
            raise IOError("Could not download source video")
        meta = probe_video(downloaded)
        if not meta:
            raise RuntimeError("The file looks like a video by name/type, but ffprobe could not find a video stream. Ensure ffmpeg/ffprobe is installed on Render.")
        video_path = make_playable_mp4(downloaded, tmp)
        meta = probe_video(video_path) or meta
        attrs = [a for a in (getattr(ms[0].document, "attributes", None) or [])
                 if not isinstance(a, DocumentAttributeVideo)]
        attrs.append(DocumentAttributeVideo(duration=meta["duration"], w=meta["w"], h=meta["h"], supports_streaming=True))
        send_extra.update(attributes=attrs, force_document=False, supports_streaming=True, mime_type="video/mp4")
        audio_probe_path = video_path
        print(f"[VIDEO DETECTED] sending playable MP4 ({meta['w']}x{meta['h']}, {meta['duration']}s)", flush=True)

    # Only real audio that Telegram would show as a plain file is re-uploaded with audio attributes.
    # Videos, PDFs, photos, zips ... are never touched, and nothing is downloaded just to look at it.
    if len(ms) == 1 and await needs_audio_fix(ms[0]):
        force_audio_upload = True

    if force_audio_upload:
        # Re-upload audio instead of copying a generic document reference, so Telegram
        # receives the audio attribute and the correct container MIME type.
        if not audio_probe_path:
            audio_probe_path = await user.download_media(ms[0], file=tmp + "/")
        if audio_probe_path:
            detected = sniff_audio_file(audio_probe_path)
            if detected:
                audio_ext, audio_mime = detected
            if not audio_ext:
                mt = (getattr(ms[0].document, "mime_type", "") or "").lower()
                if mt in AUDIO_MIME_EXT: audio_ext, audio_mime = AUDIO_MIME_EXT[mt], mt
            if audio_ext:
                root, old_ext = os.path.splitext(audio_probe_path)
                if old_ext.lower() != audio_ext:
                    renamed = root + audio_ext
                    os.replace(audio_probe_path, renamed)
                    audio_probe_path = renamed
            if audio_ext == ".ogg":      # Ogg/Opus recordings are voice notes; music files (mp3, m4a...) stay normal audio tracks
                voice_path, waveform, voice_duration, can_voice = prepare_telegram_voice(audio_probe_path, tmp)
            else:
                voice_path, waveform, voice_duration, can_voice = audio_probe_path, None, None, False
            if can_voice:
                audio_probe_path = voice_path
                send_extra.update(
                    attributes=audio_document_attributes(
                        ms[0], audio_probe_path, voice=True,
                        waveform=waveform, duration=voice_duration
                    ),
                    force_document=False,
                    mime_type="audio/ogg"
                )
                print(
                    f"[AUDIO DETECTED] {audio_ext or 'audio'}; sending as Telegram voice note "
                    f"(duration={voice_duration}s, waveform={'yes' if waveform else 'unavailable'})",
                    flush=True
                )
            else:
                send_extra.update(
                    attributes=audio_document_attributes(ms[0], audio_probe_path, force=True),
                    force_document=False,
                )
                if audio_mime:
                    send_extra["mime_type"] = audio_mime
                print(f"[AUDIO DETECTED] {audio_ext or 'audio'}; sending as playable audio track (voice-note conversion unavailable)", flush=True)

    # Normal media still uses Telegram's server-side reference copy (no local upload).
    # Audio is deliberately uploaded with attributes to avoid it becoming a generic file.
    if not force_audio_upload and not force_video_upload:
        try:
            await user.send_file(dst, f, caption=cap, **send_extra)
            print(f"[REFERENCE SUCCESS] destination={dst} file={name or 'media'} sent by reference (no upload)", flush=True)
            return
        except FloodWaitError:
            raise
        except Exception as ex1:
            first_err = f"{type(ex1).__name__}: {ex1}"
            if await is_protected(ms[0]):
                first_err = f"source chat has 'Restrict saving content' ON ({first_err})"
            print(f"[REFERENCE FAILED] destination={dst} file={name or 'media'}; re-uploading: {first_err}", flush=True)
    elif force_audio_upload:
        first_err = "audio re-upload required to apply Telegram audio metadata"
    else:
        first_err = "video re-upload required to send as playable MP4"

    big = [m for m in ms if too_big(m)]
    if big:
        raise SkipError(f"file is {(big[0].file.size or 0) // (1024 * 1024)} MB, above your {max_mb()} MB re-upload limit "
                        f"(Settings -> Max re-upload size) and it has to be re-uploaded ({first_err})")

    fs = f if isinstance(f, list) else [f]
    fname = (ms[0].file.name if ms[0].file and ms[0].file.name else "file") + (f" (+{len(ms) - 1} more)" if len(ms) > 1 else "")
    pr = Progress(f"{name or '-'}: {fname}  ->  {nm(dst)}")
    try:
        dl_total = sum((m.file.size or 0) if m.file else 0 for m in ms)
        paths, base = [], 0
        for index, (x, m) in enumerate(zip(fs, ms)):
            if index == 0 and audio_probe_path:
                paths.append(audio_probe_path)
            else:
                paths.append(x if isinstance(x, str) else await fetch_media(m, tmp, pr, base, dl_total))
            base += (m.file.size or 0) if m.file else 0
        up_total = sum(os.path.getsize(x) for x in paths if os.path.exists(x))
        kw2 = dict(send_extra)
        if len(paths) == 1 and getattr(ms[0], "document", None):
            if is_video(ms[0]) or force_video_upload:
                video_attrs = list(getattr(ms[0].document, "attributes", None) or [])
                if force_video_upload:
                    video_attrs = send_extra.get("attributes", video_attrs)
                elif not any(isinstance(a, DocumentAttributeVideo) for a in video_attrs):
                    video_attrs.append(DocumentAttributeVideo(duration=1, w=1, h=1, supports_streaming=True))
                kw2.update(attributes=video_attrs, supports_streaming=True, force_document=False)
                if force_video_upload:
                    kw2["mime_type"] = "video/mp4"
            elif is_audio_file(ms[0]) or force_audio_upload:
                # Preserve the voice=True attribute and generated waveform prepared above.
                if "attributes" not in kw2:
                    kw2.update(attributes=audio_document_attributes(ms[0], paths[0], force=force_audio_upload), force_document=False)
            elif getattr(ms[0], "voice", False):
                kw2.update(attributes=ms[0].document.attributes, force_document=False)
        await user.send_file(dst, paths if len(paths) > 1 else paths[0], caption=cap,
                             progress_callback=pr.cb("⬆️ Uploading", up_total), **kw2)
        print(f"[RE-UPLOADED] {fmt_size(up_total)} (counts as Render bandwidth)", flush=True)
    finally:
        await pr.close()

IMG_NAME_EXTS = {"", ".jpg", ".jpeg", ".png", ".webp"}

def is_img_candidate(m):
    """A document that MAY be a picture sent as a FILE (download arrow, no preview). Many such files carry a generic
    mime type (application/octet-stream) and no extension, so the real check is done on the file's first bytes."""
    d = m.document
    if not d or m.photo or m.gif or m.sticker or m.video: return False
    if (d.size or 0) > 10 * 1024 * 1024: return False            # Telegram photos are limited to 10 MB
    mt = (d.mime_type or "").lower()
    if mt not in ("", "application/octet-stream") and mt not in ("image/jpeg", "image/jpg", "image/png", "image/webp"): return False
    ext = os.path.splitext((m.file.name or "") if m.file else "")[1].lower()
    return ext in IMG_NAME_EXTS

def sniff_image(path):
    """'.jpg' / '.png' / '.webp' from the file's magic bytes, or None when it is not a picture."""
    try:
        with open(path, "rb") as f: h = f.read(12)
    except Exception: return None
    if h[:3] == b"\xff\xd8\xff": return ".jpg"
    if h[:8] == b"\x89PNG\r\n\x1a\n": return ".png"
    if h[:4] == b"RIFF" and h[8:12] == b"WEBP": return ".webp"
    return None

def webp_to_jpg(src, dst):
    from PIL import Image
    Image.open(src).convert("RGB").save(dst, "JPEG", quality=95)

async def as_photo_path(m, tmp, loop):
    """Download a candidate and return a .jpg/.png path Telegram will send as a PHOTO, or None if it is not a picture."""
    base = os.path.join(tmp, f"img_{m.id}")
    got = await user.download_media(m, file=base)
    ext = sniff_image(got) if got else None
    if not ext: return None
    if ext == ".webp":
        out = base + ".jpg"
        await loop.run_in_executor(None, webp_to_jpg, got, out)
        return out
    out = base + ext
    os.replace(got, out)
    return out

async def send_one(dst, msgs, text, ents, r=None, name=""):
    c = _cur.get()
    clean = set((r or {}).get("clean") or [])
    media = [m for m in msgs if (m.photo or m.document) and msg_type(m) not in clean]
    kw = {"formatting_entities": ents} if ents else {"parse_mode": None}
    dtopic = ((r or {}).get("dst_topics") or {}).get(str(dst))
    if dtopic and dtopic > 1: kw["reply_to"] = dtopic          # post inside that forum topic
    if len(msgs) == 1 and getattr(msgs[0], "poll", None):       # a poll: copy it as a poll
        return await send_poll(dst, msgs[0], r or {"replace": []}, text, kw, name)

    # Re-upload WEBM stickers as Telegram sticker documents. A plain WEBM upload
    # is classified as a video; the DocumentAttributeSticker is essential.
    # Do not use forward_messages or InputMediaDocument here: some source chats
    # disallow forwarding, and a bare document reference has produced video UI.
    if len(media) == 1 and is_sticker_message(media[0]):
        sticker = media[0]
        doc = sticker.document
        attrs = list(getattr(doc, "attributes", None) or [])
        if not any(isinstance(a, DocumentAttributeSticker) for a in attrs):
            attrs.append(DocumentAttributeSticker(alt="", stickerset=InputStickerSetEmpty()))
        # Ensure Telegram receives the correct WEBM filename and sticker MIME.
        attrs = [a for a in attrs if not isinstance(a, DocumentAttributeFilename)]
        attrs.append(DocumentAttributeFilename(file_name=f"sticker_{sticker.id}.webm"))
        with tempfile.TemporaryDirectory() as sticker_tmp:
            sticker_path = os.path.join(sticker_tmp, f"sticker_{sticker.id}.webm")
            await user.download_media(sticker, file=sticker_path)
            # Do not force a generic document. Telegram decides sticker rendering
            # from DocumentAttributeSticker; keep video attributes too for WEBM
            # animated/video stickers so they animate inside the sticker bubble.
            await user.send_file(
                dst, sticker_path, force_document=False, mime_type="video/webm",
                attributes=attrs, supports_streaming=False, **kw
            )
        if text.strip():
            await user.send_message(dst, text, **kw)
        return True

    if not media:
        if text.strip():
            await user.send_message(dst, text, **kw)
            return True
        return False
    caption, followup = text, ""
    if len(text) > (4096 if c.premium else 1024):   # too long for a caption -> send as a separate message
        caption, followup = "", text
    kwc = kw if caption else {k: v for k, v in kw.items() if k != "formatting_entities"}
    kw0 = {k: v for k, v in kwc.items() if k != "formatting_entities"}
    wm = (r or {}).get("wm")
    wm_on = bool(wm and (wm.get("text") or wm.get("img")))
    logo = await get_logo(wm["img"]) if wm_on and wm.get("img") else None
    th = (r or {}).get("thumb")
    loop = asyncio.get_running_loop()
    # image files are re-sent as real photos, unless the album also holds other files (Telegram can't mix them)
    mixed = any(m.document and not m.photo and not is_video(m) and not is_img_candidate(m) for m in media)
    with tempfile.TemporaryDirectory() as tmp:
        files, want, conv = [], [], set()
        for m in media:
            wants = bool(th and th.get("img") and ((th.get("video") and is_video(m)) or (th.get("pdf") and is_pdf(m))))
            if wants and too_big(m): await note_big(m, name)
            want.append(wants and not too_big(m))
            if wm_on and is_wm_image(m):
                try:
                    p = await user.download_media(m, file=tmp + "/")
                    files.append(await loop.run_in_executor(None, apply_wm, p, wm, logo))
                    continue
                except Exception as ex:
                    print("watermark error:", ex)
            if not mixed and is_img_candidate(m):
                try:
                    pp = await as_photo_path(m, tmp, loop)
                    if pp:
                        files.append(pp); conv.add(len(files) - 1)
                        continue
                except Exception as ex:
                    print("image-as-photo conversion failed, keeping file:", ex)
            files.append(document_reference_media(m) if m.document else m.media)
        fb_files = [media[i].media if i in conv else files[i] for i in range(len(files))]    # originals, in case a photo is refused

        async def go(f, ms_, cap_, extra_, fb):
            try:
                await send_plain(dst, f, ms_, cap_, tmp, extra_, name)
            except (FloodWaitError, TransferCancelled, SkipError):
                raise
            except Exception as ex:
                if fb is None or premium_wait(ex) is not None: raise
                print("sending as photo failed, sending as file:", ex)
                await send_plain(dst, fb, ms_, cap_, tmp, extra_, name)

        tp = await get_thumb_path(th, tmp) if any(want) else None
        if not tp: want = [False] * len(want)
        if any(want):      # thumbnails can't be set on albums, so these items are sent one by one
            for i, (m, f, w_) in enumerate(zip(media, files, want)):
                cap, extra = (caption, kwc) if i == 0 else ("", kw0)
                if w_:
                    fsz = (m.file.size or 0) if m.file else 0
                    pr = Progress(f"{name or '-'}: {(m.file.name if m.file and m.file.name else 'file')}  ->  {nm(dst)}")
                    try:
                        p = f if isinstance(f, str) else await fetch_media(m, tmp, pr, 0, fsz)
                        attrs = audio_document_attributes(m, p) if is_audio_file(m) else m.document.attributes
                        await user.send_file(dst, p, caption=cap, thumb=tp, attributes=attrs,
                                             supports_streaming=is_video(m),
                                             force_document=not (is_video(m) or is_audio_file(m) or getattr(m, "voice", False)),
                                             progress_callback=pr.cb("⬆️ Uploading", os.path.getsize(p) if os.path.exists(p) else fsz), **extra)
                    finally:
                        await pr.close()
                else:
                    await go(f, m, cap, extra, fb_files[i] if i in conv else None)
        else:
            await go(files if len(files) > 1 else files[0], media, caption, kwc,
                     (fb_files if len(files) > 1 else fb_files[0]) if conv else None)
        if followup: await user.send_message(dst, followup, **kw)
    # tmp folder and every file in it are gone here
    return True

async def migrated_id(old):
    """A basic group that was upgraded to a supergroup keeps working only under its new -100... id."""
    try:
        ent = await user.get_entity(old)
        mig = getattr(ent, "migrated_to", None)
        if mig: return int(f"-100{mig.channel_id}")
    except Exception as ex:
        print("migration lookup failed:", ex)
    return None

async def deliver(r, msgs, text0, prefix, name="", tries=5):
    if r["delay"]: await asyncio.sleep(r["delay"])
    clean = set(r.get("clean") or [])
    any_media = any(m.photo or m.document for m in msgs)
    has_media = any((m.photo or m.document) and msg_type(m) not in clean for m in msgs)
    body = transform(r, remove_lines(r, text0))
    if ("text" in clean and not any_media) or ("caption" in clean and any_media): body = ""
    base = prefix + body
    foot = r.get("footer") or ""
    if body.strip() or has_media:
        text = ((base + "\n\n" + foot) if base.strip() else foot) if foot else base
    else:
        text = ""
    if len(msgs) == 1 and msgs[0].poll: text = prefix.strip()          # polls have no caption: only the sender name is used
    ents = msgs[0].entities if (text and base == text0) else None    # ending text is appended, so formatting stays valid
    all_ok = True
    for dst in list(r["dst"]):
        ok, why, moved = False, "Telegram flood limit - could not send even after waiting", False
        for _ in range(tries):
            try:
                ok = bool(await send_one(dst, msgs, text, ents, r, name))
                if not ok: why = ("nothing to send: no text/file left (poll, contact, location etc., or everything was "
                                  "removed by Cleaner / Remove Lines / Transformation)")
                break
            except FloodWaitError as ex:
                await asyncio.sleep(ex.seconds + 1)
            except TransferCancelled:
                why = "cancelled by you (❌ Cancel button)"; break
            except SkipError as ex:
                why = str(ex); break
            except Exception as ex:
                w = premium_wait(ex)
                if w is not None:
                    why = "Telegram is limiting upload speed of this (non-Premium) account - still limited after retries"
                    await asyncio.sleep(min(w, 120) + 1); continue
                if type(ex).__name__ in ("PeerIdInvalidError", "ChatIdInvalidError") and -1_000_000_000_000 < dst < 0 and not moved:
                    new = await migrated_id(dst)          # old basic group that was upgraded to a supergroup?
                    if new:
                        moved = True
                        r["dst"][:] = [new if x == dst else x for x in r["dst"]]
                        dt = r.get("dst_topics") or {}
                        if str(dst) in dt: dt[str(new)] = dt.pop(str(dst))
                        try: await save()
                        except Exception: pass
                        dst = new; continue
                    why = ("destination chat is not valid for this account (left it, deleted, or the id is wrong) - "
                           "re-select the destination of this redirection")
                    break
                traceback.print_exc()
                fr = traceback.extract_tb(ex.__traceback__)[-2:]
                where = " <- ".join(f"{os.path.basename(f.filename)}:{f.lineno} {f.name}" for f in reversed(fr))
                print("send error:", ex); why = f"send failed: {type(ex).__name__}: {ex}  [at {where}]"; break
        if not ok:
            all_ok = False
            await notify_skip(name, msgs, why, dst)
    return all_ok

# ---- Clone (copy history oldest -> newest using the redirection's own rules)
CLONE_PAUSE = float(os.environ.get("CLONE_PAUSE", "1.5"))

async def clone_send(name, r, msgs, st):
    first = msgs[0]
    r2 = {**r, "sched": "", "delay": 0}
    try:
        why = skip_reason(r2, first)
        if why is None and not await sender_ok(r2, first): why = "Select Users rule: this sender is not allowed"
        if why == "silent": return
        if why:
            st["skipped"].append((first.id, why, await msg_link(first)))
            await notify_skip(name, msgs, why, title="⚠️ Clone: message skipped")
            return
        if await deliver(r2, msgs, first.message or "", await sender_prefix(r2, first), name, tries=6): st["done"] += 1
        else: st["failed"].append((first.id, "could not be sent (reason was sent as a notice)", await msg_link(first)))
    except Exception as ex:
        print("clone item error:", ex)
        st["failed"].append((first.id, f"{type(ex).__name__}: {ex}", None))
    await asyncio.sleep(CLONE_PAUSE)

async def clone_report(name, st):
    uid = _cur.get().uid
    await bot.send_message(uid, f"Clone '{name}' {'stopped' if st['stop'] else 'finished'}: {st['done']} copied, "
                                f"{len(st['skipped'])} skipped by filters, {len(st['failed'])} failed to send.")
    items = [("Skipped", x) for x in st["skipped"]] + [("Failed", x) for x in st["failed"]]
    chunk = ""
    for kind, (mid, reason, link) in items[:60]:
        ln = f"{kind} #{mid}: {reason}" + (f"\n{link}" if link else "") + "\n"
        if len(chunk) + len(ln) > 3800:
            await bot.send_message(uid, chunk, link_preview=False); chunk = ""
        chunk += ln
    if chunk: await bot.send_message(uid, chunk, link_preview=False)
    if len(items) > 60: await bot.send_message(uid, f"...and {len(items) - 60} more.")

async def run_clone(name, start, stop):
    st = clones[name]
    try:
        r = cfg["routes"][name]
        if r.get("replace"):
            try: await bot.send_message(_cur.get().uid, f"Clone '{name}' will apply these replace rules, top to bottom:\n" + rules_summary(r["replace"])[:3500])
            except Exception: pass
        for src in r["src"]:
            buf = []
            async for m in user.iter_messages(src, reverse=True, min_id=max(start - 1, 0), max_id=(stop + 1 if stop else 0)):
                if st["stop"]: break
                if m.action: continue
                if buf and (m.grouped_id is None or m.grouped_id != buf[0].grouped_id):
                    await clone_send(name, r, buf, st); buf = []
                buf.append(m)
                if m.grouped_id is None:
                    await clone_send(name, r, buf, st); buf = []
            if buf and not st["stop"]: await clone_send(name, r, buf, st)
            if st["stop"]: break
        await clone_report(name, st)
    except Exception as ex:
        await bot.send_message(_cur.get().uid, f"Clone '{name}' failed: {ex}")
    finally:
        clones.pop(name, None)

def start_clone(name, start, stop):
    r = cfg["routes"][name]
    if name in clones: return "A clone is already running for this redirection."
    if not r["src"] or not r["dst"]:
        return "Needs at least one real source ID and a destination ('private' can't be cloned)."
    clones[name] = {"stop": False, "done": 0, "skipped": [], "failed": []}
    clones[name]["task"] = asyncio.create_task(run_clone(name, start, stop))
    return "Clone started. I'll message you when it finishes."

def _ename(e_):
    return (getattr(e_, "title", None) or " ".join(filter(None, [getattr(e_, "first_name", ""), getattr(e_, "last_name", "")]))
            or getattr(e_, "username", None) or "")

async def forward_origin(m):
    """Name of the original author when the message is itself a forward ('Forwarded from X'), else None."""
    if not getattr(m, "fwd_from", None): return None
    f = getattr(m, "forward", None)
    name = getattr(getattr(f, "original_fwd", None), "from_name", None) or getattr(m.fwd_from, "from_name", None)
    if name: return name
    for getter in ("get_sender", "get_chat"):
        try: ent = await getattr(f, getter)()
        except Exception: ent = None
        if ent and _ename(ent): return _ename(ent)
    return None

async def sender_label(m):
    """Name to show for a message: the channel signature, else the sender's name, else the chat's name."""
    pa = getattr(m, "post_author", None)
    if pa: return pa
    s_ = None
    try: s_ = await m.get_sender()
    except Exception: pass
    if s_ is None:
        try: s_ = await m.get_chat()
        except Exception: pass
    return (getattr(s_, "title", None) or " ".join(filter(None, [getattr(s_, "first_name", ""), getattr(s_, "last_name", "")]))
            or getattr(s_, "username", None) or "Unknown")

async def sender_prefix(r, first):
    """'[Name] ' when this redirection should show who wrote the message.
    r['sender'] True/False = your choice for every chat type; None = old default (private chats only, Settings switch)."""
    want = r.get("sender")
    if want is None:
        if not (r["private"] and first.is_private and first.chat_id not in r["src"] and cfg["sender"]): return ""
        try: chat = await first.get_chat()
        except Exception: chat = None
        nm_ = " ".join(filter(None, [getattr(chat, "first_name", ""), getattr(chat, "last_name", "")])) or "Unknown"
        return f"[{nm_}] "
    if not want: return ""
    orig = await forward_origin(first)
    return f"[Forwarded from {orig}] " if orig else f"[{await sender_label(first)}] "

async def _job(name, msgs, coro):
    try: await coro
    except Exception as ex:
        print("job error:", ex)
        await notify_skip(name, msgs, f"internal error: {type(ex).__name__}: {ex}")

async def process(msgs):
    if not cfg["running"]: return
    first = msgs[0]
    cid = first.chat_id
    if cid in (IDS["me"], IDS["bot"]) or cid in NEVER: return
    text0, kind = first.message or "", msg_type(first)
    jobs = []
    for name, r in cfg["routes"].items():
        if not r["enabled"] or cid in r["dst"]: continue
        hit = cid in r["src"] or (r["private"] and first.is_private and (cfg["outgoing"] or not first.out))
        if not hit: continue
        why = skip_reason(r, first)
        if why is None and not await sender_ok(r, first): why = "Select Users rule: this sender is not allowed"
        if why:
            if why != "silent" and cfg.get("notify_filtered", True): jobs.append(_job(name, msgs, notify_skip(name, msgs, why)))
            continue
        prefix = await sender_prefix(r, first)
        jobs.append(_job(name, msgs, deliver(r, msgs, text0, prefix, name)))
    if jobs: await asyncio.gather(*jobs)

async def u_msg(e):
    if e.message.grouped_id: return
    await process([e.message])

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
         "8) Ending Text: a footer added to every message/caption.  Thumbnail: custom cover for videos and PDFs.\n"
         "   Polls are copied as polls (Filters -> Polls ON ignores them). Setup menu -> Sender name adds [Name] before messages.\n"
         "9) Settings: turn forwarding ON/OFF, include your own messages, add sender names.")

def main_menu():
    B = Button.inline
    rows = [[B("Redirection", "f:redirection"), B("Transformation", "f:replace")],
            [B("Whitelist", "f:white"), B("Blacklist", "f:black")],
            [B("Remove Lines", "f:rmlines"), B("Select Users", "f:users")],
            [B("Delay", "f:delay"), B("Filters", "f:filters")],
            [B("Scheduler", "f:sched"), B("Watermark", "f:wm")],
            [B("Ending Text", "f:footer"), B("Thumbnail", "f:thumb")],
            [B("Clone", "f:clone"), B("Chats", "chats")],
            [B("Config", "config"), B("Settings", "settings")],
            [B("Guide", "guide")]]
    if _cur.get().uid == OWNER: rows.insert(len(rows) - 1, [B("👥 Users (owner)", "adm:menu")])
    return rows

HOME = [Button.inline("« Menu", "home")]
TITLES = {"redirection": "Redirection", "white": "Whitelist", "black": "Blacklist",
          "replace": "Transformation", "delay": "Delay", "filters": "Filters", "sched": "Scheduler",
          "rmlines": "Remove Lines", "users": "Select Users", "wm": "Watermark", "clone": "Clone",
          "setup": "Settings", "edit": "Edit", "clean": "Cleaner",
          "footer": "Ending Text", "thumb": "Thumbnail"}
PROMPTS = {
    ("redirection", "add"): "Send a nickname for this redirection (letters, numbers, underscore; max 20 chars).",
    ("redirection", "newroute"): "Now send:  SOURCE - DESTINATION\n\nExamples:\n123,456 - -100789\nprivate - -100789\n\nKeep spaces around the separating dash. Use the word 'private' as source for all your private chats.",
    ("redirection", "change"): "Send the new:  SOURCE - DESTINATION\n\nExample:\n-100111,-100222 - -100333\nprivate - -100333",
    ("white", "add"): 'Send rules, one per line. Only messages that match at least one rule are forwarded.\n\nExample (contains the word sale):\n"sale"\n\nExample (regex, any @mention):\n@\\S+\n\nSend ONLY the rule lines - no notes or arrows after them.',
    ("black", "add"): 'Send rules, one per line. Messages that match any rule are ignored.\n\nExample (contains the word spam):\n"spam"\n\nExample (regex, telegram links):\n(telegram\\.me|t\\.me)/\\w+\n\nSend ONLY the rule lines - no notes or arrows after them.',
    ("replace", "add"): 'Send one rule per line, in exactly this shape:\n\nReplace a word:\n"red","blue"\n\nDelete a word:\n"red",""\n\nYour own example:\n"Maverick","@Ashiji_07"\n\nAdvanced (regex, pattern=replacement):\n(@|www|https?)\\S+=@mychannel\n\nSend ONLY the rule lines - do not add notes like "-> replace text". The match ignores capital letters.',
    ("delay", "set"): "Send the delay in seconds (e.g. 30).",
    ("sched", "set"): f"Send the active window, e.g.  09:00 - 21:00   (timezone {TZ_NAME}).",
    ("rmlines", "add"): 'Send rules, one per line. A LINE of the message is deleted if it contains ALL the comma-separated words of a rule.\n\nDrop lines containing "advertisement":\nadvertisement\n\nDrop lines containing both "join" and "channel":\njoin, channel\n\nRegex rule (start with re:):\nre:https?://\\S+\n\nSend ONLY the rule lines - no notes or arrows after them.',
    ("users", "set"): "Send one rule per line. BLACKLIST is the default (block listed users); use WHITELIST explicitly to allow only listed users. ADMINS / BOTS selects those account types; numeric IDs select users. To filter anonymous-admin signatures, add AUTHORS and then type each visible tag on its own line.\n\nExample — block the anonymous admin tag Ayush:\nBLACKLIST\nAUTHORS\nAyush\n\nExample — block all admins:\nADMINS\nBLACKLIST",
    ("wm", "text"): "Send the watermark text.",
    ("footer", "set"): "Send the ending text. It is added at the end of every message and file caption.\n\nExample:\n• Sent via @YourChannel\n\n(You can change it any time.)",
    ("thumb", "img"): "Send the thumbnail image (any picture; it is resized automatically). Photo or file both work.",
    ("replace", "test"): "Send a sample message. I'll show exactly how it would look after your replace rules (and remove-lines rules). Send more samples, or /start to leave.",
    ("rmlines", "test"): "Send a sample message. I'll show exactly how it would look after your rules. Send more samples, or /start to leave.",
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
        body = (rules_summary(r[feat]) if feat == "replace" else "\n".join(r[feat]))[:3000] or "(empty)"
        text = f"{TITLES[feat]} for {name}:\n\n{body}"
        rows = [[B("➕ Add rules", f"a:{feat}:{name}:add"), B("🧹 Clear", f"a:{feat}:{name}:clear")]]
        if feat in ("replace", "rmlines"): rows.append([B("🧪 Test on a sample", f"a:{feat}:{name}:test")])
        rows.append([back])
    elif feat == "delay":
        text = f"Delay for {name}: {r['delay']} seconds"
        rows = [[B("Set", f"a:delay:{name}:set"), B("Remove", f"a:delay:{name}:clear")], [back]]
    elif feat == "sched":
        text = f"Schedule for {name}: {r['sched'] or 'always on'} ({TZ_NAME})"
        rows = [[B("Set", f"a:sched:{name}:set"), B("Remove", f"a:sched:{name}:clear")], [back]]
    elif feat == "users":
        u = r.get("users")
        desc = (f"{u.get('mode', 'black').upper()} | {u.get('kind', 'all').upper()} | ids: {', '.join(map(str, u.get('ids') or [])) or '-'} | tags: {', '.join(u.get('authors') or []) or '-'}") if u else "off (everyone allowed)"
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
    elif feat == "footer":
        text = f"Ending text for {name}:\n\n{r.get('footer') or '(none)'}\n\nAdded at the end of every message and file caption."
        rows = [[B("✏️ Set", f"a:footer:{name}:set"), B("🗑 Remove", f"a:footer:{name}:clear")], [back]]
    elif feat == "thumb":
        th = r.get("thumb")
        tick = lambda v: "✅" if v else "☐"
        text = (f"Thumbnail for {name}: " + (f"set | videos {'ON' if th['video'] else 'OFF'} | PDFs {'ON' if th['pdf'] else 'OFF'}" if th else "off") +
                "\n\nA custom cover image for videos and PDFs. The file is re-uploaded to add it, so big files take longer (limit MAX_FILE_MB). "
                "Albums with these files are sent one by one.")
        rows = [[B("🖼 Set thumbnail", f"a:thumb:{name}:img")]]
        if th:
            rows.append([B(f"{tick(th['video'])} Videos", f"x:{name}:video"), B(f"{tick(th['pdf'])} PDFs", f"x:{name}:pdf")])
            rows.append([B("🗑 Remove", f"a:thumb:{name}:clear")])
        rows.append([back])
    elif feat == "setup":
        sv = r.get("sender"); stxt = "Default" if sv is None else ("ON" if sv else "OFF")
        text = (f"Setup Menu: {name}\n{describe(r)}\nStatus: {'ON' if r['enabled'] else 'OFF'}\n\n"
                "Redirection: change sources/destinations.\nFilters: ignore messages by type.\n"
                "Cleaner: remove content from messages instead of ignoring them.\n"
                "Sender name: puts [Name] before each message, and a 👤 Name line above polls. Forwarded messages show\n"
                "the original author (Forwarded from X). Default = private chats only.")
        rows = [[B("Redirection »", f"g:edit:{name}"), B("Filters »", f"r:filters:{name}"), B("Cleaner »", f"r:clean:{name}")],
                [B("Transformation »", f"r:replace:{name}"), B("Remove Lines »", f"r:rmlines:{name}")],
                [B("Whitelist »", f"r:white:{name}"), B("Blacklist »", f"r:black:{name}")],
                [B("Select Users »", f"r:users:{name}"), B("Watermark »", f"r:wm:{name}")],
                [B("Ending Text »", f"r:footer:{name}"), B("Thumbnail »", f"r:thumb:{name}")],
                [B(f"👤 Sender name: {stxt}", f"a:setup:{name}:sender")],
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
    if feat == "setup" and r and act == "sender":          # Default -> ON -> OFF -> Default
        cur_ = r.get("sender"); r["sender"] = True if cur_ is None else (False if cur_ else None)
        await save(); return await route_menu(e, "setup", name)
    if r and act == "toggle":
        r["enabled"] = not r["enabled"]; await save(); return await route_menu(e, feat, name)
    if r and act == "remove":
        del cfg["routes"][name]; await save(); return await pick_route(e, "redirection")
    if r and act == "clear":
        if feat in ("white", "black", "replace", "rmlines"): r[feat] = []
        elif feat == "users": r["users"] = None
        elif feat == "wm": r["wm"] = None
        elif feat == "footer": r["footer"] = ""
        elif feat == "thumb": r["thumb"] = None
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
            [B(f"Add sender name (private chats): {onoff(cfg['sender'])}", "s:sender")],
            [B(f"Max re-upload size: {max_mb()} MB", "s:max")],
            [B(f"Notify on filtered messages: {onoff(cfg.get('notify_filtered', True))}", "s:notify_filtered")]] + (
        [[B("🔌 Disconnect my account", "disc")]] if _cur.get().uid != OWNER else []) + [HOME]

def config_text():
    if not cfg["routes"]: return "No redirections configured."
    out = [f"Forwarding: {'ON' if cfg['running'] else 'OFF'}"]
    for n, r in cfg["routes"].items():
        out.append(f"\n{n} [{'ON' if r['enabled'] else 'OFF'}]\n{describe(r)}\n"
                   f"whitelist {len(r['white'])} | blacklist {len(r['black'])} | replace {len(r['replace'])}\n"
                   f"delay {r['delay']}s | ignored: {', '.join(r['skip']) or '-'} | schedule: {r['sched'] or 'always'}\n"
                   f"remove-lines {len(r['rmlines'])} | users {'on' if r['users'] else 'off'} | watermark {'on' if r['wm'] else 'off'}\n"
                   f"sender name: {'default' if r.get('sender') is None else ('on' if r['sender'] else 'off')}")
    return "\n".join(out)

async def send_chats(flt):
    lines = []
    async for d in user.iter_dialogs(limit=600):
        if d.is_user: kind = "bot" if getattr(d.entity, "bot", False) else "user"
        elif d.is_group: kind = "group"
        else: kind = "channel"
        if flt == "all" or flt == kind:
            lines.append(f"{d.id}  {d.name}  [{kind}]")
    if not lines: return await bot.send_message(_cur.get().uid, "No chats found.")
    chunk = ""
    for ln in lines:
        if len(chunk) + len(ln) > 3800:
            await bot.send_message(_cur.get().uid, chunk); chunk = ""
        chunk += ln + "\n"
    if chunk: await bot.send_message(_cur.get().uid, chunk)

async def _on_cb(e):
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
            if d[1] == "max":
                opts = [200, 500, 1000, 2000]
                cfg["max_mb"] = opts[(opts.index(max_mb()) + 1) % len(opts)] if max_mb() in opts else opts[0]
            else:
                cfg[d[1]] = not cfg.get(d[1], d[1] == "notify_filtered")
            await save(); await show(e, "Settings", settings_menu())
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
        elif k == "adm":
            if e.sender_id != OWNER: return await e.answer("Not allowed", alert=True)
            await admin_cb(e, d)
        elif k == "disc":
            if _cur.get().uid == OWNER: return await e.answer("The owner account can't be disconnected here.", alert=True)
            await show(e, "Disconnect your account?\n\nForwarding stops and your stored login is deleted. Your settings stay in your Saved Messages.",
                       [[Button.inline("Yes, disconnect", "disc2")], [Button.inline("Cancel", "settings")]])
        elif k == "disc2":
            if _cur.get().uid != OWNER:
                await stop_user(_cur.get().uid)
                await show(e, "Disconnected ✅  Send /start to connect again.", None)
        elif k == "x":
            r = cfg["routes"].get(d[1]); th = r and r.get("thumb")
            if th: th[d[2]] = not th[d[2]]; await save()
            await route_menu(e, "thumb", d[1])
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

async def _on_msg(e):
    if not e.is_private: return
    t = INVISIBLE.sub("", e.raw_text or "").strip()
    p0 = pending.get(OWNER)
    if p0 and p0[2] == "img" and (e.photo or e.document) and not t.startswith("/"):
        try:
            from PIL import Image
            data = await e.download_media(file=bytes)
            Image.open(io.BytesIO(data)).verify()
            f = io.BytesIO(data); f.name = "watermark.png"
            sm = await user.send_file("me", f, force_document=True)   # stored in Saved Messages
            r = cfg["routes"][p0[1]]
            if p0[0] == "thumb":
                old = r.get("thumb") or {}
                r["thumb"] = {"img": sm.id, "video": old.get("video", True), "pdf": old.get("pdf", True)}
                wm_cache.pop(f"t{sm.id}", None)
            else:
                old = r.get("wm") or {}
                r["wm"] = {"text": "", "img": sm.id, "pos": old.get("pos", "br"),
                           "scale": old.get("scale", 20), "opacity": old.get("opacity", 70)}
                wm_cache.pop(sm.id, None)
            pending.pop(OWNER, None); await save()
            await e.respond("Image saved ✅", buttons=main_menu())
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
        if act == "test" and feat in ("replace", "rmlines"):
            rt = cfg["routes"][name]
            out = transform(rt, remove_lines(rt, t))
            hint = ""
            if out == t and (rt["replace"] or rt["rmlines"]):
                hint = "\n\nNo rule changed this sample. Your replace rules are read as:\n" + (rules_summary(rt["replace"]) or "(none)")
            return await e.respond("Result:\n\n" + (out if out.strip() else "(empty - nothing would be sent)") + hint +
                                   "\n\nSend another sample, or /start to leave.")
        if (feat, act) == ("adm", "add"):
            if e.sender_id != OWNER: raise ValueError("Not allowed.")
            if not re.fullmatch(r"\d{5,15}", t): raise ValueError("Send a numeric Telegram user ID.")
            if int(t) not in reg["allowed"] and len(reg["allowed"]) >= MAX_USERS: raise ValueError("User limit reached.")
            await admin_allow(int(t)); pending.pop(OWNER, None)
            return await e.respond("User added ✅", buttons=main_menu())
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
                new = [ln.strip() for ln in t.splitlines() if ln.strip()]
                if feat == "replace":
                    bad = [ln for ln in new if parse_rule(ln) is None]
                    if bad: raise ValueError("I couldn't read this rule:\n" + "\n".join(bad) + "\n\n" + RULE_HELP)
                else:
                    arrows = [ln for ln in new if ARROW_RE.search(ln) and not ln.lower().startswith("re:")]
                    if arrows:
                        raise ValueError("These lines contain an arrow (->). Send only the rule itself, with no explanation after it:\n" + "\n".join(arrows))
                r[feat] += new
                if feat == "replace":
                    reply = "Saved ✅  I read your rule(s) as:\n" + rules_summary(new) + "\n\nOpen the menu → 🧪 Test on a sample to check them."
                elif feat == "rmlines":
                    reply = f"Saved ✅ ({len(new)} rule(s)). Open the menu → 🧪 Test on a sample to check them."
            elif feat == "delay":
                r["delay"] = max(0, int(t))
            elif feat == "sched":
                if not re.fullmatch(r"\d{1,2}:\d{2}\s*-\s*\d{1,2}:\d{2}", t): raise ValueError("Use e.g. 09:00 - 21:00")
                r["sched"] = t
            elif feat == "users":
                mode, kind, ids, authors = "black", "all", [], []
                reading_authors = False
                for ln in t.splitlines():
                    raw = ln.strip()
                    k_ = raw.upper()
                    if not raw: continue
                    if k_ == "AUTHORS":
                        reading_authors = True
                        continue
                    if k_ in ("ADMINS", "BOTS"):
                        kind = k_.lower(); reading_authors = False
                    elif k_ in ("WHITELIST", "BLACKLIST"):
                        mode = "white" if k_ == "WHITELIST" else "black"
                    elif reading_authors:
                        authors.append(raw)
                    else:
                        found = re.findall(r"-?\d+", raw)
                        if not found: raise ValueError(f"Can't understand: {raw}. Put visible admin tags after AUTHORS.")
                        ids += [int(x) for x in found]
                if not ids and not authors and kind == "all":
                    raise ValueError("Give user IDs, ADMINS / BOTS, or AUTHORS followed by a visible admin tag.")
                r["users"] = {"mode": mode, "kind": kind, "ids": ids, "authors": authors}
                reply = (f"Saved sender filter: {mode.upper()} | IDs: {', '.join(map(str, ids)) or '-'} | "
                         f"Anonymous tags: {', '.join(authors) or '-'}")
            elif feat == "wm":
                if act != "text": raise ValueError("Please send an image (best as a file, to keep transparency).")
                old = r.get("wm") or {}
                r["wm"] = {"text": t, "img": 0, "pos": old.get("pos", "br"),
                           "scale": old.get("scale", 20), "opacity": old.get("opacity", 70)}
            elif feat == "thumb":
                raise ValueError("Please send an image.")
            elif feat == "footer":
                r["footer"] = t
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

# ---------------------------------------------------------------- multi-user (owner-managed)
def _uname(u):
    return " ".join(filter(None, [getattr(u, "first_name", ""), getattr(u, "last_name", "")])) or getattr(u, "username", "") or "user"

async def reg_save():
    oc = ctxs[OWNER].client
    allow_mark = f"#TFALLOW_{BOT_INSTANCE_ID}\\n"
    text = allow_mark + json.dumps({"allowed": reg["allowed"]})
    try:
        if reg["allow_msg"]: await oc.edit_message("me", reg["allow_msg"], text)
        else: reg["allow_msg"] = (await oc.send_message("me", text)).id
    except MessageNotModifiedError:
        pass
    except Exception as ex:
        print("registry save error:", ex)

async def sess_put(uid, session):
    oc = ctxs[OWNER].client
    text = f"#TFU_{BOT_INSTANCE_ID} {uid} " + FERNET.encrypt(session.encode()).decode()      # encrypted at rest
    if uid in reg["sess"]: await oc.edit_message("me", reg["sess"][uid], text)
    else: reg["sess"][uid] = (await oc.send_message("me", text)).id

async def sess_del(uid):
    mid = reg["sess"].pop(uid, None)
    if mid:
        try: await ctxs[OWNER].client.delete_messages("me", mid)
        except Exception as ex: print("session delete error:", ex)

async def make_ctx(uid, client):
    ctx = Ctx(uid, client)
    client.parse_mode = None
    patch_flood(client)
    me = await client.get_me()
    ctx.ids["me"] = me.id
    ctx.premium = bool(getattr(me, "premium", False))
    client.add_event_handler(bind(ctx, u_msg), events.NewMessage())
    client.add_event_handler(bind(ctx, u_album), events.Album())
    tok = _cur.set(ctx)
    try:
        await load_cfg()
        await client.get_dialogs()          # cache chat entities so IDs resolve
    finally:
        _cur.reset(tok)
    return ctx

async def stop_user(uid):
    c = ctxs.pop(uid, None)
    await sess_del(uid)
    if c:
        for st in c.clones.values(): st["stop"] = True
        try: await c.client.log_out()
        except Exception:
            try: await c.client.disconnect()
            except Exception: pass

async def admin_allow(uid):
    if uid not in reg["allowed"]: reg["allowed"].append(uid)
    await reg_save()
    try:
        await bot.send_message(uid, "✅ You've been approved!\nTap below to connect your Telegram account.",
                               buttons=[[Button.inline("📱 Connect account", "conn")]])
    except Exception:
        pass

async def admin_remove(uid):
    if uid == OWNER: return
    reg["allowed"] = [x for x in reg["allowed"] if x != uid]
    await reg_save(); await stop_user(uid)
    try: await bot.send_message(uid, "Your access to this bot was removed by the owner.")
    except Exception: pass

async def admin_cb(e, d):
    B = Button.inline; act = d[1]
    if act == "menu":
        pending.pop(OWNER, None)
        rows = [[B("➕ Add user by ID", "adm:add")]]
        for uid in reg["allowed"]:
            rows.append([B(f"{'🟢' if uid in ctxs else '⚪'} {uid}", f"adm:u:{uid}")])
        rows.append(HOME)
        return await show(e, f"Users (owner only)\nAllowed: {len(reg['allowed'])} / {MAX_USERS}   🟢 connected  ⚪ not connected yet\n\n"
                             "People who open the bot can request access; you get an Approve / Deny message here.", rows)
    if act == "add":
        pending[OWNER] = ("adm", "", "add")
        return await show(e, "Send the numeric Telegram user ID to allow.", [[B("Cancel", "adm:menu")]])
    if act == "u":
        uid = int(d[2]); c = ctxs.get(uid)
        text = f"User {uid}\nStatus: {'connected' if c else 'not connected yet'}"
        if c: text += f"\nRedirections: {len(c.cfg['routes'])} | forwarding {'ON' if c.cfg['running'] else 'OFF'}"
        text += "\n\nYou can see that a user exists and remove them. Their chats and settings stay private to them."
        return await show(e, text, [[B("🗑 Remove user", f"adm:rm:{uid}")], [B("« Back", "adm:menu")]])
    if act == "rm":
        await admin_remove(int(d[2])); return await admin_cb(e, ["adm", "menu"])
    if act == "ok":
        uid = int(d[2])
        if uid not in reg["allowed"] and len(reg["allowed"]) >= MAX_USERS:
            return await e.answer("User limit reached", alert=True)
        await admin_allow(uid)
        return await show(e, f"✅ Approved {uid}", [[B("👥 Users", "adm:menu")]])
    if act == "no":
        uid = int(d[2])
        try: await bot.send_message(uid, "Your access request was declined.")
        except Exception: pass
        return await show(e, f"❌ Denied {uid}", [[B("👥 Users", "adm:menu")]])

# ---- people who are not connected yet: request access + login (phone -> code -> optional 2FA)
def unconnected_view(uid):
    if uid in reg["allowed"]:
        return ("Welcome! 👋\n\nThis bot forwards Telegram messages for you using your own account.\n"
                "Connect your account to get started. Your login is stored encrypted on the owner's server.",
                [[Button.inline("📱 Connect account", "conn")]])
    return ("🔒 This bot is private.\nAsk the owner for access.", [[Button.inline("🙋 Request access", "req")]])

async def login_cleanup(uid):
    lg = logins.pop(uid, None)
    if lg and lg.get("client"):
        try: await lg["client"].disconnect()
        except Exception: pass

async def unconnected_cb(e):
    uid = e.sender_id; d = e.data.decode()
    try:
        if d == "req":
            if uid in reg["allowed"]: return await e.answer("You're already approved. Tap Connect account.", alert=True)
            if time.time() - last_req.get(uid, 0) < 600: return await e.answer("Request already sent. Please wait.", alert=True)
            last_req[uid] = time.time()
            who = await e.get_sender()
            await bot.send_message(OWNER, f"Access request\n{_uname(who)} (id {uid})" + (f" @{who.username}" if getattr(who, "username", None) else ""),
                                   buttons=[[Button.inline("✅ Approve", f"adm:ok:{uid}"), Button.inline("❌ Deny", f"adm:no:{uid}")]])
            return await e.edit("Request sent to the owner. You'll be notified here.")
        if d == "conn":
            if uid not in reg["allowed"]: return await e.answer("Not authorised", alert=True)
            if len(ctxs) - 1 >= MAX_USERS: return await e.answer("User limit reached", alert=True)
            await login_cleanup(uid)
            logins[uid] = {"step": "phone"}
            return await e.edit("Send your phone number with country code, e.g. +919876543210",
                                buttons=[[Button.inline("Cancel", "cancel_login")]])
        if d == "cancel_login": await login_cleanup(uid)
        text, rows = unconnected_view(uid)
        await e.edit(text, buttons=rows)
    except MessageNotModifiedError:
        pass
    except Exception as ex:
        print("unconnected cb error:", ex)
    try: await e.answer()
    except Exception: pass

async def unconnected_msg(e):
    uid = e.sender_id; t = (e.raw_text or "").strip(); lg = logins.get(uid)
    cancel = [[Button.inline("Cancel", "cancel_login")]]
    if t.startswith("/") or not lg:
        if lg: await login_cleanup(uid)
        text, rows = unconnected_view(uid)
        return await e.respond(text, buttons=rows)
    try:
        if lg["step"] == "phone":
            phone = re.sub(r"[\s\-()]", "", t)
            if not re.fullmatch(r"\+?\d{8,15}", phone):
                return await e.respond("That doesn't look like a phone number. Example: +919876543210", buttons=cancel)
            phone = phone if phone.startswith("+") else "+" + phone
            c = TelegramClient(StringSession(), API_ID, API_HASH)
            await c.connect()
            sent = await c.send_code_request(phone)
            lg.update(step="code", client=c, phone=phone, hash=sent.phone_code_hash)
            return await e.respond("Telegram sent you a login code.\n\nSend it with  aa  in front, e.g.  aa12345\n"
                                   "(Telegram cancels codes that are sent in plain text.)", buttons=cancel)
        if lg["step"] == "code":
            code = re.sub(r"\D", "", t[2:] if t.lower().startswith("aa") else t)
            try: await e.delete()
            except Exception: pass
            try:
                await lg["client"].sign_in(lg["phone"], code, phone_code_hash=lg["hash"])
            except SessionPasswordNeededError:
                lg["step"] = "pwd"
                return await e.respond("Two-step verification is on. Send your password.", buttons=cancel)
        elif lg["step"] == "pwd":
            try: await e.delete()
            except Exception: pass
            await lg["client"].sign_in(password=t)
        client = lg["client"]; logins.pop(uid, None)
        await sess_put(uid, client.session.save())
        ctxs[uid] = await make_ctx(uid, client)
        try: await bot.send_message(OWNER, f"✅ User {uid} connected their account.")
        except Exception: pass
        tok = _cur.set(ctxs[uid])
        try: menu = main_menu()
        finally: _cur.reset(tok)
        await e.respond("Connected ✅  Use the menu to set up your forwarding.", buttons=menu)
    except PhoneCodeInvalidError:
        await e.respond("❌ Wrong code. Try again (with aa in front).", buttons=cancel)
    except PhoneCodeExpiredError:
        await login_cleanup(uid)
        await e.respond("❌ The code expired. Tap Connect account to start again.", buttons=unconnected_view(uid)[1])
    except PhoneNumberInvalidError:
        await e.respond("❌ Invalid phone number.", buttons=cancel)
    except Exception as ex:
        if lg.get("step") == "pwd":
            return await e.respond(f"❌ {ex}\nTry the password again.", buttons=cancel)
        await login_cleanup(uid)
        await e.respond(f"❌ Login failed: {ex}", buttons=unconnected_view(uid)[1])

@bot.on(events.CallbackQuery())
async def on_cb(e):
    d_ = (e.data or b"").decode(errors="ignore")
    if d_.startswith("xc:"):                                   # Cancel button of a download/upload status message
        pr = TRANSFERS.get(d_[3:])
        if not pr or pr.uid != e.sender_id: return await e.answer("This transfer has already finished.")
        pr.cancelled = True
        return await e.answer("Cancelling...")
    ctx = ctxs.get(e.sender_id)
    if not ctx: return await unconnected_cb(e)
    tok = _cur.set(ctx)
    try: await _on_cb(e)
    finally: _cur.reset(tok)

@bot.on(events.NewMessage())
async def on_msg(e):
    if not e.is_private: return
    ctx = ctxs.get(e.sender_id)
    if not ctx: return await unconnected_msg(e)
    tok = _cur.set(ctx)
    try: await _on_msg(e)
    finally: _cur.reset(tok)

async def restore_users():
    oc = ctxs[OWNER].client
    allow_mark = f"#TFALLOW_{BOT_INSTANCE_ID}\\n"
    async for m in oc.iter_messages("me", search=f"#TFALLOW_{BOT_INSTANCE_ID}", limit=5):
        if m.out and (m.message or "").startswith(allow_mark):
            try:
                reg["allowed"] = list(json.loads(m.message[len(allow_mark):]).get("allowed", []))
                reg["allow_msg"] = m.id
                break
            except Exception as ex:
                print("registry load error:", ex)
    user_mark = f"#TFU_{BOT_INSTANCE_ID} "
    async for m in oc.iter_messages("me", search=f"#TFU_{BOT_INSTANCE_ID}", limit=300):
        if not (m.out and (m.message or "").startswith(user_mark)): continue
        try:
            _, uid, tok = m.message.split(" ", 2); uid = int(uid)
            if uid in ctxs or len(ctxs) - 1 >= MAX_USERS: continue
            c = TelegramClient(StringSession(FERNET.decrypt(tok.encode()).decode()), API_ID, API_HASH)
            await c.connect()
            if not await c.is_user_authorized():
                await c.disconnect()
                await bot.send_message(OWNER, f"⚠️ User {uid}'s login is no longer valid. They need to reconnect.")
                continue
            reg["sess"][uid] = m.id
            if uid not in reg["allowed"]: reg["allowed"].append(uid)
            ctxs[uid] = await make_ctx(uid, c)
        except Exception as ex:
            print("restore user error:", ex)
            if "AuthKey" in type(ex).__name__:
                try: await bot.send_message(OWNER, "⚠️ One user's saved login was invalidated by Telegram (used from two places at once). They need to reconnect.")
                except Exception: pass

# ---------------------------------------------------------------- Render health endpoint + startup
class H(BaseHTTPRequestHandler):
    # UptimeRobot checks with HEAD by default; without do_HEAD Python answers "501 Not Implemented" and the monitor shows DOWN
    def _head(self):
        self.send_response(200); self.send_header("Content-Type", "text/plain"); self.send_header("Content-Length", "2"); self.end_headers()
    def do_HEAD(self): self._head()
    def do_GET(self): self._head(); self.wfile.write(b"ok")
    def log_message(self, *a): pass

async def keepalive():
    """Render's free web service sleeps after 15 min without inbound requests: request our own public URL every 9 min."""
    import urllib.request
    url = os.environ.get("KEEPALIVE_URL") or os.environ.get("RENDER_EXTERNAL_URL")
    if not url: return
    def ping():
        try:
            urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "keepalive"}), timeout=20).read()
        except Exception as ex:
            print("keepalive ping failed:", ex)
    while True:
        await asyncio.sleep(540)
        await asyncio.get_running_loop().run_in_executor(None, ping)

async def shutdown():
    """On SIGTERM (Render redeploy) disconnect cleanly so the next instance can take over the session."""
    print("Shutting down...")
    for c in list(ctxs.values()):
        try: await c.client.disconnect()
        except Exception: pass
    try: await bot.disconnect()
    except Exception: pass
    os._exit(0)

async def main():
    global OWNER
    from telethon.errors import AuthKeyDuplicatedError
    threading.Thread(target=lambda: ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", 10000))), H).serve_forever(),
                     daemon=True).start()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try: LOOP.add_signal_handler(sig, lambda: asyncio.ensure_future(shutdown()))
        except NotImplementedError: pass
    if START_DELAY:
        print(f"Waiting {START_DELAY}s so any older instance can disconnect first...")
        await asyncio.sleep(START_DELAY)
    owner_client = TelegramClient(StringSession(SESSION), API_ID, API_HASH)
    try:
        await owner_client.start()
    except AuthKeyDuplicatedError:
        print("\n*** SESSION_STRING IS DEAD: Telegram saw it used from two IPs at once. ***\n"
              "Generate a NEW session with gen_session.py, put it in SESSION_STRING, and make sure\n"
              "ONLY ONE copy of the bot runs (stop local copies, delete duplicate Render services).\n")
        raise SystemExit(1)
    await bot.start(bot_token=BOT_TOKEN)
    BOTID["id"] = (await bot.get_me()).id
    OWNER = OWNER or (await owner_client.get_me()).id
    ctxs[OWNER] = await make_ctx(OWNER, owner_client)
    await restore_users()
    asyncio.create_task(keepalive())
    print(f"Running with {len(ctxs)} account(s). Open your control bot and send /start")
    await asyncio.gather(owner_client.run_until_disconnected(), bot.run_until_disconnected())

if __name__ == "__main__":
    LOOP.run_until_complete(main())
