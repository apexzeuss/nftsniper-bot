"""
NFT collection sniper — multi-chain, scored, image-enabled.

Scans Ethereum + Base for newly deployed ERC-721/1155 contracts, scores them
0-100, and pings Telegram with an image preview + inline action buttons.

Owner gets alerts instantly. Public subscribers get them after PUBLIC_DELAY_SECONDS.
Each user can set their own min-score filter with /filter.
"""

import os
import re
import html
import time
import json
import asyncio
import logging
from collections import defaultdict
from typing import Optional

import httpx
from dotenv import load_dotenv

try:
    import sentry_sdk
except ImportError:
    sentry_sdk = None

load_dotenv()

# ---------- env / config ----------

ETHERSCAN_API_KEY = os.getenv("ETHERSCAN_API_KEY", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
OWNER_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
SENTRY_DSN = os.getenv("SENTRY_DSN", "").strip()

ETHERSCAN_URL = "https://api.etherscan.io/v2/api"
TG_BASE = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"

CHAINS = [
    {"id": 1,     "name": "Ethereum", "explorer_addr": "https://etherscan.io/address"},
    {"id": 8453,  "name": "Base",     "explorer_addr": "https://basescan.org/address"},
    {"id": 137,   "name": "Polygon",  "explorer_addr": "https://polygonscan.com/address"},
    {"id": 42161, "name": "Arbitrum", "explorer_addr": "https://arbiscan.io/address"},
    {"id": 10,    "name": "Optimism", "explorer_addr": "https://optimistic.etherscan.io/address"},
    {"id": 81457, "name": "Blast",    "explorer_addr": "https://blastscan.io/address"},
]

POLL_SECONDS = 12
BLOCK_LAG = 2
PUBLIC_DELAY_SECONDS = 600  # 10 min

DATA_DIR = "/data" if os.path.isdir("/data") else "."
SUBSCRIBERS_FILE = os.path.join(DATA_DIR, "subscribers.json")
PENDING_FILE = os.path.join(DATA_DIR, "pending.json")
USER_PREFS_FILE = os.path.join(DATA_DIR, "user_prefs.json")
UPDATE_OFFSET_FILE = os.path.join(DATA_DIR, "tg_offset.json")
RECENT_FILE = os.path.join(DATA_DIR, "recent.json")
RECENT_CAP = 300  # ~24h of history at busy rates


def state_file(chain_id: int) -> str:
    return os.path.join(DATA_DIR, f"state_{chain_id}.json")


# 4-byte selectors
ERC721_INTERFACE = "0x80ac58cd"
ERC1155_INTERFACE = "0xd9b67a26"
SEL_NAME = "0x06fdde03"
SEL_SYMBOL = "0x95d89b41"
SEL_SUPPORTS_INTERFACE = "0x01ffc9a7"
SEL_TOKEN_URI = "0xc87b56dd"
SEL_URI = "0x0e89341c"
SEL_CONTRACT_URI = "0xe8a3d485"  # contractURI() — OpenSea project metadata

TWITTER_URL_RE = re.compile(
    r"(?:twitter\.com|x\.com)/(?:#!/)?@?([A-Za-z0-9_]{1,15})",
    re.IGNORECASE,
)
TWITTER_NON_HANDLE_PATHS = {
    "home", "explore", "search", "i", "intent", "share",
    "compose", "messages", "notifications", "settings", "help", "tos", "privacy",
}

# Spam filter
SPAM_PATTERNS = [
    r"airdrop", r"\bclaim\b", r"reward", r"giveaway",
    r"\.com\b", r"\.xyz\b", r"\.net\b", r"www\.", r"https?://",
    r"check.{0,10}wallet", r"verify.{0,10}wallet", r"connect.{0,10}wallet",
]
SPAM_RE = re.compile("|".join(SPAM_PATTERNS), re.IGNORECASE)
MIN_NAME_LEN = 2
MAX_NAME_LEN = 100

DEPLOYER_THRESHOLD = 20
DEPLOYER_REP_TTL = 3600
DEFAULT_MIN_SCORE = 0
DEFAULT_CHAINS = [1, 8453, 137, 42161, 10, 81457]  # all supported
CHAIN_NAMES_BY_ID = {
    1: "Ethereum", 8453: "Base", 137: "Polygon",
    42161: "Arbitrum", 10: "Optimism", 81457: "Blast",
}
# Map of keyword -> list of chain IDs (for /chain command)
CHAIN_IDS_BY_NAME = {
    "ethereum": [1], "eth": [1],
    "base": [8453],
    "polygon": [137], "matic": [137], "poly": [137],
    "arbitrum": [42161], "arb": [42161],
    "optimism": [10], "op": [10],
    "blast": [81457],
    "all": list(DEFAULT_CHAINS), "both": list(DEFAULT_CHAINS),
}

RATE_LIMIT_WINDOW = 60
RATE_LIMIT_MAX = 5

# In-memory state
DEPLOYER_REP_CACHE: dict = {}  # (chain_id, addr) -> (count, fetched_at)
COMMAND_RATE: dict = defaultdict(list)  # chat_id -> [timestamps]
FILTER_STATS = {"spam_name": 0, "serial_deployer": 0, "passed": 0}

PENDING_LOCK = asyncio.Lock()
SUBS_LOCK = asyncio.Lock()
RECENT_LOCK = asyncio.Lock()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("sniper")


def init_sentry() -> None:
    if SENTRY_DSN and sentry_sdk:
        sentry_sdk.init(dsn=SENTRY_DSN, traces_sample_rate=0.0)
        log.info("Sentry initialized")
    elif SENTRY_DSN:
        log.warning("SENTRY_DSN set but sentry_sdk not installed")


# ---------- persistence ----------

def _load_json(path, default):
    if os.path.exists(path):
        try:
            with open(path) as f:
                return json.load(f)
        except Exception:
            pass
    return default


def _save_json(path, data) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def load_state(chain_id: int) -> dict:
    return _load_json(state_file(chain_id), {"last_block": None, "seen": []})


def save_state(chain_id: int, state: dict) -> None:
    state["seen"] = state["seen"][-5000:]
    _save_json(state_file(chain_id), state)


def load_subscribers() -> set:
    return set(_load_json(SUBSCRIBERS_FILE, []))


def save_subscribers(subs: set) -> None:
    _save_json(SUBSCRIBERS_FILE, sorted(subs))


def load_pending() -> list:
    return _load_json(PENDING_FILE, [])


def save_pending(pending: list) -> None:
    _save_json(PENDING_FILE, pending)


def load_prefs() -> dict:
    return _load_json(USER_PREFS_FILE, {})


def save_prefs(prefs: dict) -> None:
    _save_json(USER_PREFS_FILE, prefs)


def get_user_prefs(chat_id) -> dict:
    p = load_prefs().get(str(chat_id), {})
    return {
        "min_score": p.get("min_score", DEFAULT_MIN_SCORE),
        "chains": p.get("chains", list(DEFAULT_CHAINS)),
        "paused": p.get("paused", False),
    }


def update_user_prefs(chat_id, **updates) -> None:
    prefs = load_prefs()
    user = prefs.get(str(chat_id), {})
    user.update(updates)
    prefs[str(chat_id)] = user
    save_prefs(prefs)


def get_user_min_score(chat_id) -> int:
    return get_user_prefs(chat_id)["min_score"]


def should_send_to(chat_id, alert) -> bool:
    prefs = get_user_prefs(chat_id)
    if prefs["paused"]:
        return False
    if alert.get("chain_id") and alert["chain_id"] not in prefs["chains"]:
        return False
    if alert.get("score", 0) < prefs["min_score"]:
        return False
    return True


def load_offset() -> Optional[int]:
    return _load_json(UPDATE_OFFSET_FILE, None)


def save_offset(offset: int) -> None:
    _save_json(UPDATE_OFFSET_FILE, offset)


async def append_pending(alert: dict) -> None:
    async with PENDING_LOCK:
        p = load_pending()
        p.append(alert)
        save_pending(p)


async def pop_ready_pending() -> list:
    async with PENDING_LOCK:
        p = load_pending()
        now = time.time()
        ready = [x for x in p if x["deliver_at"] <= now]
        remaining = [x for x in p if x["deliver_at"] > now]
        if ready:
            save_pending(remaining)
        return ready


def load_recent() -> list:
    return _load_json(RECENT_FILE, [])


async def append_recent(entry: dict) -> None:
    async with RECENT_LOCK:
        items = load_recent()
        items.insert(0, entry)
        items = items[:RECENT_CAP]
        _save_json(RECENT_FILE, items)


def format_time_ago(seconds: float) -> str:
    if seconds < 60:
        return f"{int(seconds)}s ago"
    if seconds < 3600:
        return f"{int(seconds / 60)}m ago"
    if seconds < 86400:
        return f"{int(seconds / 3600)}h ago"
    return f"{int(seconds / 86400)}d ago"


def parse_duration_arg(arg: str):
    """Parse '20m', '1h', '2d' etc to (seconds, label). Returns (None, None) if not a duration."""
    if not arg:
        return None, None
    a = arg.lower().strip()
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    if len(a) < 2 or a[-1] not in units:
        return None, None
    try:
        n = int(a[:-1])
        if n <= 0:
            return None, None
        return n * units[a[-1]], a
    except ValueError:
        return None, None


# ---------- etherscan (chain-aware) ----------

async def etherscan(client, chain_id, **params) -> dict:
    params["apikey"] = ETHERSCAN_API_KEY
    params["chainid"] = chain_id
    for attempt in range(5):
        try:
            r = await client.get(ETHERSCAN_URL, params=params, timeout=20)
            r.raise_for_status()
            data = r.json()
            if isinstance(data.get("result"), str) and "Max" in data["result"]:
                await asyncio.sleep(1 + attempt)
                continue
            return data
        except Exception as e:
            log.warning("etherscan error (%s/5): %s", attempt + 1, e)
            await asyncio.sleep(1 + attempt)
    return {}


async def get_block_number(client, chain_id):
    data = await etherscan(client, chain_id, module="proxy", action="eth_blockNumber")
    res = data.get("result")
    if isinstance(res, str):
        try:
            return int(res, 16)
        except ValueError:
            return None
    return None


async def get_block(client, chain_id, block_num):
    data = await etherscan(client, chain_id, module="proxy", action="eth_getBlockByNumber",
                           tag=hex(block_num), boolean="true")
    return data.get("result")


async def get_receipt(client, chain_id, tx_hash):
    data = await etherscan(client, chain_id, module="proxy", action="eth_getTransactionReceipt",
                           txhash=tx_hash)
    return data.get("result")


async def eth_call(client, chain_id, to, data_hex):
    data = await etherscan(client, chain_id, module="proxy", action="eth_call",
                           to=to, data=data_hex, tag="latest")
    res = data.get("result")
    if isinstance(res, str) and res.startswith("0x") and len(res) > 2:
        return res
    return None


def decode_string(hex_data):
    if not hex_data or hex_data == "0x":
        return None
    raw = hex_data[2:]
    if len(raw) < 128:
        return None
    try:
        length = int(raw[64:128], 16)
        if length == 0 or length > 2048:
            return None
        body = raw[128:128 + length * 2]
        return bytes.fromhex(body).decode("utf-8", errors="ignore").strip()
    except Exception:
        return None


async def supports_interface(client, chain_id, addr, iface):
    call_data = SEL_SUPPORTS_INTERFACE + iface[2:].ljust(64, "0")
    res = await eth_call(client, chain_id, addr, call_data)
    return bool(res) and res.endswith("1")


async def classify_nft(client, chain_id, addr):
    if await supports_interface(client, chain_id, addr, ERC721_INTERFACE):
        return "ERC-721"
    if await supports_interface(client, chain_id, addr, ERC1155_INTERFACE):
        return "ERC-1155"
    return None


async def get_name_symbol(client, chain_id, addr):
    name = decode_string(await eth_call(client, chain_id, addr, SEL_NAME) or "")
    symbol = decode_string(await eth_call(client, chain_id, addr, SEL_SYMBOL) or "")
    return name, symbol


# ---------- spam filters ----------

def is_spam_name(name, symbol) -> bool:
    text = f"{name or ''} {symbol or ''}".strip()
    if not text:
        return True
    if SPAM_RE.search(text):
        return True
    if not any(c.isalpha() for c in (name or "")):
        return True
    n = len(name or "")
    if n < MIN_NAME_LEN or n > MAX_NAME_LEN:
        return True
    return False


async def deployer_creation_count(client, chain_id, deployer) -> int:
    key = (chain_id, deployer)
    cached = DEPLOYER_REP_CACHE.get(key)
    if cached and time.time() - cached[1] < DEPLOYER_REP_TTL:
        return cached[0]
    data = await etherscan(client, chain_id, module="account", action="txlist",
                           address=deployer, startblock=0, endblock=99999999,
                           sort="desc", page=1, offset=100)
    txs = data.get("result", [])
    if not isinstance(txs, list):
        return 0
    count = sum(1 for t in txs if not t.get("to") or t.get("to") in ("0x", ""))
    DEPLOYER_REP_CACHE[key] = (count, time.time())
    return count


# ---------- confidence score ----------

def score_alert(tx, name, symbol, deployer_count, has_metadata, chain_id) -> int:
    score = 0

    # Deployer reputation (40 pts)
    if deployer_count <= 1:
        score += 40
    elif deployer_count <= 3:
        score += 30
    elif deployer_count <= 5:
        score += 15

    # Name quality (25 pts)
    if name and any(c.isalpha() for c in name):
        score += 15
        if symbol and 2 <= len(symbol) <= 10:
            score += 5
        if 5 <= len(name) <= 30:
            score += 5

    # Gas paid — Ethereum mainnet only (20 pts)
    if chain_id == 1:
        try:
            gwei = int(tx.get("gasPrice", "0x0"), 16) / 1e9
            if gwei >= 20:
                score += 20
            elif gwei >= 10:
                score += 15
            elif gwei >= 5:
                score += 10
            else:
                score += 5
        except Exception:
            score += 5
    else:
        score += 10  # neutral on L2s where gas is cheap

    # Metadata fetched successfully (15 pts)
    if has_metadata:
        score += 15

    return min(score, 100)


# ---------- metadata / image ----------

IPFS_GATEWAYS = [
    "https://ipfs.io/ipfs/",
    "https://cloudflare-ipfs.com/ipfs/",
    "https://dweb.link/ipfs/",
]


def ipfs_to_https(url, gateway_idx=0):
    if not url:
        return None
    if url.startswith("ipfs://"):
        path = url[7:]
        if path.startswith("ipfs/"):
            path = path[5:]
        return IPFS_GATEWAYS[gateway_idx] + path
    if url.startswith("ar://"):
        return "https://arweave.net/" + url[5:]
    return url


def extract_twitter_handle_from_text(text):
    if not isinstance(text, str) or not text:
        return None
    m = TWITTER_URL_RE.search(text)
    if not m:
        return None
    h = m.group(1)
    if h.lower() in TWITTER_NON_HANDLE_PATHS:
        return None
    return h


def extract_twitter_from_meta(meta):
    if not isinstance(meta, dict):
        return None
    # Direct handle fields
    for field in ("twitter", "twitter_username", "twitterUsername", "twitter_handle"):
        v = meta.get(field)
        if isinstance(v, str) and v.strip():
            h = v.strip().lstrip("@")
            if "/" in h:
                h = extract_twitter_handle_from_text(h)
            if h and h.lower() not in TWITTER_NON_HANDLE_PATHS:
                return h
    # URL-bearing fields
    for field in ("external_url", "external_link", "website", "url", "homepage"):
        h = extract_twitter_handle_from_text(meta.get(field))
        if h:
            return h
    # Description / about fallback
    for field in ("description", "about", "info"):
        h = extract_twitter_handle_from_text(meta.get(field))
        if h:
            return h
    # Nested social object
    socials = meta.get("socials") or meta.get("links") or {}
    if isinstance(socials, dict):
        for v in socials.values():
            h = extract_twitter_handle_from_text(v)
            if h:
                return h
    return None


async def _fetch_json(client, url):
    if not url or not url.startswith("http"):
        return None
    try:
        r = await client.get(url, timeout=8, follow_redirects=True)
        if r.status_code != 200:
            return None
        ctype = r.headers.get("content-type", "").lower()
        if "json" not in ctype and not r.text.strip().startswith("{"):
            return None
        return r.json()
    except Exception:
        return None


def _decode_data_uri_json(uri):
    if not uri.startswith("data:"):
        return None
    try:
        import base64
        if ";base64," in uri:
            return json.loads(base64.b64decode(uri.split(";base64,", 1)[1]))
        return json.loads(uri.split(",", 1)[1])
    except Exception:
        return None


async def fetch_collection_metadata(client, chain_id, addr):
    """Call contractURI() — OpenSea-standard project-level metadata."""
    raw = await eth_call(client, chain_id, addr, SEL_CONTRACT_URI)
    if not raw:
        return None
    uri = decode_string(raw)
    if not uri:
        return None
    if uri.startswith("data:"):
        return _decode_data_uri_json(uri)
    return await _fetch_json(client, ipfs_to_https(uri))


async def fetch_token_metadata(client, chain_id, addr, kind):
    """Returns (image_url_or_None, has_metadata_bool, twitter_handle_or_None)."""
    selector = SEL_URI if kind == "ERC-1155" else SEL_TOKEN_URI
    for token_id in (0, 1):
        token_id_hex = hex(token_id)[2:].rjust(64, "0")
        uri_raw = await eth_call(client, chain_id, addr, selector + token_id_hex)
        if not uri_raw:
            continue
        uri = decode_string(uri_raw)
        if not uri:
            continue
        if kind == "ERC-1155" and "{id}" in uri:
            uri = uri.replace("{id}", token_id_hex)
        meta = _decode_data_uri_json(uri) if uri.startswith("data:") else await _fetch_json(client, ipfs_to_https(uri))
        if meta is None:
            continue
        image = meta.get("image") or meta.get("image_url")
        image_url = ipfs_to_https(image) if image else None
        twitter = extract_twitter_from_meta(meta)
        return image_url, True, twitter
    return None, False, None


# ---------- telegram ----------

def x_search_url(name):
    from urllib.parse import quote
    return f"https://x.com/search?q={quote(name)}&src=typed_query&f=user"


def x_handle_guess(name):
    return "".join(c for c in name if c.isalnum())[:15]


def build_inline_keyboard(addr, name, chain, verified_handle=None):
    rows = [[
        {"text": "X Search", "url": x_search_url(name)},
        {"text": chain["name"], "url": f"{chain['explorer_addr']}/{addr}"},
    ]]
    handle = verified_handle or x_handle_guess(name)
    if handle:
        label = f"✓ @{handle} (verified)" if verified_handle else f"⚠ @{handle} (GUESSED)"
        rows.append([{"text": label, "url": f"https://x.com/{handle}"}])
    return {"inline_keyboard": rows}


def build_alert_text(kind, name, symbol, addr, deployer, score, chain, verified_handle=None) -> str:
    n = html.escape(name or "")
    s = html.escape(symbol or "")
    handle_line = ""
    if verified_handle:
        handle_line = (
            f"\n<b>X:</b> <a href=\"https://x.com/{verified_handle}\">@{verified_handle}</a> ✓ verified"
        )
    else:
        guess = x_handle_guess(name)
        if guess:
            handle_line = (
                f"\n<b>X (GUESSED — verify before trusting):</b> "
                f"<a href=\"https://x.com/{guess}\">@{guess}</a>"
            )
    return (
        f"<b>{score}/100 · New {kind} on {chain['name']}</b>\n"
        f"<b>Name:</b> {n}\n"
        f"<b>Symbol:</b> {s or '—'}\n"
        f"<b>Contract:</b> <code>{addr}</code>\n"
        f"<b>Deployer:</b> <code>{deployer}</code>"
        f"{handle_line}"
    )


async def tg_send_text(client, chat_id, text, keyboard=None) -> bool:
    if not TELEGRAM_BOT_TOKEN:
        return False
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML",
               "disable_web_page_preview": "true"}
    if keyboard:
        payload["reply_markup"] = json.dumps(keyboard)
    try:
        r = await client.post(f"{TG_BASE}/sendMessage", data=payload, timeout=15)
        if r.status_code == 200:
            return True
        if r.status_code in (400, 403):
            log.info("tg dropping %s: %s", chat_id, r.text[:120])
            return False
        log.warning("tg %s for %s: %s", r.status_code, chat_id, r.text[:120])
    except Exception as e:
        log.warning("tg send failed for %s: %s", chat_id, e)
    return True


async def tg_send_photo(client, chat_id, photo_url, caption, keyboard=None) -> bool:
    if not TELEGRAM_BOT_TOKEN:
        return False
    payload = {"chat_id": chat_id, "photo": photo_url, "caption": caption,
               "parse_mode": "HTML"}
    if keyboard:
        payload["reply_markup"] = json.dumps(keyboard)
    try:
        r = await client.post(f"{TG_BASE}/sendPhoto", data=payload, timeout=20)
        if r.status_code == 200:
            return True
        log.info("tg sendPhoto %s for %s: %s", r.status_code, chat_id, r.text[:120])
    except Exception as e:
        log.warning("tg sendPhoto failed for %s: %s", chat_id, e)
    return False


async def deliver_alert(client, chat_id, alert) -> bool:
    keyboard = alert.get("keyboard")
    text = alert["text"]
    image = alert.get("image_url")
    if image:
        if await tg_send_photo(client, chat_id, image, text, keyboard):
            return True
    return await tg_send_text(client, chat_id, text, keyboard)


# ---------- scanner ----------

async def process_block(client, chain, block_num, state):
    chain_id = chain["id"]
    block = await get_block(client, chain_id, block_num)
    if not block:
        return
    txs = block.get("transactions", [])
    creations = [t for t in txs if t.get("to") in (None, "0x", "")]
    if not creations:
        return
    log.info("[%s] block %s — %s creations", chain["name"], block_num, len(creations))

    for tx in creations:
        tx_hash = tx["hash"]
        if tx_hash in state["seen"]:
            continue
        state["seen"].append(tx_hash)

        receipt = await get_receipt(client, chain_id, tx_hash)
        if not receipt:
            continue
        addr = receipt.get("contractAddress")
        if not addr:
            continue

        kind = await classify_nft(client, chain_id, addr)
        if not kind:
            continue

        name, symbol = await get_name_symbol(client, chain_id, addr)
        if not name:
            continue

        deployer = tx.get("from", "?")

        if is_spam_name(name, symbol):
            FILTER_STATS["spam_name"] += 1
            log.info("SKIP spam [%s]: %r", chain["name"], name)
            continue

        deployer_count = 99
        if deployer != "?":
            deployer_count = await deployer_creation_count(client, chain_id, deployer)
        if deployer_count > DEPLOYER_THRESHOLD:
            FILTER_STATS["serial_deployer"] += 1
            log.info("SKIP serial [%s]: %s (%s deploys)", chain["name"], deployer, deployer_count)
            continue

        image_url, has_metadata, twitter_from_token = await fetch_token_metadata(client, chain_id, addr, kind)

        # Try collection-level metadata for a verified handle if token-level didn't have one
        verified_handle = twitter_from_token
        if not verified_handle:
            collection_meta = await fetch_collection_metadata(client, chain_id, addr)
            if collection_meta:
                verified_handle = extract_twitter_from_meta(collection_meta)

        score = score_alert(tx, name, symbol, deployer_count, has_metadata, chain_id)

        FILTER_STATS["passed"] += 1
        await append_recent({
            "name": name, "symbol": symbol, "addr": addr,
            "chain_id": chain_id, "score": score,
            "kind": kind, "deployed_at": time.time(),
            "handle": verified_handle or x_handle_guess(name),
            "handle_verified": bool(verified_handle),
        })
        text = build_alert_text(kind, name, symbol, addr, deployer, score, chain, verified_handle)
        keyboard = build_inline_keyboard(addr, name, chain, verified_handle)
        alert = {
            "text": text, "image_url": image_url, "keyboard": keyboard,
            "score": score, "chain_id": chain_id,
            "deliver_at": time.time() + PUBLIC_DELAY_SECONDS,
        }
        log.info("[%s] HIT score=%s %s (%s) %s", chain["name"], score, name, kind, addr)

        # Owner: instant (respects their prefs)
        if OWNER_CHAT_ID and should_send_to(OWNER_CHAT_ID, alert):
            await deliver_alert(client, OWNER_CHAT_ID, alert)

        # Public: queue for delayed delivery
        await append_pending(alert)


async def scanner_loop(client, chain):
    chain_id = chain["id"]
    state = load_state(chain_id)
    while True:
        try:
            tip = await get_block_number(client, chain_id)
            if tip is None:
                await asyncio.sleep(POLL_SECONDS)
                continue
            target = tip - BLOCK_LAG
            if state["last_block"] is None:
                state["last_block"] = target - 1
            start = max(state["last_block"] + 1, target - 50)
            for b in range(start, target + 1):
                await process_block(client, chain, b, state)
                state["last_block"] = b
                save_state(chain_id, state)
        except Exception as e:
            log.exception("[%s] scanner error: %s", chain["name"], e)
        await asyncio.sleep(POLL_SECONDS)


# ---------- inbound commands ----------

WELCOME = (
    "👋 <b>You're in.</b>\n\n"
    "Alerts will start arriving automatically whenever a new NFT collection "
    "drops on Ethereum, Base, Polygon, Arbitrum, Optimism, or Blast.\n\n"
    "Each alert shows the name, image, contract, deployer, X handle guess, "
    "and a confidence score from 0–100 (higher = more likely legit).\n\n"
    "Send <code>/help</code> anytime to see all commands."
)

HELP = (
    "<b>Commands:</b>\n"
    "/start — subscribe\n"
    "/stop — unsubscribe\n"
    "/status — show your settings\n"
    "/filter &lt;0-100&gt; — minimum confidence score\n"
    "/chain eth|base|polygon|arbitrum|optimism|blast|all — pick chains (comma-sep ok)\n"
    "/pause — silence alerts (keeps you subscribed)\n"
    "/resume — re-enable alerts\n"
    "/recent [N|20m|1h|2d] — last N collections OR within a time window\n"
    "/sample — preview a sample alert\n"
    "/help — this message"
)

ADMIN_HELP = (
    "<b>Admin commands:</b>\n"
    "/announce &lt;text&gt; — broadcast to all subscribers (HTML allowed)\n"
    "/test — send yourself a sample alert preview\n"
    "/count — subscribers + pending count\n"
    "/stats — filter pass/skip stats\n"
    "/admin — this menu"
)


PUBLIC_COMMANDS = [
    {"command": "start", "description": "Subscribe to alerts"},
    {"command": "stop", "description": "Unsubscribe"},
    {"command": "status", "description": "Show your settings"},
    {"command": "filter", "description": "Set min confidence score (0-100)"},
    {"command": "chain", "description": "eth | base | polygon | arbitrum | optimism | blast | all"},
    {"command": "pause", "description": "Silence alerts"},
    {"command": "resume", "description": "Re-enable alerts"},
    {"command": "recent", "description": "Recent collections (e.g. /recent 30m, /recent 1h)"},
    {"command": "sample", "description": "Preview a sample alert"},
    {"command": "help", "description": "Show all commands"},
]

ADMIN_ONLY_COMMANDS = [
    {"command": "admin", "description": "Admin command list"},
    {"command": "announce", "description": "Broadcast to all subscribers"},
    {"command": "test", "description": "Send yourself a sample alert"},
    {"command": "count", "description": "Subscribers + pending count"},
    {"command": "stats", "description": "Filter pass/skip stats"},
]


async def setup_bot_commands(client):
    """Register the slash-command menu.

    Public scope: only the user-facing commands.
    Owner's chat scope: public commands PLUS admin commands.
    """
    # Public menu — everyone sees this
    try:
        await client.post(
            f"{TG_BASE}/setMyCommands",
            json={"commands": PUBLIC_COMMANDS, "scope": {"type": "default"}},
            timeout=10,
        )
        log.info("registered public TG command menu (%s cmds)", len(PUBLIC_COMMANDS))
    except Exception as e:
        log.warning("setMyCommands (public) failed: %s", e)

    # Owner-only menu — only the owner's chat sees these
    if OWNER_CHAT_ID:
        try:
            await client.post(
                f"{TG_BASE}/setMyCommands",
                json={
                    "commands": PUBLIC_COMMANDS + ADMIN_ONLY_COMMANDS,
                    "scope": {"type": "chat", "chat_id": int(OWNER_CHAT_ID)},
                },
                timeout=10,
            )
            log.info("registered owner TG command menu (%s cmds)",
                     len(PUBLIC_COMMANDS) + len(ADMIN_ONLY_COMMANDS))
        except Exception as e:
            log.warning("setMyCommands (owner) failed: %s", e)


def check_rate_limit(chat_id) -> bool:
    now = time.time()
    times = COMMAND_RATE[chat_id]
    times[:] = [t for t in times if now - t < RATE_LIMIT_WINDOW]
    if len(times) >= RATE_LIMIT_MAX:
        return False
    times.append(now)
    return True


async def handle_command(client, chat_id, text, subscribers, owner_id):
    if not check_rate_limit(chat_id):
        log.info("rate-limited %s", chat_id)
        return
    parts = text.strip().split()
    cmd = parts[0].lower() if parts else ""
    args = parts[1:]
    is_owner = str(chat_id) == owner_id

    if cmd in ("/start", "/subscribe"):
        if is_owner:
            await tg_send_text(client, chat_id, "You're the owner — already on instant alerts.")
            return
        async with SUBS_LOCK:
            if chat_id in subscribers:
                await tg_send_text(client, chat_id, "Already subscribed. /stop to leave.")
                return
            subscribers.add(chat_id)
            save_subscribers(subscribers)
        await tg_send_text(client, chat_id, WELCOME)
        log.info("new subscriber: %s (total %s)", chat_id, len(subscribers))

    elif cmd in ("/stop", "/unsubscribe"):
        async with SUBS_LOCK:
            if chat_id in subscribers:
                subscribers.discard(chat_id)
                save_subscribers(subscribers)
                await tg_send_text(client, chat_id, "Unsubscribed. /start to rejoin.")
            else:
                await tg_send_text(client, chat_id, "You weren't subscribed.")

    elif cmd == "/help":
        await tg_send_text(client, chat_id, HELP)

    elif cmd == "/filter":
        if not args:
            current = get_user_min_score(chat_id)
            await tg_send_text(client, chat_id,
                f"Your min score: <b>{current}</b>. Use <code>/filter 70</code> to raise it.")
            return
        try:
            n = int(args[0])
            if not (0 <= n <= 100):
                raise ValueError
            update_user_prefs(chat_id, min_score=n)
            msg = f"✅ Min score set to <b>{n}</b>."
            if n >= 70:
                msg += " You'll only see high-confidence alerts."
            elif n == 0:
                msg += " You'll see all alerts."
            await tg_send_text(client, chat_id, msg)
        except ValueError:
            await tg_send_text(client, chat_id, "Usage: <code>/filter 70</code> (0-100)")

    elif cmd == "/status":
        prefs = get_user_prefs(chat_id)
        subbed = "✅ subscribed" if chat_id in subscribers or is_owner else "❌ not subscribed"
        if is_owner:
            subbed = "👑 owner (instant alerts)"
        chain_str = ", ".join(CHAIN_NAMES_BY_ID.get(c, str(c)) for c in prefs["chains"]) or "none"
        paused_str = "⏸ paused" if prefs["paused"] else "▶ active"
        await tg_send_text(client, chat_id,
            f"<b>Your status</b>\n"
            f"Subscription: {subbed}\n"
            f"State: {paused_str}\n"
            f"Min score: <b>{prefs['min_score']}</b>\n"
            f"Chains: <b>{chain_str}</b>")

    elif cmd == "/chain":
        all_chains_str = " · ".join(CHAIN_NAMES_BY_ID[c] for c in DEFAULT_CHAINS)
        usage = (
            f"Available: <b>{all_chains_str}</b>\n"
            f"Use one: <code>/chain eth</code>, <code>/chain base</code>, "
            f"<code>/chain polygon</code>, etc.\n"
            f"Multiple: <code>/chain eth,base,blast</code>\n"
            f"All: <code>/chain all</code>"
        )
        if not args:
            current = get_user_prefs(chat_id)["chains"]
            chain_str = ", ".join(CHAIN_NAMES_BY_ID.get(c, str(c)) for c in current) or "none"
            await tg_send_text(client, chat_id,
                f"Currently receiving: <b>{chain_str}</b>\n\n{usage}")
            return
        # Support comma-separated multi-chain: /chain eth,base
        raw_choices = [s.strip().lower() for s in args[0].split(",") if s.strip()]
        new_chains: list = []
        for choice in raw_choices:
            if choice not in CHAIN_IDS_BY_NAME:
                await tg_send_text(client, chat_id, f"Unknown chain: <code>{html.escape(choice)}</code>\n\n{usage}")
                return
            for cid in CHAIN_IDS_BY_NAME[choice]:
                if cid not in new_chains:
                    new_chains.append(cid)
        update_user_prefs(chat_id, chains=new_chains)
        chain_str = ", ".join(CHAIN_NAMES_BY_ID[c] for c in new_chains)
        await tg_send_text(client, chat_id, f"✅ Now receiving alerts from: <b>{chain_str}</b>")

    elif cmd == "/pause":
        update_user_prefs(chat_id, paused=True)
        await tg_send_text(client, chat_id, "⏸ Alerts paused. /resume to re-enable.")

    elif cmd == "/resume":
        update_user_prefs(chat_id, paused=False)
        await tg_send_text(client, chat_id, "▶ Alerts resumed.")

    elif cmd == "/recent" or cmd == "/latest":
        items = load_recent()
        if not items:
            await tg_send_text(client, chat_id,
                "No collections found yet. Bot is still scanning — try again in a few minutes.")
            return
        now = time.time()
        arg0 = args[0] if args else ""
        duration, label = parse_duration_arg(arg0)
        if duration is not None:
            cutoff = now - duration
            items = [e for e in items if e["deployed_at"] >= cutoff]
            if not items:
                await tg_send_text(client, chat_id, f"No collections in the last <b>{label}</b>.")
                return
            items = items[:25]  # cap display at 25
            header = f"<b>🕒 Last {label}: {len(items)} collection(s)</b>"
        else:
            n = 10
            if arg0:
                try:
                    n = max(1, min(25, int(arg0)))
                except ValueError:
                    pass
            items = items[:n]
            header = f"<b>🕒 Last {len(items)} collections</b>"
        lines = [header]
        for i, e in enumerate(items, 1):
            chain_name = CHAIN_NAMES_BY_ID.get(e["chain_id"], "?")
            chain_obj = next((c for c in CHAINS if c["id"] == e["chain_id"]), None)
            explorer = chain_obj["explorer_addr"] if chain_obj else "https://etherscan.io/address"
            ago = format_time_ago(now - e["deployed_at"])
            name_esc = html.escape(e["name"][:40])
            short_addr = e["addr"][:6] + "…" + e["addr"][-4:]
            line = (
                f"\n<b>{i}. {name_esc}</b>  <i>{e['score']}/100</i>\n"
                f"{chain_name} · {ago} · "
                f"<a href=\"{explorer}/{e['addr']}\">{short_addr}</a>"
            )
            if e.get("handle"):
                line += f" · <a href=\"https://x.com/{e['handle']}\">@{e['handle']}</a>"
            lines.append(line)
        await tg_send_text(client, chat_id, "".join(lines))

    elif cmd == "/sample":
        sample = {
            "text": build_alert_text(
                "ERC-721", "Sample Collection", "SAMPLE",
                "0x" + "ab" * 20, "0x" + "cd" * 20, 87, CHAINS[0]),
            "image_url": "https://picsum.photos/512",
            "keyboard": build_inline_keyboard(
                "0x" + "ab" * 20, "Sample Collection", CHAINS[0]),
        }
        await deliver_alert(client, chat_id, sample)
        await tg_send_text(client, chat_id, "↑ That's how alerts look. Send /start to subscribe.")

    elif cmd == "/admin" and is_owner:
        await tg_send_text(client, chat_id, ADMIN_HELP)

    elif cmd == "/announce" and is_owner:
        message = text.split(maxsplit=1)
        if len(message) < 2 or not message[1].strip():
            await tg_send_text(client, chat_id, "Usage: <code>/announce your message here</code>")
            return
        announce = f"📢 <b>Announcement</b>\n\n{message[1].strip()}"
        sent = 0
        dead = []
        for sub_id in list(subscribers):
            ok = await tg_send_text(client, sub_id, announce)
            if ok:
                sent += 1
            else:
                dead.append(sub_id)
            await asyncio.sleep(0.05)
        if dead:
            async with SUBS_LOCK:
                for d in dead:
                    subscribers.discard(d)
                save_subscribers(subscribers)
        await tg_send_text(client, chat_id,
            f"✅ Sent to {sent} subscribers. Removed {len(dead)} inactive.")

    elif cmd == "/test" and is_owner:
        # alias for /sample, kept for backwards compat
        sample = {
            "text": build_alert_text(
                "ERC-721", "Sample Collection", "SAMPLE",
                "0x" + "ab" * 20, "0x" + "cd" * 20, 87, CHAINS[0]),
            "image_url": "https://picsum.photos/512",
            "keyboard": build_inline_keyboard(
                "0x" + "ab" * 20, "Sample Collection", CHAINS[0]),
        }
        await deliver_alert(client, chat_id, sample)

    elif cmd == "/count" and is_owner:
        await tg_send_text(client, chat_id,
            f"Subscribers: {len(subscribers)}\nPending: {len(load_pending())}")

    elif cmd == "/stats" and is_owner:
        s = FILTER_STATS
        total = s["spam_name"] + s["serial_deployer"] + s["passed"]
        await tg_send_text(client, chat_id,
            f"<b>Filter stats (since restart)</b>\n"
            f"Passed: {s['passed']}\n"
            f"Spam name: {s['spam_name']}\n"
            f"Serial deployer: {s['serial_deployer']}\n"
            f"Total NFT contracts seen: {total}")


async def tg_inbound_loop(client, subscribers, owner_id):
    offset = load_offset()
    while True:
        try:
            params = {"timeout": 25}
            if offset is not None:
                params["offset"] = offset + 1
            r = await client.get(f"{TG_BASE}/getUpdates", params=params, timeout=35)
            data = r.json()
            for update in data.get("result", []):
                offset = update["update_id"]
                save_offset(offset)
                msg = update.get("message") or update.get("edited_message")
                if not msg:
                    continue
                chat_id = msg["chat"]["id"]
                text = msg.get("text", "")
                if text.startswith("/"):
                    await handle_command(client, chat_id, text, subscribers, owner_id)
        except Exception as e:
            log.warning("tg inbound error: %s", e)
            await asyncio.sleep(5)


# ---------- broadcaster ----------

async def broadcaster_loop(client, subscribers):
    while True:
        try:
            ready = await pop_ready_pending()
            if ready:
                log.info("broadcasting %s alerts to %s subs", len(ready), len(subscribers))
                for alert in ready:
                    dead = []
                    for chat_id in list(subscribers):
                        if not should_send_to(chat_id, alert):
                            continue
                        ok = await deliver_alert(client, chat_id, alert)
                        if not ok:
                            dead.append(chat_id)
                        await asyncio.sleep(0.05)
                    if dead:
                        async with SUBS_LOCK:
                            for d in dead:
                                subscribers.discard(d)
                            save_subscribers(subscribers)
                        log.info("removed %s dead subscribers", len(dead))
        except Exception as e:
            log.exception("broadcaster error: %s", e)
        await asyncio.sleep(30)


# ---------- main ----------

async def main():
    if not ETHERSCAN_API_KEY:
        raise SystemExit("Set ETHERSCAN_API_KEY")
    if not TELEGRAM_BOT_TOKEN:
        raise SystemExit("Set TELEGRAM_BOT_TOKEN")
    if not OWNER_CHAT_ID:
        raise SystemExit("Set TELEGRAM_CHAT_ID (owner)")

    init_sentry()

    subscribers = load_subscribers()
    chain_names = ", ".join(c["name"] for c in CHAINS)
    log.info("starting — %s subs, %s pending, chains=[%s]",
             len(subscribers), len(load_pending()), chain_names)

    async with httpx.AsyncClient() as client:
        await setup_bot_commands(client)
        await tg_send_text(client, OWNER_CHAT_ID,
            f"<b>NFT sniper online.</b>\n"
            f"Chains: {chain_names}\n"
            f"Subscribers: {len(subscribers)}\n"
            f"Filters active: spam-name, serial-deployer, confidence score\n\n"
            f"Send /admin for admin commands.")

        tasks = [scanner_loop(client, chain) for chain in CHAINS]
        tasks.append(tg_inbound_loop(client, subscribers, OWNER_CHAT_ID))
        tasks.append(broadcaster_loop(client, subscribers))
        await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
