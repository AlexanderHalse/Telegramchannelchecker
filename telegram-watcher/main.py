import os
import logging
import asyncio
from telethon import TelegramClient, events
import aiohttp

# ---------- ENV CONFIG ----------

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]

SESSION_NAME = os.environ.get("TG_SESSION_NAME", "channel_watcher")
SESSION_DIR = os.environ.get("TG_SESSION_DIR", "/data")
SESSION_PATH = os.path.join(SESSION_DIR, SESSION_NAME)

ROUTES_RAW = os.environ.get("TG_ROUTES", "").strip()
if not ROUTES_RAW:
    raise RuntimeError(
        "TG_ROUTES must be set. Format: "
        "TG_ROUTES=@chan1|https://url1,https://url2;@chan2|https://url3"
    )

DEFAULT_WEBHOOKS_RAW = os.environ.get("DEFAULT_WEBHOOK_URLS", "").strip()
DEFAULT_WEBHOOK_URLS = [
    u.strip() for u in DEFAULT_WEBHOOKS_RAW.split(",") if u.strip()
] if DEFAULT_WEBHOOKS_RAW else []

WEBHOOK_TOKEN = os.environ.get("N8N_WEBHOOK_TOKEN", "")

LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

# ---------- PARSE ROUTES ----------

# TG_ROUTES example:
# TG_ROUTES=@chan1|https://url1,https://url2;@chan2|https://url3
#
# ROUTES = {
#   "@chan1": ["https://url1", "https://url2"],
#   "@chan2": ["https://url3"],
# }

ROUTES: dict[str, list[str]] = {}

for pair in ROUTES_RAW.split(";"):
    pair = pair.strip()
    if not pair:
        continue
    if "|" not in pair:
        raise RuntimeError(
            f"Invalid TG_ROUTES entry '{pair}'. Expected 'CHANNEL_KEY|URL1,URL2'."
        )
    channel_key, urls_str = pair.split("|", 1)
    channel_key = channel_key.strip()
    if not channel_key:
        raise RuntimeError(f"Empty channel key in TG_ROUTES entry '{pair}'.")
    urls = [u.strip() for u in urls_str.split(",") if u.strip()]
    if not urls:
        raise RuntimeError(f"No URLs defined for channel '{channel_key}' in TG_ROUTES.")
    ROUTES[channel_key] = urls

CHANNEL_KEYS = list(ROUTES.keys())


def _normalize_channel_key(key: str):
    key = key.strip()
    if not key:
        return None
    # If it looks like an integer, convert to int (for numeric chat IDs like -100123...)
    if key.startswith("-") or key.isdigit():
        try:
            return int(key)
        except ValueError:
            pass
    # Otherwise treat as username (e.g. "@channel")
    return key


CHANNEL_FILTERS = [_normalize_channel_key(k) for k in CHANNEL_KEYS]
CHANNEL_FILTERS = [c for c in CHANNEL_FILTERS if c is not None]

if not CHANNEL_FILTERS:
    raise RuntimeError("No valid channel filters parsed from TG_ROUTES.")

logger.info("Routing table:")
for ch, urls in ROUTES.items():
    logger.info("  %s -> %s", ch, ", ".join(urls))
if DEFAULT_WEBHOOK_URLS:
    logger.info("Default webhooks (all channels): %s", ", ".join(DEFAULT_WEBHOOK_URLS))

client = TelegramClient(SESSION_PATH, API_ID, API_HASH)


async def send_to_webhooks(
    session: aiohttp.ClientSession, urls: list[str], payload: dict
):
    headers = {"Content-Type": "application/json"}
    if WEBHOOK_TOKEN:
        headers["x-webhook-token"] = WEBHOOK_TOKEN

    for url in urls:
        try:
            async with session.post(
                url, json=payload, headers=headers, timeout=10
            ) as resp:
                if resp.status >= 300:
                    text = await resp.text()
                    logger.warning(
                        "Webhook %s responded with %s: %s",
                        url,
                        resp.status,
                        text[:500],
                    )
                else:
                    logger.debug("Sent payload to %s (status %s)", url, resp.status)
        except Exception as e:
            logger.error("Error sending to webhook %s: %s", url, e)


def _resolve_channel_key_for_payload(username, chat_id):
    """
    Decide which key to use for routing lookup:
    1) if username exists (e.g. 'mychannel' or '@mychannel'), normalize as '@mychannel'
    2) else use numeric chat_id (int -> str)
    """
    if username:
        uname = username if username.startswith("@") else f"@{username}"
        if uname in ROUTES:
            return uname
    id_str = str(chat_id)
    if id_str in ROUTES:
        return id_str
    return None


@client.on(events.NewMessage(chats=CHANNEL_FILTERS))
async def handler(event):
    msg = event.message
    chat = await event.get_chat()

    username = getattr(chat, "username", None)
    title = getattr(chat, "title", None)
    chat_id = chat.id
    text = msg.message or ""

    # Which route key to look up
    route_key = _resolve_channel_key_for_payload(username, chat_id)

    # Build final webhook list: per-channel + default (if any)
    target_webhooks: list[str] = []
    if route_key and route_key in ROUTES:
        target_webhooks.extend(ROUTES[route_key])
    if DEFAULT_WEBHOOK_URLS:
        target_webhooks.extend(DEFAULT_WEBHOOK_URLS)

    if not target_webhooks:
        logger.info(
            "No webhooks configured for channel %s (id=%s); skipping.",
            username or chat_id,
            chat_id,
        )
        return

    payload = {
        "channel_key": route_key,
        "channel_identifier": (username if username else chat_id),
        "channel_title": title,
        "message_id": msg.id,
        "date": msg.date.isoformat(),
        "sender_id": msg.sender_id,
        "text": text,
        "raw": msg.to_dict(),
    }

    logger.info(
        "New message in %s (%s) -> %d webhook(s): %s",
        payload["channel_identifier"],
        payload["channel_title"],
        len(target_webhooks),
        ", ".join(target_webhooks),
    )

    async with aiohttp.ClientSession() as http_session:
        await send_to_webhooks(http_session, target_webhooks, payload)


async def main():
    logger.info("Starting Telegram watcher.")
    logger.info("Channel filters: %s", ", ".join(map(str, CHANNEL_FILTERS)))

    await client.start()  # first run: asks phone + SMS/Telegram code
    me = await client.get_me()
    logger.info("Authorized as: %s (id=%s)", me.username or me.first_name, me.id)

    await client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
