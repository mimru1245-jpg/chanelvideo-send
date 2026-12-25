"""Central configuration. Every module reads settings from here only."""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()


def _int_env(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, "") or default)
    except ValueError:
        return default


BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
API_BASE_URL = os.getenv("API_BASE_URL", "").strip()
DB_CHANNEL_ID = _int_env("DB_CHANNEL_ID", 0)
ADMIN_IDS = {
    int(x.strip())
    for x in os.getenv("ADMIN_IDS", "").split(",")
    if x.strip().lstrip("-").isdigit()
}

MONGO_URI = (os.getenv("MONGO_URI") or os.getenv("MONGODB_URI") or "").strip()
MONGO_DB_NAME = (
    os.getenv("MONGO_DB_NAME") or os.getenv("MONGODB_DB") or "mo8022_bachelor2"
).strip()
VIDEOS_COLLECTION = os.getenv("VIDEOS_COLLECTION", "videosdb").strip() or "videosdb"
ALBUMS_COLLECTION = (
    os.getenv("ALBUMS_COLLECTION", "videohubdbbot_albums").strip()
    or "videohubdbbot_albums"
)

BOT_API_URL = os.getenv("BOT_API_URL", "").strip().rstrip("/")
BOT_API_IS_LOCAL = os.getenv("BOT_API_IS_LOCAL", "false").lower() == "true"
BOT_API_TIMEOUT = _int_env("BOT_API_TIMEOUT", 600)
# Set at startup by app.create_bot(): "local" or "cloud".
# Cloud = api.telegram.org = 50 MB upload limit (Request Entity Too Large).
BOT_API_MODE = "cloud"

TRIM_LAST_SECONDS = float(os.getenv("TRIM_LAST_SECONDS", "4") or 4)  # MM environment only; custom never trims
MAX_SCAN_PAGES = _int_env("MAX_SCAN_PAGES", 5)
PAGE_CACHE_TTL = _int_env("PAGE_CACHE_TTL", 3600)
CUSTOM_MAX_ITEMS = _int_env("CUSTOM_MAX_ITEMS", 100)
PORT = _int_env("PORT", 10000)

TEMP_BASE_DIR = Path(os.getenv("TEMP_BASE_DIR", "tmp")).resolve()
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
