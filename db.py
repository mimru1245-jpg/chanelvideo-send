"""MongoDB layer shared by mm_mode and custom_mode."""
import logging
import secrets
import string
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote, unquote

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase
from pymongo import ReturnDocument

import config

logger = logging.getLogger("db")

client: AsyncIOMotorClient | None = None
db: AsyncIOMotorDatabase | None = None


def normalize_mongo_uri(raw_uri: str) -> str:
    uri = raw_uri.strip().strip('"').strip("'").strip()
    if uri.upper().startswith("MONGO_URI="):
        uri = uri.split("=", 1)[1].strip().strip('"').strip("'").strip()
    if not uri.startswith(("mongodb://", "mongodb+srv://")):
        preview = uri[:20] if uri else "<empty>"
        raise ValueError(f"MONGO_URI must start with mongodb:// or mongodb+srv://. Got: {preview!r}")
    scheme, rest = uri.split("://", 1)
    if "@" not in rest:
        return uri
    userinfo, host_part = rest.rsplit("@", 1)  # keep replica-set host list intact
    if ":" in userinfo:
        user, pwd = userinfo.split(":", 1)
        return f"{scheme}://{quote(unquote(user), safe='')}:{quote(unquote(pwd), safe='')}@{host_part}"
    return f"{scheme}://{quote(unquote(userinfo), safe='')}@{host_part}"


async def init_mongo() -> None:
    global client, db
    if not config.MONGO_URI:
        raise ValueError("Missing MONGO_URI in environment/.env")
    client = AsyncIOMotorClient(
        normalize_mongo_uri(config.MONGO_URI), serverSelectionTimeoutMS=10000
    )
    await client.admin.command("ping")
    db = client[config.MONGO_DB_NAME]
    videos = db[config.VIDEOS_COLLECTION]
    for field in ("id", "unique_id", "slug"):
        try:
            await videos.create_index(field, unique=True)
        except Exception as e:  # existing duplicates must not stop the bot
            logger.warning("Index %s skipped: %s", field, e)
    albums = db[config.ALBUMS_COLLECTION]
    for keys, kwargs in (
        ([("channel_id", 1), ("message_ids", 1)], {}),
        ([("channel_id", 1), ("media_group_id", 1)], {"unique": True, "sparse": True}),
    ):
        try:
            await albums.create_index(keys, **kwargs)
        except Exception as e:
            logger.warning("Album index skipped: %s", e)
    logger.info("MongoDB ready: %s.%s", config.MONGO_DB_NAME, config.VIDEOS_COLLECTION)


async def ping() -> bool:
    if client is None:
        return False
    try:
        await client.admin.command("ping")
        return True
    except Exception:
        return False


def close() -> None:
    if client is not None:
        client.close()


async def next_seq_id() -> int:
    doc = await db["counters"].find_one_and_update(
        {"_id": "videosdb_seq"},
        {"$inc": {"seq": 1}},
        upsert=True,
        return_document=ReturnDocument.AFTER,
    )
    return int(doc["seq"])


async def generate_unique_id(length: int = 7) -> str:
    for _ in range(20):
        code = "".join(secrets.choice(string.ascii_lowercase) for _ in range(length))
        if not await db[config.VIDEOS_COLLECTION].find_one({"unique_id": code}, {"_id": 1}):
            return code
    return secrets.token_hex(4)


async def get_state() -> dict[str, Any]:
    doc = await db["state"].find_one({"_id": "bot_state"})
    if not doc:
        return {"last_video_id": None, "last_page_hint": 1}
    return {
        "last_video_id": doc.get("last_video_id"),
        "last_page_hint": int(doc.get("last_page_hint", 1)),
    }


async def update_state(video_id: str | None = None, page_hint: int | None = None) -> None:
    updates: dict[str, Any] = {}
    if video_id is not None:
        updates["last_video_id"] = str(video_id)
    if page_hint is not None:
        updates["last_page_hint"] = max(1, int(page_hint))
    if updates:
        await db["state"].update_one({"_id": "bot_state"}, {"$set": updates}, upsert=True)


async def get_setting(key: str, default=None):
    doc = await db["settings"].find_one({"_id": "bot_settings"})
    return (doc or {}).get(key, default)


async def set_setting(key: str, value) -> None:
    await db["settings"].update_one(
        {"_id": "bot_settings"},
        {"$set": {key: value, "updated_at": datetime.now(timezone.utc)}},
        upsert=True)


async def is_slug_saved(slug: str) -> bool:
    return await db[config.VIDEOS_COLLECTION].find_one({"slug": str(slug)}, {"_id": 1}) is not None


async def save_video_record(record: dict[str, Any]) -> None:
    await db[config.VIDEOS_COLLECTION].insert_one(record)


async def save_album_map(channel_id: Any, media_group_id: str | None, message_ids: list[int]) -> None:
    """Save one media group so videohubdbbot can expand any single ID."""
    ids = sorted({int(i) for i in message_ids if int(i) > 0})
    if len(ids) < 2:
        return
    doc = {
        "channel_id": str(channel_id),
        "media_group_id": media_group_id or None,
        "message_ids": ids,
        "updated_at": datetime.now(timezone.utc),
    }
    if media_group_id:
        filt = {"channel_id": str(channel_id), "media_group_id": media_group_id}
    else:
        filt = {"channel_id": str(channel_id), "message_ids": ids}
    await db[config.ALBUMS_COLLECTION].update_one(filt, {"$set": doc}, upsert=True)
