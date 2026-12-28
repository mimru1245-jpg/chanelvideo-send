"""Shared helpers: text, album chunking, download, trim."""
import asyncio
import html
import logging
import re
import shutil
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any, Awaitable, Callable

import config

logger = logging.getLogger("utils")


def esc(value: Any) -> str:
    return html.escape(str(value if value is not None else ""))


def make_bar(percent: int, width: int = 10) -> str:
    percent = max(0, min(100, int(percent)))
    filled = round(width * percent / 100)
    return "█" * filled + "░" * (width - filled)


async def probe_duration(path: Path) -> float:
    """Media duration in seconds via ffprobe (0 if unknown)."""
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-show_entries", "format=duration",
            "-of", "csv=p=0", str(path),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await proc.communicate()
        return float(out.decode().strip() or 0)
    except Exception:
        return 0.0


def make_temp_dir(prefix: str) -> Path:
    config.TEMP_BASE_DIR.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=prefix, dir=config.TEMP_BASE_DIR))


def cleanup_old_temp_dirs() -> None:
    for base in (config.TEMP_BASE_DIR, Path(tempfile.gettempdir())):
        try:
            for old in base.glob("tg_*"):
                shutil.rmtree(old, ignore_errors=True)
        except Exception as e:
            logger.warning("Temp cleanup skipped for %s: %s", base, e)


def make_official_bot():
    """Bot on Telegram's official cloud API (api.telegram.org),
    regardless of BOT_API_URL local server setting."""
    from aiogram import Bot
    from aiogram.client.default import DefaultBotProperties
    from aiogram.client.session.aiohttp import AiohttpSession
    from aiogram.enums import ParseMode

    return Bot(
        token=config.BOT_TOKEN,
        session=AiohttpSession(timeout=config.BOT_API_TIMEOUT),
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )


_local_download_broken = False


async def _try_download(bot, file_id: str, destination: Path, attempts: int, label: str):
    last_error = None
    for attempt in range(1, attempts + 1):
        try:
            await bot.download(file_id, destination=destination)
            if destination.exists() and destination.stat().st_size > 0:
                return None
            raise RuntimeError("downloaded file is empty")
        except Exception as e:
            last_error = e
            logger.warning("%s download attempt %s/%s failed: %s", label, attempt, attempts, e)
            destination.unlink(missing_ok=True)
            if attempt < attempts:
                await asyncio.sleep(attempt)
    return last_error


async def download_telegram_file(bot, file_id: str, destination: Path) -> str:
    """Download with recheck: retry the configured (local) API server
    3 times with a fresh getFile each time; if that still fails and a
    local BOT_API_URL is set, fall back to Telegram official cloud API.
    Once local /file/ is proven broken (404) and official works, later
    downloads go official-first so the 404 warnings/delay stop.
    Returns 'local' or 'official'. Raises the last error if all fail."""
    global _local_download_broken
    if not config.BOT_API_URL:
        error = await _try_download(bot, file_id, destination, 3, "Official API")
        if error is None:
            return "official"
        raise error

    if _local_download_broken:
        official = make_official_bot()
        try:
            error = await _try_download(official, file_id, destination, 2, "Official API")
        finally:
            await official.session.close()
        if error is None:
            return "official"
        logger.warning("Official API failed; rechecking local API once.")
        local_error = await _try_download(bot, file_id, destination, 1, "Local API")
        if local_error is None:
            _local_download_broken = False
            return "local"
        raise error

    error = await _try_download(bot, file_id, destination, 3, "Local API")
    if error is None:
        return "local"
    official = make_official_bot()
    try:
        official_error = await _try_download(official, file_id, destination, 2, "Official API")
    finally:
        await official.session.close()
    if official_error is None:
        _local_download_broken = True
        try:
            import local_api
            await local_api.notify_failure(bot, error)
        except Exception:
            pass
        logger.warning(
            "Local API /file/ download is broken (%s); using Telegram "
            "official API for downloads from now on.", error,
        )
        return "official"
    try:
        import local_api
        await local_api.maybe_notify_failure(bot, official_error)
    except Exception:
        pass
    raise official_error


async def delete_messages_safe(bot, chat_id: int, msg_ids: list[int]) -> None:
    for mid in msg_ids:
        if mid:
            try:
                await bot.delete_message(chat_id=chat_id, message_id=mid)
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Custom album chunking
# Telegram media groups hold max 10 items. Photo+video can mix, audio only
# with audio, documents only with documents. Animation is sent alone.
# ---------------------------------------------------------------------------
def media_family(media_type: str) -> str:
    if media_type in ("photo", "video"):
        return "visual"
    if media_type in ("audio", "voice"):
        return "audio"
    if media_type == "document":
        return "document"
    return "single"  # animation and anything else


def chunk_media_items(items: list[dict[str, Any]], max_per_album: int = 10) -> list[list[dict[str, Any]]]:
    chunks: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    current_family: str | None = None

    def flush() -> None:
        nonlocal current, current_family
        if current:
            chunks.append(current)
        current, current_family = [], None

    for item in items:
        family = media_family(str(item.get("type", "")))
        if family == "single":
            flush()
            chunks.append([item])
            continue
        if current and (family != current_family or len(current) >= max_per_album):
            flush()
        current.append(item)
        current_family = family
    flush()
    return chunks


def media_type_counts(items: list[dict[str, Any]]) -> dict[str, int]:
    return dict(Counter(str(i.get("type", "unknown")) for i in items))


def format_duration(total_seconds: int | float | None) -> str:
    if not total_seconds:
        return "N/A"
    seconds = int(total_seconds)
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


def build_custom_record(
    *,
    seq_id: int,
    unique_id: str,
    source: str,
    channel_id: int,
    custom_thumb_msg_id: int,
    thumb_file_id: str | None = None,
    message_ids: list[int],
    album_count: int,
    items: list[dict[str, Any]],
    headline: str,
    created_at,
) -> dict[str, Any]:
    """videosdb record in the new structure (same fields videohubdbbot reads)."""
    total_duration = sum(int(i.get("duration") or 0) for i in items)
    return {
        "id": seq_id,
        "unique_id": unique_id,
        "slug": f"custom-{unique_id}",
        "source": source,  # 'custom'
        "channel_id": channel_id,
        "channel_main_thumb_msg_id": None,
        "channel_custom_thumb_msg_id": custom_thumb_msg_id,
        "thumb_file_id": thumb_file_id,
        "channel_video_msg_id": message_ids[0] if message_ids else None,
        "channel_video_msg_ids": list(message_ids),
        "media_count": len(message_ids),
        "album_count": album_count,
        "is_album": len(message_ids) > 1,
        "media_types": media_type_counts(items),
        "duration": format_duration(total_duration),
        "title": headline,
        "title_custom": headline,
        "created_at": created_at,
    }


def candidate_ids(item: dict[str, Any]) -> list[str]:
    candidates: list[str] = []

    def add(val: Any) -> None:
        if val is not None:
            text = str(val).strip()
            if text and text not in candidates:
                candidates.append(text)

    add(item.get("id"))
    add(item.get("slug"))
    for key in ("url", "link", "href"):
        val = item.get(key)
        if isinstance(val, str) and val.strip():
            add(val.rstrip("/").split("/")[-1].replace(".html", ""))
    title = str(item.get("title", "")).strip()
    if title:
        slug = re.sub(r"[^a-zA-Z0-9\s-]", "", title).strip().lower()
        add(re.sub(r"[\s_-]+", "-", slug))
    return candidates


# ---------------------------------------------------------------------------
# Download + trim (API mode)
# ---------------------------------------------------------------------------
async def download_file(
    url: str,
    dest: Path,
    timeout: float = 300.0,
    progress_cb: Callable[[int, int], Awaitable[None]] | None = None,
) -> None:
    import httpx

    async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
        async with client.stream("GET", url) as resp:
            resp.raise_for_status()
            total = int(resp.headers.get("content-length") or 0)
            downloaded = 0
            with dest.open("wb") as f:
                async for chunk in resp.aiter_bytes(chunk_size=1024 * 256):
                    f.write(chunk)
                    downloaded += len(chunk)
                    if progress_cb:
                        await progress_cb(downloaded, total)


async def _run(*cmd: str) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    stdout, stderr = await proc.communicate()
    return proc.returncode, stdout.decode(errors="replace"), stderr.decode(errors="replace")


async def download_and_trim(
    url: str,
    tmp_dir: Path,
    trim_seconds: float,
    dl_progress: Callable[[int, int], Awaitable[None]] | None = None,
    stage_cb: Callable[[int, str], Awaitable[None]] | None = None,
) -> tuple[Path, bool]:
    input_path = tmp_dir / "input.mp4"
    output_path = tmp_dir / "trimmed.mp4"
    await download_file(url, input_path, progress_cb=dl_progress)

    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        logger.warning("ffmpeg/ffprobe not found; sending untrimmed video.")
        return input_path, False
    if stage_cb:
        await stage_cb(70, f"Trimming last {trim_seconds:g}s...")

    try:
        code, out, err = await _run(
            "ffprobe", "-v", "error", "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1", str(input_path),
        )
        if code != 0:
            raise RuntimeError(f"ffprobe failed: {err.strip()}")
        target = float(out.strip()) - trim_seconds
        if target <= 0.5:
            return input_path, False

        attempts = [
            ["ffmpeg", "-y", "-i", str(input_path), "-t", f"{target:.3f}",
             "-c", "copy", "-avoid_negative_ts", "make_zero",
             "-movflags", "+faststart", str(output_path)],
            ["ffmpeg", "-y", "-i", str(input_path), "-t", f"{target:.3f}",
             "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
             "-c:a", "aac", "-b:a", "128k",
             "-movflags", "+faststart", str(output_path)],
        ]
        for index, cmd in enumerate(attempts):
            if index and stage_cb:
                await stage_cb(75, "Re-encoding trimmed video...")
            code, _, err = await _run(*cmd)
            if code == 0 and output_path.exists() and output_path.stat().st_size > 10_000:
                input_path.unlink(missing_ok=True)
                return output_path, True
            logger.warning("Trim attempt %s failed: %s", index + 1, err.strip()[:200])
            output_path.unlink(missing_ok=True)
        return input_path, False
    except Exception as e:
        logger.warning("Trim failed (%s); sending original.", e)
        output_path.unlink(missing_ok=True)
        return input_path, False
