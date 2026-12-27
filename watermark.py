"""Watermark (ad text) rendering for uploaded videos.

Settings live in watermark.json next to this file (visible, editable):
two texts with separate px sizes, color, opacity, position
(left-middle / left-bottom / left-top / right-*), pixel margins from
the corner, how many seconds each showing lasts.

Timing: a video under 60s shows the text once at its halfway point
(30s video -> at 15s). A longer video shows it every
interval_seconds (default 30s: at 30s, 60s, 90s, ...), each time for
show_seconds (default 3s).

Quality: same resolution/FPS, libx264 crf 18, audio stream copied.
"""
import asyncio
import json
import logging
import os
import shutil
from pathlib import Path

logger = logging.getLogger("watermark")

_CONFIG_PATH = Path(os.getenv(
    "WATERMARK_CONFIG",
    str(Path(__file__).with_name("watermark.json")),
))
_PLACEHOLDERS = {"YOUR TEXT 1", "YOUR TEXT 2", ""}
_FONT_CANDIDATES = [
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
]

DEFAULTS = {
    "enabled": True, "text1": "", "text2": "",
    "text1_size_px": 18, "text2_size_px": 24,
    "color": "#FFFFFF", "opacity": 0.9,
    "position": "left-middle",
    "margin_x_px": 20, "margin_y_px": 20, "gap_px": 6,
    "show_seconds": 3, "interval_seconds": 30,
}


def load_config() -> dict:
    cfg = dict(DEFAULTS)
    try:
        if _CONFIG_PATH.exists():
            cfg.update(json.loads(_CONFIG_PATH.read_text(encoding="utf-8")))
    except Exception as e:
        logger.warning("watermark.json read failed (%s); using defaults.", e)
    return cfg


def is_enabled(cfg: dict | None = None) -> bool:
    cfg = cfg or load_config()
    if not cfg.get("enabled"):
        return False
    texts = [str(cfg.get("text1", "")).strip(), str(cfg.get("text2", "")).strip()]
    if all(t in _PLACEHOLDERS for t in texts):
        logger.warning(
            "Watermark enabled but watermark.json texts are still "
            "placeholders - skipping watermark. Set text1/text2.")
        return False
    return True


async def probe_duration(path: Path) -> float:
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-show_entries", "format=duration",
            "-of", "csv=p=0", str(path),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await proc.communicate()
        return float(out.decode().strip() or 0)
    except Exception:
        return 0.0


def _show_starts(duration: float, cfg: dict) -> list[float]:
    show = float(cfg.get("show_seconds") or 3)
    interval = float(cfg.get("interval_seconds") or 30)
    if duration <= 0:
        return [0.0]
    if duration < 60:
        return [max(0.0, duration / 2)]
    starts, t = [], interval
    while t + 0.5 < duration:
        starts.append(t)
        t += interval
    return starts or [max(0.0, duration / 2)]


def _enable_expr(duration: float, cfg: dict) -> str:
    show = float(cfg.get("show_seconds") or 3)
    parts = [f"between(t,{s:.2f},{s + show:.2f})"
             for s in _show_starts(duration, cfg)]
    return "+".join(parts)


def _color(cfg: dict) -> str:
    raw = str(cfg.get("color") or "#FFFFFF").strip().lstrip("#")
    if len(raw) == 6:
        try:
            int(raw, 16)
            base = f"0x{raw.upper()}"
        except ValueError:
            base = "white"
    else:
        base = raw or "white"
    try:
        opacity = min(1.0, max(0.0, float(cfg.get("opacity", 0.9))))
    except (TypeError, ValueError):
        opacity = 0.9
    return f"{base}@{opacity:.2f}"


def _positions(cfg: dict) -> tuple[str, str, str]:
    """Returns (x_expr, y1_expr, y2_expr) for the two text lines."""
    s1 = int(cfg.get("text1_size_px") or 18)
    s2 = int(cfg.get("text2_size_px") or 24)
    gap = int(cfg.get("gap_px") or 6)
    mx = int(cfg.get("margin_x_px") or 20)
    my = int(cfg.get("margin_y_px") or 20)
    pos = str(cfg.get("position") or "left-middle").lower()
    total = s1 + gap + s2
    x = f"w-text_w-{mx}" if pos.startswith("right") else str(mx)
    if pos.endswith("bottom"):
        y1 = f"h-{my}-{total}"
    elif pos.endswith("top"):
        y1 = str(my)
    else:  # middle
        y1 = f"(h-{total})/2"
    y2 = f"({y1})+{s1 + gap}"
    return x, y1, y2


async def render_watermark(input_path: Path, output_path: Path,
                           progress_cb=None) -> Path:
    """Burn the two ad texts into the video. Raises on failure."""
    cfg = load_config()
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg not found - watermark render impossible")
    duration = await probe_duration(input_path)
    font = next((f for f in _FONT_CANDIDATES if Path(f).exists()), None)
    x, y1, y2 = _positions(cfg)
    enable = _enable_expr(duration, cfg)
    color = _color(cfg)

    filters = []
    tmp_texts = []
    for idx, (key, size_key, y) in enumerate([
            ("text1", "text1_size_px", y1), ("text2", "text2_size_px", y2)]):
        text = str(cfg.get(key, "")).strip()
        if not text or text in _PLACEHOLDERS:
            continue
        text_file = output_path.with_suffix(f".wm{idx}.txt")
        text_file.write_text(text, encoding="utf-8")
        tmp_texts.append(text_file)
        size = int(cfg.get(size_key) or 18)
        parts = [f"textfile='{text_file}'", f"fontsize={size}",
                 f"fontcolor={color}", "borderw=2",
                 "bordercolor=black@0.55", f"x={x}", f"y={y}",
                 f"enable='{enable}'"]
        if font:
            parts.insert(1, f"fontfile='{font}'")
        filters.append("drawtext=" + ":".join(parts))
    if not filters:
        raise RuntimeError("No watermark text set in watermark.json")

    async def _run(audio_args: list[str]) -> tuple[int, str]:
        cmd = ["ffmpeg", "-y", "-i", str(input_path),
               "-vf", ",".join(filters),
               "-c:v", "libx264", "-crf", "18", "-preset", "medium",
               "-pix_fmt", "yuv420p", *audio_args,
               "-movflags", "+faststart",
               "-progress", "pipe:1", "-nostats", str(output_path)]
        proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE)
        tail = ""
        assert proc.stdout is not None
        async for raw in proc.stdout:
            line = raw.decode(errors="ignore").strip()
            if line.startswith("out_time_ms=") and duration > 0 and progress_cb:
                try:
                    pct = min(99, int(int(line.split("=", 1)[1]) / 1e6
                                      / duration * 100))
                    await progress_cb(pct)
                except (ValueError, ZeroDivisionError):
                    pass
        err = (await proc.stderr.read()).decode(errors="ignore") \
            if proc.stderr else ""
        await proc.wait()
        return proc.returncode or 0, err[-500:]

    try:
        code, err = await _run(["-c:a", "copy"])
        if code != 0:  # audio copy can fail on odd codecs; re-encode audio
            logger.warning("Watermark audio-copy failed, retrying AAC: %s", err)
            code, err = await _run(["-c:a", "aac", "-b:a", "192k"])
        if code != 0 or not output_path.exists() or output_path.stat().st_size == 0:
            raise RuntimeError(f"Watermark render failed: {err}")
    finally:
        for f in tmp_texts:
            f.unlink(missing_ok=True)
    if progress_cb:
        await progress_cb(100)
    return output_path


def render_photo_watermark(input_path: Path, output_path: Path) -> Path:
    """Burn the two ad texts into a photo (always visible)."""
    from PIL import Image, ImageDraw, ImageFont
    cfg = load_config()
    img = Image.open(input_path).convert("RGB")
    draw = ImageDraw.Draw(img, "RGBA")
    font_path = next((f for f in _FONT_CANDIDATES if Path(f).exists()), None)
    raw = str(cfg.get("color") or "#FFFFFF").strip().lstrip("#")
    try:
        rgb = tuple(int(raw[i:i + 2], 16) for i in (0, 2, 4)) if len(raw) == 6 else (255, 255, 255)
    except ValueError:
        rgb = (255, 255, 255)
    try:
        alpha = int(min(1.0, max(0.0, float(cfg.get("opacity", 0.9)))) * 255)
    except (TypeError, ValueError):
        alpha = 230
    s1 = int(cfg.get("text1_size_px") or 18)
    s2 = int(cfg.get("text2_size_px") or 24)
    gap = int(cfg.get("gap_px") or 6)
    mx = int(cfg.get("margin_x_px") or 20)
    my = int(cfg.get("margin_y_px") or 20)
    pos = str(cfg.get("position") or "left-middle").lower()
    lines = []
    for key, size in (("text1", s1), ("text2", s2)):
        text = str(cfg.get(key, "")).strip()
        if text and text not in _PLACEHOLDERS:
            font = (ImageFont.truetype(font_path, size) if font_path
                    else ImageFont.load_default())
            lines.append((text, font, size))
    if not lines:
        raise RuntimeError("No watermark text set in watermark.json")
    total = sum(size for _, _, size in lines) + gap * (len(lines) - 1)
    if pos.endswith("bottom"):
        y = img.height - my - total
    elif pos.endswith("top"):
        y = my
    else:
        y = (img.height - total) // 2
    for text, font, size in lines:
        bbox = draw.textbbox((0, 0), text, font=font, stroke_width=2)
        x = img.width - mx - (bbox[2] - bbox[0]) if pos.startswith("right") else mx
        draw.text((x, y), text, font=font, fill=(*rgb, alpha),
                  stroke_width=2, stroke_fill=(0, 0, 0, 140))
        y += size + gap
    img.save(output_path, quality=95)
    return output_path
