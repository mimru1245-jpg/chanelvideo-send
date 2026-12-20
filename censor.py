import os
import glob
import numpy as np
from nudenet import NudeDetector
from PIL import Image, ImageDraw, ImageFilter, UnidentifiedImageError

# ===================== CONFIG =====================
CENSOR_LABELS = {
    "FEMALE_GENITALIA_COVERED", "FEMALE_GENITALIA_EXPOSED",
    "MALE_GENITALIA_EXPOSED",
    "BUTTOCKS_EXPOSED", "BUTTOCKS_COVERED",
    "ANUS_EXPOSED", "ANUS_COVERED",
    "FEMALE_BREAST_EXPOSED", "FEMALE_BREAST_COVERED",
    "MALE_BREAST_EXPOSED",
    "BELLY_EXPOSED", "ARMPITS_EXPOSED",
}

CONFIDENCE_THRESHOLD = 0.10     # normal threshold
WEAK_THRESHOLD = 0.04           # used only for weak/fallback logic
PADDING = 0.30                  # expand each box by 30% per side

MODE = "solid"                  # "solid" (filled box) or "blur"
MASK_COLOR = "white"            # "white", "black", or an RGB tuple like (255, 255, 255)
MASK_OUTLINE = "white"          # thin outline so white boxes stay visible; None to disable

USE_640M = True                 # put 640m.onnx next to this script
MODEL_PATH = "640m.onnx"

# Multi-pass settings
SCALES = [1.0, 2.0, 3.0]
ROTATIONS = [0, 90, 270]
USE_FLIP = True

# Panel / collage handling
SPLIT_PANELS = True
PANEL_MIN_WIDTH = 40
FIXED_PANELS = None             # e.g. [(0,0,128,218),(130,0,258,218),(260,0,390,218)]

# Fallbacks
SKIN_LIMIT = 0.35               # mask whole panel if skin ratio > this and nothing strong found
MASK_WHOLE_PANEL_ON_HIT = False # True = any hit masks the entire panel (safest)

EXTENSIONS = ("*.jpg", "*.jpeg", "*.png", "*.webp", "*.bmp")
DEBUG = True
# ==================================================

_DETECTOR: NudeDetector | None = None


def get_detector() -> NudeDetector:
    """Lazy-load and cache NudeDetector so the bot loads the model only once."""
    global _DETECTOR
    if _DETECTOR is None:
        if USE_640M and os.path.exists(MODEL_PATH):
            print(f"⏳ Loading 640m model from {MODEL_PATH}...")
            _DETECTOR = NudeDetector(model_path=MODEL_PATH, inference_resolution=640)
        else:
            print("⏳ Loading default 320n model (640m.onnx not found)...")
            _DETECTOR = NudeDetector()
    return _DETECTOR


def to_bgr(pil_img):
    return np.array(pil_img.convert("RGB"))[:, :, ::-1].copy()


def find_panels(img):
    """Split a collage into panels using strong vertical seams."""
    if FIXED_PANELS:
        return FIXED_PANELS
    if not SPLIT_PANELS:
        return [(0, 0, img.width, img.height)]

    arr = np.asarray(img.convert("L"), dtype=np.float32)
    diff = np.abs(np.diff(arr, axis=1)).mean(axis=0)
    cutoff = diff.mean() + 2.5 * diff.std()
    seams = [i + 1 for i, v in enumerate(diff) if v > cutoff]

    merged = []
    for s in seams:
        if not merged or s - merged[-1] > PANEL_MIN_WIDTH:
            merged.append(s)

    edges = [0] + merged + [img.width]
    panels = [(a, 0, b, img.height)
              for a, b in zip(edges, edges[1:]) if b - a >= PANEL_MIN_WIDTH]
    return panels or [(0, 0, img.width, img.height)]


def skin_ratio(img):
    ycc = np.asarray(img.convert("YCbCr"), dtype=np.float32)
    cb, cr = ycc[..., 1], ycc[..., 2]
    mask = (cb > 77) & (cb < 127) & (cr > 133) & (cr < 173)
    return float(mask.mean())


def run_pass(detector, crop, scale, rot, flip):
    """Run one detection pass and yield (class, score, box) in crop coordinates."""
    v = crop if scale == 1 else crop.resize(
        (int(crop.width * scale), int(crop.height * scale)), Image.LANCZOS)
    sw, sh = v.size

    if rot:
        v = v.rotate(rot, expand=True)
    vw = v.width
    if flip:
        v = v.transpose(Image.FLIP_LEFT_RIGHT)

    for d in detector.detect(to_bgr(v)):
        x, y, w, h = d["box"]
        if flip:                                   # undo flip
            x = vw - x - w
        if rot == 90:                              # undo rotation
            x, y, w, h = sw - (y + h), x, h, w
        elif rot == 270:
            x, y, w, h = y, sh - (x + w), h, w
        yield d["class"], d["score"], (x / scale, y / scale, w / scale, h / scale)


def detect_panel(detector, panel_img, ox, oy):
    hits = []
    for s in SCALES:
        for rot in ROTATIONS:
            for flip in ([False, True] if USE_FLIP else [False]):
                for cls, score, (x, y, w, h) in run_pass(detector, panel_img, s, rot, flip):
                    if cls in CENSOR_LABELS and score >= WEAK_THRESHOLD:
                        hits.append({"class": cls, "score": score,
                                     "box": (x + ox, y + oy, w, h)})
    return hits


def detect_all(detector, img):
    boxes = []
    for (x1, y1, x2, y2) in find_panels(img):
        panel = img.crop((x1, y1, x2, y2))
        hits = detect_panel(detector, panel, x1, y1)
        strong = [h for h in hits if h["score"] >= CONFIDENCE_THRESHOLD]
        skin = skin_ratio(panel)

        if DEBUG:
            print(f"   panel {(x1, y1, x2, y2)}: {len(hits)} weak+, "
                  f"{len(strong)} strong, skin={skin:.2f}")

        if MASK_WHOLE_PANEL_ON_HIT and hits:
            boxes.append({"class": "PANEL_ON_HIT", "score": 1.0,
                          "box": (x1, y1, x2 - x1, y2 - y1), "no_pad": True})
        elif strong:
            boxes += strong
        elif hits:                                  # only weak hits: mask them anyway
            boxes += hits
        elif skin > SKIN_LIMIT:                     # nothing found but mostly skin
            boxes.append({"class": "PANEL_SKIN_FALLBACK", "score": 1.0,
                          "box": (x1, y1, x2 - x1, y2 - y1), "no_pad": True})
    return boxes


def apply_mask(img, boxes):
    draw = ImageDraw.Draw(img)
    for det in boxes:
        x, y, w, h = det["box"]
        px, py = (0, 0) if det.get("no_pad") else (w * PADDING, h * PADDING)
        x1 = max(0, int(x - px)); y1 = max(0, int(y - py))
        x2 = min(img.width, int(x + w + px)); y2 = min(img.height, int(y + h + py))
        if x2 <= x1 or y2 <= y1:
            continue

        if MODE == "blur":
            region = img.crop((x1, y1, x2, y2)).filter(
                ImageFilter.GaussianBlur(max(12, (x2 - x1) // 5)))
            img.paste(region, (x1, y1))
        else:
            draw.rectangle([x1, y1, x2, y2], fill=MASK_COLOR,
                           outline=MASK_OUTLINE, width=1 if MASK_OUTLINE else 0)
    return img


def censor_image_file(input_path: str, output_path: str) -> tuple[bool, list[str]]:
    """
    Censor a single image file and write the result to output_path.
    Returns (was_masked, sorted_labels). If clean, copies original to output_path.
    """
    detector = get_detector()
    img = Image.open(input_path).convert("RGB")
    boxes = detect_all(detector, img)
    if not boxes:
        img.save(output_path)
        return False, []
    out = apply_mask(img.copy(), boxes)
    out.save(output_path)
    labels = sorted({d["class"] for d in boxes})
    return True, labels


def main():
    cwd = os.getcwd()
    detector = get_detector()

    files = []
    for pattern in EXTENSIONS:
        files += glob.glob(os.path.join(cwd, pattern))
        files += glob.glob(os.path.join(cwd, pattern.upper()))
    files = sorted(set(files))

    if not files:
        print("❌ No image files found in current directory.")
        return

    print(f"🔍 Found {len(files)} image(s), scanning...\n")
    censored_count = 0

    for path in files:
        filename = os.path.basename(path)
        name, ext = os.path.splitext(filename)
        if name.endswith("_censored"):
            continue

        try:
            print(f"--- {filename} ---")
            img = Image.open(path).convert("RGB")
            boxes = detect_all(detector, img)

            if not boxes:
                print("  ✅ Clean")
                continue

            out = apply_mask(img.copy(), boxes)
            out_path = os.path.join(cwd, f"{name}_censored{ext}")
            out.save(out_path)
            labels = ", ".join(sorted({d["class"] for d in boxes}))
            print(f"  🖌  Saved {os.path.basename(out_path)}  [{labels}]")
            censored_count += 1

        except UnidentifiedImageError:
            print(f"⚠️ Skipped corrupted image: {filename}")
        except Exception as e:
            print(f"⚠️ Error processing {filename}: {e}")

    print("\n" + "=" * 40)
    print(f"Done. Processed {len(files)} image(s), masked {censored_count}.")


if __name__ == "__main__":
    main()
