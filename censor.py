"""Thumbnail censoring with NudeNet.

censor_image_file(input, output) -> (was_masked, labels)
Detection runs multiple passes (scales / rotations / flip) per collage
panel, then masks hits with a solid white box (or blur via CENSOR_MODE).
"""
import os

CENSOR_LABELS = {
    "FEMALE_GENITALIA_COVERED", "FEMALE_GENITALIA_EXPOSED",
    "MALE_GENITALIA_EXPOSED",
    "BUTTOCKS_EXPOSED", "BUTTOCKS_COVERED",
    "ANUS_EXPOSED", "ANUS_COVERED",
    "FEMALE_BREAST_EXPOSED", "FEMALE_BREAST_COVERED",
    "MALE_BREAST_EXPOSED",
    "BELLY_EXPOSED", "ARMPITS_EXPOSED",
}
CONFIDENCE_THRESHOLD = float(os.getenv("CENSOR_THRESHOLD", "0.10"))
WEAK_THRESHOLD = float(os.getenv("CENSOR_WEAK_THRESHOLD", "0.04"))
PADDING = 0.30
MODE = os.getenv("CENSOR_MODE", "solid")  # solid | blur
MODEL_PATH = os.getenv("CENSOR_MODEL_PATH", "640m.onnx")
SCALES = [1.0, 2.0, 3.0]
ROTATIONS = [0, 90, 270]
SKIN_LIMIT = 0.35

_detector = None


def get_detector():
    global _detector
    if _detector is None:
        from nudenet import NudeDetector

        if os.path.exists(MODEL_PATH):
            print(f"Loading censor model from {MODEL_PATH}...")
            _detector = NudeDetector(model_path=MODEL_PATH, inference_resolution=640)
        else:
            print("Loading default censor model (640m.onnx not found)...")
            _detector = NudeDetector()
    return _detector


def _to_bgr(pil_img):
    import numpy as np

    return np.array(pil_img.convert("RGB"))[:, :, ::-1].copy()


def _find_panels(img):
    """Split a collage into panels using strong vertical seams."""
    import numpy as np

    arr = np.asarray(img.convert("L"), dtype=np.float32)
    if arr.shape[1] < 80:
        return [(0, 0, img.width, img.height)]
    diff = np.abs(np.diff(arr, axis=1)).mean(axis=0)
    cutoff = diff.mean() + 2.5 * diff.std()
    seams = []
    for i, value in enumerate(diff):
        if value > cutoff and (not seams or i + 1 - seams[-1] > 40):
            seams.append(i + 1)
    edges = [0] + seams + [img.width]
    panels = [(a, 0, b, img.height) for a, b in zip(edges, edges[1:]) if b - a >= 40]
    return panels or [(0, 0, img.width, img.height)]


def _skin_ratio(img) -> float:
    import numpy as np

    ycc = np.asarray(img.convert("YCbCr"), dtype=np.float32)
    cb, cr = ycc[..., 1], ycc[..., 2]
    return float(((cb > 77) & (cb < 127) & (cr > 133) & (cr < 173)).mean())


def _run_pass(detector, crop, scale, rot, flip):
    from PIL import Image

    view = crop if scale == 1 else crop.resize(
        (int(crop.width * scale), int(crop.height * scale)), Image.LANCZOS
    )
    sw, sh = view.size
    if rot:
        view = view.rotate(rot, expand=True)
    vw = view.width
    if flip:
        view = view.transpose(Image.FLIP_LEFT_RIGHT)
    for det in detector.detect(_to_bgr(view)):
        x, y, w, h = det["box"]
        if flip:
            x = vw - x - w
        if rot == 90:
            x, y, w, h = sw - (y + h), x, h, w
        elif rot == 270:
            x, y, w, h = y, sh - (x + w), h, w
        yield det["class"], det["score"], (x / scale, y / scale, w / scale, h / scale)


def _detect_all(detector, img):
    boxes = []
    for x1, y1, x2, y2 in _find_panels(img):
        panel = img.crop((x1, y1, x2, y2))
        hits = []
        for scale in SCALES:
            for rot in ROTATIONS:
                for flip in (False, True):
                    for cls, score, (x, y, w, h) in _run_pass(detector, panel, scale, rot, flip):
                        if cls in CENSOR_LABELS and score >= WEAK_THRESHOLD:
                            hits.append({"class": cls, "score": score,
                                         "box": (x + x1, y + y1, w, h)})
        strong = [h for h in hits if h["score"] >= CONFIDENCE_THRESHOLD]
        if strong:
            boxes += strong
        elif hits:
            boxes += hits
        elif _skin_ratio(panel) > SKIN_LIMIT:
            boxes.append({"class": "PANEL_SKIN_FALLBACK", "score": 1.0,
                          "box": (x1, y1, x2 - x1, y2 - y1), "no_pad": True})
    return boxes


def _apply_mask(img, boxes):
    from PIL import ImageDraw, ImageFilter

    draw = ImageDraw.Draw(img)
    for det in boxes:
        x, y, w, h = det["box"]
        px, py = (0, 0) if det.get("no_pad") else (w * PADDING, h * PADDING)
        x1, y1 = max(0, int(x - px)), max(0, int(y - py))
        x2, y2 = min(img.width, int(x + w + px)), min(img.height, int(y + h + py))
        if x2 <= x1 or y2 <= y1:
            continue
        if MODE == "blur":
            region = img.crop((x1, y1, x2, y2)).filter(
                ImageFilter.GaussianBlur(max(12, (x2 - x1) // 5))
            )
            img.paste(region, (x1, y1))
        else:
            draw.rectangle([x1, y1, x2, y2], fill="white", outline="white", width=1)
    return img


def censor_image_file(input_path: str, output_path: str) -> tuple[bool, list[str]]:
    """Censor one image. Returns (was_masked, labels). Clean = copy saved."""
    from PIL import Image

    detector = get_detector()
    img = Image.open(input_path).convert("RGB")
    boxes = _detect_all(detector, img)
    if not boxes:
        img.save(output_path)
        return False, []
    _apply_mask(img.copy(), boxes).save(output_path)
    return True, sorted({d["class"] for d in boxes})
