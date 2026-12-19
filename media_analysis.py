"""Bounded, fail-open local media inspection for group protection.

No URLs are fetched. The caller supplies bytes downloaded through Telegram's
file API. Raw media is never persisted. Image resemblance is a review signal,
not an enforcement decision.
"""
from __future__ import annotations

import io
import math
import os
import shutil
import subprocess
import tempfile
import time
from typing import Any
from r9_security_log import log_suppressed_exception

MAX_DOWNLOAD_BYTES = 8 * 1024 * 1024
MAX_PIXELS = 12_000_000
MAX_FRAMES = 3
MAX_ANIMATION_FRAMES = 300
MAX_VIDEO_SECONDS = 180
OCR_TIMEOUT_SECONDS = 8
MODERATION_IMAGE_MAX_SIDE = 768
MODERATION_IMAGE_MAX_BYTES = 512 * 1024
_DCT_COS = tuple(tuple(math.cos((2*x+1)*u*math.pi/64) for x in range(32)) for u in range(8))


def configure_tesseract() -> bool:
    """Find Tesseract without assuming a developer-machine install path."""
    try:
        import pytesseract

        configured = os.environ.get("TESSERACT_CMD")
        candidates = [configured, shutil.which("tesseract")]
        if os.name == "nt":
            candidates.append(r"C:\Program Files\Tesseract-OCR\tesseract.exe")
        for candidate in candidates:
            if candidate and os.path.isfile(candidate):
                pytesseract.pytesseract.tesseract_cmd = candidate
                return True
        return False
    except Exception:
        return False


def runtime_tools_status() -> dict[str, Any]:
    """Report local media tools without making media inspection a startup gate."""
    status: dict[str, Any] = {
        "ocr_available": False,
        "ocr_languages": [],
        "ffmpeg_available": bool(shutil.which("ffmpeg") and shutil.which("ffprobe")),
    }
    try:
        import pytesseract

        if configure_tesseract():
            languages = sorted(pytesseract.get_languages(config=""))
            status["ocr_languages"] = [
                language for language in ("ara", "eng") if language in languages
            ]
            status["ocr_available"] = len(status["ocr_languages"]) == 2
    except Exception as _r9_exc:
        log_suppressed_exception('media_analysis.py.runtime_tools_status:63', _r9_exc)
    return status


def file_refs(message: Any) -> list[dict[str, str]]:
    """Return at most one Telegram media reference; caller queues it transiently."""
    for kind in ("photo", "video", "animation", "document", "video_note", "sticker"):
        item = getattr(message, kind, None)
        if isinstance(item, (tuple, list)):
            item = item[-1] if item else None
        if not item:
            continue
        mime = getattr(item, "mime_type", "") or ""
        if kind == "document" and not (mime.startswith("image/") or mime.startswith("video/")):
            continue
        if kind == "sticker" and not getattr(item, "is_animated", False) and not getattr(item, "is_video", False):
            # Static stickers are still valid image inputs.
            pass
        file_id = getattr(item, "file_id", None)
        if file_id:
            return [{"file_id": str(file_id), "kind": kind, "mime_type": str(mime)}]
    return []


def _dct_phash(image: Any) -> str:
    """Pure-Python 64-bit DCT perceptual hash; intentionally dependency-light."""
    from PIL import Image, ImageOps

    small = ImageOps.grayscale(image).resize((32, 32), Image.Resampling.LANCZOS)
    pixels = list(small.get_flattened_data() if hasattr(small, "get_flattened_data") else small.getdata())
    rows = [pixels[y * 32 : (y + 1) * 32] for y in range(32)]
    horizontal = [[sum(row[x] * _DCT_COS[u][x] for x in range(32))
                   for row in rows] for u in range(8)]
    coeffs = []
    for u in range(8):
        cu = 1 / math.sqrt(2) if u == 0 else 1
        for v in range(8):
            cv = 1 / math.sqrt(2) if v == 0 else 1
            total = sum(horizontal[u][y] * _DCT_COS[v][y] for y in range(32))
            coeffs.append(0.25 * cu * cv * total)
    median = sorted(coeffs[1:])[len(coeffs[1:]) // 2]
    value = 0
    for coefficient in coeffs:
        value = (value << 1) | int(coefficient > median)
    return f"{value:016x}"


def visual_distance(left: str, right: str) -> int:
    try:
        return (int(left, 16) ^ int(right, 16)).bit_count()
    except (TypeError, ValueError):
        return 64


def _ocr(image: Any, *, diagnostics=None) -> str:
    if not configure_tesseract():
        if diagnostics is not None:
            diagnostics["status"] = "tool_unavailable"
        return ""
    try:
        import pytesseract
        from PIL import ImageOps

        gray = ImageOps.autocontrast(image.convert("L"))
        if max(gray.size) < 1200:
            scale = min(2.0, 1200 / max(gray.size))
            gray = gray.resize((int(gray.width * scale), int(gray.height * scale)))
        started = time.monotonic()
        text = pytesseract.image_to_string(
            gray, lang="ara+eng", config="--oem 1 --psm 11", timeout=OCR_TIMEOUT_SECONDS
        )[:8192]
        remaining = OCR_TIMEOUT_SECONDS - (time.monotonic() - started)
        if len(text.strip()) < 24 and remaining > .5:
            try:
                alternate = pytesseract.image_to_string(
                    gray, lang="ara+eng", config="--oem 1 --psm 6", timeout=remaining
                )[:8192]
                if len(alternate.strip()) > len(text.strip()):
                    text = alternate
            except Exception as _r9_exc:
                log_suppressed_exception('media_analysis.py._ocr:143', _r9_exc)  # Retain the successful first pass.
        if diagnostics is not None:
            diagnostics["status"] = "text" if text.strip() else "no_text"
        return text
    except Exception as exc:
        if diagnostics is not None:
            diagnostics["status"] = "timeout" if "timeout" in str(exc).lower() else "error"
            diagnostics["error_type"] = type(exc).__name__
        return ""


def _image_inputs(data: bytes, kind: str) -> list[Any]:
    from PIL import Image, ImageOps

    image = Image.open(io.BytesIO(data))
    if image.width * image.height > MAX_PIXELS:
        return []
    nframes = int(getattr(image, "n_frames", 1))
    if nframes > MAX_ANIMATION_FRAMES:
        return []
    if nframes <= 1:
        return [ImageOps.exif_transpose(image).copy()]
    picks = sorted(set((0, nframes // 2, nframes - 1)))[:MAX_FRAMES]
    frames = []
    for index in picks:
        image.seek(index)
        frame = image.convert("RGB")
        if frame.width * frame.height <= MAX_PIXELS:
            frames.append(frame.copy())
    return frames


def _video_inputs(data: bytes) -> list[Any]:
    """Sample three low-resolution frames with short-lived temp files."""
    from PIL import Image

    ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
    if not ffmpeg or not ffprobe or len(data) > MAX_DOWNLOAD_BYTES:
        return []
    # Resolve PATH results before using them as executable names. Media bytes
    # are untrusted, while the command arguments below remain fixed and shell-free.
    ffmpeg, ffprobe = os.path.realpath(ffmpeg), os.path.realpath(ffprobe)
    if not all(os.path.isabs(path) and os.path.isfile(path) for path in (ffmpeg, ffprobe)):
        return []
    with tempfile.TemporaryDirectory(prefix="ok-media-") as directory:
        source = os.path.join(directory, "source.bin")
        with open(source, "wb") as stream:
            stream.write(data)
        try:
            probe = subprocess.run(
                [ffprobe, "-v", "error", "-show_entries", "format=duration", "-of", "default=nw=1:nk=1", source],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                timeout=3, check=True, text=True, shell=False, close_fds=True,
            )
            duration = min(MAX_VIDEO_SECONDS, max(0.0, float(probe.stdout.strip())))
        except Exception as _r9_exc:
            log_suppressed_exception('media_analysis.py._video_inputs:201', _r9_exc)
            return []
        if duration <= 0:
            return []
        frames = []
        for index, stamp in enumerate(sorted(set((0.0, duration / 2, max(0, duration - .2))))[:MAX_FRAMES]):
            target = os.path.join(directory, f"frame-{index}.jpg")
            try:
                subprocess.run(
                    [ffmpeg, "-v", "error", "-threads", "1", "-ss", f"{stamp:.2f}", "-i", source,
                     "-frames:v", "1", "-vf", "scale=960:540:force_original_aspect_ratio=decrease",
                     "-y", target], timeout=4, check=True,
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, shell=False, close_fds=True,
                )
                with Image.open(target) as frame:
                    if frame.width * frame.height <= MAX_PIXELS:
                        frames.append(frame.copy())
            except Exception as _r9_exc:
                log_suppressed_exception('media_analysis.py._video_inputs:209', _r9_exc)
                continue
        return frames


def prepare_moderation_jpeg(data: bytes) -> bytes:
    """Decode one static image, downsample, re-encode without original metadata.

    Never send the original file, metadata, animation or video. Limit size
    before decode. This helper is local only and never persists image bytes.
    """
    from PIL import Image, ImageOps
    if not isinstance(data, bytes) or not data or len(data) > MAX_DOWNLOAD_BYTES:
        return b""
    try:
        with Image.open(io.BytesIO(data)) as image:
            if (image.width * image.height > MAX_PIXELS
                    or int(getattr(image, "n_frames", 1)) != 1):
                return b""
            oriented = ImageOps.exif_transpose(image)
            rgb = oriented.convert("RGB")
            rgb.thumbnail((MODERATION_IMAGE_MAX_SIDE, MODERATION_IMAGE_MAX_SIDE), Image.Resampling.LANCZOS)
            # New pixel-only surface prevents EXIF/ICC/comment propagation.
            clean = Image.new("RGB", rgb.size)
            clean.paste(rgb)
            buffer = io.BytesIO()
            clean.save(buffer, format="JPEG", quality=82, optimize=True)
            payload = buffer.getvalue()
            return payload if 0 < len(payload) <= MODERATION_IMAGE_MAX_BYTES else b""
    except Exception:
        return b""


def analyze_bytes(data: bytes, kind: str = "photo", mime_type: str = "", *, include_visual=False) -> dict[str, Any]:
    started = time.perf_counter()
    result: dict[str, Any] = {"status": "unavailable", "ocr_text": "", "ocr_status": "not_run", "visual_hashes": [], "frames": 0, "elapsed_ms": 0.0}
    try:
        if not isinstance(data, (bytes, bytearray)) or not data or len(data) > MAX_DOWNLOAD_BYTES:
            result["status"] = "size_limit"
            return result
        if kind in ("video", "video_note") or mime_type.startswith("video/"):
            frames = _video_inputs(bytes(data))
        else:
            frames = _image_inputs(bytes(data), kind)
        if not frames:
            result["status"] = "decoder_unavailable_or_invalid"
            return result
        hashes, texts, visual_inputs, ocr_statuses, ocr_errors = [], [], [], [], []
        for frame in frames[:MAX_FRAMES]:
            try:
                hashes.append(_dct_phash(frame))
            except Exception as _r9_exc:
                log_suppressed_exception('media_analysis.py.analyze_bytes:260', _r9_exc)
            diagnostic = {}
            text = _ocr(frame, diagnostics=diagnostic)
            ocr_statuses.append(diagnostic.get("status", "unknown"))
            if diagnostic.get("error_type"):
                ocr_errors.append(diagnostic["error_type"])
            if text.strip():
                texts.append(text.strip())
            if include_visual:
                from PIL import Image
                clean = Image.new("RGB", frame.size)
                clean.paste(frame.convert("RGB"))
                clean.thumbnail((MODERATION_IMAGE_MAX_SIDE, MODERATION_IMAGE_MAX_SIDE))
                buffer = io.BytesIO()
                clean.save(buffer, format="JPEG", quality=78, optimize=True)
                encoded = buffer.getvalue()
                if len(encoded)<=MODERATION_IMAGE_MAX_BYTES:
                    visual_inputs.append(encoded)
        ocr_complete = all(status in ("text", "no_text") for status in ocr_statuses)
        result.update(status="analyzed" if ocr_complete else "partial", ocr_text="\n".join(texts)[:8192],
                      ocr_status=",".join(sorted(set(ocr_statuses))), ocr_complete=ocr_complete, ocr_errors=sorted(set(ocr_errors)),
                      visual_hashes=hashes, frames=len(frames[:MAX_FRAMES]))
        if visual_inputs:
            result["moderation_images"] = visual_inputs
        return result
    except Exception:
        result["status"] = "analysis_failed_open"
        return result
    finally:
        result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 2)
