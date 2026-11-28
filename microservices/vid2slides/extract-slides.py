import base64
import io
import os
import subprocess
import tempfile
from pathlib import Path

from ki_dgxsdk.ki_sdk import DGX_Client

import httpx
import numpy as np
from PIL import Image


def extract_frames(video_path: Path, out_dir: Path, fps: float = 0.5, crop: str | None = None) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    filters = [f"fps={fps}"]
    if crop:
        filters.append(f"crop={crop}")

    cmd = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-i",
        str(video_path),
        "-vf",
        ",".join(filters),
        str(out_dir / "frame_%05d.png"),
    ]
    subprocess.run(cmd, check=True)
    return sorted(out_dir.glob("frame_*.png"))


def diff_score(img_a: Image.Image, img_b: Image.Image) -> float:
    """Mittlere absolute Pixeldifferenz (0.0 = identisch, 1.0 = komplett anders) auf kleinem Graubild."""
    size = (320, 180)
    a = np.asarray(img_a.convert("L").resize(size), dtype=np.float32) / 255.0
    b = np.asarray(img_b.convert("L").resize(size), dtype=np.float32) / 255.0
    return float(np.mean(np.abs(a - b)))


def deduplicate_slides(frame_paths: list[Path], threshold: float = 0.04) -> list[Path]:
    unique_slides: list[Path] = []
    last_kept_img: Image.Image | None = None

    for path in frame_paths:
        with Image.open(path) as img:
            img_copy = img.copy()

        if last_kept_img is None:
            unique_slides.append(path)
            last_kept_img = img_copy
            continue

        if diff_score(last_kept_img, img_copy) >= threshold:
            unique_slides.append(path)
            last_kept_img = img_copy

    return unique_slides


def image_to_data_url(image_path: Path, max_width: int = 1280) -> str:
    with Image.open(image_path) as img:
        img = img.convert("RGB")
        if img.width > max_width:
            ratio = max_width / img.width
            img = img.resize((max_width, int(img.height * ratio)), Image.Resampling.LANCZOS)

        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=85)
        b64 = base64.b64encode(buf.getvalue()).decode("ascii")
        return f"data:image/jpeg;base64,{b64}"


def extract_slide_markdown(
    client: httpx.Client,
    base_url: str,
    model: str,
    api_key: str,
    image_path: Path,
    slide_number: int,
) -> str:
    system_prompt = (
        "Du extrahierst den Inhalt einer Präsentationsfolie als sauberes, strukturiertes Markdown. "
        "Ignoriere eingeblendete Sprecher-Kacheln, Webcam-Fenster, Logos und Player-UI vollständig. "
        "Erfinde keinen Text; behalte Überschriften, Aufzählungen, Tabellen und Formeln getreu bei."
    )
    payload = {
        "model": model,
        "temperature": 0.1,
        "messages": [
            {"role": "system", "content": system_prompt},
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": f"Extrahiere den Inhalt dieser Folie (Folie {slide_number}) als Markdown:",
                    },
                    {
                        "type": "image_url",
                        "image_url": {"url": image_to_data_url(image_path)},
                    },
                ],
            },
        ],
    }
    headers = {"Authorization": f"Bearer {api_key}"}
    resp = client.post(f"{base_url.rstrip('/')}/chat/completions", json=payload, headers=headers, timeout=120.0)
    resp.raise_for_status()
    data = resp.json()
    return data["choices"][0]["message"]["content"].strip()


def main() -> None:
    video_path = Path(os.environ.get("VIDEO_PATH", "/workspace/video.mp4"))
    output_md = Path(os.environ.get("OUTPUT_MD", "/workspace/slides.md"))
    base_url = os.environ.get("VLLM_BASE_URL", "http://localhost:8000/v1")
    model = os.environ.get("VLLM_MODEL", "Qwen3.5-9B")
    api_key = os.environ.get("VLLM_API_KEY", "EMPTY")
    fps = float(os.environ.get("FPS", "0.5"))
    threshold = float(os.environ.get("DIFF_THRESHOLD", "0.04"))
    crop = os.environ.get("FFMPEG_CROP")  # z. B. "1600:1080:0:0"

    with tempfile.TemporaryDirectory() as tmpdir:
        frames = extract_frames(video_path, Path(tmpdir) / "raw", fps=fps, crop=crop)
        slides = deduplicate_slides(frames, threshold=threshold)

        parts: list[str] = []
        with httpx.Client() as client:
            for idx, slide_path in enumerate(slides, start=1):
                md = extract_slide_markdown(client, base_url, model, api_key, slide_path, idx)
                parts.append(f"## Folie {idx}\n\n{md}")

        output_md.write_text("\n\n---\n\n".join(parts), encoding="utf-8")
        print(f"Fertig: {len(slides)} eindeutige Folien nach {output_md} geschrieben.")


if __name__ == "__main__":
    main()
