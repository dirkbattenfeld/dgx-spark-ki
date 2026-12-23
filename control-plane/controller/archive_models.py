from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import time
from datetime import datetime, timezone
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

from huggingface_hub import HfApi, get_token, snapshot_download
from huggingface_hub.constants import HF_HUB_CACHE
from huggingface_hub.utils import HfHubHTTPError

# --- Konfiguration ---
TARGET_ROOT = Path(os.environ.get("ARCHIVE_TARGET_ROOT", "/spark/projects/models"))
STATE_FILE = Path(os.environ.get("ARCHIVE_STATE_FILE", str(TARGET_ROOT / "archive_manifest.json")))

_hf_home_env = os.environ.get("HF_HOME")
_default_hub_cache = Path(_hf_home_env) / "hub" if _hf_home_env else Path(HF_HUB_CACHE)
HF_CACHE_DIR = Path(os.environ.get("HUGGINGFACE_HUB_CACHE", str(_default_hub_cache)))

MAX_ATTEMPTS: int | None = None  # None = unbegrenzt bis alle Modelle fertig sind
BASE_SLEEP_SECONDS = 15
MAX_SLEEP_SECONDS = 300
MAX_WORKERS = int(os.environ.get("ARCHIVE_MAX_WORKERS", "4"))

# source:
#   "auto"     -> erst im lokalen HF-Cache (/root/.cache/huggingface/hub) suchen, sonst HF Hub
#   "hf_cache" -> ausschließlich aus lokalem HF-Cache transformieren (kein Download)
#   "hf_hub"   -> direkt von Hugging Face herunterladen
MODELS: list[dict[str, Any]] = [ 
    {
        "repo_id": "openai/gpt-oss-120b",
        "revision": "main",
        "folder": "gpt-oss-120b",
        "source": "hf_hub",
    },
    {
        "repo_id": "google/gemma-4-E4B-it",
        "revision": "main",
        "folder": "gemma-4-E4B-it",
        "source": "hf_hub",
    },
    {
        "repo_id": "google/gemma-4-E2B-it",
        "revision": "main",
        "folder": "gemma-4-E2B-it",
        "source": "hf_hub",
    },
    {
        "repo_id": "openai/whisper-large-v3",
        "revision": "main",
        "folder": "openai-whisper-large-v3",
        "source": "hf_hub",
    },
    {
        "repo_id": "openai/whisper-large-v3-turbo",
        "revision": "main",
        "folder": "openai-whisper-large-v3-turbo",
        "source": "hf_hub",
    },
    {
        "repo_id": "microsoft/VibeVoice-ASR",
        "revision": "main",
        "folder": "microsoft-VibeVoice-ASR",
        "source": "hf_hub",
    },
    {
        "repo_id": "Qwen/Qwen3-ASR-1.7B-hf",
        "revision": "main",
        "folder": "Qwen-Qwen3-ASR-1.7B-hf",
        "source": "hf_hub",
    },
    {
        "repo_id": "mistralai/NemoChonk-Nano-95B-A7B-Preview",
        "revision": "main",
        "folder": "mistralai-NemoChonk-Nano-95B-A7B-Preview",
        "source": "hf_hub",
    },
    {
        "repo_id": "unsloth/Qwen3.8-27B-GGUF",
        "revision": "main",
        "folder": "unsloth-Qwen3.8-27B-GGUF",
        "source": "hf_hub",
    },
    {
        "repo_id": "unsloth/Qwen3.8-Flash-Next-GGUF",
        "revision": "main",
        "folder": "unsloth-Qwen3.8-Flash-Next-GGUF",
        "source": "hf_hub",
    },
    {
        "repo_id": "unsloth/Qwen4-35B-A3B-GGUF",
        "revision": "main",
        "folder": "unsloth-Qwen4-35B-A3B-GGUF",
        "source": "hf_hub",
    },
    
         
]
# ---------------------


def resolve_hf_token() -> str | None:
    env_token = (os.environ.get("HF_TOKEN") or "").strip()
    if env_token:
        return env_token
    hub_token = get_token()
    return hub_token.strip() if hub_token else None


def load_manifest(path: Path) -> dict[str, Any]:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"models": {}}


def save_manifest(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp_path, path)


def compute_sha256(file_path: Path) -> str:
    h = hashlib.sha256()
    with file_path.open("rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def write_and_verify_checksums(model_dir: Path) -> tuple[bool, int]:
    """Schreibt SHA256SUMS für alle Modell-Dateien und prüft sie sofort."""
    skip_names = {"SHA256SUMS", "METADATA.json"}
    files = sorted(
        p for p in model_dir.rglob("*") if p.is_file() and p.name not in skip_names
    )
    if not files:
        return False, 0

    lines: list[str] = []
    for file_path in files:
        digest = compute_sha256(file_path)
        rel = file_path.relative_to(model_dir).as_posix()
        lines.append(f"{digest}  {rel}")

    checksums_path = model_dir / "SHA256SUMS"
    checksums_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    for line in lines:
        expected_hash, rel_name = line.split("  ", maxsplit=1)
        actual_hash = compute_sha256(model_dir / rel_name)
        if actual_hash != expected_hash:
            return False, len(files)

    return True, len(files)


def has_weights(model_dir: Path) -> bool:
    weight_exts = {".safetensors", ".gguf", ".bin", ".pt", ".pth"}
    return any(
        p.is_file() and p.suffix.lower() in weight_exts for p in model_dir.rglob("*")
    )


def resolve_cached_snapshot(
    repo_id: str, revision: str, cache_dir: Path
) -> tuple[Path | None, str | None]:
    """Sucht einen Snapshot im lokalen HF-Cache und gibt (Pfad, Commit) zurück."""
    repo_cache_dir = cache_dir / f"models--{repo_id.replace('/', '--')}"
    snapshots_dir = repo_cache_dir / "snapshots"
    if not snapshots_dir.is_dir():
        return None, None

    ref_file = repo_cache_dir / "refs" / revision
    if ref_file.is_file():
        commit_hash = ref_file.read_text(encoding="utf-8").strip()
        candidate = snapshots_dir / commit_hash
        if candidate.is_dir():
            return candidate, commit_hash

    direct_candidate = snapshots_dir / revision
    if direct_candidate.is_dir():
        return direct_candidate, revision if len(revision) == 40 else None

    snaps = sorted(
        (p for p in snapshots_dir.iterdir() if p.is_dir()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if snaps:
        snap = snaps[0]
        return snap, snap.name if len(snap.name) == 40 else None

    return None, None


def materialize_from_cache(
    snapshot_dir: Path,
    model_dir: Path,
    allow_patterns: list[str] | None = None,
    ignore_patterns: list[str] | None = None,
) -> None:
    """Kopiert Dateien aus dem HF-Cache (inkl. aufgelöster Symlinks) als echte Dateien."""
    copied = 0
    for src_item in snapshot_dir.rglob("*"):
        if src_item.is_dir():
            continue
        rel = src_item.relative_to(snapshot_dir).as_posix()

        if allow_patterns and not any(fnmatch(rel, pat) for pat in allow_patterns):
            continue
        if ignore_patterns and any(fnmatch(rel, pat) for pat in ignore_patterns):
            continue

        resolved_src = src_item.resolve()
        if not resolved_src.is_file():
            raise RuntimeError(f"Cache-Datei unvollständig oder Link defekt: {src_item}")

        dst_item = model_dir / rel
        dst_item.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(resolved_src, dst_item)
        copied += 1

    if copied == 0:
        raise RuntimeError(f"Keine passenden Dateien im Cache-Snapshot {snapshot_dir} gefunden.")


def is_permanent_http_error(exc: BaseException) -> bool:
    if isinstance(exc, HfHubHTTPError):
        status = getattr(exc.response, "status_code", None)
        return status in {401, 403, 404}
    return False


def process_one_model(entry: dict[str, Any], api: HfApi, token: str | None) -> dict[str, Any]:
    repo_id = entry["repo_id"]
    revision = entry.get("revision", "main")
    source = entry.get("source", "auto")
    folder_name = entry.get("folder") or repo_id.replace("/", "--")
    model_dir = TARGET_ROOT / folder_name
    model_dir.mkdir(parents=True, exist_ok=True)

    resolved_commit: str | None = None
    used_source: str

    cached_snap, cached_commit = resolve_cached_snapshot(repo_id, revision, HF_CACHE_DIR)

    if source in ("auto", "hf_cache") and cached_snap is not None:
        materialize_from_cache(
            snapshot_dir=cached_snap,
            model_dir=model_dir,
            allow_patterns=entry.get("allow_patterns"),
            ignore_patterns=entry.get("ignore_patterns"),
        )
        resolved_commit = cached_commit
        used_source = "hf_cache"
    elif source == "hf_cache":
        raise RuntimeError(
            f"Kein lokaler HF-Cache-Snapshot für {repo_id} ({revision}) unter {HF_CACHE_DIR} gefunden."
        )
    else:
        try:
            info = api.model_info(repo_id=repo_id, revision=revision, token=token)
            resolved_commit = info.sha
        except Exception:
            resolved_commit = None

        snapshot_download(
            repo_id=repo_id,
            revision=revision,
            local_dir=str(model_dir),
            local_dir_use_symlinks=False,
            allow_patterns=entry.get("allow_patterns"),
            ignore_patterns=entry.get("ignore_patterns"),
            max_workers=MAX_WORKERS,
            token=token,
        )
        used_source = "hf_hub"

    if not has_weights(model_dir):
        raise RuntimeError(f"Keine Gewichtedateien in {model_dir} gefunden.")

    metadata = {
        "repo_id": repo_id,
        "requested_revision": revision,
        "resolved_commit": resolved_commit,
        "source": used_source,
        "hf_cache_dir": str(HF_CACHE_DIR),
        "archived_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    (model_dir / "METADATA.json").write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    ok, file_count = write_and_verify_checksums(model_dir)
    if not ok:
        raise RuntimeError(f"SHA256-Prüfung fehlgeschlagen für {repo_id}.")

    return {
        "status": "done",
        "repo_id": repo_id,
        "folder": str(model_dir),
        "resolved_commit": resolved_commit,
        "source": used_source,
        "files_verified": file_count,
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    token = resolve_hf_token()
    print(
        f"[INIT] HF_TOKEN aktiv: {bool(token)} | "
        f"HF_CACHE_DIR: {HF_CACHE_DIR} | TARGET_ROOT: {TARGET_ROOT}"
    )

    api = HfApi(token=token)
    manifest = load_manifest(STATE_FILE)

    for entry in MODELS:
        repo_id = entry["repo_id"]
        prev = manifest["models"].get(repo_id, {})
        if prev.get("status") == "done" and Path(prev.get("folder", "")).exists():
            print(f"[SKIP] {repo_id} ist bereits vollständig archiviert.")
            continue

        attempt = 0
        while True:
            attempt += 1
            print(f"[START] {repo_id} (Versuch {attempt})")
            try:
                result = process_one_model(entry, api, token)
                manifest["models"][repo_id] = result
                save_manifest(STATE_FILE, manifest)
                print(
                    f"[DONE]  {repo_id} via {result['source']} "
                    f"({result['files_verified']} Dateien geprüft)"
                )
                break
            except KeyboardInterrupt:
                print("\n[STOP] Vom Nutzer abgebrochen. Fortschritt ist gesichert.")
                save_manifest(STATE_FILE, manifest)
                return
            except Exception as exc:
                manifest["models"][repo_id] = {
                    "status": "failed" if is_permanent_http_error(exc) else "retry",
                    "attempt": attempt,
                    "last_error": str(exc),
                    "updated_at_utc": datetime.now(timezone.utc).isoformat(),
                }
                save_manifest(STATE_FILE, manifest)

                if is_permanent_http_error(exc):
                    print(f"[ABORT] {repo_id} wegen permanentem HTTP-Fehler übersprungen: {exc}")
                    break

                if MAX_ATTEMPTS is not None and attempt >= MAX_ATTEMPTS:
                    print(f"[FAIL]  {repo_id} nach {attempt} Versuchen abgebrochen: {exc}")
                    break

                delay = min(MAX_SLEEP_SECONDS, BASE_SLEEP_SECONDS * (2 ** min(attempt - 1, 5)))
                delay += random.uniform(0, 5)
                print(f"[RETRY] {repo_id} fehlgeschlagen ({exc}). Warte {delay:.1f}s...")
                time.sleep(delay)

    print("Alle Einträge in der Modellliste wurden bearbeitet.")


if __name__ == "__main__":
    main()
