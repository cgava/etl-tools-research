"""
Flow Prefect : Recupere les metadonnees d'une video YouTube via yt-dlp.

Aucune cle API requise.

Usage :
    python flows/flow_youtube.py
    python flows/flow_youtube.py --url "https://www.youtube.com/watch?v=dQw4w9WgXcQ"

Le fichier de sortie est enregistre dans ./output/
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import datetime
from pathlib import Path

from prefect import flow, task, get_run_logger

import yt_dlp  # type: ignore


OUTPUT_DIR = Path(__file__).resolve().parent.parent / "output"


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

@task(retries=1, retry_delay_seconds=3, name="extract-youtube-metadata")
def extract_youtube_metadata(url: str) -> dict:
    """Extrait les metadonnees d'une video YouTube via yt-dlp (pas de telechargement)."""
    logger = get_run_logger()
    logger.info("Extracting metadata for %s", url)

    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        # On ne telecharge pas la video, on veut juste les infos
        "extract_flat": False,
    }

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=False)

    metadata = {
        "video_id": info.get("id"),
        "title": info.get("title"),
        "description": info.get("description", "")[:2000],
        "uploader": info.get("uploader"),
        "uploader_url": info.get("uploader_url"),
        "upload_date": info.get("upload_date"),
        "duration_seconds": info.get("duration"),
        "view_count": info.get("view_count"),
        "like_count": info.get("like_count"),
        "thumbnail": info.get("thumbnail"),
        "tags": info.get("tags", [])[:20],
        "categories": info.get("categories", []),
        "url": url,
        "extracted_at": datetime.now().isoformat(),
    }

    logger.info("Got metadata for: %s", metadata["title"])
    return metadata


@task(name="save-youtube-json")
def save_youtube_json(metadata: dict) -> str:
    """Sauvegarde les metadonnees en JSON."""
    logger = get_run_logger()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    video_id = metadata.get("video_id", "unknown")
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"youtube_{video_id}_{timestamp}.json"
    filepath = OUTPUT_DIR / filename

    filepath.write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )

    logger.info("Saved to %s", filepath)
    return str(filepath)


# ---------------------------------------------------------------------------
# Flow
# ---------------------------------------------------------------------------

@flow(name="youtube-metadata-extractor", log_prints=True)
def extract_youtube_video(url: str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ") -> str:
    """Recupere les metadonnees d'une video YouTube et les sauvegarde en JSON."""
    metadata = extract_youtube_metadata(url)
    filepath = save_youtube_json(metadata)
    print(f"Metadonnees sauvegardees : {filepath}")
    print(f"  Titre : {metadata['title']}")
    print(f"  Duree : {metadata.get('duration_seconds', '?')}s")
    print(f"  Vues  : {metadata.get('view_count', '?')}")
    return filepath


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract YouTube video metadata")
    parser.add_argument(
        "--url",
        default="https://www.youtube.com/watch?v=dQw4w9WgXcQ",
        help="URL de la video YouTube",
    )
    args = parser.parse_args()
    extract_youtube_video(url=args.url)
