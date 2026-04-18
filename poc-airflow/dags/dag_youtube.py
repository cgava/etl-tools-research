"""
DAG : Recupere les metadonnees d'une video YouTube et sauvegarde en JSON.

Utilise yt-dlp pour extraire les metadonnees sans telecharger la video.
Aucune cle API requise.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.decorators import task

OUTPUT_DIR = os.environ.get("AIRFLOW_ETL_OUTPUT", "/tmp/airflow_output")

# Video par defaut pour le POC (conference PyCon courte)
DEFAULT_VIDEO_URL = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"

default_args = {
    "owner": "etl-poc",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

with DAG(
    dag_id="youtube_metadata",
    default_args=default_args,
    description="Recupere les metadonnees d'une video YouTube",
    schedule="@weekly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["poc", "youtube", "metadata"],
) as dag:

    @task()
    def extract_metadata(video_url: str = DEFAULT_VIDEO_URL) -> dict:
        """Extrait les metadonnees d'une video YouTube via yt-dlp."""
        import yt_dlp

        ydl_opts = {
            "quiet": True,
            "no_warnings": True,
            "skip_download": True,
            # Ne pas extraire les formats pour aller plus vite
            "extract_flat": False,
        }

        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(video_url, download=False)

        # Selectionner les champs pertinents
        metadata = {
            "video_id": info.get("id"),
            "title": info.get("title"),
            "description": info.get("description", "")[:2000],
            "uploader": info.get("uploader"),
            "uploader_id": info.get("uploader_id"),
            "channel_url": info.get("channel_url"),
            "upload_date": info.get("upload_date"),
            "duration_seconds": info.get("duration"),
            "view_count": info.get("view_count"),
            "like_count": info.get("like_count"),
            "thumbnail": info.get("thumbnail"),
            "thumbnails": [
                {"url": t.get("url"), "width": t.get("width"), "height": t.get("height")}
                for t in (info.get("thumbnails") or [])[-3:]  # Garder les 3 derniers (meilleure qualite)
            ],
            "categories": info.get("categories"),
            "tags": (info.get("tags") or [])[:20],
            "webpage_url": info.get("webpage_url"),
            "extracted_at": datetime.now().isoformat(),
        }

        print(f"Video : {metadata['title']}")
        print(f"Duree : {metadata['duration_seconds']}s")
        print(f"Vues  : {metadata['view_count']}")

        return metadata

    @task()
    def save_metadata(metadata: dict) -> str:
        """Sauvegarde les metadonnees en fichier JSON."""
        output_path = Path(OUTPUT_DIR) / "youtube"
        output_path.mkdir(parents=True, exist_ok=True)

        video_id = metadata.get("video_id", "unknown")
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"{video_id}_{timestamp}.json"

        filepath = output_path / filename
        filepath.write_text(
            json.dumps(metadata, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        print(f"Metadonnees sauvegardees : {filepath}")
        print(f"Taille : {filepath.stat().st_size} octets")
        return str(filepath)

    # Pipeline TaskFlow
    metadata = extract_metadata()
    save_metadata(metadata)
