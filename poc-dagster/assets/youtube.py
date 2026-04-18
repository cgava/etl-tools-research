"""Asset Dagster : recupere les metadonnees d'une video YouTube via yt-dlp."""

import json
import os
import datetime

from dagster import asset, AssetExecutionContext, Config


class YouTubeConfig(Config):
    """Configuration pour la recuperation de metadonnees YouTube."""

    video_url: str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
    output_dir: str = "output/youtube"


@asset(
    group_name="ingestion",
    description="Recupere les metadonnees d'une video YouTube (titre, description, thumbnail) et sauvegarde en JSON.",
    metadata={"category": "video", "format": "json"},
)
def youtube_metadata_asset(context: AssetExecutionContext, config: YouTubeConfig) -> dict:
    """Utilise yt-dlp pour extraire les metadonnees sans telecharger la video."""

    video_url = config.video_url
    output_dir = config.output_dir

    context.log.info(f"Recuperation des metadonnees YouTube : {video_url}")

    # Importer yt-dlp
    try:
        import yt_dlp
    except ImportError:
        raise RuntimeError(
            "yt-dlp n'est pas installe. Installez-le avec : pip install yt-dlp"
        )

    # Options yt-dlp : extraction d'info seulement, pas de telechargement
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "extract_flat": False,
    }

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(video_url, download=False)

    # Extraire les champs pertinents
    metadata = {
        "video_id": info.get("id", ""),
        "title": info.get("title", ""),
        "description": info.get("description", ""),
        "uploader": info.get("uploader", ""),
        "uploader_url": info.get("uploader_url", ""),
        "upload_date": info.get("upload_date", ""),
        "duration_seconds": info.get("duration", 0),
        "view_count": info.get("view_count", 0),
        "like_count": info.get("like_count", 0),
        "thumbnail": info.get("thumbnail", ""),
        "tags": info.get("tags", []),
        "categories": info.get("categories", []),
        "url": video_url,
        "fetched_at": datetime.datetime.now().isoformat(),
    }

    # Sauvegarder en JSON
    os.makedirs(output_dir, exist_ok=True)
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    video_id = metadata["video_id"] or "unknown"
    filename = f"{timestamp}_{video_id}.json"
    filepath = os.path.join(output_dir, filename)

    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2, ensure_ascii=False)

    context.log.info(f"Metadonnees sauvegardees : {filepath}")
    context.log.info(f"Video : {metadata['title']} ({metadata['duration_seconds']}s)")

    return metadata
