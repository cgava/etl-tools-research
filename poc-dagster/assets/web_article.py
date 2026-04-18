"""Asset Dagster : scrape un article web et sauvegarde en markdown."""

import os
import datetime

import requests
from bs4 import BeautifulSoup
import html2text

from dagster import asset, AssetExecutionContext, Config


class WebArticleConfig(Config):
    """Configuration pour le scraping d'article web."""

    url: str = "https://en.wikipedia.org/wiki/Extract,_transform,_load"
    output_dir: str = "output/articles"


@asset(
    group_name="ingestion",
    description="Scrape un article web et le sauvegarde en fichier Markdown local.",
    metadata={"category": "web", "format": "markdown"},
)
def web_article_asset(context: AssetExecutionContext, config: WebArticleConfig) -> dict:
    """Recupere une page web, extrait le contenu principal et sauvegarde en markdown."""

    url = config.url
    output_dir = config.output_dir

    context.log.info(f"Scraping de l'article : {url}")

    # Telecharger la page
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        )
    }
    response = requests.get(url, headers=headers, timeout=30)
    response.raise_for_status()

    # Parser le HTML
    soup = BeautifulSoup(response.text, "html.parser")

    # Extraire le titre
    title = soup.find("title")
    title_text = title.get_text(strip=True) if title else "Sans titre"

    # Retirer les elements non pertinents (nav, footer, scripts, styles)
    for tag in soup.find_all(["script", "style", "nav", "footer", "header"]):
        tag.decompose()

    # Chercher le contenu principal
    main_content = (
        soup.find("main")
        or soup.find("article")
        or soup.find(id="mw-content-text")  # Wikipedia
        or soup.find(id="content")
        or soup.find("body")
    )

    # Convertir en markdown
    converter = html2text.HTML2Text()
    converter.ignore_links = False
    converter.ignore_images = True
    converter.body_width = 80
    markdown_content = converter.handle(str(main_content))

    # Preparer le fichier de sortie
    os.makedirs(output_dir, exist_ok=True)
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_title = "".join(c if c.isalnum() or c in " -_" else "_" for c in title_text)[:80]
    filename = f"{timestamp}_{safe_title}.md"
    filepath = os.path.join(output_dir, filename)

    # Ecrire le fichier
    with open(filepath, "w", encoding="utf-8") as f:
        f.write(f"# {title_text}\n\n")
        f.write(f"**Source** : {url}\n")
        f.write(f"**Date de capture** : {timestamp}\n\n")
        f.write("---\n\n")
        f.write(markdown_content)

    file_size = os.path.getsize(filepath)
    context.log.info(f"Article sauvegarde : {filepath} ({file_size} octets)")

    return {
        "title": title_text,
        "url": url,
        "filepath": filepath,
        "size_bytes": file_size,
        "timestamp": timestamp,
    }
