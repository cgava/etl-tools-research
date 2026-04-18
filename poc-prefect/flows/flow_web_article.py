"""
Flow Prefect : Scrape un article web et sauvegarde en Markdown.

Usage :
    python flows/flow_web_article.py
    python flows/flow_web_article.py --url "https://en.wikipedia.org/wiki/ETL"

Le fichier de sortie est enregistre dans ./output/
"""

from __future__ import annotations

import argparse
import os
import re
from datetime import datetime
from pathlib import Path

import html2text
import requests
from bs4 import BeautifulSoup
from prefect import flow, task, get_run_logger


OUTPUT_DIR = Path(__file__).resolve().parent.parent / "output"


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

@task(retries=2, retry_delay_seconds=5, name="fetch-webpage")
def fetch_webpage(url: str) -> str:
    """Telecharge le contenu HTML brut d'une URL."""
    logger = get_run_logger()
    logger.info("Fetching %s", url)
    response = requests.get(
        url,
        headers={"User-Agent": "Mozilla/5.0 (PrefectPOC/1.0)"},
        timeout=30,
    )
    response.raise_for_status()
    logger.info("Received %d bytes", len(response.content))
    return response.text


@task(name="extract-article-content")
def extract_article_content(html: str, url: str) -> dict:
    """Extrait le titre et le corps principal de l'article."""
    soup = BeautifulSoup(html, "html.parser")

    # Titre
    title_tag = soup.find("title")
    title = title_tag.get_text(strip=True) if title_tag else "Sans titre"

    # Supprime scripts, styles, nav, footer
    for tag in soup.find_all(["script", "style", "nav", "footer", "header"]):
        tag.decompose()

    # Cherche le contenu principal
    main = (
        soup.find("main")
        or soup.find("article")
        or soup.find(id="mw-content-text")  # Wikipedia
        or soup.find(id="content")
        or soup.body
    )

    return {"title": title, "html_content": str(main), "url": url}


@task(name="convert-to-markdown")
def convert_to_markdown(article: dict) -> str:
    """Convertit le HTML extrait en Markdown propre."""
    converter = html2text.HTML2Text()
    converter.ignore_links = False
    converter.ignore_images = True
    converter.body_width = 100

    md_body = converter.handle(article["html_content"])

    header = (
        f"# {article['title']}\n\n"
        f"> Source : {article['url']}  \n"
        f"> Date de capture : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
        f"---\n\n"
    )

    return header + md_body


@task(name="save-markdown")
def save_markdown(content: str, title: str) -> str:
    """Sauvegarde le contenu Markdown dans un fichier."""
    logger = get_run_logger()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Nom de fichier propre
    slug = re.sub(r"[^\w\s-]", "", title)[:80].strip().replace(" ", "_").lower()
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"{slug}_{timestamp}.md"
    filepath = OUTPUT_DIR / filename

    filepath.write_text(content, encoding="utf-8")
    logger.info("Saved to %s", filepath)
    return str(filepath)


# ---------------------------------------------------------------------------
# Flow
# ---------------------------------------------------------------------------

@flow(name="web-article-scraper", log_prints=True)
def scrape_web_article(url: str = "https://en.wikipedia.org/wiki/Extract,_transform,_load") -> str:
    """Scrape un article web et le sauvegarde en Markdown."""
    html = fetch_webpage(url)
    article = extract_article_content(html, url)
    markdown = convert_to_markdown(article)
    filepath = save_markdown(markdown, article["title"])
    print(f"Article sauvegarde : {filepath}")
    return filepath


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Scrape web article to Markdown")
    parser.add_argument(
        "--url",
        default="https://en.wikipedia.org/wiki/Extract,_transform,_load",
        help="URL de l'article a scraper",
    )
    args = parser.parse_args()
    scrape_web_article(url=args.url)
