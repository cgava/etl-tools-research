"""
DAG : Scrape un article web et sauvegarde en markdown.

Exemple : recupere une page Wikipedia et la convertit en fichier .md local.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.decorators import task

OUTPUT_DIR = os.environ.get("AIRFLOW_ETL_OUTPUT", "/tmp/airflow_output")
DEFAULT_URL = "https://fr.wikipedia.org/wiki/Extract-transform-load"

default_args = {
    "owner": "etl-poc",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

with DAG(
    dag_id="web_article_scraper",
    default_args=default_args,
    description="Scrape un article web et sauvegarde en markdown",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["poc", "web", "scraping"],
) as dag:

    @task()
    def fetch_page(url: str = DEFAULT_URL) -> dict:
        """Telecharge le contenu HTML d'une page web."""
        import requests

        response = requests.get(
            url,
            headers={"User-Agent": "Mozilla/5.0 (AirflowPOC/1.0)"},
            timeout=30,
        )
        response.raise_for_status()

        return {
            "url": url,
            "html": response.text,
            "status_code": response.status_code,
            "fetched_at": datetime.now().isoformat(),
        }

    @task()
    def extract_article(page_data: dict) -> dict:
        """Extrait le contenu principal de la page HTML."""
        from bs4 import BeautifulSoup

        soup = BeautifulSoup(page_data["html"], "html.parser")

        # Supprimer les elements non pertinents
        for tag in soup.find_all(["script", "style", "nav", "footer", "header"]):
            tag.decompose()

        # Extraire le titre
        title_tag = soup.find("h1")
        title = title_tag.get_text(strip=True) if title_tag else "Sans titre"

        # Extraire le contenu principal (adapte pour Wikipedia)
        content_div = soup.find("div", {"id": "mw-content-text"})
        if content_div is None:
            # Fallback generique : prendre le body
            content_div = soup.find("body") or soup

        return {
            "title": title,
            "html_content": str(content_div),
            "url": page_data["url"],
            "fetched_at": page_data["fetched_at"],
        }

    @task()
    def convert_to_markdown(article: dict) -> dict:
        """Convertit le HTML extrait en markdown."""
        from markdownify import markdownify as md

        markdown_content = md(
            article["html_content"],
            heading_style="ATX",
            strip=["img"],
        )

        # Nettoyer les lignes vides multiples
        lines = markdown_content.split("\n")
        cleaned = []
        prev_empty = False
        for line in lines:
            is_empty = line.strip() == ""
            if is_empty and prev_empty:
                continue
            cleaned.append(line)
            prev_empty = is_empty

        markdown_body = "\n".join(cleaned).strip()

        # Ajouter les metadonnees en en-tete
        header = (
            f"# {article['title']}\n\n"
            f"> Source : {article['url']}\n"
            f"> Recupere le : {article['fetched_at']}\n\n---\n\n"
        )

        return {
            "title": article["title"],
            "content": header + markdown_body,
            "url": article["url"],
        }

    @task()
    def save_markdown(md_data: dict) -> str:
        """Sauvegarde le contenu markdown dans un fichier local."""
        output_path = Path(OUTPUT_DIR) / "articles"
        output_path.mkdir(parents=True, exist_ok=True)

        # Generer un nom de fichier safe
        safe_title = "".join(
            c if c.isalnum() or c in " -_" else "_"
            for c in md_data["title"]
        ).strip()[:80]
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"{safe_title}_{timestamp}.md"

        filepath = output_path / filename
        filepath.write_text(md_data["content"], encoding="utf-8")

        print(f"Article sauvegarde : {filepath}")
        print(f"Taille : {filepath.stat().st_size} octets")
        return str(filepath)

    # Pipeline TaskFlow
    page = fetch_page()
    article = extract_article(page)
    md_data = convert_to_markdown(article)
    save_markdown(md_data)
