# POC Dagster - ETL Personnel

POC d'orchestrateur ETL basé sur **Dagster** pour un usage personnel sur VPS Ubuntu.

## Prérequis

- Python 3.10+
- pip
- Ubuntu 22.04+ (ou toute distribution Linux)

## Installation

### 1. Environnement virtuel

```bash
cd poc-dagster
python3 -m venv .venv
source .venv/bin/activate
```

### 2. Installation des dépendances

```bash
pip install -r requirements.txt
```

### 3. Variables d'environnement

Créez un fichier `.env` ou exportez les variables nécessaires :

```bash
# Obligatoire pour l'asset email_fetch
export IMAP_HOST="imap.gmail.com"
export IMAP_USER="votre.email@gmail.com"
export IMAP_PASS="votre_mot_de_passe_application"

# Optionnel : webhook de notification (Slack, Discord, ntfy...)
export NOTIFY_WEBHOOK_URL="https://hooks.slack.com/services/XXX/YYY/ZZZ"
```

Pour Gmail, utilisez un [mot de passe d'application](https://support.google.com/accounts/answer/185833).

### 4. Lancement de Dagster

```bash
# Lancement du webserver + daemon
dagster dev -f definitions.py
```

L'interface web est accessible sur `http://localhost:3000`.

### 5. Tester un asset individuellement

Depuis l'UI Dagster :
1. Allez dans "Assets"
2. Sélectionnez un asset (ex: `web_article_asset`)
3. Cliquez "Materialize"

Ou via la ligne de commande :

```bash
dagster asset materialize --select web_article_asset -f definitions.py
```

## Structure du projet

```
poc-dagster/
├── definitions.py          # Point d'entrée Dagster (assets, jobs, schedules, sensors)
├── requirements.txt        # Dépendances Python
├── assets/
│   ├── __init__.py
│   ├── web_article.py      # Scraping d'article web -> Markdown
│   ├── youtube.py          # Métadonnées YouTube -> JSON
│   └── email_fetch.py      # Récupération emails IMAP -> JSON
├── config/
│   ├── __init__.py
│   ├── notifications.py    # Sensor de notification en cas d'échec
│   └── schedules_example.py # Exemples de scheduling
├── README.md
└── bilan.md                # Bilan du POC
```

## Assets disponibles

| Asset | Description | Config | Sortie |
|-------|-------------|--------|--------|
| `web_article_asset` | Scrape un article web | `url`, `output_dir` | Markdown dans `output/articles/` |
| `youtube_metadata_asset` | Métadonnées vidéo YouTube | `video_url`, `output_dir` | JSON dans `output/youtube/` |
| `email_fetch_asset` | Derniers emails IMAP | `max_emails`, `output_dir`, `mailbox` | JSON dans `output/emails/` |

## Schedules

| Schedule | Job | Cron | Description |
|----------|-----|------|-------------|
| `daily_ingestion_schedule` | `ingestion_job` | `0 6 * * *` | Ingestion complète à 6h |
| `web_article_schedule` | `web_article_job` | `0 */4 * * *` | Scraping toutes les 4h |
| `email_schedule` | `email_job` | `0 * * * *` | Récupération emails toutes les heures |

## Notifications

Le sensor `on_failure_sensor` détecte automatiquement les échecs de run et :
- Sauvegarde les détails dans `output/failures/`
- Envoie un webhook si `NOTIFY_WEBHOOK_URL` est défini (compatible Slack, Discord, ntfy)

## Déploiement systemd (optionnel)

Pour un fonctionnement en service sur un VPS :

```bash
sudo tee /etc/systemd/system/dagster.service << 'EOF'
[Unit]
Description=Dagster ETL Orchestrator
After=network.target

[Service]
Type=simple
User=votre_user
WorkingDirectory=/chemin/vers/poc-dagster
Environment="DAGSTER_HOME=/chemin/vers/poc-dagster/.dagster"
EnvironmentFile=/chemin/vers/poc-dagster/.env
ExecStart=/chemin/vers/poc-dagster/.venv/bin/dagster dev -f definitions.py --host 0.0.0.0 --port 3000
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable dagster
sudo systemctl start dagster
```

Vérification :

```bash
sudo systemctl status dagster
journalctl -u dagster -f
```
