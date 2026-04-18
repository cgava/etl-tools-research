# POC Prefect - Orchestrateur ETL Personnel

POC pour evaluer Prefect comme orchestrateur ETL sur un VPS Ubuntu.

## Pre-requis

- Python 3.10+
- Ubuntu 22.04+ (ou equivalent)
- 1 Go de RAM minimum (2 Go recommande)

## Installation

### 1. Environnement Python

```bash
# Creer un environnement virtuel
python3 -m venv .venv
source .venv/bin/activate

# Installer les dependances
pip install -r requirements.txt
```

### 2. Demarrer le serveur Prefect (UI de monitoring)

```bash
# Demarre le serveur local avec l'interface web
prefect server start

# L'UI est accessible sur http://localhost:4200
```

Le serveur doit tourner dans un terminal separe (ou en arriere-plan).

### 3. Configurer l'API locale

Dans un autre terminal :

```bash
source .venv/bin/activate
prefect config set PREFECT_API_URL="http://127.0.0.1:4200/api"
```

## Lancer les flows

### Flow 1 : Scrape d'article web

```bash
python flows/flow_web_article.py
# Ou avec une URL specifique :
python flows/flow_web_article.py --url "https://en.wikipedia.org/wiki/Python_(programming_language)"
```

Resultat : fichier Markdown dans `output/`.

### Flow 2 : Metadonnees YouTube

```bash
python flows/flow_youtube.py
# Ou avec une video specifique :
python flows/flow_youtube.py --url "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
```

Resultat : fichier JSON dans `output/`.

### Flow 3 : Recuperation d'emails

```bash
# Configurer les credentials
export IMAP_HOST=imap.gmail.com
export IMAP_USER=votre@email.com
export IMAP_PASS=votre_mot_de_passe_app

# Lancer
python flows/flow_email.py
python flows/flow_email.py --count 20 --folder INBOX
```

Pour Gmail, il faut un "mot de passe d'application" :
Compte Google -> Securite -> Verification en 2 etapes -> Mots de passe des applications.

Resultat : fichier JSON dans `output/`.

## Variables d'environnement

| Variable | Requis | Description |
|----------|--------|-------------|
| `IMAP_HOST` | Pour flow_email | Serveur IMAP (ex: imap.gmail.com) |
| `IMAP_USER` | Pour flow_email | Adresse email |
| `IMAP_PASS` | Pour flow_email | Mot de passe ou app password |
| `NOTIFICATION_WEBHOOK_URL` | Non | URL webhook pour notifications (Slack, Discord, ntfy) |
| `SMTP_HOST` | Non | Serveur SMTP pour notifications email |
| `SMTP_USER` | Non | Utilisateur SMTP |
| `SMTP_PASS` | Non | Mot de passe SMTP |
| `NOTIFICATION_EMAIL` | Non | Email destinataire des notifications |

## Scheduling (deployments)

Pour activer les schedules cron :

```bash
# Necessite un serveur Prefect en cours d'execution
python config/scheduling.py
```

Cela cree et sert les deployments suivants :
- **web-article-daily** : scrape quotidien a 8h
- **email-check-hourly** : verification emails toutes les heures
- **youtube-weekly** : extraction YouTube tous les lundis a 9h

## Notifications

Voir `config/notification_webhook.py` pour la configuration.
Pour tester :

```bash
# Test avec echec volontaire
python config/notification_webhook.py --fail
```

## Installation systemd (optionnel)

Pour faire tourner le serveur Prefect en service permanent :

```bash
# Creer le fichier service
sudo tee /etc/systemd/system/prefect-server.service << 'EOF'
[Unit]
Description=Prefect Server
After=network.target

[Service]
Type=simple
User=$USER
WorkingDirectory=/chemin/vers/poc-prefect
ExecStart=/chemin/vers/poc-prefect/.venv/bin/prefect server start --host 0.0.0.0
Restart=always
RestartSec=10
Environment=PREFECT_HOME=/chemin/vers/poc-prefect/.prefect

[Install]
WantedBy=multi-user.target
EOF

# Activer et demarrer
sudo systemctl daemon-reload
sudo systemctl enable prefect-server
sudo systemctl start prefect-server
sudo systemctl status prefect-server
```

Pour le worker de scheduling :

```bash
sudo tee /etc/systemd/system/prefect-worker.service << 'EOF'
[Unit]
Description=Prefect Worker (scheduling)
After=prefect-server.service
Requires=prefect-server.service

[Service]
Type=simple
User=$USER
WorkingDirectory=/chemin/vers/poc-prefect
ExecStart=/chemin/vers/poc-prefect/.venv/bin/python config/scheduling.py
Restart=always
RestartSec=10
Environment=PREFECT_API_URL=http://127.0.0.1:4200/api
Environment=IMAP_HOST=imap.gmail.com
Environment=IMAP_USER=votre@email.com
Environment=IMAP_PASS=votre_mot_de_passe

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable prefect-worker
sudo systemctl start prefect-worker
```

## Structure du projet

```
poc-prefect/
  README.md              # Ce fichier
  requirements.txt       # Dependances Python
  bilan.md               # Bilan du POC
  flows/
    flow_web_article.py   # Scrape article web -> Markdown
    flow_youtube.py       # Metadonnees YouTube -> JSON
    flow_email.py         # Emails IMAP -> JSON
  config/
    notification_webhook.py  # Notifications (webhook + email)
    scheduling.py            # Deployments avec schedules cron
  output/                 # Fichiers generes (cree automatiquement)
```
