# POC Apache Airflow - ETL Personnel

## Prerequis

- Python 3.10+ (3.11 recommande)
- Ubuntu 22.04+ (ou WSL2)
- ~1 Go de RAM disponible pour Airflow standalone

## Installation pas-a-pas

### 1. Creer un environnement virtuel

```bash
cd poc-airflow
python3 -m venv .venv
source .venv/bin/activate
```

### 2. Installer Airflow et les dependances

Airflow a des contraintes strictes sur les versions de ses dependances.
Utiliser le fichier de contraintes officiel :

```bash
AIRFLOW_VERSION=2.10.4
PYTHON_VERSION=$(python3 -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')")
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
pip install requests beautifulsoup4 yt-dlp markdownify
```

### 3. Configurer le repertoire des DAGs

```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
mkdir -p $AIRFLOW_HOME

# Copier les DAGs dans le repertoire Airflow
cp -r dags/ $AIRFLOW_HOME/dags/
```

### 4. Lancer Airflow en mode standalone

Le mode standalone initialise la base de donnees, cree un utilisateur admin,
et lance le webserver + scheduler en une seule commande :

```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
airflow standalone
```

Au premier lancement, Airflow affiche les identifiants admin dans le terminal :
```
standalone | Login with username: admin  password: <mot_de_passe_genere>
```

L'UI est accessible sur http://localhost:8080.

### 5. Variables d'environnement

Pour le DAG email (IMAP), configurer les variables soit via l'UI Airflow
(Admin > Variables), soit via des variables d'environnement :

```bash
export AIRFLOW_VAR_IMAP_HOST="imap.gmail.com"
export AIRFLOW_VAR_IMAP_USER="votre.email@gmail.com"
export AIRFLOW_VAR_IMAP_PASS="votre_mot_de_passe_application"
```

Note : pour Gmail, utiliser un "mot de passe d'application" (pas le mot de passe du compte).
Le generer dans les parametres de securite du compte Google.

## Structure

```
poc-airflow/
  README.md
  requirements.txt
  bilan.md
  dags/
    dag_web_article.py    # Scrape article web -> markdown
    dag_youtube.py        # Metadonnees YouTube -> JSON
    dag_email.py          # Lecture IMAP -> JSON
  config/
    airflow_notifications.py  # Exemple callbacks notification
    scheduling_examples.py    # Exemples de scheduling
```

## Tester les DAGs

### Via la CLI

```bash
# Tester un DAG sans le scheduler
airflow dags test web_article_scraper 2026-01-01

# Tester un task individuel
airflow tasks test web_article_scraper scrape_article 2026-01-01

# Lister les DAGs disponibles
airflow dags list
```

### Via l'UI

1. Ouvrir http://localhost:8080
2. Activer le DAG souhaite (toggle ON)
3. Cliquer sur "Trigger DAG" (bouton play)
4. Suivre l'execution dans la vue Graph ou Grid

## Installation systemd (optionnel)

Pour un deploiement persistant sur VPS :

```bash
# /etc/systemd/system/airflow-standalone.service
[Unit]
Description=Apache Airflow Standalone
After=network.target

[Service]
Type=simple
User=airflow
Environment=AIRFLOW_HOME=/opt/airflow
ExecStart=/opt/airflow/.venv/bin/airflow standalone
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable airflow-standalone
sudo systemctl start airflow-standalone
```
