# Guide de demo interactif -- Apache Airflow

> Script de demonstration technico-commerciale a destination d'un agent IA.
> Duree totale estimee : 35-45 minutes.

---

## Introduction

**[AGENT]** Apache Airflow est une plateforme d'orchestration de workflows nee chez Airbnb en 2014, devenue projet Apache Top-Level en 2019. Aujourd'hui c'est le standard de facto pour l'orchestration de pipelines de donnees : plus de 14 000 contributeurs, 80+ providers officiels (AWS, GCP, Azure, bases de donnees, APIs...), et une adoption massive dans l'industrie (de la startup au Fortune 500). Ce que nous allons voir ensemble, c'est comment Airflow peut orchestrer un ETL personnel -- scraping web, metadonnees YouTube, lecture d'emails -- avec une UI de monitoring best-in-class, le tout depuis une seule commande.

---

## Pre-requis

Avant de lancer la demo, verifier que l'environnement dispose de :

- **Python 3.10+** (3.11 recommande)
- **Linux / macOS / WSL2** (Ubuntu 22.04+ de preference)
- **~1 Go de RAM disponible** pour Airflow standalone
- **~300 Mo d'espace disque** pour l'installation et les dependances
- **Un navigateur web** pour acceder a l'UI (http://localhost:8080)
- **Acces reseau** pour le scraping web et yt-dlp

---

## Etape 1 -- Installation en live

> Duree estimee : 5-7 minutes

**[AGENT]** On va installer Airflow en partant de zero. Ce qui est remarquable avec Airflow 2.x, c'est le mode "standalone" : une seule commande initialise la base de donnees, cree un utilisateur admin, et lance le webserver + scheduler. C'est le chemin le plus court entre "rien" et "un orchestrateur fonctionnel avec UI web".

**[COMMANDE]** Creer l'environnement virtuel et installer Airflow :

```bash
cd poc-airflow
python3 -m venv .venv
source .venv/bin/activate
```

```bash
AIRFLOW_VERSION=2.10.4
PYTHON_VERSION=$(python3 -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')")
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
pip install requests beautifulsoup4 yt-dlp markdownify
```

**[AGENT]** Notez le fichier de contraintes officiel : Airflow tire environ 80 dependances avec des versions strictes. Sans ce fichier, les conflits sont frequents. C'est le prix de la maturite -- beaucoup de composants, mais un systeme de contraintes bien rode.

**[COMMANDE]** Preparer le repertoire Airflow et copier les DAGs :

```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
mkdir -p $AIRFLOW_HOME
cp -r dags/ $AIRFLOW_HOME/dags/
```

**[COMMANDE]** Lancer Airflow standalone :

```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
airflow standalone
```

**[RESULTAT ATTENDU]** Apres 30 a 60 secondes d'initialisation (migration SQLite, creation du schema), le terminal affiche :

```
standalone | Login with username: admin  password: <mot_de_passe_genere>
```

Le webserver est accessible sur http://localhost:8080.

**[POINT CLE]** Une seule commande `airflow standalone` suffit pour avoir un orchestrateur complet avec base de donnees, scheduler et interface web. Aucun Docker, aucun fichier YAML de configuration. C'est le mode le plus rapide pour demarrer.

---

## Etape 2 -- Decouverte de l'UI

> Duree estimee : 5 minutes

**[AGENT]** L'UI d'Airflow est son argument massue. C'est la raison pour laquelle des equipes entierement choisissent Airflow plutot qu'une alternative plus legere. Allons la decouvrir.

**[COMMANDE]** Ouvrir le navigateur :

```
http://localhost:8080
```

Se connecter avec les identifiants affiches dans le terminal (`admin` / mot de passe genere).

**[AGENT]** Voici les elements cles de l'interface. Guidons l'utilisateur a travers chaque section :

### 2.1 -- Liste des DAGs (page d'accueil)

**[RESULTAT ATTENDU]** Trois DAGs apparaissent dans la liste :

| DAG ID                | Schedule   | Tags                |
|-----------------------|-----------|---------------------|
| `web_article_scraper` | `@daily`   | poc, web, scraping  |
| `youtube_metadata`    | `@weekly`  | poc, youtube, metadata |
| `email_imap_reader`   | `@daily`   | poc, email, imap    |

**[AGENT]** Chaque DAG affiche son statut (actif/pause), son dernier run, le schedule, le proprietaire, et les tags. Les tags permettent de filtrer rapidement -- utile quand on a des dizaines de DAGs.

### 2.2 -- Activer/desactiver un DAG

**[AGENT]** Par defaut, les DAGs sont en pause (toggle OFF). Il faut les activer pour que le scheduler les execute automatiquement. On peut aussi les trigger manuellement, ce qu'on va faire dans la suite.

**[COMMANDE]** Cliquer sur le toggle a gauche du DAG `web_article_scraper` pour l'activer (ON).

### 2.3 -- Vues disponibles (cliquer sur un DAG)

**[AGENT]** Cliquer sur le nom d'un DAG ouvre ses vues detaillees :

- **Grid** : timeline des runs, avec chaque task en ligne et chaque run en colonne. Ideal pour voir l'historique et reperer les echecs recurrents.
- **Graph** : visualisation du graphe de dependances entre tasks. On voit le pipeline complet d'un coup d'oeil.
- **Code** : le code source du DAG, directement dans l'UI. Pas besoin de SSH pour verifier ce qui tourne.
- **Gantt** : diagramme de Gantt des executions. Permet d'identifier les bottlenecks.

**[POINT CLE]** L'UI d'Airflow est notee 5/5 dans notre evaluation. C'est la plus complete de toutes les solutions testees : Grid, Graph, Gantt, logs en temps reel, code inline, administration des variables -- tout est integre sans configuration supplementaire.

---

## Etape 3 -- Premier DAG : scraping d'article web

> Duree estimee : 5-7 minutes

**[AGENT]** Commencons par le DAG `web_article_scraper`. Il scrape un article Wikipedia sur l'ETL, extrait le contenu principal, le convertit en Markdown, et le sauvegarde localement. C'est un pipeline en 4 etapes lineaires -- parfait pour comprendre comment Airflow chaine les tasks.

**[COMMANDE]** Dans l'UI, naviguer vers le DAG `web_article_scraper` et cliquer sur le bouton "Trigger DAG" (icone play en haut a droite).

Ou en ligne de commande :

```bash
airflow dags test web_article_scraper 2026-01-01
```

**[AGENT]** Pendant que ca tourne, expliquons le code. Ouvrons `dags/dag_web_article.py`. Airflow 2.x introduit la **TaskFlow API** avec le decorateur `@task` :

```python
@task()
def fetch_page(url: str = DEFAULT_URL) -> dict:
    """Telecharge le contenu HTML d'une page web."""
    response = requests.get(url, headers={...}, timeout=30)
    return {"url": url, "html": response.text, ...}

@task()
def extract_article(page_data: dict) -> dict:
    """Extrait le contenu principal avec BeautifulSoup."""
    ...

@task()
def convert_to_markdown(article: dict) -> dict:
    """Convertit le HTML en Markdown."""
    ...

@task()
def save_markdown(md_data: dict) -> str:
    """Sauvegarde en fichier .md local."""
    ...

# Le pipeline se lit comme du Python standard :
page = fetch_page()
article = extract_article(page)
md_data = convert_to_markdown(article)
save_markdown(md_data)
```

**[AGENT]** Plusieurs choses a noter :

1. **Le decorateur `@task()`** transforme une fonction Python en task Airflow. Pas de `PythonOperator` verbose a l'ancienne.
2. **Le passage de donnees est implicite** via **XCom** (cross-communication). Quand `fetch_page()` retourne un dict, Airflow le serialise automatiquement en JSON et le rend disponible pour la task suivante.
3. **Le code est du Python standard** -- `requests`, `BeautifulSoup`, `markdownify`. Pas de SDK proprietaire a apprendre.

**[RESULTAT ATTENDU]** Apres execution (~10-15 secondes) :

- Dans l'UI : toutes les tasks passent en vert (success) dans la vue Grid ou Graph.
- Un fichier Markdown apparait dans `/tmp/airflow_output/articles/`.
- Les logs de chaque task sont accessibles en cliquant dessus dans l'UI.

**[COMMANDE]** Verifier le resultat :

```bash
ls -la /tmp/airflow_output/articles/
cat /tmp/airflow_output/articles/*.md | head -20
```

**[POINT CLE]** La TaskFlow API rend le code Airflow aussi lisible que du Python classique. Le pipeline `fetch -> extract -> convert -> save` se lit naturellement. Et chaque etape est observable individuellement dans l'UI avec ses logs, sa duree, ses retries.

---

## Etape 4 -- DAG YouTube

> Duree estimee : 5 minutes

**[AGENT]** Passons au deuxieme DAG : `youtube_metadata`. Il utilise `yt-dlp` pour extraire les metadonnees d'une video YouTube sans la telecharger. Aucune cle API requise -- c'est une des forces de yt-dlp.

**[COMMANDE]** Trigger le DAG dans l'UI ou via CLI :

```bash
airflow dags test youtube_metadata 2026-01-01
```

**[AGENT]** Ce DAG est plus simple : deux tasks seulement.

- `extract_metadata` : utilise `yt-dlp` en mode extraction pure (pas de telechargement). Recupere le titre, la description, l'uploader, le nombre de vues, la duree, les tags, les thumbnails.
- `save_metadata` : serialise le tout en JSON structure.

```python
@task()
def extract_metadata(video_url: str = DEFAULT_VIDEO_URL) -> dict:
    ydl_opts = {"quiet": True, "skip_download": True}
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(video_url, download=False)
    return {
        "title": info.get("title"),
        "view_count": info.get("view_count"),
        "duration_seconds": info.get("duration"),
        ...
    }
```

**[RESULTAT ATTENDU]** Apres execution :

- Les tasks passent en vert dans l'UI.
- Un fichier JSON apparait dans `/tmp/airflow_output/youtube/`.
- Les logs affichent le titre de la video, sa duree et le nombre de vues.

**[COMMANDE]** Verifier le resultat :

```bash
cat /tmp/airflow_output/youtube/*.json | python3 -m json.tool | head -30
```

**[AGENT]** Dans l'UI, cliquer sur la task `extract_metadata` dans la vue Graph, puis onglet **Logs**. On y voit les `print()` du code -- les lignes "Video : ...", "Duree : ...", "Vues : ...". Et dans **Task Instance Details**, on voit la duree d'execution, le nombre de retries, les XCom values.

**[POINT CLE]** Airflow n'est pas limite aux bases de donnees ou au cloud. Avec 80+ providers officiels et la possibilite d'appeler n'importe quel code Python, il orchestre tout ce qu'on veut : APIs, scraping, CLI tools comme yt-dlp, bases de donnees, services cloud.

---

## Etape 5 -- DAG email (optionnel)

> Duree estimee : 3-5 minutes (selon disponibilite des credentials)

**[AGENT]** Le troisieme DAG `email_imap_reader` se connecte a une boite mail via IMAP, recupere les 10 derniers emails (sujet, expediteur, date) et les sauvegarde en JSON. Ce DAG illustre deux concepts importants : la gestion des secrets et les **Variables Airflow**.

### Si les credentials IMAP sont disponibles

**[COMMANDE]** Configurer les variables via l'UI (Admin > Variables) ou via les variables d'environnement :

```bash
export AIRFLOW_VAR_IMAP_HOST="imap.gmail.com"
export AIRFLOW_VAR_IMAP_USER="votre.email@gmail.com"
export AIRFLOW_VAR_IMAP_PASS="votre_mot_de_passe_application"
```

Puis relancer Airflow (les variables d'environnement doivent etre definies avant le demarrage) et trigger le DAG :

```bash
airflow dags test email_imap_reader 2026-01-01
```

**[RESULTAT ATTENDU]** Un fichier JSON dans `/tmp/airflow_output/emails/` contenant les 10 derniers emails avec sujet, expediteur et date.

### Si les credentials ne sont pas disponibles

**[AGENT]** Pas de souci, expliquons le code sans executer. Le point important ici est le systeme de **Variables Airflow** :

```python
from airflow.models import Variable

host = Variable.get("IMAP_HOST")
user = Variable.get("IMAP_USER")
password = Variable.get("IMAP_PASS")
```

**[AGENT]** Airflow propose deux mecanismes pour les secrets :

1. **Variables** (Admin > Variables dans l'UI) : stockage cle-valeur, parfait pour les configurations. Airflow les resout automatiquement depuis les variables d'environnement prefixees `AIRFLOW_VAR_`.
2. **Connections** (Admin > Connections) : pour les identifiants structurés (host, login, password, port, schema). Ideal pour les bases de donnees et APIs.

Les deux sont administrables via l'UI web sans toucher au code.

**[POINT CLE]** Airflow separe la logique (le code du DAG) de la configuration (Variables et Connections). Les secrets ne sont jamais hardcodes dans le code -- ils sont geres via l'UI ou les variables d'environnement. C'est une bonne pratique que la plateforme encourage par design.

---

## Etape 6 -- Scheduling et notifications

> Duree estimee : 5 minutes

**[AGENT]** Maintenant que nos DAGs tournent, parlons de ce qui fait la force d'un orchestrateur : le scheduling automatise et les notifications en cas de probleme.

### 6.1 -- Scheduling

**[AGENT]** Chaque DAG definit son propre schedule. Airflow supporte plusieurs syntaxes :

| Syntaxe          | Signification                          |
|-----------------|----------------------------------------|
| `@daily`         | Tous les jours a minuit                |
| `@weekly`        | Toutes les semaines (dimanche minuit)  |
| `@hourly`        | Toutes les heures                      |
| `0 6 * * *`      | Tous les jours a 6h du matin          |
| `30 8 * * 1-5`   | Lundi-vendredi a 8h30                  |
| `timedelta(minutes=90)` | Toutes les 90 minutes           |
| `None`           | Trigger manuel uniquement              |

Dans notre POC, les choix de scheduling sont raisonnes :

```python
# web_article_scraper : @daily -- un scrape par jour suffit
# youtube_metadata    : @weekly -- les metadonnees changent peu
# email_imap_reader   : toutes les 6h ("0 */6 * * *")
```

**[AGENT]** Airflow 2.2+ supporte aussi les **Timetables personnalises** (par exemple : executer uniquement les jours ouvrables) et les **Dataset-triggered DAGs** (Airflow 2.4+) ou un DAG se declenche automatiquement quand un autre DAG produit des donnees.

### 6.2 -- Notifications

**[AGENT]** Airflow offre deux niveaux de notification :

**Niveau 1 -- Emails natifs** (dans `default_args`) :

```python
default_args = {
    "email": ["admin@example.com"],
    "email_on_failure": True,
    "email_on_retry": False,
}
```

La configuration SMTP se fait via les variables d'environnement :

```bash
AIRFLOW__SMTP__SMTP_HOST=smtp.gmail.com
AIRFLOW__SMTP__SMTP_PORT=587
AIRFLOW__SMTP__SMTP_STARTTLS=True
AIRFLOW__SMTP__SMTP_USER=votre.email@gmail.com
AIRFLOW__SMTP__SMTP_PASSWORD=mot_de_passe_app
AIRFLOW__SMTP__SMTP_MAIL_FROM=votre.email@gmail.com
```

**Niveau 2 -- Callbacks personnalises** (pour Slack, Discord, webhooks...) :

```python
def on_failure_callback(context):
    task_instance = context["task_instance"]
    dag_id = context["dag"].dag_id
    exception = context.get("exception", "Inconnue")
    # Envoyer un message Slack, Discord, webhook...
    # requests.post("https://hooks.slack.com/...", json={...})
```

Les callbacks recoivent un `context` riche avec le DAG, la task, l'exception, la date d'execution, et meme un lien direct vers les logs.

**[POINT CLE]** Airflow gere les notifications de facon native et extensible. Les emails sont integres sans code, et les callbacks permettent d'envoyer des alertes vers n'importe quel canal. Le SLA monitoring est aussi integre pour detecter les retards.

---

## Etape 7 -- Monitoring avance

> Duree estimee : 5-7 minutes

**[AGENT]** L'UI d'Airflow est notee 5/5 dans notre evaluation comparee. Faisons un tour des fonctionnalites avancees de monitoring.

### 7.1 -- Grid view

**[COMMANDE]** Dans l'UI, naviguer vers un DAG et cliquer sur l'onglet **Grid**.

**[RESULTAT ATTENDU]** Un tableau avec les tasks en lignes et les DAG runs en colonnes. Chaque cellule est coloree selon le statut (vert = success, rouge = failed, jaune = running, gris = no status).

**[AGENT]** La Grid view est le tableau de bord quotidien. D'un coup d'oeil, on repere :
- Les tasks qui echouent de maniere recurrente (colonne de rouges).
- Les runs en cours (cellules jaunes).
- L'historique complet des executions.

### 7.2 -- Gantt chart

**[COMMANDE]** Cliquer sur un DAG run specifique, puis sur l'onglet **Gantt**.

**[RESULTAT ATTENDU]** Un diagramme de Gantt montrant la duree de chaque task et leur chevauchement eventuel.

**[AGENT]** Le Gantt est indispensable pour identifier les bottlenecks. Si une task prend 90% du temps total, c'est elle qu'il faut optimiser. Et si des tasks pourraient tourner en parallele mais ne le font pas, on voit immediatement le temps perdu.

### 7.3 -- Logs en temps reel

**[COMMANDE]** Cliquer sur une task dans la Grid ou Graph view, puis sur **Logs**.

**[RESULTAT ATTENDU]** Les logs complets de la task, avec horodatage. Pour les tasks en cours, les logs se rafraichissent automatiquement.

**[AGENT]** Chaque `print()` dans le code du DAG apparait ici. Airflow capture aussi stdout et stderr. Plus besoin de SSH sur le serveur pour debugger -- tout est dans l'UI.

### 7.4 -- CLI pour le debug

**[AGENT]** Airflow fournit une CLI puissante pour le debug sans passer par le scheduler :

**[COMMANDE]** Tester un DAG complet sans le scheduler :

```bash
airflow dags test web_article_scraper 2026-01-01
```

**[COMMANDE]** Tester une task individuelle :

```bash
airflow tasks test web_article_scraper fetch_page 2026-01-01
```

**[COMMANDE]** Lister tous les DAGs detectes :

```bash
airflow dags list
```

**[RESULTAT ATTENDU]** `airflow dags test` execute le DAG entier dans le terminal et affiche les logs directement. `airflow tasks test` fait de meme pour une seule task. Ces commandes ne creent pas d'entree dans la base de donnees -- c'est purement du debug local.

### 7.5 -- Pools et parallelisme

**[AGENT]** En mode standalone (SQLite), Airflow execute les tasks sequentiellement (1 worker). En production avec PostgreSQL, on peut configurer le parallelisme et les **pools** :

- **Pools** (Admin > Pools dans l'UI) : limitent le nombre de tasks concurrentes pour une ressource donnee. Exemple : un pool "scraping" limite a 2 slots pour ne pas surcharger les sites web.
- **Priority weight** : chaque task a un poids de priorite. Le scheduler execute d'abord les tasks les plus prioritaires quand les slots sont limites.

**[POINT CLE]** Airflow offre une observabilite complete et native : Grid, Graph, Gantt, logs temps reel, code inline, CLI de debug. C'est ce qui le distingue des solutions plus legeres ou des simples cron jobs.

---

## Conclusion

> Duree estimee : 2-3 minutes

**[AGENT]** Recapitulons ce qu'on a vu en 40 minutes :

### Forces d'Airflow

| Force | Detail |
|-------|--------|
| **Maturite** | Projet Apache depuis 2016, 14 000+ contributeurs, documentation exhaustive |
| **UI de monitoring** | Best-in-class : Grid, Graph, Gantt, logs temps reel, admin des variables -- note 5/5 |
| **Ecosysteme** | 80+ providers officiels (AWS, GCP, databases, APIs...) |
| **TaskFlow API** | Code Python propre et idiomatique avec `@task` et XCom implicite |
| **Scheduling avance** | Cron, timedelta, timetables personnalises, dataset-triggered |
| **Notifications** | Email natif + callbacks flexibles (Slack, Discord, webhooks) |
| **CLI** | `airflow dags test`, `airflow tasks test` pour le debug local |

### Limites a connaitre

| Limite | Impact |
|--------|--------|
| **Consommation memoire** | ~400-600 Mo en standalone -- lourd pour un petit VPS |
| **Installation** | ~80 dependances, contraintes de versions strictes |
| **Complexite conceptuelle** | XCom, Connections, Providers, Pools -- courbe d'apprentissage non negligeable |
| **Latence scheduler** | Scan des DAGs toutes les ~30s par defaut |
| **SQLite en standalone** | Pas de parallelisme des tasks (1 worker) |

### Pour qui ?

**[AGENT]** Airflow est le bon choix si :

- L'**UI de monitoring** et la **fiabilite du scheduling** sont prioritaires.
- Le VPS dispose d'**au moins 2 Go de RAM**.
- On prevoit de faire croitre le nombre de pipelines au fil du temps.
- On veut beneficier d'un **ecosysteme mature** avec une communaute active.

Pour un usage plus leger (quelques DAGs simples, monitoring minimal acceptable), une solution comme Prefect ou un simple cron + Python pourrait etre plus adaptee.

**Score global : 16/20** -- puissant, complet, mais surdimensionne pour un POC personnel sur petit VPS.

**[POINT CLE]** Airflow, c'est la Rolls-Royce de l'orchestration : fiable, complet, magnifiquement instrumente. La question n'est pas "est-ce que c'est bien ?", c'est "est-ce que j'ai besoin de tout ca ?". Si la reponse est oui, aucune alternative ne fait mieux.
