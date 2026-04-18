# Guide de demo interactif -- Dagster ETL Personnel

## Introduction

Dagster est un orchestrateur de donnees moderne construit autour d'un paradigme unique : les **Software-Defined Assets**. Contrairement aux orchestrateurs traditionnels qui raisonnent en "taches a executer", Dagster raisonne en "artefacts a produire". Chaque sortie de votre pipeline (un fichier Markdown, un JSON de metadonnees, un export d'emails) est un **asset** declare dans le code, avec son lineage, son historique et ses metadonnees -- le tout visible dans une UI web soignee.

Ce POC montre comment Dagster orchestre l'ingestion de trois sources de donnees personnelles (articles web, videos YouTube, emails) sur un simple VPS.

---

## Pre-requis

Avant de demarrer la demo, verifiez que l'environnement dispose de :

- **Python 3.10+** installe et accessible via `python3`
- **pip** fonctionnel
- **Un terminal** avec acces au repertoire du POC
- **Un navigateur web** pour acceder a l'UI Dagster (port 3000)
- **Connexion internet** (necessaire pour scraper des articles et interroger YouTube)
- **(Optionnel)** Credentials IMAP pour la demo de l'asset email

---

## Etape 1 -- Installation en live

> Duree estimee : 3-5 minutes

**[AGENT]**
On commence par l'installation. L'un des avantages de Dagster, c'est qu'il n'a besoin d'aucune infrastructure externe : pas de base de donnees PostgreSQL, pas de broker Redis. Tout fonctionne avec une base SQLite locale. On va creer un environnement virtuel Python et installer les dependances.

**[COMMANDE]**
```bash
cd poc-dagster
python3 -m venv .venv
source .venv/bin/activate
```

**[RESULTAT ATTENDU]**
Le prompt du terminal affiche `(.venv)` en prefixe, confirmant que l'environnement virtuel est actif.

**[COMMANDE]**
```bash
pip install -r requirements.txt
```

**[RESULTAT ATTENDU]**
pip installe les dependances suivantes : `dagster`, `dagster-webserver`, `requests`, `beautifulsoup4`, `yt-dlp`, `html2text`. L'installation se termine par `Successfully installed ...` avec la liste des paquets. Comptez environ 30 secondes a 2 minutes selon la connexion.

**[AGENT]**
Notez que les dependances sont legeres. Le coeur de Dagster (`dagster` + `dagster-webserver`) plus quelques librairies Python standard pour le scraping. Pas de stack Java, pas de conteneur Docker. C'est un point fort pour un deploiement sur un VPS personnel avec des ressources limitees.

**[POINT CLE]**
Dagster s'installe en une seule commande pip et fonctionne sans infrastructure externe. C'est l'un des orchestrateurs les plus simples a mettre en place.

---

## Etape 2 -- Lancement de l'UI (dagster dev)

> Duree estimee : 2-3 minutes

**[AGENT]**
On va maintenant lancer Dagster en mode developpement. La commande `dagster dev` demarre simultanement le webserver (l'UI) et le daemon (qui execute les schedules et sensors). En production, ces deux processus sont separes, mais pour une demo ou un usage personnel, `dagster dev` suffit.

**[COMMANDE]**
```bash
dagster dev -f definitions.py
```

**[RESULTAT ATTENDU]**
Le terminal affiche des logs de demarrage, puis indique que l'interface est accessible. Les lignes importantes sont :
```
Serving dagster-webserver on http://127.0.0.1:3000 ...
```

**[AGENT]**
Ouvrez votre navigateur sur `http://localhost:3000`. Vous arrivez sur l'interface Dagster. Faisons un tour rapide :

1. **Asset Graph** (menu "Assets" > "View global asset lineage") : c'est la vue centrale. Vous voyez les trois assets du POC (`web_article_asset`, `youtube_metadata_asset`, `email_fetch_asset`) representes en noeuds. Aucun n'est encore materialise -- ils apparaissent en gris.

2. **Runs** (menu "Runs") : l'historique de toutes les executions. Vide pour l'instant.

3. **Schedules** (menu "Automation" > "Schedules") : les trois schedules configures (`daily_ingestion_schedule`, `web_article_schedule`, `email_schedule`) avec leurs cron et leur statut (desactives par defaut).

4. **Sensors** (menu "Automation" > "Sensors") : le `on_failure_sensor` qui surveille les echecs de runs.

**[POINT CLE]**
L'UI Dagster est consideree comme la meilleure interface de monitoring parmi les orchestrateurs open source. Elle permet de visualiser, declencher et debugger les pipelines sans toucher a la ligne de commande.

---

## Etape 3 -- Premier asset : article web

> Duree estimee : 3-5 minutes

**[AGENT]**
Materialisons notre premier asset. Dans le vocabulaire Dagster, "materialiser" signifie executer le code qui produit l'artefact de sortie. Ici, on va scraper un article Wikipedia sur l'ETL et le sauvegarder en Markdown.

Regardons d'abord le code de l'asset. Ouvrez `assets/web_article.py` :

```python
class WebArticleConfig(Config):
    url: str = "https://en.wikipedia.org/wiki/Extract,_transform,_load"
    output_dir: str = "output/articles"

@asset(
    group_name="ingestion",
    description="Scrape un article web et le sauvegarde en fichier Markdown local.",
    metadata={"category": "web", "format": "markdown"},
)
def web_article_asset(context: AssetExecutionContext, config: WebArticleConfig) -> dict:
    ...
```

Trois elements cles a observer :

- **`@asset`** : le decorateur qui transforme une fonction Python en asset Dagster. C'est le coeur du paradigme Software-Defined Assets.
- **`Config`** : la configuration est un objet Pydantic type-safe. Les valeurs par defaut permettent une execution sans parametrage, mais tout est surchargeable depuis l'UI.
- **`metadata`** : les metadonnees enrichissent l'asset dans l'UI (categorie, format de sortie). Elles sont consultables dans le panneau de detail de l'asset.

**[AGENT]**
Materialisons l'asset depuis l'UI. Dans le navigateur :

1. Allez dans **Assets**
2. Cliquez sur **`web_article_asset`**
3. Cliquez sur le bouton **"Materialize"** en haut a droite

Ou bien, en ligne de commande (dans un autre terminal, avec le venv active) :

**[COMMANDE]**
```bash
dagster asset materialize --select web_article_asset -f definitions.py
```

**[RESULTAT ATTENDU]**
- Dans l'UI : le run apparait dans la section "Runs", avec un statut qui passe de "Starting" a "Success" (barre verte).
- Dans les logs du run : on voit les messages `Scraping de l'article : https://en.wikipedia.org/wiki/Extract,_transform,_load` puis `Article sauvegarde : output/articles/YYYYMMDD_HHMMSS_Extract__transform__load_..._.md`.
- Sur le disque : un fichier Markdown est cree dans `output/articles/`.

**[COMMANDE]**
```bash
ls -la output/articles/
```

**[RESULTAT ATTENDU]**
Un fichier `.md` apparait avec un timestamp dans le nom. Sa taille est de plusieurs dizaines de Ko (article Wikipedia complet converti en Markdown).

**[COMMANDE]**
```bash
head -10 output/articles/*.md
```

**[RESULTAT ATTENDU]**
Les 10 premieres lignes montrent le titre de l'article, l'URL source, la date de capture, puis le debut du contenu en Markdown.

**[AGENT]**
Retournez dans l'UI et observez l'asset `web_article_asset`. Son statut est maintenant "Materialized" (en vert). Cliquez dessus pour voir le panneau de detail : vous y trouvez les metadonnees, l'heure de la derniere materialisation, et les logs complets du run.

**[POINT CLE]**
Un asset Dagster, c'est du Python standard avec un decorateur. Le systeme de Config base sur Pydantic offre du typage, de la validation et de l'auto-documentation. Tout est visible et declenchable depuis l'UI.

---

## Etape 4 -- Asset YouTube

> Duree estimee : 3-5 minutes

**[AGENT]**
Passons au deuxieme asset : la recuperation de metadonnees YouTube. Cet asset utilise `yt-dlp` pour extraire les informations d'une video (titre, description, nombre de vues, miniature, tags) sans la telecharger. Le resultat est sauvegarde en JSON.

Regardons le code dans `assets/youtube.py` :

```python
class YouTubeConfig(Config):
    video_url: str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
    output_dir: str = "output/youtube"

@asset(
    group_name="ingestion",
    description="Recupere les metadonnees d'une video YouTube ...",
    metadata={"category": "video", "format": "json"},
)
def youtube_metadata_asset(context: AssetExecutionContext, config: YouTubeConfig) -> dict:
    ...
```

La structure est identique a l'asset web : meme decorateur `@asset`, meme pattern `Config`, meme groupe `"ingestion"`. Cette coherence de design est un choix delibere de Dagster : tous les assets suivent le meme contrat.

**[AGENT]**
Materialisons l'asset YouTube. Depuis l'UI :

1. Allez dans **Assets**
2. Cliquez sur **`youtube_metadata_asset`**
3. Cliquez sur **"Materialize"**

Ou en ligne de commande :

**[COMMANDE]**
```bash
dagster asset materialize --select youtube_metadata_asset -f definitions.py
```

**[RESULTAT ATTENDU]**
- Le run passe en "Success" dans l'UI.
- Dans les logs : `Recuperation des metadonnees YouTube : https://www.youtube.com/watch?v=dQw4w9WgXcQ` suivi des informations de la video.
- Un fichier JSON est cree dans `output/youtube/`.

**[COMMANDE]**
```bash
cat output/youtube/*.json | python3 -m json.tool | head -20
```

**[RESULTAT ATTENDU]**
Le JSON affiche les metadonnees structurees : `video_id`, `title`, `description`, `uploader`, `duration_seconds`, `view_count`, `like_count`, `thumbnail`, `tags`, etc. Le champ `fetched_at` indique l'horodatage de la recuperation.

**[AGENT]**
Maintenant, retournez dans l'UI et allez dans **Assets** > **"View global asset lineage"**. Vous voyez les deux assets materialises en vert. Dans ce POC, les assets sont independants (pas de dependance entre eux), mais Dagster permet de declarer des dependances avec `deps=[autre_asset]`. Le graphe de lineage afficherait alors les fleches de dependance, et materialiser un asset en aval declencherait automatiquement ses dependances si elles sont perimees.

**[POINT CLE]**
Le lineage est le coeur de la proposition de valeur de Dagster. Meme avec des assets independants, l'UI offre une vue d'ensemble claire de tout le pipeline. Avec des dependances, le graphe devient un outil puissant pour comprendre et debugger les flux de donnees.

---

## Etape 5 -- Asset email (optionnel)

> Duree estimee : 2-3 minutes (explication seule) / 5 minutes (avec execution)

**[AGENT]**
Le troisieme asset recupere les derniers emails via IMAP. C'est un bon exemple d'asset qui necessite des credentials externes. Regardons le code dans `assets/email_fetch.py` :

```python
class EmailFetchConfig(Config):
    max_emails: int = 10
    output_dir: str = "output/emails"
    mailbox: str = "INBOX"

@asset(
    group_name="ingestion",
    description="Connexion IMAP a une boite mail, recupere les N derniers emails ...",
    metadata={"category": "email", "format": "json"},
)
def email_fetch_asset(context: AssetExecutionContext, config: EmailFetchConfig) -> dict:
    ...
```

L'asset lit ses credentials depuis les variables d'environnement (`IMAP_HOST`, `IMAP_USER`, `IMAP_PASS`). C'est une bonne pratique : les secrets ne sont jamais dans le code.

**Si les credentials IMAP sont disponibles :**

**[COMMANDE]**
```bash
export IMAP_HOST="imap.gmail.com"
export IMAP_USER="votre.email@gmail.com"
export IMAP_PASS="votre_mot_de_passe_application"
dagster asset materialize --select email_fetch_asset -f definitions.py
```

**[RESULTAT ATTENDU]**
- Connexion IMAP reussie.
- Recuperation des 10 derniers emails (sujet, expediteur, date).
- Fichier JSON sauvegarde dans `output/emails/`.

**Si les credentials ne sont pas disponibles :**

**[AGENT]**
Pas de souci, l'asset est concu pour echouer proprement avec un message explicite : `"Variables d'environnement manquantes. Definissez IMAP_HOST, IMAP_USER et IMAP_PASS."` C'est le pattern recommande par Dagster : une validation explicite en debut d'asset plutot qu'un crash obscur plus tard dans l'execution.

On peut noter que le code utilise `imaplib` de la bibliotheque standard Python -- pas de dependance supplementaire. La configuration (`max_emails`, `mailbox`) est surchargeable depuis l'UI, ce qui permet par exemple de changer de dossier IMAP ou d'ajuster le nombre d'emails recuperes sans modifier le code.

**[POINT CLE]**
Les credentials sont gerees via des variables d'environnement, ce qui est une bonne pratique. Dagster offre aussi un systeme de "Resources" pour centraliser la gestion des secrets, mais pour un usage personnel, les variables d'environnement suffisent.

---

## Etape 6 -- Scheduling et sensors

> Duree estimee : 3-4 minutes

**[AGENT]**
Passons a l'automatisation. Dagster propose deux mecanismes : les **schedules** (declenchement periodique) et les **sensors** (declenchement conditionnel). Voyons comment ils sont configures dans ce POC.

Ouvrez `definitions.py` et observez la section scheduling :

```python
# Ingestion complete quotidienne a 6h du matin
daily_ingestion_schedule = ScheduleDefinition(
    job=ingestion_job,
    cron_schedule="0 6 * * *",
    name="daily_ingestion_schedule",
)

# Scraping web toutes les 4 heures
web_article_schedule = ScheduleDefinition(
    job=web_article_job,
    cron_schedule="0 */4 * * *",
    name="web_article_schedule",
)

# Emails toutes les heures
email_schedule = ScheduleDefinition(
    job=email_job,
    cron_schedule="0 * * * *",
    name="email_schedule",
)
```

Trois schedules sont definis :
- **`daily_ingestion_schedule`** : materialise tous les assets a 6h du matin.
- **`web_article_schedule`** : scrape des articles toutes les 4 heures.
- **`email_schedule`** : recupere les emails toutes les heures.

**[AGENT]**
Dans l'UI, allez dans **Automation** > **Schedules**. Vous voyez les trois schedules avec leur expression cron et leur statut. Ils sont desactives par defaut. Pour en activer un, il suffit de cliquer sur le toggle "Running" -- pas besoin de redemarrer Dagster.

Maintenant, regardons le sensor dans `config/notifications.py` :

```python
@run_failure_sensor(
    name="on_failure_sensor",
    description="Detecte les echecs de run et envoie une notification.",
)
def on_failure_sensor(context: RunFailureSensorContext):
    ...
```

Ce sensor est declenche automatiquement a chaque echec de run. Il :
1. Sauvegarde les details de l'echec dans `output/failures/` (toujours).
2. Envoie un webhook si `NOTIFY_WEBHOOK_URL` est defini (optionnel, compatible Slack, Discord, ntfy).

**[AGENT]**
Dans l'UI, allez dans **Automation** > **Sensors**. Le `on_failure_sensor` est visible avec son statut. Comme les schedules, il peut etre active/desactive depuis l'UI.

Le fichier `config/schedules_example.py` contient des exemples supplementaires : scheduling avec timezone (`Europe/Paris`), passage de parametres via `RunConfig`, et differentes expressions cron.

**[POINT CLE]**
Les schedules et sensors de Dagster sont declaratifs, visibles et controlables depuis l'UI. Pas besoin de crontab systeme, pas de fichier de configuration externe. Tout est dans le code Python et pilotable en temps reel.

---

## Etape 7 -- Monitoring et lineage

> Duree estimee : 3-5 minutes

**[AGENT]**
Maintenant que nous avons materialise des assets, faisons un tour complet de l'UI pour apprecier les capacites de monitoring de Dagster.

### 7.1 -- Graphe d'assets

**[AGENT]**
Allez dans **Assets** > **"View global asset lineage"**. Le graphe montre tous les assets du POC. Les assets materialises sont en vert, les non-materialises en gris. Chaque noeud affiche le nom de l'asset, son groupe (`ingestion`), et l'heure de la derniere materialisation.

Si des dependances existaient entre les assets (par exemple, un asset de synthese qui depend de `web_article_asset` et `youtube_metadata_asset`), le graphe afficherait les arcs de dependance. Dagster sait alors quels assets sont "stale" (perimes) et propose de les re-materialiser en cascade.

### 7.2 -- Detail d'un asset

**[AGENT]**
Cliquez sur `web_article_asset`. Le panneau de detail affiche :

- **Definition** : description, groupe, metadonnees (`category: web`, `format: markdown`).
- **Materializations** : historique de toutes les materialisations avec timestamp, duree, et statut.
- **Events** : chaque evenement du run (logs info, warning, error).

### 7.3 -- Historique des runs

**[AGENT]**
Allez dans **Runs**. Vous voyez la liste de tous les runs executes, avec :

- **Statut** : barre coloree (vert = succes, rouge = echec, jaune = en cours).
- **Job** : quel job a ete execute.
- **Duree** : temps d'execution.
- **Timeline** : representation visuelle des etapes du run.

Cliquez sur un run pour voir ses logs detailles. Les logs Dagster sont structures : vous pouvez filtrer par niveau (INFO, WARNING, ERROR), par etape, ou chercher du texte.

### 7.4 -- Logs structures

**[COMMANDE]**
```bash
ls -la output/
```

**[RESULTAT ATTENDU]**
Les dossiers de sortie crees par les assets : `articles/`, `youtube/`, et eventuellement `emails/` et `failures/`. Chaque execution cree un fichier horodate, ce qui permet de conserver l'historique complet des ingestions.

**[AGENT]**
Dagster maintient aussi son propre historique dans sa base SQLite (dans `DAGSTER_HOME` ou le repertoire courant). L'UI exploite cette base pour afficher les graphiques de timeline, les statistiques de succes/echec, et le statut de fraicheur des assets.

**[POINT CLE]**
L'observabilite est native dans Dagster : lineage graphique, logs structures, historique des materialisations. Pas besoin d'outils externes (Grafana, ELK) pour un usage personnel. L'UI suffit pour comprendre ce qui s'est passe, quand, et pourquoi.

---

## Conclusion

> Duree estimee : 2-3 minutes

**[AGENT]**

### Forces de Dagster

- **UI exceptionnelle** : la meilleure interface de monitoring parmi les orchestrateurs open source. Le graphe d'assets, les logs structures, l'historique des runs -- tout est la, pret a l'emploi.
- **Paradigme Software-Defined Assets** : penser en "artefacts a produire" plutot qu'en "taches a executer" est naturel pour un ETL. Chaque sortie est tracee, versionnee, re-materialisable.
- **Testabilite** : les assets sont des fonctions Python standards, testables unitairement avec `pytest`. Dagster fournit `build_asset_context()` pour simuler le contexte d'execution.
- **Configuration type-safe** : le systeme `Config` base sur Pydantic valide les parametres avant execution et les rend editables depuis l'UI.
- **Zero infrastructure** : fonctionne avec SQLite en local, une seule commande pour demarrer.

### Limites

- **Courbe d'apprentissage** : l'ecosysteme Dagster est riche (assets, resources, IO managers, sensors, partitions...). Pour des cas simples, certains concepts peuvent sembler sur-dimensionnes.
- **Empreinte memoire** : environ 200-300 Mo au repos (webserver + daemon), ce qui est superieur a des alternatives comme Prefect (~150 Mo).
- **Notifications manuelles** : pas de plugin de notification pre-integre en open source. Il faut coder les webhooks/emails dans les sensors.
- **Deux processus en production** : `dagster-webserver` et `dagster-daemon` doivent tourner en parallele pour que les schedules et sensors fonctionnent. `dagster dev` combine les deux mais n'est pas recommande pour la production.

### Pour qui ?

Dagster est le bon choix si votre pipeline ETL va grandir : dependances entre assets, besoin d'observabilite poussee, schemas de donnees a suivre. Si le besoin reste a 3-5 flux basiques sans dependances, un orchestrateur plus simple comme Prefect sera plus rapide a prendre en main.

**Score du POC : 34/40** -- Un orchestrateur mature, puissant et bien outille, avec une courbe d'apprentissage comme seul veritable frein.

---

*Duree totale estimee de la demo : 20-30 minutes*
