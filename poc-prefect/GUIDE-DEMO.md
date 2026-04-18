# Guide de Demo Interactif -- Prefect

**Duree totale estimee : 25-35 minutes**

---

## Introduction

Prefect est un orchestrateur de workflows Python moderne, concu pour simplifier la creation, le monitoring et la planification de pipelines de donnees. Contrairement a Airflow qui impose un modele de DAG rigide et une infrastructure lourde, Prefect adopte une philosophie "Python-first" : votre code reste du Python standard, enrichi par de simples decorateurs. C'est l'outil ideal pour un ETL personnel sur VPS -- zero infrastructure externe, interface web incluse, et une prise en main en quelques minutes.

---

## Pre-requis

Avant de lancer la demo, verifiez que l'environnement dispose de :

- **Python 3.10+** installe et accessible via `python3`
- **pip** a jour
- **Acces reseau** (pour les flows de scraping web et YouTube)
- **Un terminal** (ou deux : un pour le serveur, un pour les commandes)
- **Un navigateur web** (pour acceder a l'UI Prefect sur le port 4200)
- *(Optionnel)* Credentials IMAP pour le flow email (Gmail avec mot de passe d'application)

**[COMMANDE]** Verification rapide :

```bash
python3 --version
pip --version
```

**[RESULTAT ATTENDU]** Python 3.10+ et pip fonctionnel.

---

## Etape 1 -- Installation en live

**Duree estimee : 3-5 minutes**

**[AGENT]** On va installer Prefect et ses dependances en temps reel. Vous allez voir, c'est l'un des gros avantages de Prefect : pas de PostgreSQL a configurer, pas de Redis, pas de broker de messages. Un simple `pip install` et c'est parti.

**[COMMANDE]** Creer l'environnement et installer les dependances :

```bash
cd poc-prefect
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**[RESULTAT ATTENDU]** L'installation se termine sans erreur. Le package `prefect` (version 3.x) est installe avec `requests`, `beautifulsoup4`, `yt-dlp` et `html2text`.

**[AGENT]** Vous avez vu ? Moins d'une minute pour installer un orchestrateur complet. Avec Airflow, on en serait encore a configurer la base de donnees. Prefect embarque une base SQLite par defaut -- zero configuration.

**[POINT CLE]** Prefect s'installe en une commande pip, sans aucune dependance d'infrastructure. C'est un avantage decisif pour un usage personnel ou une petite equipe.

---

## Etape 2 -- Lancement du serveur

**Duree estimee : 2-3 minutes**

**[AGENT]** Maintenant, on va demarrer le serveur Prefect. Il fournit une API REST et une interface web de monitoring. Tout est inclus, rien a installer en plus.

**[COMMANDE]** Dans un premier terminal :

```bash
source .venv/bin/activate
prefect server start
```

**[RESULTAT ATTENDU]** Le serveur demarre et affiche quelque chose comme :

```
 ___ ___ ___ ___ ___ ___ _____
| _ \ _ \ __| __| __/ __|_   _|
|  _/   / _|| _|| _| (__  | |
|_| |_|_\___|_| |___\___| |_|

Configure Prefect to communicate with the server with:

    prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api

Check out the dashboard at http://127.0.0.1:4200
```

**[COMMANDE]** Dans un second terminal, configurer l'API :

```bash
cd poc-prefect
source .venv/bin/activate
prefect config set PREFECT_API_URL="http://127.0.0.1:4200/api"
```

**[AGENT]** Ouvrez http://localhost:4200 dans votre navigateur. Vous voyez le dashboard Prefect : c'est l'interface ou vous allez retrouver tous vos flow runs, les logs, les etats, les durees d'execution. Pour l'instant c'est vide -- on va le remplir tout de suite.

**[POINT CLE]** L'UI est incluse dans le package open source. Pas de licence payante pour le monitoring de base. L'interface est moderne, reactive, et donne une vision claire de l'etat de vos pipelines.

---

## Etape 3 -- Premier flux : scrape d'article web

**Duree estimee : 3-5 minutes**

**[AGENT]** On commence par le flow le plus simple : scraper un article web et le convertir en Markdown. C'est un cas d'usage typique pour un ETL personnel -- capturer du contenu pour le traiter plus tard.

**[COMMANDE]** Lancer le flow :

```bash
python flows/flow_web_article.py
```

**[RESULTAT ATTENDU]** La console affiche les logs Prefect avec l'execution des tasks successives, puis :

```
Article sauvegarde : /chemin/vers/poc-prefect/output/extract_transform_load_YYYYMMDD_HHMMSS.md
```

Un fichier Markdown apparait dans le dossier `output/`.

**[AGENT]** Regardons le code ensemble -- c'est la ou Prefect brille vraiment. Ouvrez `flows/flow_web_article.py`. Vous voyez ces decorateurs ?

```python
@task(retries=2, retry_delay_seconds=5, name="fetch-webpage")
def fetch_webpage(url: str) -> str:
    # ... du Python tout a fait standard
```

```python
@flow(name="web-article-scraper", log_prints=True)
def scrape_web_article(url: str = "...") -> str:
    html = fetch_webpage(url)
    article = extract_article_content(html, url)
    markdown = convert_to_markdown(article)
    filepath = save_markdown(markdown, article["title"])
    return filepath
```

C'est tout. `@task` transforme une fonction en tache observable avec retry automatique. `@flow` definit le pipeline. Le reste, c'est du Python que n'importe quel developpeur peut lire et maintenir. Pas de YAML, pas de DSL proprietaire.

**[AGENT]** Maintenant, retournez dans l'UI Prefect (http://localhost:4200). Vous voyez le flow run qui vient de s'executer ? Cliquez dessus : vous avez le detail de chaque task, les logs, la duree, l'etat. Ca vous parle ?

**[COMMANDE]** On peut aussi tester avec une autre URL :

```bash
python flows/flow_web_article.py --url "https://en.wikipedia.org/wiki/Python_(programming_language)"
```

**[RESULTAT ATTENDU]** Un second fichier Markdown est cree dans `output/`. Dans l'UI, un deuxieme flow run apparait.

**[POINT CLE]** Le code reste du Python standard. Les `retries=2` avec `retry_delay_seconds=5` sur `fetch_webpage` signifient que si le site ne repond pas, Prefect reessaie automatiquement 2 fois avec 5 secondes d'attente. En production, ca fait la difference entre un pipeline fragile et un pipeline resilient.

---

## Etape 4 -- Flux YouTube

**Duree estimee : 3-5 minutes**

**[AGENT]** Deuxieme flow : extraire les metadonnees d'une video YouTube. Ce qui est interessant ici, c'est qu'on utilise `yt-dlp` -- aucune cle API requise. On recupere le titre, la description, le nombre de vues, les tags, la duree... tout ca en JSON structure.

**[COMMANDE]** Lancer le flow YouTube :

```bash
python flows/flow_youtube.py
```

**[RESULTAT ATTENDU]** La console affiche :

```
Metadonnees sauvegardees : /chemin/vers/poc-prefect/output/youtube_dQw4w9WgXcQ_YYYYMMDD_HHMMSS.json
  Titre : Rick Astley - Never Gonna Give You Up (Official Music Video)
  Duree : 212s
  Vues  : 1600000000+
```

**[AGENT]** Regardons le fichier JSON genere :

**[COMMANDE]**

```bash
cat output/youtube_*.json | python3 -m json.tool | head -20
```

**[RESULTAT ATTENDU]** Un JSON structure avec les champs `title`, `description`, `uploader`, `view_count`, `tags`, `duration_seconds`, etc.

**[AGENT]** Vous voyez la structure du flow dans `flows/flow_youtube.py` : deux tasks seulement -- `extract_youtube_metadata` et `save_youtube_json`. C'est granulaire mais pas sur-decoupe. Chaque task est observable individuellement dans l'UI. Si l'extraction echoue (probleme reseau, video privee), le retry se declenche automatiquement grace a `retries=1`.

**[COMMANDE]** Testons avec une autre video :

```bash
python flows/flow_youtube.py --url "https://www.youtube.com/watch?v=9bZkp7q19f0"
```

**[RESULTAT ATTENDU]** Les metadonnees de "Gangnam Style" sont extraites et sauvegardees.

**[AGENT]** Retournez dans l'UI. Vous avez maintenant plusieurs flow runs de deux types differents. Vous voyez comme c'est simple de suivre l'etat de chaque pipeline ? Les tags, les durees, les logs -- tout est la.

**[POINT CLE]** Chaque flow est un script Python autonome, executable en CLI. Pas besoin du serveur Prefect pour l'executer -- le serveur ne sert qu'au monitoring et au scheduling. C'est une architecture non-intrusive : votre code fonctionne avec ou sans Prefect.

---

## Etape 5 -- Flux email (optionnel)

**Duree estimee : 3-5 minutes (si credentials disponibles)**

**[AGENT]** Ce troisieme flow se connecte a une boite mail via IMAP et recupere les derniers emails en JSON. C'est un cas d'usage courant pour un ETL personnel : surveiller ses emails, extraire des donnees de newsletters, archiver des messages importants.

**[AGENT]** Ce flow necessite des credentials IMAP. Si vous utilisez Gmail, il vous faut un "mot de passe d'application" (pas votre mot de passe habituel). Avez-vous des credentials IMAP a disposition pour tester en live ?

### Si les credentials sont disponibles :

**[COMMANDE]**

```bash
export IMAP_HOST=imap.gmail.com
export IMAP_USER=votre@email.com
export IMAP_PASS=votre_mot_de_passe_app

python flows/flow_email.py --count 5
```

**[RESULTAT ATTENDU]**

```
Emails sauvegardes : /chemin/vers/poc-prefect/output/emails_YYYYMMDD_HHMMSS.json
  Nombre : 5
  Dernier : Sujet du dernier email
```

### Si les credentials ne sont pas disponibles :

**[AGENT]** Pas de souci, regardons le code ensemble. Le flow `fetch_recent_emails` dans `flows/flow_email.py` montre un pattern important :

```python
@flow(name="email-fetcher", log_prints=True)
def fetch_recent_emails(count: int = 10, folder: str = "INBOX") -> str:
    host = os.environ.get("IMAP_HOST")
    user = os.environ.get("IMAP_USER")
    password = os.environ.get("IMAP_PASS")

    if not all([host, user, password]):
        missing = [v for v in ("IMAP_HOST", "IMAP_USER", "IMAP_PASS")
                   if not os.environ.get(v)]
        raise ValueError(f"Variables d'environnement manquantes : {', '.join(missing)}")

    conn = connect_imap(host, user, password)
    try:
        emails = fetch_emails(conn, folder, count)
    finally:
        close_imap(conn)
    # ...
```

Les credentials sont lus depuis les variables d'environnement -- jamais en dur dans le code. Le `try/finally` garantit la fermeture propre de la connexion IMAP, meme en cas d'erreur. Et le task `connect_imap` a `retries=1` au cas ou le serveur IMAP serait temporairement indisponible.

**[POINT CLE]** Prefect ne gere pas les secrets a votre place (contrairement a Prefect Cloud payant), mais la gestion par variables d'environnement reste simple et compatible avec les bonnes pratiques (systemd, Docker, .env).

---

## Etape 6 -- Scheduling et notifications

**Duree estimee : 5-7 minutes**

### 6a -- Scheduling (cron)

**[AGENT]** Jusqu'ici, on a lance les flows manuellement. En production, on veut qu'ils s'executent automatiquement -- toutes les heures, tous les jours, tous les lundis. Prefect gere ca via les "deployments".

**[AGENT]** Regardons `config/scheduling.py`. Ce script definit trois deployments planifies :

```python
# Scrape d'article web -- tous les jours a 8h
web_deployment = scrape_web_article.to_deployment(
    name="web-article-daily",
    cron="0 8 * * *",
    parameters={"url": "https://en.wikipedia.org/wiki/Extract,_transform,_load"},
    tags=["web", "scraping", "daily"],
)

# Verification emails -- toutes les heures
email_deployment = fetch_recent_emails.to_deployment(
    name="email-check-hourly",
    cron="0 * * * *",
    parameters={"count": 5, "folder": "INBOX"},
    tags=["email", "imap", "hourly"],
)

# YouTube -- tous les lundis a 9h
youtube_deployment = extract_youtube_video.to_deployment(
    name="youtube-weekly",
    cron="0 9 * * 1",
    parameters={"url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
    tags=["youtube", "metadata", "weekly"],
)
```

C'est du "config as code". Pas de clic-clic dans une interface, pas de fichier YAML separe. Tout est dans le Python, versionnable avec git.

**[COMMANDE]** Pour activer les schedules (le serveur Prefect doit tourner) :

```bash
python config/scheduling.py
```

**[RESULTAT ATTENDU]** Le script affiche les deployments crees et reste en ecoute (mode `serve()`) :

```
Demarrage du worker avec les deployments suivants :
  - web-article-daily    : tous les jours a 8h00
  - email-check-hourly   : toutes les heures
  - youtube-weekly       : tous les lundis a 9h00

Ctrl+C pour arreter.
```

**[AGENT]** Dans l'UI Prefect, allez dans l'onglet "Deployments". Vous voyez les trois deployments avec leurs schedules cron. Vous pouvez aussi declencher un run manuellement depuis l'UI -- pratique pour tester sans attendre le prochain cron.

**[AGENT]** Pour la demo, on ne va pas laisser tourner le worker. Faites Ctrl+C pour l'arreter. En production, on utiliserait un service systemd (le README contient les fichiers de configuration prets a l'emploi).

### 6b -- Notifications d'echec

**[AGENT]** Quand un flow echoue en production, on veut etre prevenu. Prefect permet ca via les hooks `on_failure`. Regardons `config/notification_webhook.py` :

```python
def on_flow_failure(flow, flow_run, state):
    error_msg = str(state.message) if state.message else "Erreur inconnue"
    flow_name = flow.name
    send_webhook_notification(flow_name, error_msg)
    send_email_notification(flow_name, error_msg)

@flow(
    name="demo-with-notification",
    on_failure=[on_flow_failure],
    log_prints=True,
)
def demo_flow_with_notification(should_fail: bool = False):
    if should_fail:
        raise RuntimeError("Erreur volontaire pour tester les notifications")
    return "OK"
```

Le hook `on_failure` est un simple callback Python. Vous pouvez y brancher n'importe quoi : webhook Slack/Discord, email SMTP, notification ntfy, SMS via Twilio... C'est flexible et ca ne necessite que quelques lignes de code.

**[COMMANDE]** Testons un echec volontaire :

```bash
python config/notification_webhook.py --fail
```

**[RESULTAT ATTENDU]** Le flow echoue, le hook `on_flow_failure` se declenche, et affiche :

```
Mode echec : True
Demarrage du flow de demo...
[notification] NOTIFICATION_WEBHOOK_URL non defini, notification ignoree
[notification] Configuration SMTP incomplete, notification ignoree
```

(Sans les variables d'environnement configurees, les notifications sont simplement ignorees -- pas d'erreur en cascade.)

**[AGENT]** Dans l'UI, vous voyez le flow run en etat "Failed" avec l'erreur dans les logs. En production, avec un webhook configure, vous recevriez une notification Slack ou Discord instantanement.

**[POINT CLE]** Le serveur open source de Prefect ne propose pas de configuration de notifications "clic-clic" dans l'UI (c'est reserve a Prefect Cloud). Mais le mecanisme de hooks est simple, flexible, et une dizaine de lignes suffisent pour couvrir la plupart des besoins.

---

## Etape 7 -- Monitoring : tour de l'UI

**Duree estimee : 3-5 minutes**

**[AGENT]** On a maintenant plusieurs flow runs dans l'historique. Faisons le tour de l'UI Prefect pour voir ce qu'elle offre en termes de monitoring.

**[COMMANDE]** Ouvrir http://localhost:4200 dans le navigateur.

### Points a montrer dans l'UI :

**[AGENT]** Voici ce qu'il faut observer dans l'interface :

1. **Vue "Flow Runs"** -- La page principale liste tous les runs. Vous voyez les etats (Completed en vert, Failed en rouge), les durees, les timestamps. Cliquez sur un run pour voir le detail.

2. **Detail d'un flow run** -- En cliquant sur un run, vous accedez aux task runs individuels. Chaque task montre son etat, sa duree, et ses logs. C'est la vue de debug : si quelque chose casse, vous identifiez immediatement quelle task a echoue et pourquoi.

3. **Logs** -- Les logs sont structures et horodates. Tout ce que vos tasks loguent via `get_run_logger()` ou `print()` (avec `log_prints=True`) est capture et affiche ici.

4. **Vue timeline** -- La timeline montre l'enchainement temporel des tasks. Utile pour identifier les goulots d'etranglement : quelle task prend le plus de temps ?

5. **Filtres par tags** -- Utilisez les tags ("web", "youtube", "email") pour filtrer les runs. Pratique quand on a beaucoup de flows differents.

6. **Deployments** -- L'onglet Deployments montre les schedules configures, les prochaines executions prevues, et permet de declencher un run manuel.

**[AGENT]** Vous voyez comme c'est simple ? Pas besoin de configurer Grafana ou un ELK stack. L'UI est incluse, elle couvre les besoins essentiels de monitoring. Le seul manque : pas de dashboards personnalisables avec des graphiques de tendance. Pour un usage personnel, c'est largement suffisant. Pour une equipe, on pourrait completer avec Prefect Cloud (payant) ou exporter les metriques.

**[POINT CLE]** L'UI Prefect est un monitoring "batteries included" : flow runs, task runs, logs, timeline, filtres, deployments. Tout est la, sans configuration supplementaire.

---

## Conclusion

**Duree estimee : 2-3 minutes**

**[AGENT]** Recapitulons ce qu'on a vu aujourd'hui.

### Forces de Prefect

- **Installation triviale** : `pip install prefect`, pas de base de donnees externe, serveur en une commande. Operationnel en 5 minutes.
- **Code Python pur** : `@flow` et `@task`, c'est tout. Pas de YAML, pas de DSL proprietaire. Votre code reste lisible, testable, versionnable.
- **Retry automatique** : `retries=2, retry_delay_seconds=5` dans le decorateur. La resilience en une ligne.
- **UI de monitoring incluse** : dashboard web complet sans installation separee.
- **Scheduling natif** : cron, interval, rrule -- tout en Python, "config as code".
- **Empreinte legere** : ~300 Mo de RAM au repos. Compatible avec un VPS 1 Go (2 Go recommande).

### Limites a connaitre

- **Notifications** : sur le serveur open source, il faut coder les hooks soi-meme (pas d'interface graphique pour les configurer).
- **Pas de dashboard custom** : l'UI ne permet pas de creer des graphiques de tendance personnalises.
- **Memoire** : 200-300 Mo pour le serveur, ca se sent sur un petit VPS 1 Go.
- **Complexite avancee** : les sub-flows imbriques et le passage de resultats entre tasks concurrentes peuvent surprendre.

### Pour qui c'est fait ?

- Developpeurs Python qui veulent orchestrer des pipelines de donnees sans infrastructure lourde.
- Usage personnel ou petite equipe (1-5 personnes).
- VPS ou serveur personnel avec des ressources limitees.
- Tout projet ou le code doit rester simple, lisible, et maintenable.

### Prochaines etapes possibles

1. **Deployer en production** : configurer les services systemd (modeles fournis dans le README).
2. **Ajouter des flows** : chaque nouveau pipeline est un simple script Python avec `@flow` et `@task`.
3. **Configurer les notifications** : brancher un webhook Slack, Discord ou ntfy pour les alertes d'echec.
4. **Explorer Prefect Cloud** : si les besoins evoluent (equipe, RBAC, automations avancees), la version cloud est une extension naturelle.
5. **Comparer avec les alternatives** : le bilan du POC (`bilan.md`) detaille la comparaison avec Airflow et Luigi.

**[AGENT]** Des questions ? Quelque chose que vous aimeriez approfondir ou tester en live ?
