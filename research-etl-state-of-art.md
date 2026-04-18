# Recherche - Etat de l'art : Moteurs ETL / Orchestrateurs de workflows open source

**Date** : 2026-04-18
**Contexte** : POC Orchestrateur ETL personnel sur VPS Ubuntu
**Contraintes dures** : Open source, backend Python, config as code, UI legere, Ubuntu Linux

---

## 1. Cartographie complete

### 1.1 Candidats identifies

| # | Outil | Licence | Langage backend | Premiere release | Description |
|---|-------|---------|-----------------|------------------|-------------|
| 1 | **Apache Airflow** | Apache 2.0 | Python | 2015 | Orchestrateur de workflows mature, cree par Airbnb. DAGs definis en Python. Standard de l'industrie. |
| 2 | **Prefect** | Apache 2.0 | Python | 2018 | Orchestrateur moderne, successeur spirituel d'Airflow. Flows definis en Python pur avec decorateurs. |
| 3 | **Dagster** | Apache 2.0 | Python | 2019 | Orchestrateur data-aware avec concept de Software-Defined Assets. Typage fort, testing natif. |
| 4 | **Luigi** | Apache 2.0 | Python | 2012 | Orchestrateur simple cree par Spotify. Tasks en classes Python. Minimaliste. |
| 5 | **Mage.ai** | Apache 2.0 | Python | 2022 | Outil ETL moderne avec UI notebook-like. Pipelines en Python/YAML. |
| 6 | **Kestra** | Apache 2.0 | **Java** | 2022 | Orchestrateur event-driven. Config YAML. Plugins extensibles. |
| 7 | **n8n** | Sustainable Use License (Fair Code) | **TypeScript** | 2019 | Automatisation workflow low-code. UI drag-and-drop. |
| 8 | **Temporal** | MIT | **Go** | 2020 | Orchestrateur de workflows distribues. SDKs Python disponibles. |
| 9 | **Hamilton** | BSD 3-Clause | Python | 2022 | Micro-framework de dataflows en Python pur. Tres leger, pas d'UI native. |
| 10 | **Kedro** | Apache 2.0 | Python | 2019 | Framework ML pipeline par McKinsey/QuantumBlack. Config YAML + Python. |
| 11 | **Apache NiFi** | Apache 2.0 | **Java** | 2014 | Outil de data flow visuel. GUI lourde. Tres gourmand en ressources. |
| 12 | **Argo Workflows** | Apache 2.0 | **Go** | 2017 | Orchestrateur Kubernetes-native. Necessite un cluster K8s. |

### 1.2 Elimination sur contraintes dures

| Outil | Elimine ? | Raison |
|-------|-----------|--------|
| **Kestra** | OUI | Backend Java, pas Python. Bien que des scripts Python soient possibles, le coeur est Java/JVM - consommation memoire elevee pour un VPS. |
| **n8n** | OUI | Backend TypeScript. Licence "Fair Code" (pas strictement open source classique). GUI-first / low-code. |
| **Temporal** | OUI | Backend Go. Le SDK Python existe mais le serveur est en Go. Deploiement complexe (multiples services). Surdimensionne pour un usage personnel. |
| **Apache NiFi** | OUI | Backend Java. GUI lourde obligatoire. Tres gourmand (2-4 Go RAM minimum). |
| **Argo Workflows** | OUI | Backend Go. Necessite Kubernetes. Totalement surdimensionne pour un VPS personnel. |

**Candidats retenus pour evaluation** : Airflow, Prefect, Dagster, Luigi, Mage.ai, Hamilton, Kedro

---

## 2. Grille de criteres

| Critere | Poids | Description |
|---------|-------|-------------|
| **Config as code** | Essentiel | Workflows definis en fichiers Python/YAML, pas GUI-only |
| **Notifications d'erreur** | Important | Email, webhook, Slack, ou mecanisme extensible |
| **UI legere** | Important | Interface web de monitoring sans etre une GUI lourde obligatoire |
| **Communaute / maturite** | Important | GitHub stars, nombre de contributeurs, frequence des releases |
| **Deploiement VPS Ubuntu** | Essentiel | Installation simple sur un serveur Ubuntu, sans K8s ni infra complexe |
| **Backend Python** | Essentiel | Coeur du systeme en Python |
| **Ecosysteme connecteurs** | Utile | Connecteurs existants ou facilite d'en creer (scraping, YouTube API, IMAP) |
| **Ressources requises** | Important | RAM et CPU necessaires - contexte VPS personnel (1-4 Go RAM) |

Echelle de notation : 1 (insuffisant) a 5 (excellent)

---

## 3. Evaluation de chaque candidat

### 3.1 Apache Airflow

| Critere | Note | Commentaire |
|---------|------|-------------|
| Config as code | 5/5 | DAGs 100% Python. Fichiers `.py` dans un dossier `dags/`. Pas de GUI requise pour definir des workflows. |
| Notifications d'erreur | 5/5 | Callbacks `on_failure_callback`, emails natifs, integration Slack/PagerDuty/webhooks via operators. |
| UI legere | 4/5 | UI web complete (Flower + webserver). Peut etre desactivee. Bonne pour le monitoring. Peut paraitre lourde mais reste optionnelle. |
| Communaute / maturite | 5/5 | ~38k stars GitHub, 2800+ contributeurs, releases mensuelles. Projet Apache top-level. Enorme communaute. |
| Deploiement VPS Ubuntu | 3/5 | Possible via pip + systemd. Necessite PostgreSQL (ou SQLite pour dev). Celery ou LocalExecutor. Configuration non triviale. |
| Backend Python | 5/5 | 100% Python. |
| Ecosysteme connecteurs | 5/5 | 80+ providers officiels (AWS, GCP, HTTP, SMTP, IMAP, etc.). Facile d'ecrire des PythonOperators custom. |
| Ressources requises | 2/5 | Webserver + scheduler + DB = ~1-2 Go RAM minimum. Lourd pour un VPS personnel. Airflow 2.x a ameliore cela mais reste gourmand. |
| **Total** | **34/40** | |

**Forces** : Standard de l'industrie, ecosysteme immense, tres mature, communaute enorme.
**Faiblesses** : Gourmand en ressources, deploiement complexe pour un usage personnel, courbe d'apprentissage.

### 3.2 Prefect

| Critere | Note | Commentaire |
|---------|------|-------------|
| Config as code | 5/5 | Flows et tasks en Python pur avec decorateurs `@flow` et `@task`. Extremement Pythonic. |
| Notifications d'erreur | 5/5 | Automations natives (email, Slack, webhook, PagerDuty). Blocks de notification configurables. |
| UI legere | 5/5 | Prefect UI (inclus dans le serveur OSS) : dashboard leger, monitoring des runs, logs. Pas obligatoire. |
| Communaute / maturite | 4/5 | ~18k stars GitHub, 200+ contributeurs. Prefect 2.x/3.x bien mature. Bonne documentation. |
| Deploiement VPS Ubuntu | 5/5 | `pip install prefect` + `prefect server start`. SQLite par defaut. Un seul processus. Tres simple. |
| Backend Python | 5/5 | 100% Python. |
| Ecosysteme connecteurs | 4/5 | Collections de connecteurs (prefect-aws, prefect-slack, etc.). Moins fourni qu'Airflow mais tout est faisable en Python pur. |
| Ressources requises | 4/5 | Serveur leger (~300-500 Mo RAM). SQLite par defaut. Agent optionnel. Bien adapte a un VPS. |
| **Total** | **37/40** | |

**Forces** : API Pythonic tres propre, deploiement trivial, leger, UI incluse et bien faite, notifications natives.
**Faiblesses** : Communaute plus petite qu'Airflow, certaines features avancees poussent vers Prefect Cloud (payant).

### 3.3 Dagster

| Critere | Note | Commentaire |
|---------|------|-------------|
| Config as code | 5/5 | Definitions en Python. Concept de Software-Defined Assets. Config YAML pour les resources. |
| Notifications d'erreur | 4/5 | Sensors et hooks pour notifications. Slack, email, PagerDuty via integrations. Moins natif que Prefect. |
| UI legere | 5/5 | Dagit (renomme Dagster UI) : interface web de monitoring bien concue, lineage des assets, logs. |
| Communaute / maturite | 4/5 | ~12k stars GitHub, 450+ contributeurs. Bien finance (Elementl). Releases frequentes. |
| Deploiement VPS Ubuntu | 4/5 | `pip install dagster dagster-webserver`. SQLite par defaut. Un peu plus de services qu'un simple script mais reste raisonnable. |
| Backend Python | 5/5 | 100% Python. |
| Ecosysteme connecteurs | 4/5 | Integrations officielles (dagster-aws, dagster-dbt, etc.). Bon ecosysteme. Custom facile en Python. |
| Ressources requises | 3/5 | Webserver + daemon = ~500 Mo - 1 Go RAM. Plus leger qu'Airflow mais plus lourd que Prefect. |
| **Total** | **34/40** | |

**Forces** : Concepts modernes (assets, lineage), testing natif, bonne UI, bonne documentation.
**Faiblesses** : Courbe d'apprentissage (concepts specifiques comme assets, ops, graphs), un peu plus lourd que Prefect.

### 3.4 Luigi

| Critere | Note | Commentaire |
|---------|------|-------------|
| Config as code | 4/5 | Tasks en classes Python. Config via fichiers `.cfg`. Pas de YAML/decorateurs modernes. |
| Notifications d'erreur | 2/5 | Support email basique. Pas de systeme de notification riche natif. Il faut coder soi-meme. |
| UI legere | 2/5 | UI web minimaliste (visualisation du DAG, statut). Tres basique, pas de logs integres. |
| Communaute / maturite | 3/5 | ~17k stars GitHub, 600+ contributeurs. Mais developpement ralenti. Peu de nouvelles features. |
| Deploiement VPS Ubuntu | 5/5 | `pip install luigi`. Un seul processus. Extremement simple. |
| Backend Python | 5/5 | 100% Python. |
| Ecosysteme connecteurs | 2/5 | Quelques contrib targets (S3, GCS, HDFS). Ecosysteme limite. Custom en Python mais sans structure. |
| Ressources requises | 5/5 | Tres leger (~100-200 Mo RAM). Pas de base de donnees requise. |
| **Total** | **28/40** | |

**Forces** : Extremement simple et leger, deploiement trivial, conceptuellement clair.
**Faiblesses** : Projet en maintenance (peu de nouvelles features), UI et notifications tres basiques, ecosysteme limite, patterns de code vieillissants.

### 3.5 Mage.ai

| Critere | Note | Commentaire |
|---------|------|-------------|
| Config as code | 3/5 | Pipelines en Python/YAML mais l'experience est centree sur la GUI notebook. Config possible en fichiers mais pas le mode premier. |
| Notifications d'erreur | 3/5 | Notifications Slack et email configurables. Moins flexible que Prefect/Airflow. |
| UI legere | 3/5 | UI web type notebook assez riche. Pas une UI legere de monitoring - c'est un IDE integre. |
| Communaute / maturite | 3/5 | ~7k stars GitHub, 100+ contributeurs. Projet plus jeune. |
| Deploiement VPS Ubuntu | 4/5 | `pip install mage-ai` + `mage start`. Simple. Docker recommande. |
| Backend Python | 5/5 | 100% Python. |
| Ecosysteme connecteurs | 3/5 | Connecteurs data (BigQuery, Snowflake, Postgres). Moins oriente automatisation generale. |
| Ressources requises | 3/5 | ~500 Mo - 1 Go RAM. UI riche consomme un peu. |
| **Total** | **27/40** | |

**Forces** : Experience notebook integree, bon pour le data engineering, interface moderne.
**Faiblesses** : GUI-centric (va a l'encontre du "config as code first"), ecosysteme plus limite, communaute plus petite, oriente data pipelines plutot qu'automatisation generale.

### 3.6 Hamilton

| Critere | Note | Commentaire |
|---------|------|-------------|
| Config as code | 5/5 | 100% Python. Fonctions = nodes du DAG. Extremement Pythonic. |
| Notifications d'erreur | 1/5 | Aucun systeme de notification natif. C'est un micro-framework, pas un orchestrateur. |
| UI legere | 1/5 | Pas d'UI native. Hamilton UI est un projet separe, minimal. |
| Communaute / maturite | 2/5 | ~2k stars GitHub, ~50 contributeurs. Niche. |
| Deploiement VPS Ubuntu | 5/5 | `pip install sf-hamilton`. C'est une librairie, pas un service. |
| Backend Python | 5/5 | 100% Python. |
| Ecosysteme connecteurs | 1/5 | Pas de connecteurs. C'est un framework de dataflow, pas d'orchestration. |
| Ressources requises | 5/5 | Negligeable - c'est une librairie Python. |
| **Total** | **25/40** | |

**Forces** : Ultra-leger, tres Pythonic, bon pour la logique de transformation.
**Faiblesses** : Ce n'est PAS un orchestrateur - pas de scheduling, pas de notifications, pas d'UI. Necessiterait d'etre combine avec un scheduler (cron, etc.).

### 3.7 Kedro

| Critere | Note | Commentaire |
|---------|------|-------------|
| Config as code | 5/5 | Pipelines en Python, config en YAML (catalog, parameters). Tres structure. |
| Notifications d'erreur | 1/5 | Pas de systeme de notification natif. C'est un framework de pipeline, pas un orchestrateur. |
| UI legere | 2/5 | Kedro-Viz pour la visualisation du pipeline. Pas de monitoring en temps reel. |
| Communaute / maturite | 3/5 | ~10k stars GitHub, 200+ contributeurs. Bien maintenu par QuantumBlack. |
| Deploiement VPS Ubuntu | 4/5 | `pip install kedro`. Framework, pas de service a deployer. Necessite un scheduler externe. |
| Backend Python | 5/5 | 100% Python. |
| Ecosysteme connecteurs | 3/5 | Data catalog avec connecteurs (CSV, SQL, API, etc.). Oriente data science. |
| Ressources requises | 5/5 | Framework leger. Pas de service persistent. |
| **Total** | **28/40** | |

**Forces** : Tres bien structure, bonnes pratiques de code, bon pour ML pipelines.
**Faiblesses** : Pas un orchestrateur autonome (necessite Airflow/Prefect pour le scheduling), pas de notifications, oriente ML/data science.

---

## 3.8 Tableau recapitulatif

| Critere (poids) | Airflow | Prefect | Dagster | Luigi | Mage.ai | Hamilton | Kedro |
|-----------------|---------|---------|---------|-------|---------|----------|-------|
| Config as code | 5 | 5 | 5 | 4 | 3 | 5 | 5 |
| Notifications | 5 | 5 | 4 | 2 | 3 | 1 | 1 |
| UI legere | 4 | 5 | 5 | 2 | 3 | 1 | 2 |
| Communaute | 5 | 4 | 4 | 3 | 3 | 2 | 3 |
| Deploiement VPS | 3 | 5 | 4 | 5 | 4 | 5 | 4 |
| Backend Python | 5 | 5 | 5 | 5 | 5 | 5 | 5 |
| Connecteurs | 5 | 4 | 4 | 2 | 3 | 1 | 3 |
| Ressources | 2 | 4 | 3 | 5 | 3 | 5 | 5 |
| **TOTAL /40** | **34** | **37** | **34** | **28** | **27** | **25** | **28** |

---

## 4. Shortlist finale : 3 solutions retenues

### Position 1 : Prefect (37/40) -- RECOMMANDE

**Argumentaire** :

Prefect est le meilleur candidat pour un orchestrateur ETL personnel sur VPS Ubuntu. Il combine une API Python elegante avec un deploiement extremement simple.

**Forces** :
- **Deploiement trivial** : `pip install prefect && prefect server start`. SQLite par defaut, un seul processus. Ideal pour un VPS.
- **API Pythonic** : Decorateurs `@flow` et `@task`, pas besoin d'apprendre un DSL ou des concepts abstraits. Ecrire un flow = ecrire une fonction Python.
- **Notifications natives** : Automations configurables (email, Slack, webhook) directement dans le serveur OSS.
- **UI incluse et legere** : Dashboard de monitoring elegant, logs en temps reel, historique des runs. Pas obligatoire pour fonctionner.
- **Ressources raisonnables** : ~300-500 Mo RAM. Compatible avec un VPS 1-2 Go.
- **Scheduling integre** : Cron, interval, ou event-driven. Pas besoin de crontab externe.
- **Pas de dependances lourdes** : Pas besoin de PostgreSQL, Redis, ou Celery pour demarrer.

**Faiblesses** :
- Communaute plus petite qu'Airflow (mais en croissance rapide).
- Certaines features avancees (RBAC, audit logs) sont reservees a Prefect Cloud.
- Moins de providers/connecteurs pre-faits qu'Airflow, mais tout se fait en Python pur.

**Pourquoi retenu** : Le meilleur rapport simplicite/fonctionnalites pour un usage personnel. Deploiement en 5 minutes, maintenance minimale.

---

### Position 2 : Dagster (34/40) -- ALTERNATIVE SOLIDE

**Argumentaire** :

Dagster est l'alternative la plus serieuse a Prefect. Son approche "Software-Defined Assets" est conceptuellement puissante et sa UI est excellente.

**Forces** :
- **Concepts modernes** : Les Software-Defined Assets permettent de modeliser "ce qu'on veut produire" plutot que "les etapes a executer". Puissant pour des pipelines data.
- **UI excellente** : Dagster UI (ex-Dagit) avec lineage des assets, logs structures, re-execution partielle.
- **Testing natif** : Framework de test integre. Chaque op/asset est testable en isolation.
- **Type safety** : IO Managers types, config schemas. Moins de bugs a runtime.
- **Bonne documentation** : Tutorials, guides, reference API bien fournis.

**Faiblesses** :
- Consommation memoire un peu plus elevee (~500 Mo - 1 Go avec webserver + daemon).
- Courbe d'apprentissage : les concepts (assets, ops, graphs, resources, IO managers) demandent du temps.
- Complexite peut etre excessive pour des flows simples (scraping, notification).

**Pourquoi retenu** : Si les flux evoluent vers des pipelines data plus complexes (transformations, lineage), Dagster sera plus adapte que Prefect a terme.

---

### Position 3 : Apache Airflow (34/40) -- OPTION EPROUVEE

**Argumentaire** :

Airflow reste le standard de l'industrie avec le plus grand ecosysteme. Il est retenu malgre sa lourdeur car il repond a tous les criteres fonctionnels.

**Forces** :
- **Ecosysteme inegalable** : 80+ providers officiels. Si un connecteur existe, il existe pour Airflow.
- **Communaute massive** : 38k stars, 2800+ contributeurs. Probleme = solution trouvable en ligne.
- **Maturite** : 10+ ans de production. Stable, fiable, bien documente.
- **Flexibilite** : PythonOperator permet de faire absolument n'importe quoi. BashOperator, HttpOperator, etc.
- **Notifications robustes** : Systeme de callbacks tres mature, integrations multiples.

**Faiblesses** :
- **Gourmand en ressources** : Scheduler + webserver + DB = 1-2 Go RAM minimum. Problematique sur un petit VPS.
- **Complexite de deploiement** : PostgreSQL recommande, configuration de l'executor, variables d'environnement multiples.
- **DAGs verbeux** : Ecrire un DAG Airflow est plus verbeux que Prefect (boilerplate).
- **Architecture monolithique** : Scheduler central = single point of failure sans HA.

**Pourquoi retenu** : Si les autres solutions posent probleme, Airflow est le choix sur et eprouve. Son ecosysteme de providers est un atout majeur pour l'extensibilite future.

---

## Recommandation finale

Pour un **VPS personnel Ubuntu** avec des besoins d'automatisation (scraping, YouTube, email) :

> **Prefect** est le choix recommande. Il offre le meilleur compromis entre simplicite de deploiement, legerte, et fonctionnalites. Un `pip install prefect` et un `prefect server start` suffisent pour demarrer.

La Phase 2 devrait inclure un POC d'installation de Prefect sur le VPS cible avec un flow de test (par exemple, un scraping simple avec notification email en cas d'erreur).

---

## Annexe : Sources et references

- Apache Airflow : https://airflow.apache.org/ | https://github.com/apache/airflow
- Prefect : https://www.prefect.io/ | https://github.com/PrefectHQ/prefect
- Dagster : https://dagster.io/ | https://github.com/dagster-io/dagster
- Luigi : https://github.com/spotify/luigi
- Mage.ai : https://www.mage.ai/ | https://github.com/mage-ai/mage-ai
- Hamilton : https://github.com/DAGWorks-Inc/hamilton
- Kedro : https://kedro.org/ | https://github.com/kedro-org/kedro
- Kestra : https://kestra.io/ | https://github.com/kestra-io/kestra
- n8n : https://n8n.io/ | https://github.com/n8n-io/n8n
- Temporal : https://temporal.io/ | https://github.com/temporalio/temporal
