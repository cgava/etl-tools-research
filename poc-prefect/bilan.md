# Bilan du POC Prefect

## Grille d'evaluation

### Facilite d'installation : 5/5

Installation triviale via pip (`pip install prefect`). Aucune dependance externe
(pas de base de donnees, pas de broker de messages). Le serveur local demarre en une
commande (`prefect server start`). La base SQLite embarquee suffit pour un usage
personnel. Sur un VPS Ubuntu, l'ensemble est operationnel en moins de 5 minutes.

### Expressivite du code : 5/5

Les decorateurs `@flow` et `@task` sont extremement intuitifs. Le code reste du
Python standard, lisible par quiconque connait le langage. Les parametres comme
`retries`, `retry_delay_seconds`, `log_prints` se configurent directement dans le
decorateur. La gestion d'erreur est naturelle (try/except Python classique). Les
hooks `on_failure` permettent de brancher des notifications sans modifier la logique
metier. Le systeme de deployments via `.to_deployment()` et `serve()` est elegant
et entierement "config as code".

### Qualite de l'UI de monitoring : 4/5

L'UI web (port 4200) est moderne, reactive et fonctionnelle. Elle affiche
clairement les flow runs, les task runs, les logs, les etats et les durees. La
vue timeline est utile pour le debug. Les filtres par tag et par deployment sont
pratiques. Point faible : l'UI n'offre pas de vue "dashboard" personnalisable
(graphiques de tendance, metriques custom). Pour un usage personnel, c'est
largement suffisant.

### Notifications : 4/5

Le hook `on_failure` fonctionne bien et permet de brancher n'importe quel canal
(webhook, email, SMS). Prefect Cloud offre des automations natives, mais le
serveur open source (self-hosted) necessite de coder les notifications soi-meme
via les hooks. C'est simple a faire (une dizaine de lignes) mais ce n'est pas
du "clic-clic" dans l'UI. Le mecanisme est flexible et extensible.

### Ressources consommees

- **RAM serveur** : ~200-300 Mo au repos (serveur Prefect + SQLite)
- **RAM worker** : ~80-120 Mo par worker Python en attente
- **CPU** : negligeable au repos, pics brefs lors de l'execution des flows
- **Disque** : ~100 Mo pour l'installation, base SQLite de quelques Mo
- **Verdict ressources** : compatible avec un VPS 1 Go RAM (2 Go recommande pour
  le confort). Empreinte tres raisonnable pour un orchestrateur complet.

## Points forts

- **Zero infrastructure externe** : pas de Redis, pas de PostgreSQL, pas de
  RabbitMQ. SQLite suffit pour un usage personnel.
- **Python pur** : pas de YAML/DSL proprietaire. Le code est le code, testable
  et versionnable comme n'importe quel projet Python.
- **Decorateurs intuitifs** : `@flow`, `@task` avec retry, logging, caching.
  La courbe d'apprentissage est quasi nulle pour un developpeur Python.
- **UI incluse** : dashboard web integre, pas d'installation separee.
- **Scheduling natif** : cron schedules, interval schedules, rrule schedules.
- **Observabilite** : logs structures, etats des runs, durees, artefacts.
- **Deployment flexible** : `serve()` pour du simple, work pools pour du
  scale-out si necessaire plus tard.
- **Communaute active** : documentation de qualite, mises a jour frequentes.

## Points faibles

- **Notifications self-hosted** : pas d'interface graphique pour configurer
  les notifications sur le serveur open source (il faut coder les hooks).
- **Pas de dashboard custom** : l'UI ne permet pas de creer des vues
  personnalisees avec des graphiques de tendance.
- **Overhead memoire** : 200-300 Mo pour le serveur, c'est correct mais pas
  negligeable sur un petit VPS.
- **Complexite cachee** : pour des cas avances (sub-flows imbriques, resultats
  passes entre tasks concurrentes), le modele d'execution peut surprendre.
- **Migration Prefect 1 -> 2 -> 3** : l'ecosysteme a connu des ruptures de
  compatibilite. La documentation mentionne parfois des patterns obsoletes.

## Verdict

**Adapte pour l'usage cible.** Prefect est le meilleur choix pour un orchestrateur
ETL personnel sur VPS. L'installation est triviale, le code est expressif et
maintenable, l'UI de monitoring est suffisante, et les ressources consommees sont
raisonnables. Le seul point a surveiller est la consommation memoire sur un VPS
1 Go (le serveur + 1-2 workers tiennent, mais c'est serr). Sur un VPS 2 Go, c'est
tres confortable.

La philosophie "Python-first" de Prefect est un avantage majeur par rapport aux
alternatives (Airflow avec son DAG YAML/Python hybride, Luigi avec son modele
de classes verbose). Le code reste simple, testable, et versionnable.

**Recommandation** : adopter Prefect pour le projet ETL personnel. Commencer avec
`serve()` pour le scheduling, migrer vers des work pools si les besoins evoluent.
