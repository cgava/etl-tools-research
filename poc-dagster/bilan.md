# Bilan POC Dagster

## Evaluation

### Facilite d'installation : 4/5

Dagster s'installe simplement via pip (`pip install dagster dagster-webserver`). Le setup initial est rapide et ne necessite aucune infrastructure externe (pas de base de donnees, pas de broker de messages). Le seul point de friction est la gestion du `DAGSTER_HOME` pour la persistance des metadonnees entre les sessions. En production, `dagster-daemon` doit tourner en parallele du webserver pour les schedules et sensors, ce qui ajoute un processus supplementaire a gerer.

### Expressivite du code : 5/5

Le modele "Software-Defined Assets" de Dagster est extremement expressif. Chaque asset est une fonction Python decoree avec des metadonnees riches (description, groupe, tags). Le systeme de configuration via Pydantic (`Config`) est elegant et type-safe. Les dependances entre assets sont declaratives (on peut faire `@asset(deps=[autre_asset])`). Le code reste du Python standard, lisible et testable unitairement. Le concept d'asset materialise (vs. executer un job) est particulierement adapte a un ETL ou chaque sortie est un artefact identifie.

### Qualite de l'UI de monitoring : 5/5

L'UI Dagster (Dagit / dagster-webserver) est le point fort majeur. Elle propose :
- Un graphe de lineage des assets avec statut de materialisation
- Des logs structures et filtrables par niveau
- Un historique des runs avec timeline visuelle
- La possibilite de materialiser un asset en un clic
- L'inspection des metadonnees et configurations
- Le monitoring des schedules et sensors en temps reel

C'est l'UI la plus complete et la plus soignee parmi les orchestrateurs open source de cette categorie.

### Notifications : 3.5/5

Dagster offre les `run_failure_sensor` pour reagir aux echecs, ce qui est un pattern propre et idiomatique. Cependant, il n'y a pas de systeme de notification integre "out of the box" (pas de plugin Slack/email natif dans le core). Il faut coder le mecanisme d'envoi (webhook, email SMTP) dans le sensor. C'est flexible mais demande du travail initial. L'edition Cloud de Dagster propose des alertes integrees, mais ce n'est pas disponible en open source.

### Ressources consommees

- **RAM** : ~200-300 Mo au repos (webserver + daemon). Augmente avec le nombre de runs en cours.
- **CPU** : negligeable au repos. Pics lors de l'execution des assets (dependant du contenu des assets).
- **Disque** : la base SQLite de Dagster (`DAGSTER_HOME`) croit avec l'historique des runs. Pour un usage personnel, quelques dizaines de Mo apres des mois d'utilisation.

Adapte a un VPS avec 1 Go de RAM minimum (2 Go recommandes pour un confort d'utilisation de l'UI).

## Points forts

- **Modele d'assets** : le paradigme "Software-Defined Assets" est tres adapte a un ETL personnel. Chaque source de donnees est un asset materialise, avec lineage et historique.
- **UI exceptionnelle** : Dagit est probablement la meilleure UI de monitoring parmi les orchestrateurs open source.
- **Typage et configuration** : le systeme de Config base sur Pydantic est robuste et auto-documente.
- **Testabilite** : les assets sont des fonctions Python testables unitairement. Dagster fournit aussi des utilitaires de test (`build_asset_context`).
- **Observabilite** : logs structures, metadonnees d'assets, lineage graphique.
- **Pas d'infrastructure externe** : fonctionne avec SQLite en local, pas besoin de PostgreSQL ou Redis pour un usage personnel.

## Points faibles

- **Courbe d'apprentissage** : les concepts Dagster (assets, resources, IO managers, sensors, etc.) forment un ecosysteme riche mais plus complexe que des alternatives comme Prefect. La documentation est dense.
- **Empreinte memoire** : plus lourde que Prefect au repos (~200-300 Mo vs ~150 Mo).
- **Deux processus** : en production, il faut gerer `dagster-webserver` ET `dagster-daemon` pour que les schedules et sensors fonctionnent. Avec `dagster dev`, les deux sont combines.
- **Notifications manuelles** : pas de plugin de notification pre-integre en open source. Il faut coder les webhooks/emails dans les sensors.
- **API de configuration verbose** : pour des cas simples, la configuration avec `RunConfig` et `Config` peut sembler over-engineered par rapport a de simples arguments de fonction.

## Verdict

**Adapte pour l'usage cible : OUI, avec reserve.**

Dagster est un excellent choix pour un ETL personnel sur VPS. Son modele d'assets est parfaitement adapte au cas d'usage (ingestion de sources variees avec suivi). L'UI est un atout majeur pour le monitoring. Le cout memoire est acceptable sur un VPS avec 2 Go de RAM.

La reserve concerne la courbe d'apprentissage : Dagster est plus complexe a maitriser que Prefect pour des cas simples. Si le besoin reste a 3-5 flux basiques, Prefect sera plus rapide a mettre en place. Si le projet grandit avec des dependances entre assets, des schemas de donnees a suivre, et un besoin d'observabilite poussee, Dagster devient le meilleur choix.

**Score final : 34/40** (confirme l'evaluation initiale de la recherche)
