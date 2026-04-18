# Bilan comparatif des POC ETL : Prefect vs Dagster vs Airflow

## 1. Grille comparative

| Critere                        | Prefect       | Dagster       | Airflow       |
|--------------------------------|---------------|---------------|---------------|
| **Facilite d'installation**    | 5/5 - pip + 1 commande, zero dependance externe | 4/5 - pip simple, mais `DAGSTER_HOME` et daemon a gerer | 3/5 - ~80 dependances, contraintes de versions, init longue |
| **Expressivite du code**       | 5/5 - decorateurs `@flow`/`@task` intuitifs, Python pur | 5/5 - modele assets expressif, config Pydantic type-safe | 4/5 - TaskFlow API propre, mais XCom impose des contraintes de serialisation |
| **UI de monitoring**           | 4/5 - claire et fonctionnelle, pas de dashboard custom | 5/5 - lineage graphique, materialisation en un clic, la plus soignee | 5/5 - la plus complete (Grid, Graph, Gantt), reference historique |
| **Notifications d'erreur**     | 4/5 - hooks `on_failure` flexibles, mais codage manuel | 3.5/5 - sensors idiomatiques, aucun plugin natif en open source | 4/5 - email natif + callbacks, SLA monitoring integre |
| **Ressources (RAM/CPU)**       | 4/5 - ~200-300 Mo serveur + ~100 Mo worker, viable sur 1 Go | 3.5/5 - ~200-300 Mo (webserver+daemon), 2 Go recommandes | 2.5/5 - ~400-600 Mo standalone, au moins 2 Go necessaires |
| **Ecosysteme de connecteurs**  | 3.5/5 - collections de tasks en croissance, moins vaste qu'Airflow | 3.5/5 - integrations disponibles mais ecosysteme plus jeune | 5/5 - 80+ providers officiels, ecosysteme le plus riche |
| **Courbe d'apprentissage**     | 5/5 - quasi nulle pour un developpeur Python | 3.5/5 - concepts riches (assets, resources, IO managers) a assimiler | 3/5 - XCom, connections, providers, pools : beaucoup de notions |
| **Communaute / documentation** | 4/5 - active, docs de qualite, mais historique v1/v2/v3 brouille parfois | 4/5 - documentation dense et complete, communaute en croissance | 5/5 - projet Apache mature (depuis 2016), communaute massive |
| **Adapte usage personnel VPS** | 5/5 - concu pour fonctionner leger, SQLite suffit | 4/5 - adapte avec 2 Go, modele assets pertinent pour ETL | 3/5 - surdimensionne pour usage individuel, gourmand en memoire |
| **Total**                      | **39.5/45**   | **36/45**     | **34.5/45**   |

## 2. Analyse par cas d'usage

### Usage minimaliste (3-5 flux simples, VPS 1 Go)

**Recommandation : Prefect**

Prefect est le seul orchestrateur du panel a fonctionner confortablement sur 1 Go de RAM. Le serveur + un worker tiennent dans cette enveloppe (observe a ~300-400 Mo total lors du POC). L'installation se fait en 5 minutes, et les decorateurs `@flow`/`@task` permettent de transformer un script Python existant en flux orchestre en ajoutant deux lignes. Pas de concept supplementaire a apprendre au-dela de Python standard.

Dagster est theoriquement viable sur 1 Go mais le confort d'utilisation de l'UI sera degrade. Airflow est exclu : ses 400-600 Mo de RAM ne laissent pas de marge pour les flux eux-memes et les autres services du VPS.

### Usage intermediaire (10-20 flux, VPS 2 Go, besoin monitoring)

**Recommandation : Dagster ou Prefect selon la priorite**

- **Priorite monitoring/lineage** : Dagster. Son UI avec graphe de lineage des assets, historique de materialisation et inspection des metadonnees est un atout majeur pour suivre 10-20 flux et leurs interdependances. Le modele "Software-Defined Assets" structure naturellement un ETL multi-sources. Sur 2 Go de RAM, le webserver + daemon fonctionnent correctement.

- **Priorite simplicite/rapidite** : Prefect. Avec 2 Go de RAM, Prefect est tres a l'aise et permet d'ajouter des flux rapidement sans overhead conceptuel. L'UI, bien que moins riche que Dagster, couvre les besoins de monitoring standard (etats des runs, logs, durees).

Airflow est viable sur 2 Go mais reste surdimensionne pour un usage individuel. Sa consommation memoire laisse peu de marge, et sa complexite conceptuelle n'apporte pas de valeur proportionnelle a l'echelle personnelle.

### Usage avance (flux complexes avec dependances, lineage data)

**Recommandation : Dagster**

Pour des flux complexes avec des dependances inter-assets et un besoin de lineage, Dagster excelle. Son modele de materialisation d'assets avec graphe de dependances et historique est exactement concu pour ce cas. Le systeme de configuration type-safe (Pydantic) et les IO managers permettent de gerer proprement les schemas de donnees et les transformations complexes.

Airflow reste une alternative solide si l'ecosysteme de connecteurs est un facteur critique (80+ providers officiels contre un ecosysteme plus jeune chez Dagster). A cette echelle, un VPS 4 Go ou un petit serveur dedie est recommande quel que soit l'outil.

## 3. Recommandation argumentee

### Recommandation principale : Prefect

**Justification** : pour un orchestrateur ETL personnel sur VPS, Prefect offre le meilleur equilibre entre puissance et simplicite. Les observations du POC le confirment sur trois axes :

1. **Friction minimale** : installation en 5 minutes, zero dependance externe, code Python standard. C'est le seul outil ou le temps entre "je veux un flux" et "il tourne en production" se compte en minutes, pas en heures.

2. **Empreinte raisonnable** : ~300-400 Mo total au repos, viable sur un VPS 1 Go et confortable sur 2 Go. Ni Dagster ni Airflow ne tiennent aussi bien sur des configurations modestes.

3. **Maintenabilite a long terme** : le code des flux est du Python pur sans abstractions proprietaires lourdes. Si Prefect disparait demain, les fonctions restent utilisables avec un simple cron. Cette reversibilite est un avantage important pour un projet personnel.

### Dans quels cas choisir Dagster

- Le projet grandit au-dela de 10-15 flux avec des dependances croisees entre sources de donnees.
- Le lineage des donnees (d'ou vient quoi, quand a-t-il ete materialise) devient un besoin central.
- On dispose d'au moins 2 Go de RAM et on est pret a investir du temps dans l'apprentissage du modele assets/resources.
- L'UI de monitoring est une priorite (Dagster a la meilleure UI observee dans ce POC).

### Dans quels cas choisir Airflow

- On a besoin de connecteurs specifiques (AWS, GCP, bases de donnees exotiques) couverts par les 80+ providers officiels.
- La fiabilite du scheduling est critique et le VPS dispose d'au moins 2 Go de RAM dedies a Airflow.
- On travaille deja dans un contexte professionnel qui utilise Airflow (competences transferables).
- On prefere un projet Apache mature avec une communaute massive et une perennite quasi garantie.

### Points de vigilance pour Prefect

- **Migration entre versions** : Prefect a connu des ruptures v1 -> v2 -> v3. S'assurer de suivre les releases notes lors des mises a jour majeures.
- **Notifications self-hosted** : les notifications necessitent du code custom (hooks) sur le serveur open source. Ce n'est pas complexe (~10 lignes) mais il n'y a pas d'interface graphique pour les configurer.
- **VPS 1 Go serr** : le POC montre que ca tient, mais sans marge confortable. Si d'autres services tournent sur le meme VPS, prevoir 2 Go.
- **Cas avances** : les sub-flows imbriques et le passage de resultats entre tasks concurrentes peuvent surprendre. Tester ces patterns avant de s'y engager.
- **Pas de lineage natif** : contrairement a Dagster, Prefect n'offre pas de graphe de dependances entre donnees. Si ce besoin emerge, il faudra envisager une migration vers Dagster.
