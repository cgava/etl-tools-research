# Bilan POC Apache Airflow

## Scores

### Facilite d'installation : 3/5

Le mode `airflow standalone` simplifie enormement le demarrage (une seule commande).
Cependant, l'installation via pip est lourde : Airflow tire ~80 dependances avec des
contraintes de versions strictes. Le fichier de contraintes officiel est indispensable
sinon les conflits de dependances sont frequents. La premiere execution prend du temps
(initialisation SQLite, creation de l'utilisateur admin, migration de schema).

### Expressivite du code : 4/5

La TaskFlow API (decorateur `@task`) d'Airflow 2.x est un progres majeur par rapport
a l'ancien style PythonOperator. Le code ressemble a du Python standard avec un passage
de donnees implicite entre les tasks via XCom. Les DAGs sont du code Python a part
entiere, ce qui permet toute la flexibilite du langage (boucles, conditions, imports).
Petit bemol : la serialisation XCom impose des contraintes sur les types de donnees
(JSON serializable), et le debug local est moins intuitif qu'un script Python classique.

### Qualite de l'UI de monitoring : 5/5

C'est le point fort historique d'Airflow. L'UI web offre :
- Vue Grid (timeline des runs)
- Vue Graph (dependances entre tasks)
- Logs en temps reel par task
- Gantt chart pour analyser les performances
- Variables et connexions administrables via l'interface
- Code du DAG visible directement dans l'UI

L'UI est complete, reactive et ne necessite aucune configuration supplementaire.

### Notifications : 4/5

Support natif des notifications email (`email_on_failure`, `email_on_retry`).
Systeme de callbacks flexible (`on_failure_callback`, `on_success_callback`) qui
permet d'integrer n'importe quel canal (Slack, Discord, webhook).
SLA monitoring integre. La configuration SMTP demande un peu de travail initial
mais est bien documentee.

### Ressources consommees

- **RAM** : ~400-600 Mo en standalone (webserver + scheduler + SQLite)
- **CPU** : Faible au repos, pics lors de l'execution des tasks
- **Disque** : ~200 Mo pour l'installation, + logs qui croissent avec le temps
- **Base de donnees** : SQLite en standalone (suffisant pour usage personnel),
  PostgreSQL recommande pour la production

Pour un VPS avec 2 Go de RAM, Airflow standalone est viable mais consomme une
part significative des ressources. Avec d'autres services sur la meme machine,
prevoir au moins 1 Go dedie a Airflow.

## Points forts

- **UI de monitoring tres complete** : la meilleure de toutes les options evaluees
- **Ecosysteme massif** : 80+ providers officiels (AWS, GCP, databases, APIs...)
- **Maturite** : projet Apache depuis 2016, documentation abondante, communaute active
- **TaskFlow API** : le code Python est propre et idiomatique en Airflow 2.x
- **Scheduling avance** : cron, timetables personnalises, dataset-triggered
- **Extensible** : plugins, custom operators, hooks, sensors
- **CLI puissante** : `airflow dags test`, `airflow tasks test` pour le debug

## Points faibles

- **Installation lourde** : beaucoup de dependances, contraintes de versions strictes
- **Consommation memoire** : ~500 Mo minimum, lourd pour un usage personnel sur petit VPS
- **Complexite** : concu pour des equipes data a grande echelle, over-engineered pour
  un usage individuel (concepts de pools, connections, XCom, providers...)
- **Latence de scheduling** : le scheduler scanne les DAGs periodiquement (par defaut
  toutes les 30s), ce qui introduit un delai entre le trigger et l'execution
- **Debug local difficile** : tester un DAG necessite d'avoir Airflow installe et
  initialise, pas de simple `python dag.py`
- **SQLite limites** : en mode standalone, pas de parallelisme des tasks (1 worker)

## Verdict

**Adapte avec reserves pour l'usage cible.**

Airflow est clairement la solution la plus complete et la plus robuste evaluee.
Son UI de monitoring est inegalee, et la TaskFlow API rend le code agreable a ecrire.
Cependant, pour un usage ETL personnel sur un VPS modeste, Airflow est surdimensionne :
la consommation memoire est elevee, l'installation est complexe, et la courbe
d'apprentissage des concepts Airflow (XCom, connections, providers) est non negligeable.

**Recommandation** : Airflow est le bon choix si l'UI de monitoring et la fiabilite
du scheduling sont prioritaires, et si le VPS dispose d'au moins 2 Go de RAM.
Pour un usage plus leger (quelques DAGs simples, monitoring minimal acceptable),
une solution comme Prefect ou un simple cron+Python pourrait etre plus adaptee.

| Critere              | Note | Commentaire                              |
| -------------------- | ---- | ---------------------------------------- |
| Installation         | 3/5  | Standalone simplifie, mais deps lourdes  |
| Expressivite code    | 4/5  | TaskFlow API propre, XCom contraignant   |
| UI monitoring        | 5/5  | Best-in-class, rien a redire             |
| Notifications        | 4/5  | Email natif + callbacks flexibles        |
| **Score global**     |**16/20**| Puissant mais surdimensionne pour POC perso |
