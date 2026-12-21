# Pedali.ma - Plateforme Big Data pour la mobilité partagée
 
**Projet Écosystème Big Data 2 - EMSI, 5e année - 2026-2027**
**Jalon 1 : Parties 1 à 3 (traitement batch) - Jalon 2 : Parties 4 à 6 (streaming et graphes)**
 
Réalisé par Mouhieddine Bouktib.
 
Ce dépôt déploie un mini-cluster Spark avec Docker Compose (Master, 2 Workers, Kafka, MinIO, Jupyter). Il couvre toute la chaîne de Pedali.ma, service fictif de vélos et trottinettes en libre-service à Casablanca, Rabat, Marrakech et Tanger :
 
- **Jalon 1** : analyse d'un historique de 50 000 trajets avec les RDD (Partie 2) puis Spark SQL et les DataFrames (Partie 3). Le résultat nettoyé est écrit en Parquet dans la couche Silver du lac de données.
- **Jalon 2** : traitement en temps réel depuis Kafka avec Structured Streaming (Partie 4), pipeline Bronze, Silver, Gold avec Delta Lake et reprise après arrêt (Partie 5), puis analyse de graphes avec GraphFrames et GraphX et recommandations de rééquilibrage (Partie 6).
 
---
 
## Sommaire
 
1. [Architecture](#1-architecture)
2. [Prérequis et versions](#2-prérequis-et-versions)
3. [Structure du dépôt](#3-structure-du-dépôt)
4. [Démarrage rapide](#4-démarrage-rapide)
5. [Jalon 1 : Parties 1, 2 et 3](#5-jalon-1--parties-1-2-et-3)
6. [Résultats de référence du jalon 1](#6-résultats-de-référence-du-jalon-1)
7. [Partie 4 : Structured Streaming](#7-partie-4--structured-streaming)
8. [Partie 5 : pipeline Bronze, Silver, Gold](#8-partie-5--pipeline-bronze-silver-gold)
9. [Partie 6 : graphes avec GraphFrames et GraphX](#9-partie-6--graphes-avec-graphframes-et-graphx)
10. [Captures à réaliser pour les rapports](#10-captures-à-réaliser-pour-les-rapports)
11. [Options et configuration](#11-options-et-configuration)
12. [Dépannage](#12-dépannage)
13. [Arrêt et nettoyage](#13-arrêt-et-nettoyage)
14. [Compiler les rapports LaTeX](#14-compiler-les-rapports-latex)
 
---
 
## 1. Architecture
 
```mermaid
flowchart LR
    G[Générateur producer.py] --> K[(Kafka - topic trips)]
    G --> B0[(MinIO - bronze history)]
    B0 --> R[Spark Core - RDD]
    B0 --> D[Spark SQL - DataFrames]
    R -.comparaison.-> D
    D --> S0[(MinIO - silver Parquet par ville)]
    K --> ST[Structured Streaming]
    ST --> BR[(Bronze)]
    ST --> SI[(Silver)]
    ST --> GO[(Gold - Delta Lake)]
    SI --> GR[GraphFrames / GraphX]
    S0 -.option B.-> GR
    GR --> GA[(gold/graph_analysis)]
```
 
Organisation du bucket `lake` :
 
```
lake/
  bronze/
    history/trips_history.jsonl     historique brut (Parties 2 et 3)
    ref/stations.json               référentiel des 400 stations
    trips_raw/                      JSON brut lu dans Kafka (Parties 4 et 5)
  silver/
    trips_history/city=<ville>/     Parquet nettoyé et enrichi (Partie 3)
    trips_clean/                    Silver produit en streaming (Partie 5)
  gold/
    (KPI Delta par fenêtres)        Partie 5
    graph_input/                    sommets et arêtes, partagés par GraphFrames et GraphX
    graph_analysis/result_type=<type>/city=<ville>/   résultats de la Partie 6
  checkpoints/                      état des requêtes de streaming
```
 
### Services et ports
 
| Service | Image | Port(s) | Rôle |
|---|---|---|---|
| `kafka` | `apache/kafka:3.8.0` (KRaft) | 9092 | bus de messages, topic `trips` à 3 partitions |
| `kafka-init` | `apache/kafka:3.8.0` | - | crée le topic `trips`, puis s'arrête |
| `minio` | construit depuis les sources (`docker/Dockerfile.minio`) | 9000 (S3), 9001 (console) | stockage objet compatible S3 |
| `minio-init` | image `pedali-minio:local` | - | crée le bucket `lake`, puis s'arrête |
| `spark-master` | construit (`docker/Dockerfile.spark`) | 7077, 8080 | gestionnaire de cluster |
| `spark-worker-1` | idem | 8081 | 2 cœurs, 2 Go |
| `spark-worker-2` | idem | 8082 | 2 cœurs, 2 Go |
| `jupyter` | idem | 8888, 4040 | driver PySpark, scripts du projet |
 
Master, Workers et Jupyter partagent la même image `pedali-spark:3.5.3` : même version de Python côté driver et côté executors, et tous les JAR (`hadoop-aws`, Kafka, Delta Lake, GraphFrames) sont déjà intégrés. Il n'y a rien à ajouter avec `--packages`.
 
---
 
## 2. Prérequis et versions
 
- Docker Desktop (ou Docker Engine avec le plugin Compose), avec au moins **6 Go de RAM** alloués.
- Python 3 sur la machine hôte (pour le générateur de données).
- Une distribution LaTeX (TeX Live, MiKTeX) avec `babel` français, ou Overleaf, pour les rapports.
 
| Composant | Version |
|---|---|
| Apache Spark / PySpark | 3.5.3 (Scala 2.12) |
| Java (dans l'image Spark) | 17 |
| hadoop-aws / AWS SDK bundle | 3.3.4 / 1.12.262 |
| Kafka | 3.8.0 (mode KRaft) |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | 3.2.0 |
| GraphFrames | `0.8.4-spark3.5-s_2.12` (JAR) + wrapper Python `graphframes==0.6` |
| GraphX | inclus dans Spark 3.5.3 |
| MinIO | compilé depuis les sources officielles (Go) |
 
> MinIO a retiré ses images de Docker Hub (`minio/minio`, `minio/mc`). Le fichier `docker/Dockerfile.minio` compile donc le serveur et le client `mc` depuis les sources. Le premier `--build` est plus long (plusieurs minutes).
 
---
 
## 3. Structure du dépôt
 
```
pedali/
  docker-compose.yml          cluster complet
  producer.py                 générateur d'événements (fichier ou Kafka, scénarios de la Partie 6)
  docker/
    Dockerfile.spark          image Spark + Python + JAR (S3A, Kafka, Delta, GraphFrames) + JupyterLab
    Dockerfile.minio          MinIO et mc compilés depuis les sources
  spark_jobs/
    common.py                 SparkSession (Master + S3A), chronomètre
    streaming_common.py       schéma et fonctions partagés par le streaming
    partie1_cluster.py        Partie 1 : infos du cluster, job de contrôle
    partie2_rdd.py            Partie 2 : traitement avec les RDD
    partie3_dataframes.py     Partie 3 : DataFrames, SQL, UDF, Silver, explain
    partie4_streaming.py      Partie 4 : Structured Streaming depuis Kafka
    partie5_pipeline.py       Partie 5 : pipeline Bronze, Silver, Gold
    partie5_verify.py         Partie 5 : instantanés avant/après, DESCRIBE HISTORY, offsets
    partie6_graphframes.py    Partie 6 : préparation, motifs, soldes, plan de rééquilibrage
    partie6_compare.py        Partie 6 : comparaison GraphX / GraphFrames
    partie6_verify_scenarios.py   Partie 6 : scénarios injectés retrouvés ?
    partie6_visualize.py      Partie 6 : images du réseau et tableau de bord
    gen_sample_data.py        générateur de secours (données synthétiques)
  scripts/
    run_graphx.sh             lance l'analyse GraphX (Scala)
  data/                       trips_history.jsonl et stations.json (montés dans minio sous /import)
  notebooks/                  notebooks Jupyter (optionnel)
  output/                     images du réseau (reseau_<ville>.png), dashboard.html
  rapport/
    main.tex                  rapport du jalon 1
    rapport_jalon2.tex        rapport du jalon 2
    logo_emsi.png, logo_honoris.png
    figures/                  captures utilisées par les rapports
```
 
---
 
## 4. Démarrage rapide
 
Toutes les commandes se lancent depuis la racine du dépôt (le dossier qui contient `docker-compose.yml`).
 
### Étape 1 - Démarrer le cluster
 
```bash
docker compose up -d --build        # Kafka + topic trips (3 part.), MinIO + bucket lake, Master, 2 Workers, Jupyter
chmod -R 777 data output            # (Linux) le conteneur écrit dans ces dossiers
docker compose ps
```
 
Vérifications :
 
- Spark Master : <http://localhost:8080> doit afficher **2 Workers `ALIVE`** et 4 cœurs au total.
- Console MinIO : <http://localhost:9001> (identifiants `minioadmin` / `minioadmin`) doit afficher le bucket **`lake`**.
- Topic Kafka : `docker compose logs kafka-init` doit montrer le topic `trips` avec 3 partitions.
- Jupyter : <http://localhost:8888>. Spark UI du job en cours : <http://localhost:4040>.
 
**Règle standalone : une seule application Spark à la fois.** Les jobs de streaming gardent 3 cœurs sur 4 : arrêtez chaque job (Ctrl+C) avant d'en lancer un autre. Les scripts `partie5_verify.py`, `partie6_compare.py`, `partie6_verify_scenarios.py` et `partie6_visualize.py` tournent en `local[2]` : ils peuvent s'exécuter pendant un autre job.
 
### Étape 2 - Générer les données
 
Avec le générateur officiel (fourni par l'enseignant) :
 
```bash
python producer.py --mode file --n 50000
```
 
Sinon, avec le générateur de secours du dépôt (graine fixe 42, résultats reproductibles) :
 
```bash
python spark_jobs/gen_sample_data.py --n 50000 --out data
```
 
Dans les deux cas, placez `trips_history.jsonl` et `stations.json` dans le dossier `data/`.
 
### Étape 3 - Envoyer les fichiers dans MinIO
 
Le dossier `data/` est monté dans le conteneur `minio` sous `/import` :
 
```bash
docker exec minio sh -c "mc alias set local http://localhost:9000 minioadmin minioadmin && \
  mc cp /import/trips_history.jsonl local/lake/bronze/history/ && \
  mc cp /import/stations.json local/lake/bronze/ref/ && \
  mc ls --recursive local/lake/"
```
 
La dernière commande affiche le contenu du lac : c'est la capture `mc ls --recursive` demandée pour le rapport.
 
> Les fichiers doivent être dans `data/` **avant** que le conteneur `minio` ne démarre, ou bien redémarrez-le (`docker compose restart minio`) après les avoir ajoutés.
 
---
 
## 5. Jalon 1 : Parties 1, 2 et 3
 
Les scripts se lancent dans le conteneur `jupyter` (driver Spark). **Utilisez `python3`** : l'image n'a pas de commande `python`.
 
| Partie | Commande | Contenu |
|---|---|---|
| 1 | `docker exec -it jupyter python3 spark_jobs/partie1_cluster.py` | version de Spark, master, appName, `defaultParallelism`, job de contrôle |
| 2 | `docker exec -it jupyter python3 spark_jobs/partie2_rdd.py` | filter, `reduceByKey`, `aggregateByKey`, top 5, lineage, temps |
| 3 | `docker exec -it jupyter python3 spark_jobs/partie3_dataframes.py` | schémas explicites, DataFrame/SQL, jointure, UDF, Silver, `explain(True)` |
 
**Important :** à la fin des Parties 2 et 3, le script attend une touche Entrée. Tant que vous n'appuyez pas, la Spark UI reste ouverte sur <http://localhost:4040> : c'est le moment de faire les captures. **Appuyez ensuite sur Entrée** pour libérer le cluster, sinon l'application garde tous les cœurs et bloque la suivante.
 
### Partie 1 - Cluster
 
Crée une `SparkSession` connectée à `spark://spark-master:7077`, affiche les informations demandées et exécute un petit job pour vérifier que les Workers calculent bien. La valeur de `defaultParallelism` lue à la création de la session peut valoir 2 (les executors ne sont pas encore enregistrés) ; le script affiche aussi la valeur lue après le job, qui doit être 4.
 
### Partie 2 - RDD
 
Charge `trips_history.jsonl` avec `sc.textFile`, garde les trajets `ENDED`, supprime les doublons (même `trip_id` et même `status`), puis calcule le chiffre d'affaires par ville, la durée moyenne par ville et type de véhicule (un seul passage avec `aggregateByKey`) et le top 5 des stations de départ. Affiche le lineage (`toDebugString`) et les temps de chaque opération.
 
### Partie 3 - DataFrames et Spark SQL
 
Lit les trajets et les stations avec des schémas `StructType` explicites, refait le chiffre d'affaires en DataFrame puis en SQL, joint les trajets au référentiel des stations (par type de zone et par ville), compare une UDF `trip_band` à la version `when/otherwise`, écrit la couche **Silver** en Parquet partitionné par ville, puis affiche `explain(True)` sur la jointure (avec `BroadcastHashJoin`, puis `SortMergeJoin` en désactivant la diffusion).
 
---
 
## 6. Résultats de référence du jalon 1
 
Avec le générateur de secours (`gen_sample_data.py --n 50000`, graine 42), vous devez retrouver ces valeurs. Les temps varient selon la machine.
 
| Contrôle | Valeur attendue |
|---|---|
| Lignes lues / invalides | 50 000 / 0 |
| Trajets `ENDED` avant / après dédoublonnage | 15 228 / 15 135 |
| Stations lues | 400 (0 identifiant nul) |
| Trajets sans station dans le référentiel | 0 |
| Silver relu | 15 135 lignes |
 
| Ville | Chiffre d'affaires (MAD) | Trajets terminés |
|---|---:|---:|
| Casablanca | 136 478,35 | 6 008 |
| Rabat | 105 180,39 | 4 600 |
| Marrakech | 69 249,48 | 3 057 |
| Tanger | 34 035,20 | 1 470 |
| **Total** | **344 943,42** | **15 135** |
 
Top 5 des stations de départ : `S-CAS-002` (84), `S-CAS-029` (81), `S-CAS-074` (81), `S-CAS-096` (79), `S-CAS-039` (76).
 
Avec le générateur officiel `producer.py`, les valeurs seront différentes : relancez les scripts et mettez le rapport à jour.
 
---
 
## 7. Partie 4 : Structured Streaming
 
`producer.py` (à la racine) génère les événements. Si vous avez celui de l'enseignant, utilisez-le à la place (même interface) ; celui du dépôt ajoute les scénarios de la Partie 6.
 
```bash
# terminal A : producteur dans le conteneur (20 événements/s, temps réel)
docker exec -it jupyter python3 producer.py --mode kafka --rate 20
# terminal B : job streaming (console, Bronze, comptages, watermark) ; --reset repart de zéro
docker exec -it jupyter python3 spark_jobs/partie4_streaming.py --reset --duration 240
```
 
À observer :
 
- plusieurs micro-batches en console (captures) ;
- des lignes `[WATERMARK] ... EXEMPLE ...` (événement en retard, à citer dans le rapport) ;
- des fichiers dans `lake/bronze/trips_raw/` :
  `docker exec minio mc ls --recursive local/lake/bronze/trips_raw | head`.
 
---
 
## 8. Partie 5 : pipeline Bronze, Silver, Gold
 
```bash
docker exec -it jupyter python3 spark_jobs/partie5_pipeline.py --reset          # 1er lancement (earliest) ; Ctrl+C pour arrêter
docker exec -it jupyter python3 spark_jobs/partie5_verify.py --snapshot avant   # Silver, Gold Delta, DESCRIBE HISTORY, offsets
```
 
Les KPI Gold (Delta) apparaissent après environ 1 minute. Les **sessions** (Parquet, mode append) ne sont écrites qu'après fermeture de la session et du watermark (environ 15 minutes) : pour les voir tout de suite, ajoutez `--console-sessions`.
 
### Preuve de reprise (étape 6)
 
```bash
# 1. pipeline en marche, producteur actif. Arrêter le pipeline (Ctrl+C), puis :
docker exec -it jupyter python3 spark_jobs/partie5_verify.py --snapshot avant
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group pedali-monitor   # CAPTURE
docker exec minio mc ls --recursive local/lake/checkpoints/silver/offsets | tail -3
# 2. laisser le producteur tourner 2 minutes, puis relancer SANS --reset :
docker exec -it jupyter python3 spark_jobs/partie5_pipeline.py --duration 240
docker exec -it jupyter python3 spark_jobs/partie5_verify.py --snapshot apres
docker exec -it jupyter python3 spark_jobs/partie5_verify.py --compare avant apres      # tableau avant/après
```
 
`pedali-monitor` est un groupe Kafka alimenté par un listener qui recopie l'offset traité par Spark après chaque micro-batch. Spark stocke ses offsets dans le **checkpoint**, pas dans Kafka : le groupe sert uniquement à comparer avec `kafka-consumer-groups.sh` (`CURRENT-OFFSET` contre `LOG-END-OFFSET`, c'est-à-dire le lag).
 
Captures : `mc ls --recursive local/lake/` (Bronze, Silver, Gold) et `DESCRIBE HISTORY` (sortie de `partie5_verify.py`).
 
---
 
## 9. Partie 6 : graphes avec GraphFrames et GraphX
 
Deux sources possibles pour la couche Silver :
 
**A (conforme au sujet)** : Silver produit en streaming, avec les scénarios et une horloge accélérée (1 s réelle = 12 min simulées, un jour en 2 min) :
 
```bash
docker exec -it jupyter python3 producer.py --mode kafka --rate 150 --sim-speed 720 --sim-start 2026-11-16T05:00:00Z --duration 900
docker exec -it jupyter python3 spark_jobs/partie5_pipeline.py --reset --queries bronze,silver --duration 960     # en parallèle
```
 
**B (rapide, reproductible)** : historique avec scénarios passé par le job de la Partie 3 :
 
```bash
python3 producer.py --mode file --n 120000 --days 14       # -> data/trips_history_scenarios.jsonl + data/scenarios_truth.json
docker exec minio mc cp /import/trips_history_scenarios.jsonl local/lake/bronze/history/
docker exec -it jupyter python3 spark_jobs/partie3_dataframes.py s3a://lake/bronze/history/trips_history_scenarios.jsonl s3a://lake/bronze/ref/stations.json s3a://lake/silver/trips_graph/ --no-pause
```
 
Puis :
 
```bash
S=s3a://lake/silver/trips_clean            # (A)   ou   S=s3a://lake/silver/trips_graph   (B)
docker exec -it jupyter python3 spark_jobs/partie6_graphframes.py --source $S     # préparation, motifs, soldes, plan, exports
docker exec -it jupyter bash scripts/run_graphx.sh                                # GraphX (Scala) : degrés, PageRank, composantes, plus courts chemins
docker exec -it jupyter python3 spark_jobs/partie6_compare.py --city Casablanca   # comparaison GraphX / GraphFrames
docker exec -it jupyter python3 spark_jobs/partie6_verify_scenarios.py            # scénarios retrouvés ?
docker exec -it jupyter python3 spark_jobs/partie6_visualize.py --city Casablanca # output/reseau_*.png, dashboard.html
```
 
Résultats : `lake/gold/graph_input/` (sommets et arêtes, partagés avec GraphX) et `lake/gold/graph_analysis/result_type=<type>/city=<ville>/`.
 
Seuils du rééquilibrage (options de `partie6_graphframes.py`) :
 
| Option | Valeur par défaut | Rôle |
|---|---|---|
| `--t-bal` | 0.25 | station déséquilibrée si \|solde net / jour / période\| / capacité dépasse ce seuil |
| `--pr-pct` | 0.75 | station stratégique = PageRank au moins égal au P75 de la ville (seuil divisé par 2) |
| `--corridor-pct` | 0.95 | un corridor est une arête au-dessus du P95 de la ville |
| `--loop-min` | auto | nombre minimal de trajets pour la recherche de boucles de 3 stations |
 
Périodes (UTC) : matin 05-11 h, journée 11-17 h, soir 17-05 h.
 
---
 
## 10. Captures à réaliser pour les rapports
 
### Jalon 1 (`rapport/figures/`)
 
| Fichier | Où la faire |
|---|---|
| `master_ui.png` | <http://localhost:8080> : 2 Workers `ALIVE`, aucune application en cours |
| `minio_lake.png` | console MinIO : bucket `lake` |
| `partie1_sortie.png` | terminal : sortie de `partie1_cluster.py` |
| `mc_ls.png` | terminal : `mc ls --recursive local/lake/` |
| `dag_rdd.png` | Spark UI de la Partie 2 : Jobs, un job, DAG Visualization |
| `dag_sql.png` | Spark UI de la Partie 3 : onglet SQL / DataFrame, détail d'une requête |
| `minio_silver.png` | console MinIO : `lake/silver/trips_history/` (dossiers `city=...`) |
| `explain_physical.png` | terminal : plan physique de `explain(True)` |
 
### Jalon 2
 
Les noms exacts sont indiqués par les cadres rouges du rapport `rapport_jalon2.tex`. À prévoir :
 
- micro-batches de la console et ligne `[WATERMARK]` (Partie 4) ;
- `mc ls --recursive local/lake/` montrant Bronze, Silver et Gold, et la sortie de `DESCRIBE HISTORY` (Partie 5) ;
- `kafka-consumer-groups.sh --describe` pour le groupe `pedali-monitor` et le tableau avant/après de `partie5_verify.py --compare` (reprise) ;
- sorties réelles de `partie6_*.py` et de GraphX, et `output/reseau_Casablanca.png` (Partie 6).
 
---
 
## 11. Options et configuration
 
### Arguments des scripts
 
| Script | Argument | Effet |
|---|---|---|
| `partie2_rdd.py` | premier argument | chemin du fichier JSONL (défaut : `s3a://lake/bronze/history/trips_history.jsonl`) |
| `partie2_rdd.py` | `--no-dedup` | désactive le dédoublonnage (pour comparer les comptages) |
| `partie2_rdd.py`, `partie3_dataframes.py` | `--no-pause` | ne pas attendre la touche Entrée à la fin |
| `partie3_dataframes.py` | 3 arguments | chemins des trajets, des stations et de la sortie Silver |
| `partie4_streaming.py` | `--reset`, `--duration` | repartir de zéro, durée d'exécution en secondes |
| `partie5_pipeline.py` | `--reset`, `--duration`, `--queries`, `--console-sessions` | repartir de zéro, durée, choix des requêtes (ex. `bronze,silver`), sessions affichées en console |
| `partie5_verify.py` | `--snapshot <nom>`, `--compare <a> <b>` | instantané nommé, comparaison de deux instantanés |
| `partie6_graphframes.py` | `--source`, `--t-bal`, `--pr-pct`, `--corridor-pct`, `--loop-min` | source Silver et seuils du rééquilibrage |
| `producer.py` | `--mode file/kafka`, `--n`, `--days`, `--rate`, `--sim-speed`, `--sim-start`, `--duration` | génération de fichier ou publication Kafka |
 
### Variables d'environnement (`spark_jobs/common.py`)
 
| Variable | Défaut |
|---|---|
| `SPARK_MASTER_URL` | `spark://spark-master:7077` |
| `SPARK_DRIVER_HOST` | `jupyter` |
| `S3_ENDPOINT` | `http://minio:9000` |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | `minioadmin` / `minioadmin` |
| `LAKE_URI` | `s3a://lake` |
 
### Adapter le référentiel `stations.json`
 
Le schéma `stations_schema` de `partie3_dataframes.py` suppose les champs `station_id`, `name`, `city`, `district`, `zone_type`, `capacity`, `latitude`, `longitude`. Si votre fichier utilise d'autres noms, adaptez ce schéma. Le script affiche « Stations avec station_id nul » : une valeur supérieure à 0 signale un schéma qui ne correspond pas. Si le fichier est en JSON Lines (un objet par ligne), retirez `.option("multiLine", "true")`.
 
---
 
## 12. Dépannage
 
| Symptôme | Cause | Solution |
|---|---|---|
| `pull access denied for minio/minio` ou `minio/mc` | MinIO a retiré ses images de Docker Hub | utiliser `docker/Dockerfile.minio` (déjà dans ce dépôt) et relancer `docker compose up -d --build` |
| `failed to read dockerfile` ou `transferring dockerfile: 2B` | `Dockerfile.minio` vide ou absent | vérifier que `docker/Dockerfile.minio` existe et n'est pas vide |
| `exec: "python": executable file not found` | l'image n'a que `python3` | utiliser `python3` |
| `Initial job has not accepted any resources` | une autre application garde les cœurs (mode standalone) | dans le Master UI, `kill` l'application en `RUNNING`, ou `docker compose restart jupyter` ; fermer chaque script avec Entrée ou Ctrl+C |
| La Spark UI est sur le port 4041 | une autre session utilise déjà 4040 | fermer l'autre session ; seul 4040 est exposé |
| `defaultParallelism` affiche 2 | lu avant l'enregistrement des executors | normal ; la capacité réelle est de 4 cœurs (voir la valeur après le job) |
| Stations toutes nulles en Partie 3 | noms de champs ou format de `stations.json` différents | adapter `stations_schema` ou retirer `multiLine` |
| `docker exec minio ...` ne trouve pas les fichiers | `data/` était vide au démarrage de `minio` | ajouter les fichiers puis `docker compose restart minio` |
| Un Worker n'apparaît pas | démarrage incomplet | `docker compose logs spark-worker-1 --tail 30` puis `docker compose restart spark-worker-1` |
| Écriture S3A en erreur | MinIO non démarré ou bucket absent | `docker compose ps` ; relancer `docker compose up -d minio-init` |
| JAR GraphFrames absent (le build affiche ATTENTION) | téléchargement échoué pendant le build | décommenter `GRAPHFRAMES_PACKAGES` dans `docker-compose.yml` (service `jupyter`) puis `docker compose up -d` |
| Changer `--dedup`, le nombre de partitions de shuffle ou les requêtes après un premier lancement échoue | l'état est figé dans le checkpoint | relancer avec `--reset` |
 
---
 
## 13. Arrêt et nettoyage
 
```bash
docker compose down        # arrête les conteneurs, conserve les données MinIO
docker compose down -v     # supprime aussi le volume MinIO (bucket lake compris)
```
 
Après un `down -v`, il faut refaire les étapes 1 et 3 du démarrage rapide.
 
---
 
## 14. Compiler les rapports LaTeX
 
Les rapports sont dans `rapport/` (`main.tex` pour le jalon 1, `rapport_jalon2.tex` pour le jalon 2) ; les logos et le dossier `figures/` doivent rester à côté.
 
```bash
cd rapport
pdflatex main.tex
pdflatex main.tex                 # deuxième passage pour le sommaire
pdflatex rapport_jalon2.tex
pdflatex rapport_jalon2.tex
```
 
Sur Overleaf, importez tout le contenu du dossier `rapport/`. Le paquet `babel` avec l'option `french` est nécessaire. Les chiffres du rapport du jalon 1 correspondent à la section 6 ; si vous changez de jeu de données, mettez-les à jour. Les chiffres de la Partie 6 du rapport du jalon 2 proviennent d'un graphe synthétique tant que les sorties réelles du cluster ne sont pas insérées.
 
