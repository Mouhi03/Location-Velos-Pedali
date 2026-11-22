# Pedali.ma - Plateforme Big Data pour la mobilité partagée

**Projet Écosystème Big Data 2 - EMSI, 5e année - 2026-2027**
**Jalon 1 : Parties 1, 2 et 3 (traitement batch)**

Réalisé par Mouhieddine Bouktib et Ahlam Assamsadi.

Ce dépôt déploie un mini-cluster Spark avec Docker Compose (Master, 2 Workers, Kafka, MinIO, Jupyter) et analyse un historique de 50 000 trajets de vélos et trottinettes avec les RDD (Partie 2) puis avec Spark SQL et les DataFrames (Partie 3). Le résultat nettoyé est écrit en Parquet dans la couche Silver du lac de données.

---

## Sommaire

1. [Architecture](#1-architecture)
2. [Prérequis et versions](#2-prérequis-et-versions)
3. [Structure du dépôt](#3-structure-du-dépôt)
4. [Démarrage rapide](#4-démarrage-rapide)
5. [Exécution des trois parties](#5-exécution-des-trois-parties)
6. [Résultats de référence](#6-résultats-de-référence)
7. [Captures à réaliser pour le rapport](#7-captures-à-réaliser-pour-le-rapport)
8. [Options et configuration](#8-options-et-configuration)
9. [Dépannage](#9-dépannage)
10. [Arrêt et nettoyage](#10-arrêt-et-nettoyage)
11. [Compiler le rapport LaTeX](#11-compiler-le-rapport-latex)
12. [Suite du projet (jalon 2)](#12-suite-du-projet-jalon-2)

---

## 1. Architecture

```mermaid
flowchart LR
    G[Générateur de trajets] --> B[(MinIO - bronze)]
    B --> R[Spark Core - RDD]
    B --> D[Spark SQL - DataFrames]
    R -.comparaison.-> D
    D --> S[(MinIO - silver Parquet par ville)]
    K[Kafka - topic trips] -.jalon 2.-> D
```

Organisation du bucket `lake` :

```
lake/
  bronze/
    history/trips_history.jsonl     historique brut (Partie 2 et 3)
    ref/stations.json               référentiel des 400 stations
  silver/
    trips_history/city=<ville>/     Parquet nettoyé et enrichi (Partie 3)
```

### Services et ports

| Service | Image | Port(s) | Rôle |
|---|---|---|---|
| `kafka` | `apache/kafka:3.8.0` (KRaft) | 9092 | bus de messages, topic `trips` à 3 partitions (utilisé au jalon 2) |
| `kafka-init` | `apache/kafka:3.8.0` | - | crée le topic `trips`, puis s'arrête |
| `minio` | construit depuis les sources (`docker/Dockerfile.minio`) | 9000 (S3), 9001 (console) | stockage objet compatible S3 |
| `minio-init` | image `pedali-minio:local` | - | crée le bucket `lake`, puis s'arrête |
| `spark-master` | construit (`docker/Dockerfile.spark`) | 7077, 8080 | gestionnaire de cluster |
| `spark-worker-1` | idem | 8081 | 2 cœurs, 2 Go |
| `spark-worker-2` | idem | 8082 | 2 cœurs, 2 Go |
| `jupyter` | idem | 8888, 4040 | driver PySpark, scripts du projet |

Master, Workers et Jupyter partagent la même image : même version de Python côté driver et côté executors, et JAR `hadoop-aws` déjà présents pour l'accès S3A à MinIO.

---

## 2. Prérequis et versions

- Docker Desktop (ou Docker Engine avec le plugin Compose), avec au moins **6 Go de RAM** alloués.
- Python 3 sur la machine hôte (uniquement pour le générateur de données).
- Une distribution LaTeX (TeX Live, MiKTeX) avec `babel` français, ou Overleaf, pour le rapport.

| Composant | Version |
|---|---|
| Apache Spark / PySpark | 3.5.3 (Scala 2.12) |
| Java (dans l'image Spark) | 17 |
| hadoop-aws / AWS SDK bundle | 3.3.4 / 1.12.262 |
| Kafka | 3.8.0 (mode KRaft) |
| MinIO | compilé depuis les sources officielles (Go) |

> MinIO a retiré ses images de Docker Hub (`minio/minio`, `minio/mc`). Le fichier `docker/Dockerfile.minio` compile donc le serveur et le client `mc` depuis les sources. Le premier `--build` est plus long (plusieurs minutes).

---

## 3. Structure du dépôt

```
pedali/
  docker-compose.yml          cluster complet
  docker/
    Dockerfile.spark          image Spark + Python + JAR S3A + JupyterLab
    Dockerfile.minio          MinIO et mc compilés depuis les sources
  spark_jobs/
    common.py                 SparkSession (Master + S3A), chronomètre
    partie1_cluster.py        Partie 1 : infos du cluster, job de contrôle
    partie2_rdd.py            Partie 2 : traitement avec les RDD
    partie3_dataframes.py     Partie 3 : DataFrames, SQL, UDF, Silver, explain
    gen_sample_data.py        générateur de secours (données synthétiques)
  data/                       trips_history.jsonl et stations.json (montés dans minio sous /import)
  notebooks/                  notebooks Jupyter (optionnel)
  rapport/
    main.tex                  rapport LaTeX
    logo_emsi.png, logo_honoris.png
    figures/                  captures utilisées par le rapport
```

---

## 4. Démarrage rapide

Toutes les commandes se lancent depuis la racine du dépôt (le dossier qui contient `docker-compose.yml`).

### Étape 1 - Démarrer le cluster

```bash
docker compose up -d --build
docker compose ps
```

Vérifications :

- Spark Master : <http://localhost:8080> doit afficher **2 Workers `ALIVE`** et 4 cœurs au total.
- Console MinIO : <http://localhost:9001> (identifiants `minioadmin` / `minioadmin`) doit afficher le bucket **`lake`**.
- Topic Kafka : `docker compose logs kafka-init` doit montrer le topic `trips` avec 3 partitions.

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

## 5. Exécution des trois parties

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

## 6. Résultats de référence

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

## 7. Captures à réaliser pour le rapport

| Fichier (dans `rapport/figures/`) | Où la faire |
|---|---|
| `master_ui.png` | <http://localhost:8080> : 2 Workers `ALIVE`, aucune application en cours |
| `minio_lake.png` | console MinIO : bucket `lake` |
| `partie1_sortie.png` | terminal : sortie de `partie1_cluster.py` |
| `mc_ls.png` | terminal : `mc ls --recursive local/lake/` |
| `dag_rdd.png` | Spark UI de la Partie 2 : Jobs, un job, DAG Visualization |
| `dag_sql.png` | Spark UI de la Partie 3 : onglet SQL / DataFrame, détail d'une requête |
| `minio_silver.png` | console MinIO : `lake/silver/trips_history/` (dossiers `city=...`) |
| `explain_physical.png` | terminal : plan physique de `explain(True)` |

---

## 8. Options et configuration

### Arguments des scripts

| Script | Argument | Effet |
|---|---|---|
| `partie2_rdd.py` | premier argument | chemin du fichier JSONL (défaut : `s3a://lake/bronze/history/trips_history.jsonl`) |
| `partie2_rdd.py` | `--no-dedup` | désactive le dédoublonnage (pour comparer les comptages) |
| `partie2_rdd.py`, `partie3_dataframes.py` | `--no-pause` | ne pas attendre la touche Entrée à la fin |
| `partie3_dataframes.py` | 3 arguments | chemins des trajets, des stations et de la sortie Silver |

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

## 9. Dépannage

| Symptôme | Cause | Solution |
|---|---|---|
| `pull access denied for minio/minio` ou `minio/mc` | MinIO a retiré ses images de Docker Hub | utiliser `docker/Dockerfile.minio` (déjà dans ce dépôt) et relancer `docker compose up -d --build` |
| `failed to read dockerfile` ou `transferring dockerfile: 2B` | `Dockerfile.minio` vide ou absent | vérifier que `docker/Dockerfile.minio` existe et n'est pas vide |
| `exec: "python": executable file not found` | l'image n'a que `python3` | utiliser `python3` |
| `Initial job has not accepted any resources` | une autre application garde les 4 cœurs (mode standalone) | dans le Master UI, `kill` l'application en `RUNNING`, ou `docker compose restart jupyter` ; fermer chaque script avec Entrée |
| La Spark UI est sur le port 4041 | une autre session utilise déjà 4040 | fermer l'autre session ; seul 4040 est exposé |
| `defaultParallelism` affiche 2 | lu avant l'enregistrement des executors | normal ; la capacité réelle est de 4 cœurs (voir la valeur après le job) |
| Stations toutes nulles en Partie 3 | noms de champs ou format de `stations.json` différents | adapter `stations_schema` ou retirer `multiLine` |
| `docker exec minio ...` ne trouve pas les fichiers | `data/` était vide au démarrage de `minio` | ajouter les fichiers puis `docker compose restart minio` |
| Un Worker n'apparaît pas | démarrage incomplet | `docker compose logs spark-worker-1 --tail 30` puis `docker compose restart spark-worker-1` |
| Écriture S3A en erreur | MinIO non démarré ou bucket absent | `docker compose ps` ; relancer `docker compose up -d minio-init` |

---

## 10. Arrêt et nettoyage

```bash
docker compose down        # arrête les conteneurs, conserve les données MinIO
docker compose down -v     # supprime aussi le volume MinIO (bucket lake compris)
```

Après un `down -v`, il faut refaire les étapes 1 et 3 du démarrage rapide.

---

## 11. Compiler le rapport LaTeX

Le rapport est dans `rapport/main.tex` ; les logos et le dossier `figures/` doivent rester à côté.

```bash
cd rapport
pdflatex main.tex
pdflatex main.tex          # deuxième passage pour le sommaire
```

Sur Overleaf, importez tout le contenu du dossier `rapport/`. Le paquet `babel` avec l'option `french` est nécessaire. Les chiffres du rapport correspondent à la section 6 ; si vous changez de jeu de données, mettez-les à jour.

---

## 12. Suite du projet (jalon 2)

Le jalon 2 (échéance 20/12/2026) réutilise la couche Silver et le référentiel des stations :

- **Partie 4** - Structured Streaming depuis le topic Kafka `trips`.
- **Partie 5** - pipeline de production : dédoublonnage, fenêtres, sink Delta Lake, reprise après arrêt.
- **Partie 6** - analyse de graphes avec GraphFrames (PySpark) et GraphX (Scala), et recommandations de rééquilibrage.
