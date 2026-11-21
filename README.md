# Pedali.ma - Jalon 1 (Parties 1, 2, 3)

Versions : Spark 3.5.3 (Scala 2.12, Java 17), PySpark 3.5.3, hadoop-aws 3.3.4, Kafka 3.8 (KRaft), MinIO compile depuis les sources (MinIO a retire ses images Docker Hub).

## Lancement
```bash
docker compose up -d --build        # Kafka + topic trips (3 part.), MinIO + bucket lake, Master, 2 Workers, Jupyter
```
- Spark Master UI : http://localhost:8080 (2 Workers attendus)  - MinIO : http://localhost:9001 (minioadmin/minioadmin)
- Jupyter : http://localhost:8888  - Spark UI du job en cours : http://localhost:4040

## Donnees
```bash
python producer.py --mode file --n 50000          # fourni par l'enseignant -> trips_history.jsonl
# (secours) python spark_jobs/gen_sample_data.py --n 50000 --out data/   # donnees synthetiques
docker exec minio sh -c "mc alias set local http://localhost:9000 minioadmin minioadmin && \
  mc cp /import/trips_history.jsonl local/lake/bronze/history/ && \
  mc cp /import/stations.json local/lake/bronze/ref/ && mc ls --recursive local/lake/"
```

## Execution (depuis le conteneur Jupyter)
```bash
docker exec -it jupyter python spark_jobs/partie1_cluster.py
docker exec -it jupyter python spark_jobs/partie2_rdd.py
docker exec -it jupyter python spark_jobs/partie3_dataframes.py
```
Les parties 2 et 3 attendent une touche Entree a la fin (Spark UI reste ouverte pour les captures) ; `--no-pause` pour desactiver.

## A verifier
- `stations.json` : les noms de champs de `stations_schema` (station_id, name, city, district, zone_type, capacity, latitude, longitude) sont une hypothese ; adapter dans `partie3_dataframes.py`. Si le fichier est en JSON Lines, retirer `.option("multiLine","true")`.
- Si le port 4040 est occupe, Spark UI passe sur 4041.
- Rapport : `cd rapport && pdflatex rapport.tex` (x2). Remplacer les `[A completer]` et deposer les captures dans `rapport/figures/` (noms indiques dans le PDF).
