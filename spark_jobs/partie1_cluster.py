"""Partie 1 - SparkSession connectee au Master et affichage des informations du cluster."""
from common import get_spark

spark = get_spark("Pedali-Partie1")
sc = spark.sparkContext

print("Version de Spark            :", spark.version)
print("Master                      :", sc.master)
print("appName                     :", sc.appName)
print("Coeurs (defaultParallelism) :", sc.defaultParallelism)
print("Spark UI (driver)           :", sc.uiWebUrl)

# Petit job pour verifier que les 2 Workers executent des taches
n = sc.parallelize(range(1_000_000), 8).map(lambda x: x * x).filter(lambda x: x % 3 == 0).count()
print("Job de test OK, resultat :", n)
spark.stop()
