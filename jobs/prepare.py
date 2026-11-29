from common import session 
from pyspark.sql import functions as F #type:ignore
s = session("preparation_velos") 
# Lire le fichier source de MinIO ; les colonnes sont initialement des chaînes. 
raw = s.read.option("header", True).csv("s3a://bronze/sources/hour.csv") 
# Conserver une copie Bronze au format Parquet. 
raw.write.mode("overwrite").parquet("s3a://bronze/velos/locations") 
b = s.read.parquet("s3a://bronze/velos/locations") 
# Lister les colonnes à convertir en entiers. 
ints = ["instant", "hr", "season", "yr", "mnth", "holiday", 
        "weekday", "workingday", "weathersit", "cnt"] 
# Lister les mesures météo normalisées à convertir en nombres décimaux. 
reals = ["temp", "atemp", "hum", "windspeed"] 
# Convertir les types et la date avant les contrôles. 
x = b.select(F.to_date("dteday").alias("date"), 
    *[F.col(c).cast("int").alias(c) for c in ints], 
    *[F.col(c).cast("double").alias(c) for c in reals]) 
# Construire la condition de validité des observations. 
ok = (F.col("date").isNotNull() & F.col("instant").isNotNull() 
    & F.col("cnt").isNotNull() & (F.col("cnt") >= 0) 
    & F.col("hr").between(0, 23)) 
for c in ints + reals: 
    ok = ok & F.col(c).isNotNull() 
for c in reals: 
    ok = ok & F.col(c).between(0, 1)
# Traiter une condition indéterminée comme une observation invalide. 
ok = F.coalesce(ok, F.lit(False)) 
# Conserver les observations rejetées pour pouvoir les examiner. 
x.filter(~ok).write.mode("overwrite").parquet("s3a://bronze/velos/rejets") 
# Retirer les doublons parfaitement identiques parmi les lignes valides. 
v = x.filter(ok).dropDuplicates() 
# Arrêter le job si un identifiant porte encore plusieurs lignes différentes. 
assert v.groupBy("instant").count().filter("count > 1").count() == 0 
s.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver") 
# Exposer les arrivées nettoyées à Spark SQL. 
v.createOrReplaceTempView("arrivees") 
# Créer une table vide avec le schéma attendu si elle est absente. 
s.sql("""CREATE TABLE IF NOT EXISTS lake.silver.locations 
USING iceberg AS SELECT * FROM arrivees WHERE 1 = 0""") 
# Insérer seulement les identifiants absents de Silver. 
s.sql("""MERGE INTO lake.silver.locations t USING arrivees a 
    ON t.instant = a.instant 
    WHEN NOT MATCHED THEN INSERT *""") 
# Afficher les effectifs utiles pour vérifier le traitement. 
print("source", raw.count(), "valides", v.count()) 
print("silver", s.table("lake.silver.locations").count()) 
s.sql("SELECT snapshot_id, operation FROM lake.silver.locations.snapshots").show() 
# Fermer la session Spark. 
s.stop() 