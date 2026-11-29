param([string]$Job = "check.py")
# Créer les répertoires de travail dans le conteneur existant. 
docker exec hadoop-master mkdir -p /tmp/tp-velos/jobs /tmp/tp-velos/conf
# Copier les scripts ; les données restent dans MinIO. 
docker cp jobs/. hadoop-master:/tmp/tp-velos/jobs/
docker cp conf/tp.json hadoop-master:/tmp/tp-velos/conf/tp.json
# Déclarer seulement les dépendances supplémentaires du TP. 
$deps = @(
"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1",
"com.mysql:mysql-connector-j:8.4.0",
"org.apache.hadoop:hadoop-aws:3.3.4"
) -join ","
# Configurer le cluster et rendre le driver joignable par les workers. 
$argsSpark = @(
  "--master", "spark://hadoop-master:7077",
  "--deploy-mode", "client",
  "--conf", "spark.driver.host=hadoop-master",
  "--conf", "spark.driver.bindAddress=0.0.0.0",
  "--conf", "spark.jars.ivy=/tmp/ivy-tp-velos",
  "--packages", $deps,
  "/tmp/tp-velos/jobs/$Job"
) 
# Exécuter spark-submit dans hadoop-master sans reconstruire l’image. 
docker exec -w /tmp/tp-velos hadoop-master bash -lc `
  'exec "$SPARK_HOME/bin/spark-submit" "$@"' _ @argsSpark