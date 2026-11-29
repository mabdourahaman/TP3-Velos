import json 
from pyspark.sql import SparkSession 
# Centraliser une configuration commune à tous les traitements. 
def session(name): 
    # Lire les accès du laboratoire depuis le fichier local non versionné. 
    with open("/tmp/tp-velos/conf/tp.json", encoding="utf-8") as f: 
        c = json.load(f) 
        # Définir le catalogue JDBC Iceberg et l’accès MinIO par S3A. 
        opts = { 
        "spark.sql.shuffle.partitions": "4", 
        "spark.sql.extensions": 
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions", 
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog", 
        "spark.sql.catalog.lake.catalog-impl": 
        "org.apache.iceberg.jdbc.JdbcCatalog", 
        "spark.sql.catalog.lake.uri": c["mysql_uri"], 
        "spark.sql.catalog.lake.jdbc.user": c["mysql_user"], 
        "spark.sql.catalog.lake.jdbc.password": c["mysql_password"], 
        "spark.sql.catalog.lake.warehouse": "s3a://lakehouse/", 
        "spark.sql.catalog.lake.io-impl": 
        "org.apache.iceberg.hadoop.HadoopFileIO", 
        "spark.hadoop.fs.s3a.endpoint": c["minio_endpoint"], 
        "spark.hadoop.fs.s3a.access.key": c["minio_access_key"], 
        "spark.hadoop.fs.s3a.secret.key": c["minio_secret_key"], 
        "spark.hadoop.fs.s3a.path.style.access": "true", 
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false" 
        } 
    # Créer le constructeur ; le master vient de spark-submit. 
    b = SparkSession.builder.appName(name) 
    # Appliquer chaque option avant de créer la session Spark. 
    for key, value in opts.items(): 
        b = b.config(key, value) 
    # Renvoyer la session aux autres programmes. 
    return b.getOrCreate() 