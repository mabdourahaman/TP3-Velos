from common import session 
from pyspark.sql import functions as F #type:ignore
from pyspark.ml import Pipeline #type:ignore
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler #type:ignore
from pyspark.ml.regression import (LinearRegression, #type:ignore
DecisionTreeRegressor, RandomForestRegressor)
from pyspark.ml.evaluation import RegressionEvaluator #type:ignore
s = session("demande_velos") 
# Identifier le snapshot Silver utilisé par cette expérience. 
sid = s.sql("""SELECT snapshot_id FROM lake.silver.locations.history 
ORDER BY made_current_at DESC LIMIT 1""").first()[0] 
# Relire exactement ce snapshot pour les trois algorithmes. 
df = s.sql(f"SELECT * FROM lake.silver.locations VERSION AS OF {sid}") 
# Réserver 2011 à l’apprentissage ; 2012 reste le test. 
train = df.filter("date < DATE '2012-01-01'") 
test = df.filter("date >= DATE '2012-01-01'") 
assert train.count() > 0 and test.count() > 0 
# Déclarer les variables catégorielles autorisées, sans fuite de la cible. 
cats = ["hr", "season", "mnth", "holiday", "weekday", 
"workingday", "weathersit"] 
idx = [c + "_idx" for c in cats] 
vec = [c + "_vec" for c in cats] 
# Apprendre les catégories sur les seules données d’entraînement. 
indexer = StringIndexer(inputCols=cats, outputCols=idx, 
                        handleInvalid="keep") 
# Encoder les catégories sous forme d’indicateurs. 
encoder = OneHotEncoder(inputCols=idx, outputCols=vec, 
                        handleInvalid="keep") 
# Rassembler toutes les caractéristiques dans le vecteur features. 
assembler = VectorAssembler( 
    inputCols=vec + ["temp", "atemp", "hum", "windspeed"], 
    outputCol="features") 
# Définir les trois algorithmes et leurs paramètres fixes. 
algos = { 
    "lineaire": LinearRegression(labelCol="cnt", maxIter=100, 
        regParam=0.1, elasticNetParam=0.0, standardization=True), 
    "arbre": DecisionTreeRegressor(labelCol="cnt", 
        maxDepth=8, seed=42), 
    "foret": RandomForestRegressor(labelCol="cnt", 
        numTrees=40, maxDepth=8, seed=42) 
} 
predictions = {} 
# Appliquer la même procédure d’entraînement à chaque algorithme. 
for name, algo in algos.items(): 
    pipeline = Pipeline(stages=[indexer, encoder, assembler, algo]) 
    # Ajuster le pipeline sur 2011 uniquement. 
    model = pipeline.fit(train) 
    # Prédire 2012 sans réentraîner et mettre les résultats en cache. 
    predictions[name] = model.transform(test).cache() 
    # Enregistrer le pipeline complet, y compris les transformations apprises. 
    model.write().overwrite().save( 
        "s3a://lakehouse/modeles/" + name) 
    print("Modele enregistre :", name) 


# Construire la référence simple uniquement à partir de 2011.
avg = train.groupBy("hr", "workingday").agg(F.avg("cnt").alias("base"))

# Prévoir une moyenne générale pour une combinaison absente de 2011.
fallback = train.agg(F.avg("cnt")).first()[0]

baseline = (
    test.join(avg, ["hr", "workingday"], "left")
    .withColumn("prediction", F.coalesce("base", F.lit(fallback)))
)

s.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

# Comparer la référence et les trois modèles sur les mêmes observations.
frames = {"reference": baseline, **predictions}
metrics = []
all_predictions = None

# Mesurer les erreurs de chaque méthode et préparer ses sorties.
for name, frame in frames.items():
    values = []

    # Calculer séparément le MAE et le RMSE.
    for metric in ["mae", "rmse"]:
        ev = RegressionEvaluator(
            labelCol="cnt",
            predictionCol="prediction",
            metricName=metric
        )
        values.append(ev.evaluate(frame))

    # Associer les scores à la méthode et au snapshot source.
    metrics.append((name, *values, int(sid)))

    # Conserver les colonnes utiles, le modèle et la version des données.
    out = (
        frame.select("instant", "date", "hr", "cnt", "prediction")
        .withColumn("modele", F.lit(name))
        .withColumn("snapshot_source", F.lit(sid))
    )

    if all_predictions is None:
        all_predictions = out
    else:
        all_predictions = all_predictions.unionByName(out)

schema = "modele string, mae double, rmse double, snapshot long"
scores = s.createDataFrame(metrics, schema)

# Afficher une comparaison triée par MAE croissant.
scores.orderBy("mae").show(truncate=False)

# Publier les scores dans la table Iceberg Gold.
scores.writeTo("lake.gold.metriques").using("iceberg").createOrReplace()

# Publier les prédictions des quatre méthodes dans une seconde table.
all_predictions.writeTo("lake.gold.predictions").using("iceberg").createOrReplace()

# Afficher quelques observations où les erreurs absolues sont les plus fortes.
all_predictions.orderBy(
    F.abs(F.col("cnt") - F.col("prediction")).desc()
).show(12)

# Libérer les résultats temporaires mis en cache.
for frame in predictions.values():
    frame.unpersist()

# Terminer le programme après les écritures.
s.stop()
