from common import session

s = session("verification_gold")

print("=== METRIQUES DES MODELES ===")
s.table("lake.gold.metriques").show(20, truncate=False)

print("=== NOMBRE DE PREDICTIONS PAR MODELE ===")
s.sql("""
    SELECT modele, COUNT(*) AS nombre_predictions
    FROM lake.gold.predictions
    GROUP BY modele
    ORDER BY modele
""").show(truncate=False)

print("=== NOMBRE TOTAL DE PREDICTIONS ===")
s.sql("""
    SELECT COUNT(*) AS total
    FROM lake.gold.predictions
""").show()

s.stop()
