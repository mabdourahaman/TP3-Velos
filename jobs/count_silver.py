from common import session

s = session("controle_idempotence")

print("=== NOMBRE DE LIGNES SILVER ===")
s.sql("""
    SELECT COUNT(*) AS nombre_lignes
    FROM lake.silver.locations
""").show()

print("=== IDENTIFIANTS DISTINCTS ===")
s.sql("""
    SELECT COUNT(DISTINCT instant) AS identifiants_distincts
    FROM lake.silver.locations
""").show()

s.stop()
