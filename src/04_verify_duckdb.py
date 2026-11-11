"""Etape 4 : verification independante du resultat final avec DuckDB (module 04).

DuckDB relit directement le fichier BRUT hour.csv sur S3 (sans Spark, sans Polaris, sans Trino),
recalcule l'effet de la meteo avec sa propre requete, puis compare ligne a ligne avec la table
gold produite par Trino. Le script echoue (AssertionError) si un seul chiffre differe.
Lance par : ./src/run_step.sh 04_verify_duckdb
"""
import os
import time

import duckdb
import pandas as pd
import trino

pd.set_option("display.width", 200)

t0 = time.time()
con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")
# Secret temporaire (en memoire) construit a partir des identifiants S3 courants d'Onyxia
con.execute(
    "CREATE OR REPLACE TEMPORARY SECRET s3_now (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, "
    "ENDPOINT ?, URL_STYLE 'path', REGION 'us-east-1')",
    [os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
     os.environ["AWS_SESSION_TOKEN"], os.environ["AWS_S3_ENDPOINT"]],
)
raw = f"{os.environ['S3_RAW']}/hour.csv"

# Calcul independant : observe / attendu si le temps avait ete clair, a heure et type de jour egaux
duck = con.execute(f"""
    WITH h AS (
        SELECT CASE WHEN workingday = 1 THEN 'workday' ELSE 'off' END AS day_type,
               hr,
               CASE weathersit WHEN 1 THEN 'clear' WHEN 2 THEN 'mist' ELSE 'rain_snow' END AS weather_group,
               casual, registered, cnt
        FROM read_csv('{raw}', header = true)
        WHERE cnt = casual + registered
    ),
    long AS (
        SELECT day_type, hr, weather_group, 'casual' AS user_type, casual AS rentals FROM h
        UNION ALL SELECT day_type, hr, weather_group, 'registered', registered FROM h
        UNION ALL SELECT day_type, hr, weather_group, 'total', cnt FROM h
    ),
    clear AS (
        SELECT day_type, hr, user_type, avg(rentals) AS clear_avg
        FROM long WHERE weather_group = 'clear' GROUP BY ALL
    )
    SELECT l.day_type, l.user_type, l.weather_group,
           count(*)                                                   AS n_hours,
           round(avg(l.rentals), 2)                                   AS avg_rentals_per_hour,
           round(avg(c.clear_avg), 2)                                 AS expected_if_clear,
           round(100 * (sum(l.rentals) / sum(c.clear_avg) - 1), 1)    AS pct_change_vs_clear
    FROM long l JOIN clear c USING (day_type, hr, user_type)
    GROUP BY ALL
    ORDER BY ALL
""").df()
print(f"DuckDB {duckdb.__version__} : calcul depuis le CSV brut en {time.time() - t0:.2f} s")

conn = trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]),
                           user="bigdata-project", catalog="lakehouse")
cur = conn.cursor()
cur.execute("SELECT * FROM lakehouse.bike_gold.weather_impact")
gold = pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])

keys = ["day_type", "user_type", "weather_group"]
cmp = duck.merge(gold, on=keys, suffixes=("_duckdb", "_trino"), how="outer", indicator=True)
assert (cmp["_merge"] == "both").all(), "lignes presentes d'un seul cote"
cols = ["n_hours", "avg_rentals_per_hour", "expected_if_clear", "pct_change_vs_clear"]
for c in cols:
    cmp[f"ecart_{c}"] = (cmp[f"{c}_duckdb"].astype(float) - cmp[f"{c}_trino"].astype(float)).abs()

show = cmp[keys + ["n_hours_duckdb", "n_hours_trino", "pct_change_vs_clear_duckdb", "pct_change_vs_clear_trino"]]
print(show.sort_values(keys).to_string(index=False))
max_gap = max(cmp[f"ecart_{c}"].max() for c in cols)
print(f"\nLignes comparees : {len(cmp)} | ecart maximal sur toutes les colonnes : {max_gap}")
assert max_gap < 0.051, "le resultat DuckDB ne correspond pas a la table gold"
print("VERIFICATION OK : DuckDB (depuis le CSV brut) et Trino (depuis Iceberg) donnent le meme resultat")
