"""Etape 6 : mesures pour justifier les choix techniques (alternatives) et l'effet d'un volume x100.

  A. Alternative "tout DuckDB" pour raw -> silver : meme nettoyage, ecriture Parquet sur S3
  B. Requete finale (effet meteo) : Trino sur Iceberg x1 et x100, DuckDB en memoire x1 et x100
Chaque mesure est repetee 3 fois, on garde la mediane. Resultats exportes sur S3.
Lance par : ./src/run_step.sh 06_benchmarks
"""
import os
import statistics
import subprocess
import time

import duckdb
import pandas as pd
import trino

pd.set_option("display.width", 200)
RAW = f"{os.environ['S3_RAW']}/hour.csv"
results = []


def bench(label, fn, repeat=3):
    times = []
    for _ in range(repeat):
        t = time.time()
        out = fn()
        times.append(time.time() - t)
    med = statistics.median(times)
    results.append({"mesure": label, "mediane_s": round(med, 3), "min_s": round(min(times), 3)})
    print(f"  {label:<60} mediane {med:6.3f} s")
    return out


con = duckdb.connect()
con.execute(
    "CREATE OR REPLACE TEMPORARY SECRET s3_now (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, "
    "ENDPOINT ?, URL_STYLE 'path', REGION 'us-east-1')",
    [os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
     os.environ["AWS_SESSION_TOKEN"], os.environ["AWS_S3_ENDPOINT"]],
)

DUCK_SILVER = f"""
    SELECT strptime(dteday || ' ' || hr || ':00', '%Y-%m-%d %H:%M') AS ts,
           CAST(dteday AS DATE) AS date, hr,
           CASE WHEN workingday = 1 THEN 'workday' ELSE 'off' END AS day_type,
           CASE weathersit WHEN 1 THEN 'clear' WHEN 2 THEN 'mist' ELSE 'rain_snow' END AS weather_group,
           round(temp * 41, 1) AS temp_c,
           CASE WHEN hum = 0 THEN NULL ELSE round(hum * 100) END AS humidity_pct,
           CASE WHEN windspeed = 0 THEN NULL ELSE round(windspeed * 67, 1) END AS wind_kmh,
           casual, registered, cnt
    FROM read_csv('{RAW}', header = true)
    WHERE cnt = casual + registered
"""
print("A. raw -> silver avec DuckDB (alternative a Spark)")
bench("DuckDB : CSV S3 -> nettoyage -> Parquet S3",
      lambda: con.execute(f"COPY ({DUCK_SILVER}) TO "
                          f"'{os.environ['S3_PROCESSED']}/alt_duckdb/hourly.parquet' (FORMAT parquet)"))

# Meme logique que 03_trino_gold.sql, mais ecrite avec UNION ALL au lieu de UNNEST a deux tableaux
# (syntaxe propre a Trino, refusee par DuckDB) pour lancer exactement le meme SQL sur les deux moteurs.
QUERY = """
    WITH t AS (
        SELECT day_type, hr, weather_group, 'casual' AS user_type, casual AS rentals FROM {table}
        UNION ALL
        SELECT day_type, hr, weather_group, 'registered', registered FROM {table}
        UNION ALL
        SELECT day_type, hr, weather_group, 'total', cnt FROM {table}
    ), p AS (
        SELECT day_type, hr, weather_group, user_type, count(*) AS n, avg(rentals) AS a
        FROM t GROUP BY 1, 2, 3, 4
    ), c AS (SELECT day_type, hr, user_type, a AS ca FROM p WHERE weather_group = 'clear')
    SELECT p.day_type, p.user_type, p.weather_group, sum(p.n) AS n_hours,
           round(100 * (sum(p.n * p.a) / sum(p.n * c.ca) - 1), 1) AS pct
    FROM p JOIN c ON c.day_type = p.day_type AND c.hr = p.hr AND c.user_type = p.user_type
    GROUP BY 1, 2, 3
"""
conn = trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]),
                           user="bigdata-project", catalog="lakehouse")


def trino_query(table):
    cur = conn.cursor()
    cur.execute(QUERY.format(table=table))
    return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


print("B. requete finale (effet de la meteo)")
r1 = bench("Trino : Iceberg bike_silver.hourly (x1, ~17 000 lignes)",
           lambda: trino_query("lakehouse.bike_silver.hourly"))
r100 = bench("Trino : Iceberg bike_silver.hourly_x100 (~1,7 M lignes)",
             lambda: trino_query("lakehouse.bike_silver.hourly_x100"))

con.execute(f"CREATE OR REPLACE TABLE s1 AS {DUCK_SILVER}")
con.execute("CREATE OR REPLACE TABLE s100 AS SELECT s1.* FROM s1, range(100)")
bench("DuckDB : table en memoire (x1)", lambda: con.execute(QUERY.format(table="s1")).df())
bench("DuckDB : table en memoire (x100)", lambda: con.execute(QUERY.format(table="s100")).df())

keys = ["day_type", "user_type", "weather_group"]
same = r1.sort_values(keys).reset_index(drop=True)[["n_hours", "pct"]].astype(float)
big = r100.sort_values(keys).reset_index(drop=True)[["n_hours", "pct"]].astype(float)
print(f"\nx100 : nombre d'heures multiplie par {(big['n_hours'] / same['n_hours']).unique()}, "
      f"ecart max sur le pourcentage = {(big['pct'] - same['pct']).abs().max()}")

cur = conn.cursor()
cur.execute("""SELECT count(*), round(sum(file_size_in_bytes) / 1e6, 2)
               FROM lakehouse.bike_silver."hourly$files" """)
f1 = cur.fetchone()
cur.execute("""SELECT count(*), round(sum(file_size_in_bytes) / 1e6, 2)
               FROM lakehouse.bike_silver."hourly_x100$files" """)
f100 = cur.fetchone()
print(f"Fichiers Iceberg : x1 = {f1[0]} fichiers / {f1[1]} Mo ; x100 = {f100[0]} fichiers / {f100[1]} Mo")

df = pd.DataFrame(results)
print("\n" + df.to_string(index=False))
df.to_csv("/tmp/benchmarks.csv", index=False)
subprocess.run(["aws", "s3", "cp", "--only-show-errors", "/tmp/benchmarks.csv",
                f"{os.environ['S3_PROCESSED']}/benchmarks.csv"], check=True)
print(f"Export : {os.environ['S3_PROCESSED']}/benchmarks.csv")
