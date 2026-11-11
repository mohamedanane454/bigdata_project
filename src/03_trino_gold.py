"""Etape 3 : execute 03_trino_gold.sql sur Trino, affiche le resultat et l'exporte en CSV sur S3.
Lance par : ./src/run_step.sh 03_trino_gold
"""
import os
import subprocess
import time
from pathlib import Path

import pandas as pd
import trino

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)

conn = trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]),
                           user="bigdata-project", catalog="lakehouse")


def sql(query):
    cur = conn.cursor()
    cur.execute(query)
    rows = cur.fetchall()
    cols = [d[0] for d in cur.description] if cur.description else []
    return pd.DataFrame(rows, columns=cols)


print(sql("SELECT version() AS trino_version"))
script = Path(__file__).with_suffix(".sql").read_text()
# on retire les lignes de commentaire, puis on decoupe sur ";"
code = "\n".join(line for line in script.splitlines() if not line.strip().startswith("--"))
statements = [s.strip() for s in code.split(";") if s.strip()]
for stmt in statements:
    t = time.time()
    sql(stmt)
    title = stmt.splitlines()[0]
    print(f"[{time.time() - t:5.2f} s] {title}")

print(sql("SHOW TABLES FROM lakehouse.bike_gold"))
result = sql("""
    SELECT * FROM lakehouse.bike_gold.weather_impact
    ORDER BY day_type DESC, user_type, CASE weather_group WHEN 'clear' THEN 1 WHEN 'mist' THEN 2 ELSE 3 END
""")
print("\nJeu de donnees final lakehouse.bike_gold.weather_impact :")
print(result.to_string(index=False))

t = time.time()
sql("SELECT count(*) FROM lakehouse.bike_gold.weather_impact")
print(f"\nLecture du resultat final : {time.time() - t:.2f} s")

out = Path("/tmp/weather_impact.csv")
result.to_csv(out, index=False)
dest = f"{os.environ['S3_PROCESSED']}/weather_impact.csv"
subprocess.run(["aws", "s3", "cp", "--only-show-errors", str(out), dest], check=True)
print(f"Export CSV : {dest}")
