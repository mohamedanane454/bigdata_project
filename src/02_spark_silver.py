"""Etape 2 : raw -> silver avec Spark (PySpark), tables Iceberg gerees par Polaris.

Lit hour.csv et day.csv sur S3, mesure les problemes de qualite, nettoie les donnees
et ecrit deux tables Iceberg dans le namespace polaris.bike_silver :
  - hourly          : une ligne par heure observee, valeurs meteo remises en unites reelles
  - quality_report  : chaque controle de qualite, nombre de lignes concernees et traitement applique
Lance par : ./src/run_step.sh 02_spark_silver
"""
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

T0 = time.time()
S3_RAW = os.environ["S3_RAW"].replace("s3://", "s3a://")
POLARIS_URI = os.environ["POLARIS_URI"]
POLARIS_CATALOG = os.environ["POLARIS_CATALOG"]


def make_session():
    """Session Spark reliee a S3 (Onyxia) et au catalogue REST Polaris, comme au module 09."""
    s = (
        SparkSession.builder.appName("bigdata-project-silver")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.polaris.type", "rest")
        .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
        .config("spark.sql.catalog.polaris.warehouse", POLARIS_CATALOG)
        .config("spark.sql.catalog.polaris.credential", os.environ["POLARIS_DEV_CREDENTIAL"])
        .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
        .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    return s


spark = make_session()
print(f"Spark {spark.version} pret en {time.time() - T0:.1f} s")
T1 = time.time()

HOUR_SCHEMA = StructType(
    [StructField("instant", IntegerType()), StructField("dteday", StringType())]
    + [StructField(c, IntegerType()) for c in
       ["season", "yr", "mnth", "hr", "holiday", "weekday", "workingday", "weathersit"]]
    + [StructField(c, DoubleType()) for c in ["temp", "atemp", "hum", "windspeed"]]
    + [StructField(c, IntegerType()) for c in ["casual", "registered", "cnt"]]
)
DAY_SCHEMA = StructType([f for f in HOUR_SCHEMA.fields if f.name != "hr"])

hour = spark.read.option("header", True).schema(HOUR_SCHEMA).csv(f"{S3_RAW}/hour.csv").cache()
day = spark.read.option("header", True).schema(DAY_SCHEMA).csv(f"{S3_RAW}/day.csv").cache()
hour = hour.withColumn("date", F.to_date("dteday", "yyyy-MM-dd"))

# ---------------------------------------------------------------- controles de qualite
checks = []


def check(name, rows, action):
    checks.append((name, int(rows), action))
    print(f"  [{rows:>6}] {name} -> {action}")


print("Controles de qualite sur hour.csv :")
n_rows = hour.count()
check("lignes lues dans hour.csv", n_rows, "aucun")
check("valeurs illisibles (NULL apres typage)",
      hour.filter(" OR ".join(f"{c} IS NULL" for c in hour.columns)).count(),
      "lignes exclues")
check("doublons sur (date, heure)", n_rows - hour.select("date", "hr").distinct().count(),
      "doublons supprimes")
check("cnt different de casual + registered",
      hour.filter("cnt <> casual + registered").count(), "lignes exclues")
check("valeurs hors domaine (hr, meteo, mesures normalisees)",
      hour.filter("hr NOT BETWEEN 0 AND 23 OR weathersit NOT BETWEEN 1 AND 4 "
                  "OR temp NOT BETWEEN 0 AND 1 OR hum NOT BETWEEN 0 AND 1 "
                  "OR windspeed NOT BETWEEN 0 AND 1").count(), "lignes exclues")

# Calendrier attendu : toutes les heures entre la premiere et la derniere date
bounds = hour.agg(F.min("date").alias("d0"), F.max("date").alias("d1")).first()
calendar = (spark.sql(f"SELECT explode(sequence(DATE '{bounds.d0}', DATE '{bounds.d1}')) AS date")
            .crossJoin(spark.range(24).select(F.col("id").cast("int").alias("hr"))))
missing = calendar.join(hour.select("date", "hr"), ["date", "hr"], "left_anti")
check("heures absentes du calendrier (aucune ligne)", missing.count(),
      "non imputees, signalees (comparaison a heure egale)")
short_days = hour.groupBy("date").count().filter("count < 24")
check("jours avec moins de 24 heures", short_days.count(), "conserves")
print("  jours les plus incomplets :")
for r in short_days.orderBy("count", "date").limit(5).collect():
    print(f"     {r['date']} : {r['count']} heures")

check("humidite = 0 % (capteur en panne)", hour.filter("hum = 0").count(), "mise a NULL")
check("vitesse du vent = 0 (valeur manquante)", hour.filter("windspeed = 0").count(), "mise a NULL")
check("meteo = 4 (pluie forte, tres rare)", hour.filter("weathersit = 4").count(),
      "fusionnee avec 3 dans 'rain_snow'")

# Coherence entre les deux fichiers : somme des heures = total du jour
daily_from_hours = hour.groupBy("dteday").agg(F.sum("cnt").alias("cnt_hours"))
check("jours ou somme horaire != day.csv",
      daily_from_hours.join(day.select("dteday", "cnt"), "dteday", "full")
      .filter("cnt_hours IS NULL OR cnt IS NULL OR cnt_hours <> cnt").count(), "aucun")

# ---------------------------------------------------------------- nettoyage -> silver
silver = (
    hour.dropna()
    .dropDuplicates(["date", "hr"])
    .filter("cnt = casual + registered")
    .filter("hr BETWEEN 0 AND 23 AND weathersit BETWEEN 1 AND 4")
    .select(
        F.to_timestamp(F.format_string("%s %02d:00:00", "dteday", "hr")).alias("ts"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        "hr",
        F.element_at(F.array(*[F.lit(s) for s in ["winter", "spring", "summer", "fall"]]),
                     F.col("season")).alias("season"),
        F.when(F.col("workingday") == 1, "workday").otherwise("off").alias("day_type"),
        (F.col("holiday") == 1).alias("is_holiday"),
        F.col("weathersit").alias("weather_code"),
        F.when(F.col("weathersit") == 1, "clear")
         .when(F.col("weathersit") == 2, "mist")
         .otherwise("rain_snow").alias("weather_group"),
        F.round(F.col("temp") * 41, 1).alias("temp_c"),
        F.round(F.col("atemp") * 50, 1).alias("feels_like_c"),
        F.when(F.col("hum") == 0, None).otherwise(F.round(F.col("hum") * 100, 0)).alias("humidity_pct"),
        F.when(F.col("windspeed") == 0, None).otherwise(F.round(F.col("windspeed") * 67, 1)).alias("wind_kmh"),
        "casual", "registered", "cnt",
    )
)

spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.bike_silver")
silver.writeTo("polaris.bike_silver.hourly").partitionedBy(F.col("year")).createOrReplace()
(spark.createDataFrame(checks, "check_name string, affected_rows int, action string")
 .writeTo("polaris.bike_silver.quality_report").createOrReplace())

print(f"Transformation + ecriture Iceberg : {time.time() - T1:.1f} s")
print("Tables du namespace polaris.bike_silver :")
spark.sql("SHOW TABLES IN polaris.bike_silver").show(truncate=False)
spark.sql("""
    SELECT weather_group, count(*) AS hours, sum(cnt) AS rentals
    FROM polaris.bike_silver.hourly GROUP BY weather_group ORDER BY hours DESC
""").show()
spark.sql("SELECT snapshot_id, committed_at, operation FROM polaris.bike_silver.hourly.snapshots").show(truncate=False)
spark.sql("SELECT partition, record_count, file_size_in_bytes FROM polaris.bike_silver.hourly.files").show(truncate=False)
print(f"Duree totale du job Spark : {time.time() - T0:.1f} s")
spark.stop()
