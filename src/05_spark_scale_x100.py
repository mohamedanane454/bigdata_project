"""Etape 5 (initiative) : simulation d'un dataset 100 fois plus grand.

Duplique la table silver 100 fois (copie k decalee de k*2 ans) dans polaris.bike_silver.hourly_x100,
pour mesurer ensuite le comportement des moteurs sur ~1,7 million de lignes (etape 6).
Les donnees brutes ne changent pas : seule une table derivee est creee.
Lance par : ./src/run_step.sh 05_spark_scale_x100
"""
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

T0 = time.time()

POLARIS_URI = os.environ["POLARIS_URI"]
spark = (
    SparkSession.builder.appName("bigdata-project-x100").master("local[*]")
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
    .config("spark.sql.catalog.polaris.warehouse", os.environ["POLARIS_CATALOG"])
    .config("spark.sql.catalog.polaris.credential", os.environ["POLARIS_DEV_CREDENTIAL"])
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print(f"Spark {spark.version} pret en {time.time() - T0:.1f} s")

T1 = time.time()
silver = spark.table("polaris.bike_silver.hourly")
copies = spark.range(100).select(F.col("id").cast("int").alias("k"))
x100 = (silver.crossJoin(copies)
        .withColumn("year", F.col("year") + 2 * F.col("k"))
        .withColumn("ts", F.col("ts") + F.expr("make_interval(2 * k)"))
        .withColumn("date", F.to_date("ts"))
        .drop("k"))
x100.writeTo("polaris.bike_silver.hourly_x100").partitionedBy(F.col("year")).createOrReplace()
print(f"Ecriture de hourly_x100 : {time.time() - T1:.1f} s")
spark.sql("SELECT count(*) AS lignes, count(DISTINCT year) AS annees FROM polaris.bike_silver.hourly_x100").show()
spark.sql("""SELECT count(*) AS fichiers, round(sum(file_size_in_bytes) / 1e6, 1) AS taille_mo
             FROM polaris.bike_silver.hourly_x100.files""").show()
print(f"Duree totale du job Spark : {time.time() - T0:.1f} s")
spark.stop()
