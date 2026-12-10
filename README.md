# Effet de la météo sur les locations de vélos – Framework Big Data (ING4 Gr06)

**Auteurs :** ANANE Mohamed, BOUZIANE Yassine (binôme, ING4 groupe 06)

**Prérequis :** service Onyxia `vscode-pyspark` (namespace `user-m-anane-ece`), profil AWS `default` à jour (script S3 du compte Onyxia), Polaris déployé (module 09, `k8s/polaris`) et Trino 480 déployé (module 10, `k8s/trino`) avec le secret `polaris-s3` à jour, fichier `/home/onyxia/work/polaris-lab/.polaris-credentials.env` (principaux `dev`/`analyst`), `uv`, `spark-submit` et `duckdb` (fournis par l'image).

**Dataset :** UCI *Bike Sharing* (Capital Bikeshare, Washington DC, 2011-2012) – https://archive.ics.uci.edu/dataset/275/ (zip : https://archive.ics.uci.edu/static/public/275/bike+sharing+dataset.zip), licence CC BY 4.0, DOI 10.24432/C5W894, téléchargé le 11/11/2026 puis de nouveau le 10/12/2026 (fichier identique, SHA-256 du zip `b70182d0…845401`), taille brute 1 499 904 octets (≈ 1,5 Mo : zip 279 992 o, hour.csv 1 156 736 o / 17 379 lignes, day.csv 57 569 o / 731 lignes, Readme.txt 5 607 o).

**Problème :** de combien la météo dégradée (brume, pluie/neige) fait-elle baisser les locations horaires de vélos par rapport à un temps clair ? La baisse est-elle plus forte pour les usagers occasionnels que pour les abonnés ? On compare à heure de la journée et type de jour (ouvré / non ouvré) identiques, pour ne pas confondre l'effet de la météo avec celui du calendrier.

**Chemins S3 (bucket `user-m-anane-ece`) :**
- brut : `s3://user-m-anane-ece/bigdata_project/raw/bike_sharing/` (zip, hour.csv, day.csv, Readme.txt)
- silver (Iceberg, catalogue Polaris, namespace `bike_silver`) : `s3://user-m-anane-ece/warehouse/bike_silver/` (tables `hourly`, `quality_report`, `hourly_x100`)
- gold (Iceberg, namespace `bike_gold`) : `s3://user-m-anane-ece/warehouse/bike_gold/` (tables `hourly_profile`, `weather_impact`)
- exports : `s3://user-m-anane-ece/bigdata_project/processed/` (`weather_impact.csv`, `benchmarks.csv`, `alt_duckdb/hourly.parquet`)

**Reproduction :**
```bash
git clone https://github.com/mohamedanane454/bigdata_project.git && cd bigdata_project
uv sync                                   # trino, duckdb, pandas
# identifiants S3 expires : coller le script S3 du compte Onyxia (profil default), puis
./src/refresh_s3_k8s.sh                   # met a jour le secret polaris-s3, redemarre Polaris et Trino
./src/run_step.sh 01_ingest_raw.sh        # telechargement + depot brut sur S3
./src/run_step.sh 02_spark_silver         # Spark : controles qualite + tables Iceberg silver (Polaris)
./src/run_step.sh 03_trino_gold           # Trino : tables gold + export CSV du resultat final
./src/run_step.sh 04_verify_duckdb        # DuckDB : verification independante depuis le CSV brut
./src/run_step.sh 05_spark_scale_x100     # (initiative) table silver x100
./src/run_step.sh 06_benchmarks           # mesures des alternatives et du volume x100
./src/run_step.sh 07_evidence_s3.sh       # preuve : contenu S3 (raw, processed, tables Iceberg)
./src/run_step.sh 08_evidence_k8s.sh      # preuve : pods Polaris / Trino du namespace
# ou tout d'un coup : ./src/run_all.sh
```
Chaque étape est rejouable (tables en `CREATE OR REPLACE`, fichiers S3 écrasés) : en cas d'échec, corriger puis relancer la même étape. Chaque exécution écrit sa trace horodatée dans `evidence/logs/<etape>.log`. Dernière exécution complète : 10/12/2026 (toutes les étapes en code retour 0). Les captures numérotées sont dans `evidence/` (01 ingestion, 02 Spark silver, 03 Trino gold, 04 vérification DuckDB, 05 table x100, 06 mesures, 07 contenu S3, 08 pods Kubernetes, 09 et 10 bucket raw et processed vus dans l interface Onyxia), le code dans `src/`, les manifests Helm/Kubernetes dans `k8s/`.
