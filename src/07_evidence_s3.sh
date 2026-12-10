#!/usr/bin/env bash
# Etape 7 (preuve) : contenu du bucket S3 apres execution du pipeline.
#   - couche raw (fichiers d'origine)  - couche processed (exports CSV / Parquet)
#   - tables Iceberg silver et gold (resume par table : nombre de fichiers et taille)
set -uo pipefail
: "${S3_RAW:?lancer via src/run_step.sh}"
BUCKET="s3://$LAB_BUCKET_NAME"

echo "--- RAW : $S3_RAW/"
aws s3 ls --summarize "$S3_RAW/"

echo; echo "--- PROCESSED : $S3_PROCESSED/"
aws s3 ls --recursive --summarize "$S3_PROCESSED/"

for ns in bike_silver bike_gold; do
  echo; echo "--- tables Iceberg $BUCKET/warehouse/$ns/ (fichiers par table et par type)"
  aws s3 ls --recursive "$BUCKET/warehouse/$ns/" | awk -v ns="$ns" '
    { split($4, p, "/"); key = p[3] " (" p[4] ")"; n[key]++; s[key] += $3; tn++; ts += $3 }
    END { for (k in n) printf "  %-40s %5d fichiers %12d octets\n", k, n[k], s[k];
          printf "  TOTAL %-34s %5d fichiers %12d octets\n", ns, tn, ts }' | sort
done
