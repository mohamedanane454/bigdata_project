#!/usr/bin/env bash
# Lance tout le pipeline dans l'ordre. Chaque etape est rejouable (tables CREATE OR REPLACE).
set -e
cd "$(dirname "$0")/.."
for step in 01_ingest_raw.sh 02_spark_silver 03_trino_gold 04_verify_duckdb 05_spark_scale_x100 06_benchmarks; do
  ./src/run_step.sh "$step"
done
