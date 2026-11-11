#!/usr/bin/env bash
# Lance une etape du pipeline avec un en-tete (namespace Onyxia + date/heure)
# et garde la trace d'execution dans evidence/logs/<etape>.log
# Usage : ./src/run_step.sh <etape>   (ex : ./src/run_step.sh 01_ingest_raw)
set -o pipefail
STEP="$1"
SRC="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SRC/00_env.sh"
mkdir -p "$PROJECT_DIR/evidence/logs"
LOG="$PROJECT_DIR/evidence/logs/$STEP.log"

{
  echo "=== Onyxia namespace: $KUBERNETES_NAMESPACE | $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M:%S %Z') | etape: $STEP ==="
  START=$(date +%s%N)
  case "$STEP" in
    *.sh) bash "$SRC/$STEP" ;;
    02_*|05_*)
      spark-submit --master 'local[2]' --driver-memory 512m --conf spark.sql.shuffle.partitions=4 --conf spark.ui.enabled=false \
        --conf "spark.driver.extraJavaOptions=-XX:+UseSerialGC -XX:TieredStopAtLevel=1 -XX:ReservedCodeCacheSize=64m -XX:MaxDirectMemorySize=128m -Xss512k" \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 \
        --conf spark.ui.showConsoleProgress=false \
        "$SRC/$STEP.py" 2> "$PROJECT_DIR/evidence/logs/$STEP.spark-stderr.log" ;;
    *) (cd "$PROJECT_DIR" && uv run python "$SRC/$STEP.py") ;;
  esac
  RC=$?
  END=$(date +%s%N)
  printf "=== fin %s | code retour %s | duree totale %s ms | %s ===\n" "$STEP" "$RC" "$(( (END - START) / 1000000 ))" "$(TZ=Europe/Paris date '+%Y-%m-%d %H:%M:%S %Z')"
  exit "$RC"
} 2>&1 | tee "$LOG"
