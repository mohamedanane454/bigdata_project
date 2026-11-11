#!/usr/bin/env bash
# Etape 1 : telecharger le dataset UCI Bike Sharing et le deposer tel quel dans S3 (couche raw).
set -euo pipefail
: "${S3_RAW:?source src/00_env.sh d'abord}"

URL="https://archive.ics.uci.edu/static/public/275/bike+sharing+dataset.zip"
WORK="$(mktemp -d)"
cd "$WORK"

echo "--- telechargement : $URL"
curl -fsSL -o bike_sharing_dataset.zip "$URL"
sha256sum bike_sharing_dataset.zip
unzip -o -q bike_sharing_dataset.zip
ls -l --time-style=long-iso
echo "--- taille des donnees brutes (octets)"
du -cb bike_sharing_dataset.zip hour.csv day.csv Readme.txt
echo "--- nombre de lignes (en-tete compris)"
wc -l hour.csv day.csv

echo "--- envoi vers $S3_RAW/"
for f in bike_sharing_dataset.zip hour.csv day.csv Readme.txt; do
  aws s3 cp --only-show-errors "$f" "$S3_RAW/$f"
done
aws s3 ls --summarize "$S3_RAW/"
rm -rf "$WORK"
