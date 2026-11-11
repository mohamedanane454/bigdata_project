# Variables d'environnement du projet (a sourcer : `source src/00_env.sh`).
# Aucun secret n'est ecrit ici : les identifiants viennent du profil AWS d'Onyxia
# et du fichier de credentials Polaris cree au module 09.

export PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Identifiants S3 temporaires d'Onyxia (profil "default" mis a jour avec le script du compte Onyxia)
eval "$(aws configure export-credentials --profile default --format env)"
export AWS_REGION="us-east-1"

# Bucket et prefixes du projet
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
export S3_RAW="s3://$LAB_BUCKET_NAME/bigdata_project/raw/bike_sharing"
export S3_PROCESSED="s3://$LAB_BUCKET_NAME/bigdata_project/processed"

# Catalogue Iceberg Polaris (module 09) et Trino (module 10)
export POLARIS_URI="http://polaris:8181"
export POLARIS_CATALOG="$LAB_BUCKET_NAME"
export TRINO_HOST="trino"
export TRINO_PORT="8080"

# Credentials des principaux Polaris (dev / analyst), crees par le bootstrap du module 09
POLARIS_CREDENTIALS_FILE="${POLARIS_CREDENTIALS_FILE:-/home/onyxia/work/polaris-lab/.polaris-credentials.env}"
[ -f "$POLARIS_CREDENTIALS_FILE" ] || POLARIS_CREDENTIALS_FILE="/home/onyxia/.polaris-credentials.env"
set -a; . "$POLARIS_CREDENTIALS_FILE"; set +a
