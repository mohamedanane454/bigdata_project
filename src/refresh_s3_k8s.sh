#!/usr/bin/env bash
# Les identifiants S3 d'Onyxia sont temporaires. Apres avoir colle le nouveau script S3 du compte
# Onyxia (profil "default"), ce script les donne a Polaris et a Trino (secret polaris-s3) puis
# redemarre les deux pods. Usage : ./src/refresh_s3_k8s.sh
set -euo pipefail
SRC="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SRC/00_env.sh"
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/" >/dev/null   # verifie que les identifiants marchent

set +x   # ne jamais afficher les identifiants
kubectl create secret generic polaris-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl scale deployment/polaris deployment/trino-coordinator --replicas=0
sleep 20
kubectl scale deployment/polaris --replicas=1
kubectl rollout status deployment/polaris --timeout=300s
kubectl scale deployment/trino-coordinator --replicas=1
kubectl rollout status deployment/trino-coordinator --timeout=300s
# un pod evince (manque de memoire sur le noeud) compte encore dans le quota "pods" : on le supprime
kubectl delete pod --field-selector=status.phase=Failed --ignore-not-found
for i in $(seq 1 40); do curl -s http://trino:8080/v1/info | grep -q '"starting":false' && break; sleep 5; done
kubectl get pods
