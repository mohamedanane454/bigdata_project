#!/usr/bin/env bash
# Etape 8 (preuve) : services Kubernetes utilises par le pipeline dans le namespace Onyxia
# (Polaris + sa base PostgreSQL, Trino, et le pod VSCode-PySpark qui lance Spark et DuckDB).
set -uo pipefail
K="kubectl --request-timeout=60s"

echo "--- pods et services du namespace $KUBERNETES_NAMESPACE"
$K get pods -o wide
echo
$K get deploy,statefulset,svc

echo; echo "--- ressources demandees par Trino et Polaris"
$K get deploy -o custom-columns='DEPLOIEMENT:.metadata.name,IMAGE:.spec.template.spec.containers[0].image,CPU_REQ:.spec.template.spec.containers[0].resources.requests.cpu,MEM_LIM:.spec.template.spec.containers[0].resources.limits.memory'

echo; echo "--- Trino repond (coordinateur)"
curl -s -m 10 "http://$TRINO_HOST:$TRINO_PORT/v1/info"; echo
echo "--- Polaris repond (health)"
curl -s -m 10 -o /dev/null -w "HTTP %{http_code}\n" "http://polaris:8182/q/health" \
  || curl -s -m 10 -o /dev/null -w "HTTP %{http_code}\n" "$POLARIS_URI/api/catalog/v1/config"
