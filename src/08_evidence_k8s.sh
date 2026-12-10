#!/usr/bin/env bash
# Etape 8 (preuve) : composants Kubernetes du pipeline dans le namespace Onyxia
# (Polaris + sa base PostgreSQL, Trino, et le pod VSCode-PySpark qui lance Spark et DuckDB).
set -uo pipefail
K="kubectl --request-timeout=60s"

echo "--- pods du namespace $KUBERNETES_NAMESPACE"
$K get pods -o custom-columns='NOM:.metadata.name,STATUT:.status.phase,NOEUD:.spec.nodeName,DEBUT:.status.startTime'

echo; echo "--- deploiements et statefulsets (image, CPU demandee, memoire max)"
$K get deploy,statefulset -o custom-columns='NOM:.metadata.name,PRETS:.status.readyReplicas,IMAGE:.spec.template.spec.containers[0].image,CPU_REQ:.spec.template.spec.containers[0].resources.requests.cpu,MEM_LIM:.spec.template.spec.containers[0].resources.limits.memory'

echo; echo "--- quota du namespace"
$K describe resourcequota | tail -n 7

echo; echo -n "--- Trino : "
curl -s -m 10 "http://$TRINO_HOST:$TRINO_PORT/v1/info" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print("version", d["nodeVersion"]["version"], "| state", d["state"], "| uptime", d["uptime"])'
echo -n "--- Polaris : "
curl -s -m 10 "http://polaris-mgmt:8182/q/health" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print("health", d["status"], "|", ", ".join(c["name"] + "=" + c["status"] for c in d.get("checks", [])))'
