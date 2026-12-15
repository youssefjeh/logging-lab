#!/bin/bash
# Recree tout le lab dans une nouvelle session KodeKloud.
# Kafka : a la main. Vector, Fluent Bit et applis : par Fleet (GitOps).
set -e
SITE="${1:-lab-a}"     # usage : ./redeploy.sh [lab-a|lab-b]

echo "== 1. Stockage (local-path)"
kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.30/deploy/local-path-storage.yaml
kubectl patch storageclass local-path -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'

echo "== 2. Kafka + topics"
kubectl apply -k kafka/
kubectl rollout status sts/kafka -n kafka --timeout=300s
for t in logs-app logs-audit logs-cluster; do
  kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1
done

echo "== 3. Fleet"
helm repo add fleet https://rancher.github.io/fleet-helm-charts/ 2>/dev/null || true
helm repo update
helm upgrade --install -n cattle-fleet-system --create-namespace --wait fleet-crd fleet/fleet-crd
helm upgrade --install -n cattle-fleet-system --create-namespace --wait fleet fleet/fleet

echo "== 4. Label de site sur le cluster Fleet 'local' : site=$SITE"
until kubectl get clusters.fleet.cattle.io local -n fleet-local >/dev/null 2>&1; do
  echo "   attente de l'enregistrement du cluster local..."; sleep 5
done
kubectl label clusters.fleet.cattle.io local -n fleet-local site="$SITE" --overwrite

echo "== 5. GitRepo -> Fleet deploie Vector puis Fluent Bit"
kubectl apply -f fleet/gitrepo.yaml
until kubectl get ds fluent-bit -n logging >/dev/null 2>&1; do
  echo "   attente de Fleet (Vector puis Fluent Bit)..."; sleep 10
done
kubectl rollout status sts/vector -n logging --timeout=300s
kubectl rollout status ds/fluent-bit -n logging --timeout=300s

echo "== 6. Applis de test (deployees par Fleet : bundle demo-apps, overlay s1)"
until kubectl get deploy app-file -n demo >/dev/null 2>&1; do
  echo "   attente de Fleet (applis)..."; sleep 10
done
kubectl rollout status deploy/app-file -n demo --timeout=300s

echo
kubectl get gitrepo,bundles -n fleet-local
echo
echo "== Termine. Lance : sleep 60 && ./check-trx.sh"
