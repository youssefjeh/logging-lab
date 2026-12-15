#!/bin/bash
set -e
echo "== 1. Stockage (local-path)"
kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.30/deploy/local-path-storage.yaml
kubectl patch storageclass local-path -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'

echo "== 2. Kafka + topics"
kubectl apply -k kafka/
kubectl rollout status sts/kafka -n kafka --timeout=300s
for t in logs-app logs-audit logs-cluster; do
  kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists --topic $t --partitions 3 --replication-factor 1
done

echo "== 3. Repos Helm"
helm repo add vector https://helm.vector.dev 2>/dev/null || true
helm repo add fluent https://fluent.github.io/helm-charts 2>/dev/null || true
helm repo update

echo "== 4. Vector (avant Fluent Bit)"
kubectl apply -f fluent-bit/namespace.yaml
helm upgrade --install vector vector/vector -n logging -f vector/values.yaml
kubectl rollout status sts/vector -n logging --timeout=300s

echo "== 5. Fluent Bit"
helm upgrade --install fluent-bit fluent/fluent-bit --version 0.59.0 -n logging -f fluent-bit/values.yaml
kubectl rollout status ds/fluent-bit -n logging --timeout=300s

echo "== 6. Applis de test"
kubectl apply -k apps/
kubectl rollout status deploy/app-file -n demo --timeout=300s

echo "== Termine. Lance ./check-trx.sh dans 1 minute."
