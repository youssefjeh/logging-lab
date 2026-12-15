#!/bin/bash
# Lit logs-app depuis le debut pendant 45 s et cherche les TRX manquantes
timeout 45 kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic logs-app --from-beginning 2>/dev/null \
  | grep -o 'TRX id=[0-9]*' | cut -d= -f2 | sort -n | uniq > /tmp/ids.txt

echo "TRX recues : $(wc -l < /tmp/ids.txt)   de $(head -1 /tmp/ids.txt) a $(tail -1 /tmp/ids.txt)"
awk 'NR>1 && $1!=prev+1 {print "  TROU : de", prev+1, "a", $1-1} {prev=$1}' /tmp/ids.txt
echo "(aucune ligne TROU = aucun log perdu)"
