# logging-lab — Puits de logs Kubernetes : Fluent Bit → Vector → Kafka

Lab d'apprentissage construit **from scratch** sur un cluster KodeKloud, pour comprendre pas à pas
une architecture de collecte de logs réelle (Fluent Bit + sidecar + Vector + Kafka), avant de la
mettre en place en entreprise.

> Principe : chaque outil est ajouté **parce qu'il résout un problème précis**.
> Pour chaque étape : **Outil → Problématique → Solution → Vérification → À retenir**.

---

## Sommaire

1. [Architecture finale](#1-architecture-finale)
2. [Environnement du lab](#2-environnement-du-lab)
3. [Structure du repo](#3-structure-du-repo)
4. [Étape 1 — Préparer le lab et le repo](#étape-1--préparer-le-lab-et-le-repo)
5. [Étape 2 — Applis de test : d'où viennent les logs](#étape-2--applis-de-test--doù-viennent-les-logs)
6. [Étape 3 — Kafka : la destination](#étape-3--kafka--la-destination)
7. [Étape 4 — Fluent Bit en DaemonSet : la collecte](#étape-4--fluent-bit-en-daemonset--la-collecte)
8. [Étape 5 — Le sidecar : les logs écrits dans des fichiers](#étape-5--le-sidecar--les-logs-écrits-dans-des-fichiers)
9. [Étape 6 — Vector : tri et routage centralisés](#étape-6--vector--tri-et-routage-centralisés)
10. [Étape 7 — Tests de panne : ne perdre aucun log](#étape-7--tests-de-panne--ne-perdre-aucun-log)
11. [Étape 8 — Fleet : déploiement GitOps et targetCustomizations](#étape-8--fleet--déploiement-gitops-et-targetcustomizations)
12. [Étape 9 — Variante Kustomize : clusterName + overlays s1/s2](#étape-9--variante-kustomize--clustername--overlays-s1s2)
11. [Tableau récapitulatif : outil → problème → solution](#tableau-récapitulatif--outil--problème--solution)
12. [Pièges rencontrés](#pièges-rencontrés)
13. [Redéployer le lab de zéro (nouvelle session)](#redéployer-le-lab-de-zéro-nouvelle-session)
14. [Lien avec le projet réel](#lien-avec-le-projet-réel)
15. [Prochaines étapes](#prochaines-étapes)

---

## 1. Architecture finale

```
┌──────────────────────────────── Cluster Kubernetes ────────────────────────────────┐
│                                                                                     │
│  Namespace demo                                                                     │
│   ├─ app-stdout (x2)      → écrit ses logs sur stdout/stderr                        │
│   └─ app-file                                                                       │
│        ├─ app             → écrit /logs/transaction.log et /logs/audit.log          │
│        └─ logs-shipper    → sidecar Fluent Bit : lit les fichiers → stdout (JSON)   │
│                                    │                                                │
│                                    ▼                                                │
│  Sur chaque node : /var/log/containers/*.log   +   journald (kubelet, containerd)  │
│                                    │                                                │
│  Namespace logging                 ▼                                                │
│   ├─ Fluent Bit (DaemonSet, 1 pod/node) → collecte + métadonnées Kubernetes        │
│   │        buffer disque : /var/lib/fluent-bit (sur le node)                        │
│   │                                │  HTTP :8080 (JSON lines)                       │
│   │                                ▼                                                │
│   └─ Vector (StatefulSet, 1 replica) → classe, route, bufferise (PVC 5Gi)          │
│                                    │                                                │
│  Namespace kafka                   ▼                                                │
│   └─ Kafka (KRaft, 1 broker)  topics : logs-app | logs-audit | logs-cluster        │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

| Type de log | Collecté par | Topic Kafka |
|---|---|---|
| stdout/stderr des applis (`demo`) | Fluent Bit (node) | `logs-app` (`log_type: stdout`) |
| `transaction.log` (fichier) | sidecar → Fluent Bit (node) | `logs-app` (`log_type: transaction`) |
| `audit.log` (fichier) | sidecar → Fluent Bit (node) | `logs-audit` (`log_type: audit`) |
| autres pods (kube-system, kafka…) | Fluent Bit (node) | `logs-cluster` |
| kubelet, containerd (journald) | Fluent Bit (node) | `logs-cluster` |

---

## 2. Environnement du lab

| Élément | Valeur |
|---|---|
| Plateforme | KodeKloud playground |
| Cluster | kubeadm, 3 nodes (`controlplane`, `node01`, `node02`) |
| Kubernetes | v1.37.0 |
| OS / runtime | Ubuntu 22.04, containerd 2.2.3 |
| Helm | v3.22.1 |
| StorageClass | `local-path` (rancher/local-path-provisioner v0.0.30) |
| Kafka | `apache/kafka:3.9.0` (KRaft, 1 broker) |
| Fluent Bit | chart `fluent/fluent-bit` **0.59.0**, image **5.2.1** |
| Vector | chart `vector/vector` **0.64.0**, image `0.64.0-distroless-libc` |
| Fleet | chart `fleet/fleet` (standalone, sans Rancher) — version : `helm list -n cattle-fleet-system` |

> ⚠️ Différence avec un cluster RKE2 : sur **kubeadm**, le kubelet écrit dans **journald**.
> Sur **RKE2**, il écrit dans un fichier (`/var/lib/rancher/rke2/agent/logs/kubelet.log`).

---

## 3. Structure du repo

```
logging-lab/
├── README.md
├── redeploy.sh               # recrée tout le lab dans une nouvelle session
├── check-trx.sh              # script de vérification : détecte les logs perdus
├── apps/                     # applis de test (namespace demo) = bundle Fleet "demo-apps"
│   ├── fleet.yaml            # clusterName -> overlay kustomize (s1 / s2)
│   ├── kustomization.yaml    # BASE
│   ├── s1/kustomization.yaml # overlay site lab-a
│   ├── s2/kustomization.yaml # overlay site lab-b
│   ├── namespace.yaml
│   ├── app-stdout.yaml
│   ├── app-file.yaml         # appli + sidecar logs-shipper
│   └── logs-shipper-config.yaml
├── kafka/                    # destination
│   ├── kustomization.yaml
│   ├── namespace.yaml
│   └── kafka.yaml
├── fluent-bit/               # collecteur (namespace logging)
│   ├── namespace.yaml
│   ├── values.yaml           # config commune à tous les sites
│   └── fleet/
│       └── fleet.yaml        # bundle Fleet : chart, version, valeurs par site
├── vector/                   # agrégateur
│   ├── values.yaml
│   └── fleet/
│       └── fleet.yaml
└── fleet/
    └── gitrepo.yaml          # dit à Fleet quel repo / quels dossiers surveiller
```

> Kafka reste déployé à la main (`kubectl apply -k`).
> Vector, Fluent Bit (Helm) et les applis de test (Kustomize) sont déployés par **Fleet**.

---

## Étape 1 — Préparer le lab et le repo

**Outil :** playground KodeKloud + repo GitHub.

**Problématique :**
- Ne pas faire ses essais sur les clusters de l'entreprise.
- Les sessions KodeKloud sont **limitées dans le temps** : le lab est effacé à la fin.

**Solution :**
- Tout est décrit dans des fichiers YAML versionnés sur **GitHub** → on redéploie tout en quelques
  minutes à chaque nouvelle session (voir [Redéployer le lab](#redéployer-le-lab-de-zéro-nouvelle-session)).
- C'est déjà l'esprit **GitOps** : Git est la source de vérité.

**Vérification :**
```bash
kubectl get nodes -o wide
kubectl version && helm version
free -h && df -h /
```

**À retenir :**
- GitHub n'accepte plus les mots de passe : on utilise un **token**. Ne jamais le committer.
- Pour ne pas le retaper : `git config credential.helper 'cache --timeout=7200'`.

---

## Étape 2 — Applis de test : d'où viennent les logs

**Outil :** 2 Deployments `busybox` dans le namespace `demo`.

**Problématique :** comprendre **où** une appli peut écrire ses logs, et ce que Kubernetes en voit.

**Solution :** 2 applis qui imitent deux comportements réels :

| Appli | Écrit ses logs… |
|---|---|
| `app-stdout` | sur **stdout** (JSON `order created`) et **stderr** (`ERROR payment timeout`) |
| `app-file` | dans des **fichiers** : `/logs/transaction.log`, `/logs/audit.log` |

### Notion clé : stdout / stderr

- **stdout** = sortie standard d'un programme (ce qui s'afficherait à l'écran).
- **stderr** = sortie d'erreurs (canal séparé).
- Dans Kubernetes, un conteneur n'a pas d'écran : le runtime (**containerd**) capture stdout et
  stderr et les écrit sur le node dans :
  ```
  /var/log/containers/<pod>_<namespace>_<conteneur>-<id>.log
  ```
- C'est ce fichier que lit `kubectl logs`.

### Format CRI d'une ligne sur le node

```
2026-12-15T02:00:04.123456789Z stdout F {"level":"info","msg":"order created",...}
│                              │      │ └ le message de l'appli
│                              │      └ F = ligne complète (Full), P = morceau (Partial, ligne > ~16 Ko)
│                              └ canal : stdout ou stderr
└ horodatage du runtime
```

**Vérification :**
```bash
kubectl apply -k apps/
kubectl logs -n demo deploy/app-stdout --tail=5          # visible
kubectl logs -n demo deploy/app-file --tail=5            # seulement "alive", pas les TRX
kubectl exec -n demo deploy/app-file -- tail -3 /logs/transaction.log   # les TRX sont cachées ici
ssh node01 && sudo tail -3 /var/log/containers/app-stdout-*.log         # format CRI
```

**À retenir :**
- stdout/stderr → `/var/log/containers/` → **collecte automatique possible**.
- Fichiers dans le pod (emptyDir) → **invisibles** pour `kubectl logs` et pour les collecteurs.
  (Ils existent sur le node sous `/var/lib/kubelet/pods/<uid>/volumes/kubernetes.io~empty-dir/`,
  mais aucun outil ne les surveille.)
- stdout et stderr arrivent dans **le même fichier** ; seul le 2ᵉ champ (`stdout`/`stderr`) les distingue.

---

## Étape 3 — Kafka : la destination

**Outil :** Kafka `apache/kafka:3.9.0` en mode **KRaft** (sans ZooKeeper), 1 broker, StatefulSet.

**Problématique :** il faut une destination fiable qui stocke les logs et les sépare par catégorie.

**Solution :**
- Kafka = « boîte aux lettres » : des **producteurs** déposent des messages, des **consommateurs**
  les lisent. Les messages sont rangés par **topic**, découpés en **partitions**.
- 3 topics, comme dans le projet réel : `logs-app`, `logs-audit`, `logs-cluster` (3 partitions chacun).
- Données sur un **PVC** (`local-path`) pour survivre aux redémarrages.

### Prérequis : StorageClass

Un cluster kubeadm n'a pas de StorageClass par défaut :
```bash
kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.30/deploy/local-path-storage.yaml
kubectl patch storageclass local-path -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
```

### Paramètres importants de `kafka/kafka.yaml`

| Paramètre | Rôle |
|---|---|
| `clusterIP: None` | Service **headless** : le DNS `kafka-0.kafka.kafka.svc.cluster.local` pointe directement sur le pod |
| `KAFKA_PROCESS_ROLES=broker,controller` | un seul process fait broker + contrôleur (KRaft) |
| `KAFKA_ADVERTISED_LISTENERS` | l'adresse que Kafka **renvoie aux clients** pour la suite des échanges |
| `*_REPLICATION_FACTOR=1` | obligatoire avec 1 seul broker |
| `enableServiceLinks: false` | voir piège ci-dessous |

**Vérification :**
```bash
kubectl apply -k kafka/
kubectl get pods,pvc -n kafka
for t in logs-app logs-audit logs-cluster; do
  kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic $t --partitions 3 --replication-factor 1
done
# test manuel : producer puis consumer --from-beginning
```

**À retenir (pièges) :**
1. **`enableServiceLinks: false`** : Kubernetes injecte des variables d'env pour chaque Service
   (ex. `KAFKA_PORT=tcp://10.x.x.x:9092`). L'image `apache/kafka` transforme toute variable `KAFKA_*`
   en config → Kafka plante. Cette option coupe l'injection.
2. **`ADVERTISED_LISTENERS`** faux = la 1ʳᵉ connexion marche, mais l'envoi des messages échoue.
3. Pour consommer « en direct » : `--max-messages N` (et non `--timeout-ms` : tant que des messages
   arrivent, le consumer ne s'arrête jamais).

---

## Étape 4 — Fluent Bit en DaemonSet : la collecte

**Outil :** Fluent Bit (chart `fluent/fluent-bit` 0.59.0), en **DaemonSet** dans le namespace `logging`.

**Problématique :** récupérer automatiquement les logs de **tous** les conteneurs et des services
système, sur **tous** les nodes, et les enrichir (namespace, pod…).

**Solution :** un pod Fluent Bit par node, qui lit les fichiers du node.

### Le pipeline Fluent Bit

```
INPUT (lire) → FILTER (enrichir/modifier) → OUTPUT (envoyer)
         reliés par le TAG (Match)
```

| Bloc | Config | Rôle |
|---|---|---|
| INPUT `tail` | `Path /var/log/containers/*_demo_*.log`, `Tag app.*` | logs des applis |
| INPUT `tail` | `Path /var/log/containers/*.log`, `Exclude_Path ..._demo_...,..._logging_...`, `Tag kube.*` | logs des autres pods |
| INPUT `systemd` | `Systemd_Filter kubelet.service / containerd.service`, `Tag node.journal` | logs système (journald) |
| FILTER `kubernetes` | un par préfixe de tag (`app.`, `kube.`) | ajoute namespace, pod, conteneur, labels |
| FILTER `record_modifier` + `modify` | `Match node.journal` | garde 4 champs journald et les renomme |
| OUTPUT | `kafka` (étape 4), puis `http` vers Vector (étape 6) | envoi |

### Notions clés

- **Tag** : étiquette qui suit chaque log. `Tag app.*` devient
  `app.var.log.containers.app-stdout-xxx_demo_app-yyy.log`. Les `Match` choisissent les logs par tag
  → c'est tout le **routage** de Fluent Bit.
- **`Kube_Tag_Prefix`** : le filtre `kubernetes` lit le nom du pod **dans le tag** ; il doit savoir
  quel préfixe enlever → 2 préfixes = 2 filtres.
- **`multiline.parser cri`** : lit le format CRI (`date stdout F message`) et recolle les morceaux `P`.
- **`Merge_Log On`** : si le message est du JSON, ses champs deviennent de vrais champs
  (`level`, `order_id`…). `Keep_Log On` garde aussi la ligne brute dans `log`.
- **`DB`** : fichier qui retient la position de lecture → pas de relecture après un redémarrage.
- **`storage.type filesystem`** + **`Retry_Limit no_limits`** + `storage.total_limit_size 1G` :
  si la destination tombe, les logs attendent **sur le disque du node** (`/var/lib/fluent-bit`).

### Prérequis

- Namespace `logging` avec le label `pod-security.kubernetes.io/enforce: privileged`
  (Fluent Bit monte des dossiers du node en **hostPath**).
- `tolerations: - operator: Exists` : le node `controlplane` a le taint
  `node-role.kubernetes.io/control-plane:NoSchedule`. Sans toleration, pas de Fluent Bit dessus
  → perte des logs d'**etcd, kube-apiserver, kube-scheduler**…

**Vérification :**
```bash
kubectl apply -f fluent-bit/namespace.yaml
helm repo add fluent https://fluent.github.io/helm-charts && helm repo update
helm upgrade --install fluent-bit fluent/fluent-bit -n logging -f fluent-bit/values.yaml
kubectl get ds,pods -n logging -o wide        # 3 pods = 1 par node
kubectl logs -n logging -l app.kubernetes.io/name=fluent-bit --tail=20   # aucun [error]
```

Exemple de message reçu dans Kafka (abrégé) :
```json
{"time":"2026-12-15T02:17:53Z","stream":"stdout","_p":"F",
 "log":"{\"level\":\"info\",\"msg\":\"order created\",\"order_id\":563}",
 "level":"info","msg":"order created","order_id":563,
 "kubernetes":{"namespace_name":"demo","pod_name":"app-stdout-...","container_name":"app","host":"node01"}}
```

**À retenir :**
- `Exclude_Path ..._logging_...` : sinon Fluent Bit lit ses propres logs → **boucle infinie**.
- Les **TRX de `app-file` n'arrivent pas** : elles sont dans un fichier, pas sur stdout → étape 5.

---

## Étape 5 — Le sidecar : les logs écrits dans des fichiers

**Outil :** un 2ᵉ conteneur Fluent Bit (`logs-shipper`) **dans le pod** `app-file` = **sidecar**.

**Problématique :** `app-file` écrit ses logs métier (transactions, audit) dans des fichiers.
Le Fluent Bit du node ne les voit pas → **logs perdus**. On ne peut pas toujours modifier l'appli.

**Solution :**
```
Pod app-file
 ├─ app            → écrit /logs/transaction.log, /logs/audit.log
 └─ logs-shipper   → lit /logs/*.log → stdout {"message":"TRX id=5 ...","log_type":"transaction"}
                                          ↓
                     /var/log/containers/ → Fluent Bit du node (rien à changer) → ...
```

| Élément | Rôle |
|---|---|
| Volume `logs` (emptyDir) partagé | l'appli écrit, le sidecar lit |
| `readOnly: true` côté sidecar | **moindre privilège** : le sidecar ne peut ni effacer ni abîmer les logs |
| `Key message` | la ligne va dans `message` (et pas `log`) → pas de collision avec le `log` du node lors du `Merge_Log` |
| `modify ... Add log_type transaction/audit` | **étiquette** qui dit d'où vient la ligne |
| `DB /state/*.db` + `Read_from_Head On` | lit depuis le début au 1ᵉʳ démarrage, puis reprend où il s'est arrêté |
| `Output stdout`, `Format json_lines` | 1 ligne JSON par log sur stdout |
| `initContainers` + `restartPolicy: Always` | **sidecar natif** (K8s 1.29+) : démarre avant l'appli, s'arrête après |

**Vérification :**
```bash
kubectl apply -k apps/
kubectl get pods -n demo -l app=app-file                    # 2/2
kubectl logs -n demo deploy/app-file -c logs-shipper --tail=3
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic logs-app --max-messages 50 2>/dev/null \
  | grep '"log_type"' | tail -3
```

**À retenir :**
- Juste après un `apply`, `kubectl logs deploy/...` peut choisir l'**ancien** pod (en `Terminating`).
- **emptyDir** : si le pod est supprimé, les fichiers et la DB disparaissent → les lignes pas encore
  envoyées sont perdues. En production : **PVC** (`buffer.persistent: true` dans le projet réel),
  ce qui impose de recréer le StatefulSet (`kubectl delete sts <nom> --cascade=orphan`).
- La meilleure solution reste que l'appli écrive sur **stdout**.

---

## Étape 6 — Vector : tri et routage centralisés

**Outil :** Vector (chart `vector/vector`, `role: Aggregator` = StatefulSet + PVC), entre Fluent Bit et Kafka.

**Problématique :**
- Avec Fluent Bit seul, le tri se fait par tag, sur **chaque node** ; la logique est dispersée et limitée.
- On veut envoyer les lignes **audit** dans un topic dédié, à partir d'un **champ** (`log_type`), pas d'un tag.

**Solution :**
```
Fluent Bit (collecteur) ──HTTP:8080──► Vector (cerveau) ──► Kafka (3 topics)
```

### Le pipeline Vector : `sources → transforms → sinks` (reliés par `inputs:`)

| Composant | Type | Rôle |
|---|---|---|
| `fluent_bit` | source `http_server` :8080, `newline_delimited` + `json` | reçoit les logs de Fluent Bit |
| `classify` | transform `remap` (VRL) | ajoute `.kind` et complète `.log_type` |
| `by_type` | transform `route` | crée les sorties `by_type.app`, `by_type.audit`, `by_type.cluster` |
| `kafka_app` / `kafka_audit` / `kafka_cluster` | sinks `kafka` | 1 sink par topic, chacun avec un **buffer disque** |

### La logique de `classify`

```
si la ligne a déjà un log_type      → kind = app_file   (vient du sidecar, on garde son log_type)
sinon si namespace == demo          → kind = app_stdout, log_type = "stdout"
sinon                               → kind = cluster
```

> ⚠️ **L'ordre des `if` compte.** Les lignes du sidecar viennent **aussi** de `demo`.
> Si on testait `namespace == demo` en premier, une ligne AUDIT recevrait `log_type = "stdout"`
> (son étiquette `audit` serait écrasée) et partirait dans `logs-app` au lieu de `logs-audit`.
> Règle : **le cas le plus précis d'abord, le cas général ensuite.**

### Côté Fluent Bit

Le bloc `outputs:` est remplacé par un seul OUTPUT `http` vers `vector.logging.svc:8080`,
`Format json_lines`, avec le même buffer disque (`Retry_Limit no_limits`, `storage.total_limit_size 1G`).

**Ordre de déploiement :** Vector **d'abord**, puis rediriger Fluent Bit.
Dans l'autre ordre, Fluent Bit échouerait à envoyer, garderait les logs sur le disque des nodes et
réessaierait : pas de perte (dans la limite de 1 Go/node), mais des erreurs et un retard inutiles.

**Vérification :**
```bash
helm repo add vector https://helm.vector.dev && helm repo update
helm upgrade --install vector vector/vector -n logging -f vector/values.yaml
helm upgrade fluent-bit fluent/fluent-bit -n logging -f fluent-bit/values.yaml
# logs-audit : uniquement des AUDIT
# logs-app   : log_type stdout + transaction, aucun audit
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic logs-app --max-messages 50 2>/dev/null \
  | grep -o '"log_type":"[a-z]*"' | sort | uniq -c
```

**À retenir :**
- Une ligne `stderr` (`ERROR payment timeout`) arrive dans `logs-app` avec `log_type: stdout` ;
  le champ **`stream: "stderr"`** permettrait de la router ailleurs.
- Warning `by_type._unmatched has no consumers` : les événements qui ne correspondent à aucune
  route seraient jetés en silence → `reroute_unmatched: false` sur le `route`.

---

## Étape 7 — Tests de panne : ne perdre aucun log

**Outil :** `check-trx.sh` + pannes provoquées (`kubectl scale ... --replicas=0`).

**Problématique :** un puits de logs qui perd des logs à la première panne ne sert à rien.
Il faut **prouver** qu'on ne perd rien.

**Méthode :** les transactions ont des numéros consécutifs (`TRX id=1, 2, 3…`).
`check-trx.sh` lit tout `logs-app` depuis le début et affiche les numéros manquants (`TROU`).

```bash
./check-trx.sh
# TRX recues : 941   de 1 a 941
# (aucune ligne TROU = aucun log perdu)
```

### Résultats

| Test | Panne | Qui garde les logs pendant la panne | Résultat |
|---|---|---|---|
| Référence | — | — | 941 TRX, aucun trou ✅ |
| A | Kafka coupé 2 min | Vector (buffer) | 1058 TRX, aucun trou ✅ |
| B | Vector coupé 2 min | Fluent Bit, disque des nodes (`/var/lib/fluent-bit/storage`) | 1149 TRX, aucun trou ✅ |
| **C** | **Kafka coupé ~7-8 min** | **personne** | **TROU 1176 → 1260 : 85 transactions perdues** ❌ |
| C (après correctif) | Kafka coupé ~7-8 min | Vector (buffer disque) | aucun **nouveau** trou ✅ (seul l'ancien reste) |

### Analyse du test C

- Vector envoie à Kafka via la bibliothèque **librdkafka**, qui a **sa propre file en mémoire**.
- Règle par défaut de librdkafka : `message.timeout.ms = 300000` → un message non livré au bout de
  **5 minutes** est **abandonné**.
- Panne de ~8 min → les messages du **début** de la panne dépassent 5 min → **jetés** (≈ 3 min de logs = 85 TRX).
- **Indice observé** : pendant la panne, le PVC de Vector est passé de 3.8M à seulement 4.0M.
  Les logs n'étaient pas dans le buffer disque : Vector les avait déjà confiés à librdkafka (en mémoire).
  **Le buffer disque ne protégeait donc rien.**

### Correctif (dans chaque sink Kafka de `vector/values.yaml`)

```yaml
      message_timeout_ms: 0                      # ne jamais abandonner un message
      librdkafka_options:
        "queue.buffering.max.messages": "10000"  # petite file mémoire → le surplus reste sur le disque
```

- `message_timeout_ms: 0` : librdkafka attend Kafka indéfiniment.
- `queue.buffering.max.messages` : limite la file mémoire → évite l'OOM et garde les logs dans le
  buffer **disque**, qui survit à un redémarrage.

**À retenir :**
- Les **2 niveaux de sécurité** : buffer disque de Fluent Bit (sur chaque node) + buffer disque de
  Vector (PVC), avec `when_full: block` (bloquer plutôt que jeter).
- **Toujours tester avec une panne plus longue que 5 minutes.**
- Le trou de 85 TRX est **définitif** : ces logs sont perdus pour toujours.
- Livraison **au moins une fois** (*at-least-once*) : des doublons sont possibles après une panne
  (d'où le `uniq` dans le script), mais pas de pertes.

---

## Étape 8 — Fleet : déploiement GitOps et targetCustomizations

**Outil :** Fleet (chart `fleet/fleet`, mode **standalone** sans Rancher) + un `GitRepo`.

**Problématique :**
- Installer à la main avec `helm install` : personne ne sait exactement ce qui tourne, rien n'est tracé.
- Plusieurs sites/clusters avec des valeurs différentes → risque de dériver et d'oublier un cluster.

**Solution : GitOps.** Fleet surveille le repo Git et aligne le cluster sur la branche `main`.

| À la main (`helm install`) | GitOps avec Fleet |
|---|---|
| Quelqu'un lance une commande | Fleet surveille Git en continu (`pollingInterval: 30s`) |
| Pas de vérité unique | **Git = la vérité** |
| Une config par cluster, gérée à la main | **Un `fleet.yaml`** + `targetCustomizations` par site |

### Vocabulaire Fleet

| Objet | Rôle |
|---|---|
| **GitRepo** | « surveille ce repo, cette branche, ces dossiers (`paths`) » |
| **Bundle** | un dossier qui contient un `fleet.yaml` = une unité de déploiement (ici `logging-vector`, `logging-fluent-bit`) |
| **Cluster** (Fleet) | un cluster enregistré dans Fleet ; en standalone, le cluster lui-même s'appelle **`local`** (namespace `fleet-local`) |
| **BundleDeployment** | un bundle appliqué sur un cluster donné |
| **targetCustomizations** | valeurs différentes selon le cluster ciblé |

### Installation de Fleet

```bash
helm repo add fleet https://rancher.github.io/fleet-helm-charts/ && helm repo update
helm -n cattle-fleet-system install --create-namespace --wait fleet-crd fleet/fleet-crd
helm -n cattle-fleet-system install --create-namespace --wait fleet fleet/fleet
kubectl get clusters.fleet.cattle.io -n fleet-local          # cluster "local"
```

### Simuler 2 sites sur 1 cluster

On met un **label** sur le cluster Fleet, et les `targetCustomizations` choisissent les valeurs selon ce label :
```bash
kubectl label clusters.fleet.cattle.io local -n fleet-local site=lab-a
```
Vector ajoute le site à chaque log (1ʳᵉ ligne de `classify`) :
```
.site = get_env_var("SITE") ?? "unknown"
```

### `vector/fleet/fleet.yaml` (principe)

```yaml
name: logging-vector              # nom fixe du bundle (utilisé par dependsOn)
defaultNamespace: logging
helm:
  repo: https://helm.vector.dev
  chart: vector
  version: "0.64.0"
  releaseName: vector
  valuesFiles:
    - ../values.yaml              # config commune (dossier parent)
targetCustomizations:             # 1re entrée qui correspond = gagnante
  - name: lab-a
    clusterSelector: {matchLabels: {site: lab-a}}
    helm: {values: {env: [{name: SITE, value: lab-a}]}}
  - name: lab-b
    clusterSelector: {matchLabels: {site: lab-b}}
    helm: {values: {env: [{name: SITE, value: lab-b}]}}
  - name: default                 # filet de sécurité
    clusterSelector: {}
    doNotDeploy: true
```

`fluent-bit/fleet/fleet.yaml` suit le même modèle, avec en plus :
- `namespaceLabels: pod-security.kubernetes.io/enforce: privileged` (label posé par Fleet sur le namespace) ;
- `dependsOn: - name: logging-vector` → Fluent Bit n'est déployé **qu'une fois Vector prêt**
  (on avait appris l'ordre « Vector d'abord » à l'étape 6 : Fleet le garantit).

### `fleet/gitrepo.yaml`

```yaml
apiVersion: fleet.cattle.io/v1alpha1
kind: GitRepo
metadata:
  name: logging-lab
  namespace: fleet-local
spec:
  repo: https://github.com/youssefjeh/logging-lab.git
  branch: main
  pollingInterval: 30s
  paths:
    - vector/fleet
    - fluent-bit/fleet
```

### Bascule « manuel → Fleet »

Fleet ne reprend pas une release Helm installée par quelqu'un d'autre → on la supprime d'abord :
```bash
helm uninstall fluent-bit vector -n logging     # le PVC de Vector et l'état de Fluent Bit (hostPath) restent
git add . && git commit -m "etape 8: Fleet" && git push
kubectl apply -f fleet/gitrepo.yaml
```

**Vérification :**
```bash
kubectl get gitrepo,bundles -n fleet-local      # 2/2, bundles 1/1
helm list -n logging                             # releases recréées par Fleet
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic logs-app --max-messages 20 2>/dev/null \
  | grep -o '"site":"[a-z-]*"' | sort | uniq -c
```

On a observé dans le `GitRepo` :
`WaitingForDependency ... logging-vector` → puis `daemonset fluent-bit [progressing]` → puis `2/2`.

### Expériences

| Expérience | Commande | Résultat observé |
|---|---|---|
| Site `lab-a` | label `site=lab-a` | 20/20 messages `"site":"lab-a"` ✅ |
| Passage en `lab-b` | `label ... site=lab-b --overwrite` | Vector redémarre seul, messages `"site":"lab-b"` ✅ (aucune commande Helm) |
| **Retrait du label** | `label ... site-` | **Fleet désinstalle Vector et Fluent Bit** ⚠️ |
| Remise du label + `check-trx.sh` | `label ... site=lab-a` | tout revient, **aucun trou** ✅ |

### Pourquoi le retrait du label a tout supprimé

Sans label, `lab-a` et `lab-b` ne correspondent plus ; seule l'entrée `default`
(`clusterSelector: {}` = tous les clusters) correspond, avec `doNotDeploy: true`.
Pour Fleet, ce cluster ne doit **rien** avoir → il **désinstalle**.

> ⚠️ **Dans Fleet, « ne plus rien cibler » = « supprimer »**, pas « ne rien toucher ».
> Une faute de frappe dans un label, un chemin du GitRepo ou un nom de cluster peut faire
> disparaître la stack de logs en production. (Même piège que dans le projet de référence.)

### Pourquoi aucun log n'a été perdu pendant la suppression

- L'état de Fluent Bit (fichiers `.db` = positions de lecture, buffer) est sur le **node**
  (`/var/lib/fluent-bit`, hostPath), pas dans le pod → les nouveaux pods reprennent où les anciens s'étaient arrêtés.
- Les logs ont attendu sur le disque : `/var/log/containers/*.log` existe toujours sans Fluent Bit.
- Le PVC de Vector n'est pas supprimé par `helm uninstall` (PVC de StatefulSet).
- ⚠️ Limite : le kubelet **fait tourner** ces fichiers (≈ 10 Mo, 5 fichiers par défaut) :
  une absence très longue de Fluent Bit ferait perdre les plus anciens.

### `clusterSelector` ou `clusterName` ?

| | `clusterSelector` (le lab) | `clusterName` (projet réel : `clusterName: c-lab-a`) |
|---|---|---|
| Cible | les clusters qui ont **un label** | **un cluster précis**, par son nom Fleet (dans Rancher : `c-xxxxx`) |
| Avantage | 1 règle pour plusieurs clusters | impossible de viser le mauvais cluster |
| Risque | label oublié/retiré → plus ciblé | cluster recréé avec un autre ID → plus ciblé |

Variante vue dans le projet réel : `kustomize: dir: s1` au lieu de `helm: values:` →
même principe, mais on applique un **overlay Kustomize** différent par site.

**À retenir :**
- **DaemonSet** = 1 pod par node (3 nodes → 3 Fluent Bit) ; **StatefulSet `replicas: 1`** = 1 seul Vector.
- `dependsOn` garantit l'ordre de déploiement.
- Le `GitRepo` doit pouvoir lire le repo : public pour le lab, sinon `clientSecretName` (token).
- Le filet `doNotDeploy: true` protège contre un déploiement non prévu… mais il **supprime** aussi.

---

## Étape 9 — Variante Kustomize : clusterName + overlays s1/s2

**Outil :** Fleet avec `clusterName` + `kustomize.dir`, sur des **manifestes bruts** (les applis de `apps/`).

**Problématique :** le projet réel n'utilise pas `clusterSelector` + valeurs Helm, mais ce format :
```yaml
targetCustomizations:
  - name: lab-a
    clusterName: c-lab-a
    kustomize:
      dir: s1
```
Il faut comprendre comment il fonctionne et comment lire les différences entre sites.

**Solution : Kustomize = une base + des overlays.**
- **Base** : les manifestes communs (`apps/*.yaml`, listés dans `apps/kustomization.yaml`).
- **Overlays** (`s1/`, `s2/`) : reprennent la base (`resources: - ..`) et n'ajoutent **que les différences** du site.

| | `s1` (lab-a) | `s2` (lab-b) |
|---|---|---|
| Label `site` sur les pods | `lab-a` | `lab-b` |
| Replicas `app-stdout` | 2 (base) | **3** |

`apps/s1/kustomization.yaml` :
```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - ..
labels:
  - pairs:
      site: lab-a
    includeTemplates: true    # label aussi sur les pods
    includeSelectors: false   # PAS dans les selectors (immuables)
```
`apps/s2/kustomization.yaml` : idem avec `site: lab-b` + `replicas: [{name: app-stdout, count: 3}]`.

`apps/fleet.yaml` :
```yaml
name: demo-apps
defaultNamespace: demo
helm:
  takeOwnership: true         # adopte les objets créés avant à la main
targetCustomizations:
  - name: lab-a
    clusterName: local        # dans Rancher : l'ID du cluster (c-xxxxx)
    kustomize:
      dir: s1
  - name: lab-b
    clusterName: c-lab-b      # n'existe pas dans le lab
    kustomize:
      dir: s2
# (option) correctDrift: {enabled: true}
```
Et `apps` ajouté aux `paths` de `fleet/gitrepo.yaml`.

**Vérification :**
```bash
kubectl kustomize apps/s1                                   # tester un overlay AVANT de pousser
diff <(kubectl kustomize apps/s1) <(kubectl kustomize apps/s2)   # voir ce qui change entre sites
kubectl get bundles -n fleet-local                          # demo-apps 1/1
kubectl get pods -n demo --show-labels                      # site=lab-a
```
Résultat observé dans Kafka (les labels des pods sont copiés par Fluent Bit) :
```
 9 "labels":{"app":"app-file","pod-template-hash":"5cbcd464d8","site":"lab-a"}
11 "labels":{"app":"app-stdout","pod-template-hash":"644dcbf4d8","site":"lab-a"}
```
Le `pod-template-hash` a changé : ajouter un label au **template** = rolling update (nouveaux pods).

### Expériences

| Expérience | Action | Résultat |
|---|---|---|
| Changer de site **par Git** | `dir: s1` → `dir: s2` dans `fleet.yaml`, commit, push | ~30 s plus tard : 3ᵉ pod `app-stdout`, pods en `site=lab-b` (puis retour à `s1`) |
| Modification manuelle (**drift**) | `kubectl scale deploy app-stdout -n demo --replicas=5` | Bundle `Modified(1) ... {"spec":{"replicas":2}}`, mais **5 pods restent** |
| Correction automatique | `correctDrift: {enabled: true}` dans `fleet.yaml` | Fleet remet `replicas: 2` et annule les changements manuels |

### Dérive (drift)

- **Par défaut**, Fleet **détecte** l'écart entre Git et le cluster (`Modified`) mais **ne le corrige pas**.
- Avec `correctDrift.enabled: true`, il **réapplique Git** : tout changement manuel est annulé.
- ⚠️ À décider en équipe : un correctif d'urgence fait à la main sera **effacé**. Toute modification
  doit alors passer par un commit.

### Pourquoi un commit plutôt qu'un `kubectl label`

| `kubectl label` (étape 8) | Commit Git (étape 9) |
|---|---|
| Pas d'historique (qui ? quand ? pourquoi ?) | Historique complet |
| Pas de relecture | Merge request / revue |
| Retour arrière à la main | `git revert` |
| Perdu si le cluster est réenregistré | Toujours dans le repo |

**À retenir :**
- `clusterName` + `kustomize.dir` = le format du projet réel ; Fleet choisit l'overlay **selon le nom du cluster**.
- **Sans entrée `doNotDeploy`**, un cluster qui ne correspond à aucune entrée reçoit **la base** (sans overlay) —
  comportement différent de l'étape 8.
- `includeSelectors: false` : le `selector` d'un Deployment est **immuable** ; l'ancien `commonLabels` le modifiait
  et faisait échouer l'apply (`field is immutable`).
- Pour comprendre un projet qu'on découvre :
  `diff <(kubectl kustomize s1) <(kubectl kustomize s2)`.

---

## Tableau récapitulatif : outil → problème → solution

| # | Outil | Problématique | Solution |
|---|---|---|---|
| 1 | GitHub + KodeKloud | Lab éphémère, ne pas toucher l'entreprise | Tout en YAML dans Git, redéployable en minutes |
| 2 | Applis busybox | Comprendre d'où viennent les logs | stdout/stderr → `/var/log/containers/` (format CRI) ; fichiers = invisibles |
| 3 | local-path-provisioner | Pas de StorageClass sur kubeadm | Volumes dans un dossier du node |
| 3 | Kafka KRaft | Destination fiable et triée | 3 topics, PVC, `enableServiceLinks: false` |
| 4 | Fluent Bit DaemonSet | Collecter tous les nodes, enrichir | `tail` + `systemd` + filtre `kubernetes`, toleration, buffer disque |
| 5 | Sidecar Fluent Bit | Logs métier écrits dans des fichiers | Lire les fichiers → stdout JSON + `log_type` |
| 6 | Vector | Tri centralisé par champ, plusieurs topics | `remap` (VRL) + `route` + 1 sink par topic |
| 7 | Tests de panne | Prouver qu'on ne perd rien | `check-trx.sh` ; fix `message_timeout_ms: 0` |
| 8 | Fleet (GitOps) | Déploiements manuels, config différente par site | `GitRepo` + `fleet.yaml` + `targetCustomizations` + `dependsOn` |
| 9 | Kustomize + `clusterName` | Format du projet réel, différences par site | Base + overlays `s1`/`s2`, `kustomize.dir` ; `correctDrift` contre les modifs manuelles |

---

## Pièges rencontrés

| Piège | Symptôme | Correction |
|---|---|---|
| Variables `KAFKA_*` injectées par Kubernetes | Kafka plante au démarrage | `enableServiceLinks: false` |
| `kafka-console-consumer --timeout-ms` | La commande ne s'arrête jamais | `--max-messages N` ou `timeout 45 ...` |
| `kubectl logs deploy/...` juste après un apply | « container not valid » (ancien pod) | Attendre la fin du rollout |
| Fluent Bit lit ses propres logs | Boucle infinie | `Exclude_Path ..._logging_...` |
| Pas de toleration | Aucun log du control-plane | `tolerations: - operator: Exists` |
| Ordre des `if` dans VRL | Lignes AUDIT dans le mauvais topic | Cas précis d'abord |
| Route sans consommateur pour `_unmatched` | Événements jetés en silence | `reroute_unmatched: false` |
| librdkafka `message.timeout.ms` = 5 min | Logs perdus si Kafka est down > 5 min | `message_timeout_ms: 0` + petite file mémoire |
| Token GitHub | Demandé à chaque push | `credential.helper cache` ; jamais dans le repo |
| Release Helm installée à la main | Fleet n'arrive pas à déployer | `helm uninstall` avant d'appliquer le GitRepo |
| Label de site retiré / faux | Fleet **désinstalle** la stack | Vérifier labels et `paths` avant chaque push ; garder Fluent Bit en hostPath |
| Ordre Vector / Fluent Bit | Erreurs et retard au démarrage | `dependsOn: - name: logging-vector` |
| Label ajouté aux selectors | `field is immutable` à l'apply | `labels:` avec `includeSelectors: false` (pas `commonLabels`) |
| Modif manuelle sur un objet géré par Fleet | Bundle `Modified`, l'écart reste | Corriger dans Git, ou `correctDrift: {enabled: true}` |

---

## Redéployer le lab de zéro (nouvelle session)

Tout est dans `redeploy.sh` :

```bash
git clone https://github.com/youssefjeh/logging-lab.git && cd logging-lab
git config credential.helper 'cache --timeout=7200'
chmod +x redeploy.sh check-trx.sh
./redeploy.sh
sleep 60 && ./check-trx.sh        # compteur qui repart de 1, aucun TROU
```

Ce que fait le script, dans l'ordre :

| # | Action | Comment |
|---|---|---|
| 1 | StorageClass `local-path` | `kubectl apply` + annotation « default » |
| 2 | Kafka + 3 topics | `kubectl apply -k kafka/` + `kafka-topics.sh --if-not-exists` |
| 3 | Fleet | `helm install fleet-crd` puis `fleet` |
| 4 | Label de site | `kubectl label clusters.fleet.cattle.io local site=lab-a` |
| 5 | GitRepo | `kubectl apply -f fleet/gitrepo.yaml` → **Fleet installe Vector puis Fluent Bit** |
| 6 | Applis de test | déployées par **Fleet** (bundle `demo-apps`, overlay `s1`) |

> On n'installe plus Vector, Fluent Bit ni les applis à la main : c'est le travail de Fleet.

---

## Lien avec le projet réel

| Dans le lab | Dans le projet de référence |
|---|---|
| `app-stdout`, `app-file` | Les produits métier (backends) |
| Sidecar `logs-shipper` (emptyDir) | Sidecar `logs-shipper` via `lib-product` (PVC `buffer.persistent: true`) |
| Fluent Bit DaemonSet, journald | Fluent Bit DaemonSet, journald **+ fichier `kubelet.log` (RKE2)** |
| Vector `classify` + `route` | Vector `classify` + `by_kind` + `by_log_type` |
| 3 topics, Kafka interne sans auth | 3 topics, Kafka externe en **SASL_SSL / SCRAM-SHA-512**, CA dans **Vault** |
| `message_timeout_ms: 0` | Même correctif (+ `queue.buffering.max.messages: 65536`, limite 4Gi) |
| 1 cluster | 2 sites × (preprod, prod), **dédoublonnage** entre sites (hash → site propriétaire) |
| Fleet standalone, 1 GitRepo, `clusterSelector` sur un label `site` | Fleet dans **chaque Rancher**, 1 dossier par cluster, `targetCustomizations` (label `cluster-display-name`) ; ton projet : `clusterName` + `kustomize: dir` |

---

## Prochaines étapes

- [x] **Étape 8 — Fleet** : stack de logs en GitOps, `targetCustomizations` sur 2 sites simulés.
- [x] **Étape 9 — Variante Kustomize** : `clusterName` + `kustomize.dir: s1/s2`, dérive et `correctDrift`.
- [ ] **Étape 10 (bonus)** — Dédoublonnage entre 2 sites (hash SHA-256 → site propriétaire, transform `dedupe`).
- [ ] Sécuriser Kafka (SASL_SSL) et passer les secrets par External Secrets / Vault.
- [ ] Durcir Vector (`runAsNonRoot`, `readOnlyRootFilesystem`, `drop: [ALL]`).
