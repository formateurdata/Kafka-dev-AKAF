#!/usr/bin/env bash
# ------------------------------------------------------------------
# Validation de l'environnement : verifie que le lab est operationnel.
#
# Usage : scripts/validate.sh
# Les services des profils (schema, connect, ksql, monitoring) sont
# testes seulement s'ils sont demarres. Code retour 0 si tout est correct.
# ------------------------------------------------------------------
set -uo pipefail
source "$(dirname "$0")/lib.sh"

ERRORS=0
check() {  # check "<libelle>" <commande...>
  local label="$1"; shift
  if "$@" >/dev/null 2>&1; then ok "$label"; else fail "$label"; ERRORS=$((ERRORS + 1)); fi
}
running() { [[ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" == "true" ]]; }
healthy() { [[ "$(docker inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null)" == "healthy" ]]; }
# Requete HTTP depuis le reseau Docker (conteneur tools) ; affiche la reponse.
http() { dc exec -T tools wget -qO- "$1" </dev/null; }
# Code Python execute dans le conteneur jupyter, comme un script de TP.
py() { docker exec -i jupyter python3 - </dev/stdin; }

echo "== Conteneurs"
check "keycloak sain (healthcheck)" healthy keycloak
for c in kafka-1 kafka-2 kafka-3; do check "$c sain (healthcheck)" healthy "$c"; done
check "kafka-tools demarre" running kafka-tools
check "kafka-ui demarre" running kafka-ui
check "jupyter sain (healthcheck)" healthy jupyter
# Code HTTP de l'API de JupyterLab, vue du conteneur, avec le jeton donne.
jupyter_api() {
  docker exec jupyter python3 -c '
import sys, urllib.error, urllib.request
try:
    print(urllib.request.urlopen("http://localhost:8888/api/kernelspecs?token=" + sys.argv[1], timeout=5).status)
except urllib.error.HTTPError as e:
    print(e.code)' "$1" 2>/dev/null
}
check "JupyterLab : uv present (les scripts des TP se lancent par uv run)" docker exec jupyter uv --version
check "JupyterLab protege par un jeton (API refusee sans lui)" test "$(jupyter_api '')" = 403
check "JupyterLab : le jeton donne par jupyter-url.sh est accepte" test "$(jupyter_api "$(jupyter_token)")" = 200

echo "== Cluster Kafka (depuis le conteneur tools)"
# Un seul appel au conteneur pour limiter le nombre de JVM lancees.
cluster_report="$(dc exec -T tools bash -s <<'EOS'
set -u
q="$(kafka-metadata-quorum.sh --bootstrap-server "$BS" describe --status 2>&1)"
leader="$(awk '/^LeaderId:/ {print $2}' <<<"$q")"
voters="$(grep -o '"id": [0-9]*' <<<"$(grep CurrentVoters <<<"$q")" | wc -l | tr -d ' ')"
echo "QUORUM_LEADER=${leader:-0}"
echo "QUORUM_VOTERS=${voters:-0}"
brokers="$(kafka-broker-api-versions.sh --bootstrap-server "$BS" 2>/dev/null | grep -c '^kafka-[0-9]*:19092')"
echo "BROKERS=$brokers"
echo "URP=$(kafka-topics.sh --bootstrap-server "$BS" --describe --under-replicated-partitions 2>/dev/null | grep -c Partition)"
echo "UNAVAILABLE=$(kafka-topics.sh --bootstrap-server "$BS" --describe --unavailable-partitions 2>/dev/null | grep -c Partition)"
users="$(kafka-configs.sh --bootstrap-server "$BS" --describe --entity-type users 2>/dev/null | grep -c 'SCRAM-SHA-512')"
echo "SCRAM_USERS=$users"
wget -qO- http://kafka-ui:8080/api/clusters 2>/dev/null | grep -q '"status":"ONLINE"' && echo "UI=ok" || echo "UI=ko"
EOS
)"
val() { grep "^$1=" <<<"$cluster_report" | cut -d= -f2; }

check "Quorum KRaft : leader elu (node $(val QUORUM_LEADER))" test "$(val QUORUM_LEADER)" -ge 1
check "Quorum KRaft : 3 votants" test "$(val QUORUM_VOTERS)" -eq 3
check "Brokers enregistres : $(val BROKERS)/3" test "$(val BROKERS)" -eq 3
check "Aucune partition sous-repliquee (URP=$(val URP))" test "$(val URP)" -eq 0
check "Aucune partition indisponible ($(val UNAVAILABLE))" test "$(val UNAVAILABLE)" -eq 0
check "Comptes SCRAM presents ($(val SCRAM_USERS)/3 : admin, alice, bob)" test "$(val SCRAM_USERS)" -eq 3
check "Kafka UI : cluster ONLINE" test "$(val UI)" = ok

echo "== Clients Python (depuis le conteneur jupyter)"
# Aller-retour complet avec confluent-kafka : creation du topic, production
# avec acks=all, lecture du message.
check "Aller-retour production/consommation en Python (topic lab-validate)" py <<'EOS'
import sys, time, uuid
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import NewTopic
from labkafka import admin, conf

a = admin()
if "lab-validate" not in a.list_topics(timeout=15).topics:
    a.create_topics([NewTopic("lab-validate", num_partitions=1, replication_factor=3)])["lab-validate"].result()
    time.sleep(2)
token = "validate-" + uuid.uuid4().hex
errors = []
p = Producer(conf(acks="all"))
p.produce("lab-validate", value=token, on_delivery=lambda err, msg: errors.append(err) if err else None)
if p.flush(20) or errors:
    sys.exit(1)
c = Consumer(conf(**{"group.id": "lab-validate", "enable.auto.commit": False}))
low, high = c.get_watermark_offsets(TopicPartition("lab-validate", 0), timeout=15)
c.assign([TopicPartition("lab-validate", 0, max(low, high - 20))])
deadline = time.time() + 20
found = False
while time.time() < deadline and not found:
    m = c.poll(1.0)
    found = bool(m and not m.error() and m.value().decode() == token)
c.close()
sys.exit(0 if found else 1)
EOS
check "Listener SECURE : TLS et SCRAM en Python (compte admin)" py <<'EOS'
import sys
from confluent_kafka.admin import AdminClient
from labkafka import conf_scram
a = AdminClient(conf_scram("admin", "admin-secret"))
sys.exit(0 if len(a.list_topics(timeout=15).brokers) == 3 else 1)
EOS
check "Listener OAUTH : jeton Keycloak accepte par les brokers (client billing-service)" py <<'EOS'
import sys
from confluent_kafka.admin import AdminClient
from labkafka import conf_oauth
a = AdminClient(conf_oauth("billing-service", "billing-secret"))
sys.exit(0 if len(a.list_topics(timeout=20).brokers) == 3 else 1)
EOS
check "Lecture des 30 commandes NovaShop (data/orders.txt)" py <<'EOS'
import sys
from labkafka import commandes
sys.exit(0 if len({cle + valeur for cle, valeur in commandes()}) == 30 else 1)
EOS

if running schema-registry; then
  echo "== Schema Registry"
  check "Schema Registry sain" healthy schema-registry
  check "Serialisation Avro en Python (sujet lab-validate-avro)" py <<'EOS'
import sys
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from labkafka import SCHEMA_REGISTRY_URL

schema = '{"type":"record","name":"Check","fields":[{"name":"id","type":"string"}]}'
sr = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
ctx = SerializationContext("lab-validate-avro", MessageField.VALUE)
data = AvroSerializer(sr, schema)({"id": "ok"}, ctx)
sys.exit(0 if AvroDeserializer(sr)(data, ctx) == {"id": "ok"} else 1)
EOS
fi

if running connect || running elasticsearch || running kibana; then
  echo "== Kafka Connect et Elasticsearch"
  plugins="$(http http://connect:8083/connector-plugins 2>/dev/null)"
  check "Kafka Connect sain" healthy connect
  check "Connect : connecteur sink Elasticsearch installe" grep -q 'ElasticsearchSinkConnector' <<<"$plugins"
  check "Connect : connecteurs FileStream installes" grep -q 'FileStreamSinkConnector' <<<"$plugins"
  # Le convertisseur Avro (image Connect version 2) : demande par la seconde partie du TP 6.
  convertisseurs="$(http 'http://connect:8083/connector-plugins?connectorsOnly=false' 2>/dev/null)"
  check "Connect : convertisseur Avro installe" grep -q 'io.confluent.connect.avro.AvroConverter' <<<"$convertisseurs"
  check "Elasticsearch sain" healthy elasticsearch
  check "Kibana sain" healthy kibana
fi

if running ksqldb-server; then
  echo "== ksqlDB"
  check "ksqlDB sain" healthy ksqldb-server
  check "ksqlDB : requete SQL par l'API REST (SHOW STREAMS)" py <<'EOS'
import sys, requests
from labkafka import KSQLDB_URL
r = requests.post(KSQLDB_URL + "/ksql", json={"ksql": "SHOW STREAMS;"}, timeout=15)
sys.exit(0 if r.status_code == 200 and "streams" in r.json()[0] else 1)
EOS
fi

if running prometheus; then
  echo "== Monitoring"
  check "Prometheus sain" healthy prometheus
  up_count="$(http 'http://prometheus:9090/api/v1/query?query=sum(up%7Bjob%3D%22kafka%22%7D)' 2>/dev/null \
    | grep -o '"value":\[[^]]*\]' | grep -o '"[0-9]*"' | tr -d '"')"
  check "Prometheus : 3 noeuds Kafka collectes (up=${up_count:-0})" test "${up_count:-0}" -eq 3
  if running grafana; then
    check "Grafana sain" healthy grafana
    check "Grafana : dashboard kafka-cluster provisionne" \
      dc exec -T tools bash -c "wget -qO- http://grafana:3000/api/dashboards/uid/kafka-cluster | grep -q NovaShop"
  fi
  if running kafka-exporter; then
    check "kafka-exporter repond (lag des groupes)" dc exec -T tools bash -c "wget -qO- http://kafka-exporter:9308/metrics | grep -q '^kafka_brokers'"
  fi
fi

if running loadgen-producer || running loadgen-consumer; then
  echo "== Trafic continu (profil load)"
  check "loadgen-producer demarre" running loadgen-producer
  check "loadgen-consumer demarre" running loadgen-consumer
  # Somme des offsets de fin du topic, relevee deux fois a 3 s d'intervalle.
  loadgen_end() {
    kt bash -c 'kafka-get-offsets.sh --bootstrap-server "$BS" --topic "${LOADGEN_TOPIC:-loadgen}" 2>/dev/null' </dev/null \
      | awk -F: '{s += $3} END {print s + 0}'
  }
  loadgen_before="$(loadgen_end)"; sleep 3; loadgen_after="$(loadgen_end)"
  check "Topic loadgen : des messages arrivent ($loadgen_before puis $loadgen_after)" test "$loadgen_after" -gt "$loadgen_before"
fi

echo "== Cloisonnement de JupyterLab"
# Un terminal de JupyterLab lit tout ce qui est monte dans le conteneur. Le
# dossier parent de lab/ ne doit donc y etre monte que sur le poste du formateur
# (docker-compose.formateur.yml). Le socket Docker restant accessible depuis
# JupyterLab, la vraie protection est de ne pas avoir les dossiers du formateur
# sur la machine : le depot clone ne doit contenir que lab/, infra/, tps/,
# demos/ et, apres la formation, corriges/.
# Chemin de la formation vu du conteneur (celui de l'hote si le lab a ete
# demarre par start.sh).
jupyter_root="$(docker exec jupyter sh -c 'printf %s "$FORMATION_DIR"' 2>/dev/null)"
if docker inspect -f '{{range .Mounts}}{{println .Destination}}{{end}}' jupyter 2>/dev/null | grep -qxF "$jupyter_root"; then
  warn "Mode formateur : JupyterLab voit toute la formation (formateur/, plan/, corriges...). A ne jamais utiliser sur une machine de stagiaire."
else
  check "JupyterLab ne voit que tps/, demos/, corriges/ et le module labkafka" \
    docker exec jupyter sh -c 'test "$(ls -A "$FORMATION_DIR" | sort | tr "\n" " ")" = "corriges lab "'
  extras=""
  for d in "$FORMATION_DIR"/*/; do
    case "$(basename "$d")" in lab|infra|tps|demos|corriges) ;; *) extras="$extras $(basename "$d")/" ;; esac
  done
  [[ -z "$extras" ]] || warn "Dossiers presents a cote de lab/ :$extras. JupyterLab ne les monte pas, mais un stagiaire peut les atteindre par Docker : ils ne doivent pas etre dans le depot clone sur sa machine."
  if [[ -n "$(ls "$FORMATION_DIR/corriges" 2>/dev/null)" ]]; then
    warn "corriges/ n'est pas vide : les corriges sont visibles dans JupyterLab."
  fi
fi

echo
if (( ERRORS == 0 )); then
  ok "Environnement valide."
else
  fail "$ERRORS verification(s) en echec. Diagnostic : docker compose ps ; docker compose logs <service>"
fi
exit "$ERRORS"
