#!/usr/bin/env bash
# ------------------------------------------------------------------
# Demarrage du lab.
#
# Usage : scripts/start.sh [core|full] [profil ...]
#   core   keycloak, kafka-1..3, kafka-ui, tools, jupyter          (jour 1)
#   full   core + tous les profils                                 (jour 2)
# Profils, a ajouter a core pour ne demarrer qu'une partie du jour 2 :
#   schema      schema-registry
#   connect     connect, elasticsearch, kibana
#   ksql        ksqldb-server (et schema-registry)
#   monitoring  prometheus, grafana, kafka-exporter
# Profil a la demande, absent de core comme de full :
#   load        loadgen-producer, loadgen-consumer : trafic continu sur
#               le topic loadgen (100 messages par seconde)
# Exemples : scripts/start.sh core schema ksql
#            scripts/start.sh core load
# Memoire mesuree : voir README.md.
#
# Les services deja demarres le restent : passer de core a full ne
# redemarre pas le cluster.
# ------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/lib.sh"

MODE="${1:-core}"
PROFILES="$(profiles_for_mode "$MODE")" || die "Mode inconnu : $MODE (core ou full)"
shift || true
for profile in "$@"; do
  case " $PROFILE_NAMES " in
    *" $profile "*) PROFILES="$PROFILES --profile $profile" ;;
    *) die "Profil inconnu : $profile (profils : $PROFILE_NAMES)" ;;
  esac
done
active() { [[ "$PROFILES" == *"--profile $1"* ]]; }

# Prerequis produits par prepare.sh
[[ -f "$LAB_DIR/security/certs/truststore.p12" ]] || die "Certificats absents : lancer d'abord scripts/prepare.sh"

# Ports publies par les services demandes, valeurs de .env comprises :
# une ligne "service port" par port.
published_ports() {
  # shellcheck disable=SC2086
  dc $PROFILES config | awk '
    /^[^ ]/                         { in_services = ($0 == "services:") }
    in_services && /^  [^ ]+:$/     { service = $1; sub(/:$/, "", service) }
    in_services && /^ +published:/  { port = $2; gsub(/"/, "", port); print service, port }
  '
}

# Variable de .env qui fixe le port d'un service (vide : port fixe).
port_variable() {
  case "$1" in
    kafka-ui)        echo KAFKA_UI_PORT ;;
    jupyter)         echo JUPYTER_PORT ;;
    prometheus)      echo PROMETHEUS_PORT ;;
    grafana)         echo GRAFANA_PORT ;;
    schema-registry) echo SCHEMA_REGISTRY_PORT ;;
    connect)         echo CONNECT_PORT ;;
    ksqldb-server)   echo KSQLDB_PORT ;;
    elasticsearch)   echo ELASTICSEARCH_PORT ;;
    kibana)          echo KIBANA_PORT ;;
    keycloak)        echo KEYCLOAK_PORT ;;
    *)               echo "" ;;
  esac
}

# Refuse de demarrer si un port du lab est pris par un conteneur d'un autre
# projet ou par un processus de l'hote. Les conteneurs du lab deja demarres
# sont ignores (start.sh peut etre relance). Sans cette verification, Compose
# cree le conteneur et echoue a le demarrer ; un nouvel essai, port libere,
# peut alors le demarrer sans reseau.
check_ports() {
  local service port holder lab_owned name project var conflicts=0
  while read -r service port; do
    [[ -n "$port" ]] || continue
    holder=""; lab_owned=0
    while IFS='|' read -r name project; do
      [[ -n "$name" ]] || continue
      if [[ "$project" == "$LAB_PROJECT" ]]; then lab_owned=1
      else holder="le conteneur $name${project:+ (projet Compose $project)}"; fi
    done < <(docker ps --filter "publish=$port" --format '{{.Names}}|{{.Label "com.docker.compose.project"}}')
    if [[ -z "$holder" && $lab_owned -eq 0 ]] && (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      holder="un processus de l'hote"
      if command -v lsof >/dev/null 2>&1; then
        name="$(lsof -nP -iTCP:"$port" -sTCP:LISTEN 2>/dev/null | awk 'NR == 2 {print $1 " (pid " $2 ")"}')"
        [[ -z "$name" ]] || holder="le processus $name"
      fi
    fi
    [[ -n "$holder" ]] || continue
    conflicts=$((conflicts + 1))
    var="$(port_variable "$service")"
    if [[ -n "$var" ]]; then
      fail "Port $port ($service) deja utilise par $holder. Liberer le port ou changer $var dans .env (modele : env.template)."
    else
      fail "Port $port ($service) deja utilise par $holder. Port fixe (advertised.listeners) : le liberer."
    fi
  done < <(published_ports)
  (( conflicts == 0 )) || die "$conflicts port(s) deja utilise(s) : lab non demarre."
}
check_ports

# Dossiers montes dans le conteneur jupyter (voir docker-compose.yml). Ils
# peuvent manquer : corriges/ n'est publie qu'apres la formation, et un depot
# clone avant la publication des TP n'a ni tps/ ni demos/. Crees ici, par le
# compte courant : Docker les creerait sinon lui-meme, et sous Linux ils
# appartiendraient a root, ce qui ferait echouer le git pull qui les remplit.
mkdir -p "$FORMATION_DIR/tps" "$FORMATION_DIR/demos" "$FORMATION_DIR/corriges"

info "Demarrage du lab en mode $MODE${*:+ (profils ajoutes : $*)}"
# --wait : rend la main quand les services sont demarres et, s'ils ont un
# healthcheck, declares sains (timeout 6 min : Kibana est le plus long).
# shellcheck disable=SC2086
dc $PROFILES up -d --no-build --pull never --wait --wait-timeout 360 || {
  fail "Certains services ne sont pas sains. Diagnostic : docker compose ps ; docker compose logs <service>"
  exit 1
}

# Comptes SCRAM du listener SECURE, stockes dans les metadonnees KRaft.
# Operation idempotente : relancee a chaque demarrage, sans effet si les
# comptes existent deja avec le meme mot de passe.
# [LAB] mots de passe en clair dans ce script et dans clients/*.properties.
info "Comptes SCRAM du lab (admin, alice, bob)"
kt bash -c '
  for account in admin:admin-secret alice:alice-secret bob:bob-secret; do
    kafka-configs.sh --bootstrap-server "$BS" --alter --entity-type users --entity-name "${account%%:*}" \
      --add-config "SCRAM-SHA-512=[password=${account#*:}]" >/dev/null || exit 1
  done' </dev/null || die "Creation des comptes SCRAM impossible."

echo
ok "Lab demarre (mode $MODE)"
echo "  Kafka UI         http://localhost:${KAFKA_UI_PORT}"
JUPYTER_LINK="http://localhost:${JUPYTER_PORT}/lab?token=$(jupyter_token)"
echo "  JupyterLab       $JUPYTER_LINK   (notebooks, fichiers Python et terminaux des TP)"
echo "                   lien pour VS Code : scripts/jupyter-url.sh"
echo "  Keycloak         http://localhost:${KEYCLOAK_PORT}   (admin / kafka-lab, royaume novashop)"
if active schema || active ksql; then
  echo "  Schema Registry  http://localhost:${SCHEMA_REGISTRY_PORT}"
fi
if active connect; then
  echo "  Kafka Connect    http://localhost:${CONNECT_PORT}"
  echo "  Elasticsearch    http://localhost:${ELASTICSEARCH_PORT}"
  echo "  Kibana           http://localhost:${KIBANA_PORT}"
fi
if active ksql; then
  echo "  ksqlDB           http://localhost:${KSQLDB_PORT}   (client SQL : docker exec -it ksqldb-server ksql http://localhost:8088)"
fi
if active monitoring; then
  echo "  Prometheus       http://localhost:${PROMETHEUS_PORT}"
  echo "  Grafana          http://localhost:${GRAFANA_PORT}   (admin / kafka-lab, ou consultation anonyme)"
fi
if active load; then
  echo "  Trafic continu   topic loadgen, groupe loadgen-consumers   (arret : docker stop loadgen-producer loadgen-consumer)"
fi
echo "  CLI Kafka : docker compose exec tools bash"
echo
echo "Verification : scripts/validate.sh"
