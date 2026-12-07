#!/usr/bin/env bash
# Preparation du poste : images, certificats locaux, puis uv.
# Usage : bash scripts/prepare.sh [--no-pull]
# --no-pull : aucun acces reseau, toutes les images doivent etre chargees
#             (scripts/offline-bundle.sh load).
#
# Les images JupyterLab et Kafka Connect sont propres a ce lab. Si elles ne
# sont ni presentes ni disponibles dans un registre, elles sont construites
# sur ce poste (jupyter/Dockerfile, images/connect/Dockerfile ; Internet requis).
#
# uv lance les scripts Python de la formation (`uv run script.py`). Il est dans
# l'image JupyterLab. Ce script l'installe aussi sur la machine, et y prepare
# l'environnement Python (.venv a la racine de la formation, Internet requis),
# pour lancer les memes scripts hors de JupyterLab.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

NO_PULL=0
case "${1:-}" in
  '') ;;
  --no-pull) NO_PULL=1 ;;
  *) die "Usage : bash scripts/prepare.sh [--no-pull]" ;;
esac
(( $# <= 1 )) || die "Trop d'arguments."

info "1/4 Prerequis"
command -v docker >/dev/null || die "Docker n'est pas installe."
docker info >/dev/null 2>&1 || die "Le daemon Docker ne repond pas."
docker compose version >/dev/null || die "Docker Compose v2 est requis."
mem_bytes="$(docker info --format '{{.MemTotal}}')"
mem_gb=$(( mem_bytes / 1024 / 1024 / 1024 ))
if (( mem_gb < 10 )); then
  warn "Docker : ${mem_gb} Go. Prevoir 4 Go pour core et 10 Go pour full."
else
  ok "Docker : ${mem_gb} Go alloues"
fi

info "2/4 Images Docker"
present() { docker image inspect "$1" >/dev/null 2>&1; }
# Service Compose qui sait construire une image du lab (vide : image publique).
buildable_service() {
  case "$1" in
    "$(compose_image jupyter)") echo jupyter ;;
    "$(compose_image connect)") echo connect ;;
    *) echo "" ;;
  esac
}
# shellcheck disable=SC2086
image_list="$(dc $ALL_PROFILES config --images | sort -u)"
while IFS= read -r img; do
  if present "$img"; then continue; fi
  (( ! NO_PULL )) || die "Image absente : $img. Charger le lot hors ligne (scripts/offline-bundle.sh load)."
  info "Telechargement de $img"
  if docker pull --quiet "$img" >/dev/null 2>&1; then continue; fi
  service="$(buildable_service "$img")"
  [[ -n "$service" ]] || die "Image indisponible : $img."
  info "Absente du registre : construction locale de $img (service $service)"
  # shellcheck disable=SC2086
  dc $ALL_PROFILES build --quiet "$service" || die "Construction de $img impossible."
done <<<"$image_list"

kafka_image="$(compose_image tools)"
jupyter_image="$(compose_image jupyter)"
connect_image="$(compose_image connect)"
docker run --rm --pull never --network none --entrypoint sh "$kafka_image" -c \
  "test -x /opt/kafka/bin/kafka-server-start.sh && test -f /opt/jmx-exporter/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" \
  || die "Image Kafka incompatible avec le lab."
docker run --rm --pull never --network none --entrypoint python "$jupyter_image" -c \
  'import jupyterlab, confluent_kafka, requests, fastavro
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer' \
  || die "Image JupyterLab incomplete."
docker run --rm --pull never --network none --entrypoint uv "$jupyter_image" --version >/dev/null \
  || die "Image JupyterLab sans uv : la reconstruire (docker compose build jupyter)."
docker run --rm --pull never --network none --entrypoint sh "$connect_image" -c \
  "ls /opt/connect-plugins/*/lib/kafka-connect-elasticsearch-*.jar >/dev/null" \
  || die "Image Kafka Connect sans le connecteur Elasticsearch."
ok "Images presentes"

info "3/4 Certificats TLS du lab"
# generate-certs.sh garde la CA existante et ne cree que les certificats manquants.
docker run --rm --pull never --network none --user "$(id -u):$(id -g)" -e HOME=/tmp \
  -v "$LAB_DIR/security:/work" --entrypoint bash "$kafka_image" \
  /work/generate-certs.sh >/dev/null 2>&1 || die "Generation des certificats impossible (security/generate-certs.sh)."
ok "Certificats presents sur ce poste dans security/certs/"

info "4/4 uv sur la machine (scripts lances hors de JupyterLab)"
UV_BIN="$HOME/.local/bin"
PATH="$UV_BIN:$PATH"
if ! command -v uv >/dev/null 2>&1; then
  if [[ "$(uname -s)" == Linux ]]; then
    # Le binaire de l'image JupyterLab : statique, meme version, aucun telechargement.
    mkdir -p "$UV_BIN"
    docker run --rm --pull never --network none --entrypoint cat "$jupyter_image" /usr/local/bin/uv >"$UV_BIN/uv" \
      && chmod +x "$UV_BIN/uv" && uv --version >/dev/null || die "Installation de uv impossible dans $UV_BIN."
    ok "uv installe dans $UV_BIN (dans le PATH a la prochaine ouverture de session)"
  else
    warn "uv absent de ce poste. Pour lancer les scripts hors de JupyterLab : https://docs.astral.sh/uv/"
  fi
fi
if command -v uv >/dev/null 2>&1 && [[ -f "$FORMATION_DIR/pyproject.toml" ]]; then
  # --frozen : les versions de uv.lock, sans le reecrire (le depot reste propre pour git pull).
  uv_options=(--quiet --frozen)
  (( ! NO_PULL )) || uv_options+=(--offline)
  if (cd "$FORMATION_DIR" && env -u VIRTUAL_ENV uv sync "${uv_options[@]}") 2>/dev/null; then
    ok "Environnement Python de la machine pret : $FORMATION_DIR/.venv"
  else
    warn "Environnement Python de la machine non prepare (PyPI injoignable ?). JupyterLab n'en depend pas ; uv le creera au premier uv run."
  fi
fi
ok "Poste pret. Etape suivante : bash scripts/start.sh core"
