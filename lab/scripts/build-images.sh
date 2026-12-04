#!/usr/bin/env bash
# Construction des deux images propres au lab (JupyterLab et Kafka Connect).
# Reservee au formateur : les postes des participants telechargent les images,
# ou les construisent par prepare.sh si elles ne sont pas publiees.
# Usage : bash scripts/build-images.sh [--push] [--platform linux/amd64,linux/arm64]
# References : JUPYTER_IMAGE et CONNECT_IMAGE (ou valeurs de Compose).
set -euo pipefail
source "$(dirname "$0")/lib.sh"

push=0
platform=""
while (( $# )); do
  case "$1" in
    --push) push=1; shift ;;
    --platform) platform="${2:-}"; [[ -n "$platform" ]] || die "Plateforme manquante."; shift 2 ;;
    *) die "Usage : bash scripts/build-images.sh [--push] [--platform linux/amd64,linux/arm64]" ;;
  esac
done
[[ -n "$platform" ]] || platform="linux/$(docker version --format '{{.Server.Arch}}')"
case "$platform" in
  linux/amd64|linux/arm64|linux/amd64,linux/arm64|linux/arm64,linux/amd64) ;;
  *) die "Plateformes prises en charge : linux/amd64 et linux/arm64." ;;
esac
kafka_image="$(compose_image tools)"
jupyter_image="$(compose_image jupyter)"
connect_image="$(compose_image connect)"
output=(--load)
(( ! push )) || output=(--push)

info "JupyterLab : $jupyter_image ($platform)"
docker buildx build --platform "$platform" "${output[@]}" --tag "$jupyter_image" "$LAB_DIR/jupyter"
info "Kafka Connect et sink Elasticsearch : $connect_image ($platform)"
docker buildx build --platform "$platform" "${output[@]}" --build-arg "KAFKA_IMAGE=$kafka_image" \
  --tag "$connect_image" "$LAB_DIR/images/connect"
if (( push )); then
  docker buildx imagetools inspect "$jupyter_image"
  docker buildx imagetools inspect "$connect_image"
fi
ok "Images construites. Verification : prepare.sh --no-pull, start.sh full, validate.sh."
