#!/usr/bin/env bash
# ------------------------------------------------------------------
# Reinitialisation COMPLETE du lab : retour a l'etat d'origine.
#
#   - supprime conteneurs, reseau et volumes (topics, offsets, ACL,
#     comptes SCRAM, schemas, connecteurs, index Elasticsearch, requetes
#     ksqlDB, metriques Prometheus, reglages Grafana) ;
#   - restaure les server.properties d'origine (config/kafka/pristine/)
#     apres sauvegarde des versions modifiees ;
#   - conserve les certificats TLS et les images.
#
# Usage : scripts/reset.sh [--yes]
# ------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/lib.sh"

if [[ "${1:-}" != "--yes" ]]; then
  warn "Toutes les donnees du lab seront supprimees (topics, messages, schemas, index, ACL, metriques)."
  read -r -p "Confirmer la reinitialisation ? [o/N] " answer
  [[ "$answer" =~ ^[oOyY]$ ]] || { info "Abandon."; exit 0; }
fi

info "Suppression des conteneurs et des volumes"
# shellcheck disable=SC2086
dc $ALL_PROFILES down -v --remove-orphans

info "Restauration des configurations des noeuds"
backup_dir="$LAB_DIR/config/kafka/backup-$(date +%Y%m%d-%H%M%S)"
restored=0
for n in 1 2 3; do
  current="$LAB_DIR/config/kafka/kafka-$n/server.properties"
  pristine="$LAB_DIR/config/kafka/pristine/kafka-$n.server.properties"
  if ! cmp -s "$current" "$pristine"; then
    mkdir -p "$backup_dir"
    cp "$current" "$backup_dir/kafka-$n.server.properties"
    cp "$pristine" "$current"
    restored=$((restored + 1))
  fi
done
if [[ -f "$LAB_DIR/config/kafka/pristine/log4j2.yaml" ]] && \
   ! cmp -s "$LAB_DIR/config/kafka/common/log4j2.yaml" "$LAB_DIR/config/kafka/pristine/log4j2.yaml"; then
  mkdir -p "$backup_dir"
  cp "$LAB_DIR/config/kafka/common/log4j2.yaml" "$backup_dir/log4j2.yaml"
  cp "$LAB_DIR/config/kafka/pristine/log4j2.yaml" "$LAB_DIR/config/kafka/common/log4j2.yaml"
  restored=$((restored + 1))
fi
if (( restored > 0 )); then
  ok "$restored fichier(s) restaure(s) ; versions modifiees sauvegardees dans ${backup_dir#"$LAB_DIR"/}"
else
  ok "Configurations deja d'origine"
fi

ok "Lab reinitialise. Redemarrage : scripts/start.sh <core|full>"
