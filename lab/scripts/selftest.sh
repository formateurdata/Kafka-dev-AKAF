#!/usr/bin/env bash
# ------------------------------------------------------------------
# Test de bout en bout du lab : rejoue en Python les gestes techniques de la
# formation (Admin, producteur, consommateur, transactions, Avro, Connect vers
# Elasticsearch, ksqlDB, SCRAM, ACL, OAuth, quotas, lag).
#
# Usage : scripts/selftest.sh        (lab demarre en mode full)
# Les objets crees sont prefixes par "selftest" et supprimes a la fin.
# Code retour 0 si tous les blocs reussissent. Detail : scripts/selftest.py
# ------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/lib.sh"

for c in jupyter schema-registry connect elasticsearch ksqldb-server kafka-exporter; do
  [[ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" == "true" ]] \
    || die "Conteneur $c arrete : demarrer le lab avec scripts/start.sh full"
done
docker exec -i jupyter python3 - <"$LAB_DIR/scripts/selftest.py"
