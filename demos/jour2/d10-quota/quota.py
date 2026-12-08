"""Pose, montre ou retire le quota de production du compte alice (démo D10).

    uv run quota.py poser      200 Ko/s en production
    uv run quota.py voir
    uv run quota.py retirer

confluent-kafka n'a pas d'API pour les quotas : la commande est celle de la CLI,
lancée dans le conteneur tools.
"""
import sys

from labkafka import *

CIBLE = "kafka-configs.sh --bootstrap-server $BS --entity-type users --entity-name alice"
COMMANDES = {"poser": CIBLE + " --alter --add-config producer_byte_rate=200000",
             "voir": CIBLE + " --describe",
             "retirer": CIBLE + " --alter --delete-config producer_byte_rate"}

choix = sys.argv[1] if len(sys.argv) > 1 else ""
if choix not in COMMANDES:
    sys.exit(__doc__)
print("[tools]", COMMANDES[choix])
tools(COMMANDES[choix])
