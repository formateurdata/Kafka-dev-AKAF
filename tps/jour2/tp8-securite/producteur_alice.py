"""TP 8, seconde partie : alice envoie 2 Mo par seconde pendant 15 secondes.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run producteur_alice.py

Le script affiche, seconde par seconde, ce que le broker a confirmé et les attentes
qu'il a imposées. Sa mesure s'ajoute à mesures.json, que le carnet affiche.
Deux zones sont à compléter : TODO 3 et TODO 4.
"""
import json
import os
import re
import time

from confluent_kafka import Producer
from labkafka import conf_scram, tools

TOPIC = "dev.quota"
DUREE = 15                     # secondes
PAR_SECONDE = 2000             # messages de 1 Ko : environ 2 Mo/s demandés

confirmes = 0                  # octets confirmés par le broker
attentes = []                  # attentes imposées par le broker, en secondes


def rapport(err, msg):
    global confirmes
    if err is None:
        confirmes += len(msg.value())


def attente_imposee(evenement):
    """Appelée par le client quand le broker retarde ses réponses à cause d'un quota."""
    # TODO 3 : ajouter à la liste attentes la durée de l'attente, evenement.throttle_time
    pass


reglages = conf_scram("alice", "alice-secret", **{"linger.ms": 50})
# TODO 4 : brancher la fonction attente_imposee sur le réglage throttle_cb

# --- La suite est fournie -----------------------------------------------------
p = Producer(reglages)
message = os.urandom(1000)

print("seconde | Ko confirmés | attentes imposées par le broker")
debut = time.time()
for seconde in range(1, DUREE + 1):
    avant, deja = confirmes, len(attentes)
    for _ in range(PAR_SECONDE):
        p.produce(TOPIC, value=message, on_delivery=rapport)
    while time.time() < debut + seconde:
        p.poll(0.1)            # exécute rapport() et attente_imposee()
    recues = [f"{a:.1f} s" for a in attentes[deja:] if a >= 0.05]
    print(f"{seconde:7} | {(confirmes - avant) // 1000:12} | {', '.join(recues)}")

p.purge()                      # [TP] abandonne ce qui attend encore, pour rendre la main
p.flush(5)

# Le quota en vigueur pour alice, lu dans le cluster par la ligne de commande.
description = tools("kafka-configs.sh --bootstrap-server $BS --entity-type users --entity-name alice "
                    "--describe", afficher=False)
quota = re.search(r"producer_byte_rate=(\d+)", description)
positives = [a for a in attentes if a >= 0.05]
mesure = {
    "quota (octets/s)": int(quota.group(1)) if quota else "aucun",
    "débit moyen confirmé (Ko/s)": round(confirmes / 1000 / DUREE),
    "attentes imposées": len(positives),
    "plus longue attente (s)": round(max(positives, default=0), 1),
    "throttle_cb branché": "throttle_cb" in reglages,
}
with open("mesures.json", "a", encoding="utf-8") as f:
    f.write(json.dumps(mesure, ensure_ascii=False) + "\n")
print()
for nom, valeur in mesure.items():
    print(f"{nom:28} : {valeur}")
