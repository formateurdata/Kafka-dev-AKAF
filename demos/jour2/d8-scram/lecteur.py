"""Démo D8 : trois refus, trois couches. Le compte alice tente de lire un topic.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run lecteur.py ca              1. le certificat du broker n'est pas reconnu
    uv run lecteur.py mot-de-passe    2. le mot de passe est faux
    uv run lecteur.py droits          3. tout est juste, mais alice n'a aucun droit

Avant : uv run preparer.py.
"""
import sys

from confluent_kafka import Consumer
from labkafka import *

TOPIC = "demo.orders-secure"
GROUPE = "demo-lecteur-alice"
CAS = sys.argv[1] if len(sys.argv) > 1 else ""
if CAS not in ("ca", "mot-de-passe", "droits"):
    sys.exit(__doc__)

# Listener SECURE : TLS, puis SCRAM-SHA-512. conf_scram() remplit les six réglages.
reglages = conf_scram("alice", "alice-secret",
                      **{"group.id": GROUPE, "auto.offset.reset": "earliest"})
if CAS == "ca":
    # les autorités publiques du système, à la place de celle du lab
    reglages["ssl.ca.location"] = "/etc/ssl/certs/ca-certificates.crt"
if CAS == "mot-de-passe":
    reglages["sasl.password"] = "mauvais"

for nom in ("bootstrap.servers", "security.protocol", "sasl.mechanism",
            "sasl.username", "sasl.password", "ssl.ca.location"):
    print(f"{nom:18} = {reglages[nom]}")
print()

refus = []


def erreur_de_connexion(err):
    """Appelée par le client quand une connexion échoue : avant toute lecture."""
    refus.append(err)


reglages["error_cb"] = erreur_de_connexion
# [Démo] journal de librdkafka coupé : il répéterait la même erreur pour chaque broker.
reglages["log_level"] = 0

c = Consumer(reglages)
c.subscribe([TOPIC])
try:
    for seconde in range(15):
        msg = c.poll(1.0)
        if refus:                          # refus à la connexion
            print("REFUS À LA CONNEXION :", refus[0].name())
            print(refus[0].str())
            break
        if msg is None:
            continue
        if msg.error():                    # refus pendant la lecture
            print("REFUS PENDANT LA LECTURE :", msg.error().name())
            print(msg.error().str())
            break
        print("message reçu :", msg.value().decode())
        break
    else:
        print("ni message ni refus en 15 s")
finally:
    c.close()
