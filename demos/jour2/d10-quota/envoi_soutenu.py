"""Démo D10 : un envoi soutenu de 15 secondes avec le compte alice.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run envoi_soutenu.py

Avant : uv run preparer.py. Le quota se pose et se retire avec quota.py.
"""
import os
import time

from confluent_kafka import Producer
from labkafka import *

TOPIC = "demo.quota"
DUREE = 15                     # secondes
PAR_SECONDE = 2000             # messages de 1 Ko : environ 2 Mo/s demandés

confirmes = 0                  # octets confirmés par le broker
attentes = []                  # attentes imposées par le broker, en secondes


def rapport(err, msg):
    global confirmes
    if err is None:
        confirmes += len(msg.value())


def attente_imposee(evenement):
    """Appelée quand le broker retarde ses réponses pour faire respecter un quota."""
    attentes.append(evenement.throttle_time)


p = Producer(conf_scram("alice", "alice-secret",
                        **{"linger.ms": 50, "throttle_cb": attente_imposee}))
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

p.purge()                      # abandonne ce qui attend encore dans la file locale
p.flush(5)
positives = [a for a in attentes if a >= 0.05]
print()
print(f"débit moyen confirmé : {confirmes / 1000 / DUREE:.0f} Ko/s")
print(f"attentes imposées    : {len(positives)}, la plus longue de {max(positives, default=0):.1f} s")
