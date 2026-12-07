"""Démo D3 : deux membres, un groupe.

Dans deux terminaux de JupyterLab, depuis ce dossier, la même commande :

    uv run consommateur.py

Avant : uv run preparer.py (topic rempli, groupe neuf).
Pendant : uv run envoyer.py (deux commandes de plus). Arrêt : Ctrl+C.
"""
import json
import time

from confluent_kafka import Consumer, KafkaException, TopicPartition
from labkafka import *

TOPIC = "demo.orders-d3"
GROUPE = "demo-billing"


def affectation(consommateur, partitions):
    """Appelée à chaque rééquilibrage, avec les partitions confiées à ce membre."""
    for tp in consommateur.committed(partitions, timeout=10):
        reprise = tp.offset if tp.offset >= 0 else "début (rien de validé)"
        print(f">>> partition {tp.partition} reçue, reprise à l'offset : {reprise}")


def retrait(consommateur, partitions):
    """Appelée quand le groupe reprend des partitions à ce membre."""
    print(">>> partitions retirées :", [tp.partition for tp in partitions])


c = Consumer(conf(**{"group.id": GROUPE,
                     "auto.offset.reset": "earliest",
                     "enable.auto.commit": False}))
c.subscribe([TOPIC], on_assign=affectation, on_revoke=retrait)
print(f"membre du groupe {GROUPE}, abonné à {TOPIC} : j'attends mes partitions")
au_repos = True
try:
    while True:
        msg = c.poll(1.0)
        if msg is None:                # rien pendant 1 s : pas une erreur
            if not au_repos:
                print("    rien à lire pour l'instant")
                au_repos = True
            continue
        if msg.error():
            raise KafkaException(msg.error())
        au_repos = False

        commande = json.loads(msg.value())
        time.sleep(0.2)                # le traitement
        c.commit(message=msg, asynchronous=False)

        valide = c.committed([TopicPartition(TOPIC, msg.partition())], timeout=10)[0].offset
        print(f"partition {msg.partition()} | offset {msg.offset():2} | {msg.key().decode()} "
              f"| {commande['order_id']} | position validée : {valide}")
except KeyboardInterrupt:
    print("\narrêt demandé")
finally:
    c.close()                          # quitte le groupe proprement
