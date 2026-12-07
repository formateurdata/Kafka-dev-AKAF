"""Prépare la démo D3 : un topic rempli des 30 commandes, un groupe remis à neuf.

    uv run preparer.py

À lancer quand aucun consommateur.py ne tourne.
"""
from confluent_kafka import Producer
from labkafka import *

TOPIC = "demo.orders-d3"
GROUPE = "demo-billing"

supprimer_groupes(GROUPE)         # oublie les offsets validés d'une démo précédente
recreer_topic(TOPIC)              # topic vide, 3 partitions, 3 répliques

p = Producer(conf())
for cle, valeur in commandes():
    p.produce(TOPIC, key=cle, value=valeur)
restants = p.flush(10)
print(restants, "message(s) non confirmé(s)")
print("messages par partition :", messages_par_partition(TOPIC))
