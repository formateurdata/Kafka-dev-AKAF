"""Prépare la démo D4 : trois commandes en entrée, sorties vides, groupes neufs.

    uv run preparer.py

À lancer quand aucun facturation.py ne tourne.
"""
from confluent_kafka import Producer
from labkafka import *

ENTREE = "demo.orders-d4"
SORTIES = ["demo.invoices-essai1", "demo.invoices-essai2", "demo.invoices-tx"]

supprimer_groupes("demo-d4-essai1", "demo-d4-essai2")
recreer_topic(ENTREE, partitions=1)
for sortie in SORTIES:
    recreer_topic(sortie, partitions=1)

p = Producer(conf())
for cle, valeur in commandes()[:3]:        # O-1001, O-1002, O-1003
    p.produce(ENTREE, key=cle, value=valeur)
print(p.flush(10), "message(s) non confirmé(s)")
print(ENTREE, ":", sum(messages_par_partition(ENTREE).values()), "commandes")
