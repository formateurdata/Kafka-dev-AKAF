"""Démo D4, seconde partie : une facture écrite dans une transaction encore ouverte.

    uv run transaction_ouverte.py

Le script attend au clavier avant de terminer la transaction.
Dans un second terminal, pendant l'attente : uv run lire.py
"""
import json

from confluent_kafka import Producer
from labkafka import *

SORTIE = "demo.invoices-tx"

# [Démo] 5 minutes au lieu de 1 : passé ce délai, le broker abandonne lui-même
# une transaction restée ouverte. Ici, on veut avoir le temps de regarder.
p = Producer(conf(**{"transactional.id": "demo-d4-facturation",
                     "transaction.timeout.ms": 300000}))
p.init_transactions(30)

p.begin_transaction()
facture = {"invoice_for": "O-1001", "amount": 15.03}
p.produce(SORTIE, key="C002", value=json.dumps(facture))
p.flush(10)
print("facture écrite dans", SORTIE, ": la transaction reste ouverte")

choix = input("Entrée : valider la transaction.  a puis Entrée : l'abandonner.  > ")
if choix.strip().lower() == "a":
    p.abort_transaction(30)
    print("transaction abandonnée")
else:
    p.commit_transaction(30)
    print("transaction validée")
