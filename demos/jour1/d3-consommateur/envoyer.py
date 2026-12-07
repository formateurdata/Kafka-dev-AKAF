"""Envoie deux commandes de plus pour le client C001, pendant que les consommateurs tournent.

    uv run envoyer.py
"""
import json

from confluent_kafka import Producer
from labkafka import *

TOPIC = "demo.orders-d3"


def rapport(err, msg):
    print("ÉCHEC" if err else f"partition {msg.partition()} offset {msg.offset()}", msg.value().decode())


p = Producer(conf())
for numero in ("O-2001", "O-2002"):
    commande = {"order_id": numero, "customer": "C001", "amount": 49.9, "city": "Lyon"}
    p.produce(TOPIC, key="C001", value=json.dumps(commande), on_delivery=rapport)
p.flush(10)
