"""TP 3 : six nouvelles commandes dans dev.orders, deux par partition. Fourni.

    uv run envoyer.py
"""
import json

from confluent_kafka import Producer
from labkafka import conf

TOPIC = "dev.orders"
NOUVELLES = [("O-2001", "C003", 24.90, "Nantes"), ("O-2002", "C002", 310.00, "Lille"),
             ("O-2003", "C001", 12.50, "Lyon"), ("O-2004", "C003", 99.00, "Nantes"),
             ("O-2005", "C002", 45.20, "Lille"), ("O-2006", "C001", 130.00, "Lyon")]


def rapport(err, msg):
    if err is not None:
        print("ÉCHEC", msg.key(), err)
    else:
        print("partition", msg.partition(), "offset", msg.offset(), msg.value().decode())


p = Producer(conf(**{"acks": "all", "enable.idempotence": True}))
for numero, client, montant, ville in NOUVELLES:
    commande = {"order_id": numero, "customer": client, "amount": montant, "city": ville}
    p.produce(TOPIC, key=client, value=json.dumps(commande), on_delivery=rapport)
restants = p.flush(10)
print(restants, "message(s) non confirmé(s)")
