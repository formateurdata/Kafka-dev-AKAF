"""Service Facturation, version 2 : chaque facture porte la remise fidélité du client.

En exploitation, le service tourne en trois instances, lancées par service.py :

    uv run service.py demarrer | redemarrer | etat | arreter

Chaque instance écrit son journal dans journaux/facturation-<numéro>.log.
Pour lancer une seule instance à la main : uv run facturation.py 1
"""
import json
import sys
import time

from confluent_kafka import Consumer, KafkaException, Producer
from labkafka import conf

import fidelite

ENTREE = "dev.orders"
SORTIE = "dev.invoices"
GROUPE = "billing"
INSTANCE = sys.argv[1] if len(sys.argv) > 1 else "1"


def journal(*texte):
    print(time.strftime("%H:%M:%S"), *texte, flush=True)


def facturer(commande):
    """Calcule la facture d'une commande."""
    remise = fidelite.remise(commande["customer"])     # nouveauté de la version 2
    return {"invoice_for": commande["order_id"],
            "customer": commande["customer"],
            "amount": commande["amount"],
            "discount": remise,
            "net": round(commande["amount"] * (1 - remise), 2)}


def affectation(consommateur, partitions):
    journal("partitions reçues :", [tp.partition for tp in partitions])


c = Consumer(conf(**{"group.id": GROUPE,
                     "client.id": f"facturation-{INSTANCE}",
                     "auto.offset.reset": "earliest",
                     "enable.auto.commit": False}))
p = Producer(conf(**{"acks": "all", "enable.idempotence": True, "linger.ms": 0}))
c.subscribe([ENTREE], on_assign=affectation)
journal(f"instance {INSTANCE} démarrée, groupe {GROUPE}")
try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        debut = time.perf_counter()

        commande = json.loads(msg.value())
        facture = facturer(commande)
        p.produce(SORTIE, key=msg.key(), value=json.dumps(facture))
        p.flush(10)                                    # la facture est écrite...
        c.commit(message=msg, asynchronous=False)      # ...puis la position est validée

        duree = (time.perf_counter() - debut) * 1000
        journal(f"facture {commande['order_id']} | client {commande['customer']} "
                f"| partition {msg.partition()} offset {msg.offset()} | {duree:.0f} ms")
except KeyboardInterrupt:
    journal("arrêt demandé")
finally:
    c.close()
