"""Démo D4 : où placer le commit. Lit une commande, écrit une facture.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run facturation.py 1 --arret    essai 1 : valider, ARRÊT BRUTAL, (écrire)
    uv run facturation.py 1            reprise de l'essai 1
    uv run facturation.py 2 --arret    essai 2 : écrire, ARRÊT BRUTAL, (valider)
    uv run facturation.py 2            reprise de l'essai 2

Avant : uv run preparer.py. Pour compter les factures : uv run factures.py.
"""
import json
import os
import signal
import sys

from confluent_kafka import Consumer, KafkaException, Producer
from labkafka import *

if len(sys.argv) < 2 or sys.argv[1] not in ("1", "2"):
    sys.exit(__doc__)
ESSAI = sys.argv[1]
ARRET = "--arret" in sys.argv

ENTREE = "demo.orders-d4"
SORTIE = f"demo.invoices-essai{ESSAI}"
GROUPE = f"demo-d4-essai{ESSAI}"


def valider(msg):
    c.commit(message=msg, asynchronous=False)
    print("    offset validé :", msg.offset() + 1)


def ecrire(msg):
    commande = json.loads(msg.value())
    facture = {"invoice_for": commande["order_id"], "amount": commande["amount"]}
    p.produce(SORTIE, key=msg.key(), value=json.dumps(facture))
    p.flush(10)
    print("    facture écrite pour", commande["order_id"])


def arret_brutal():
    print("    ARRÊT BRUTAL")
    os.kill(os.getpid(), signal.SIGKILL)    # ni finally, ni close() : une vraie panne


# [Démo] session de 6 s au lieu de 45 : après l'arrêt brutal, le groupe
# attend ce délai avant de confier la partition au processus relancé.
c = Consumer(conf(**{"group.id": GROUPE,
                     "auto.offset.reset": "earliest",
                     "enable.auto.commit": False,
                     "session.timeout.ms": 6000}))
p = Producer(conf(**{"acks": "all", "enable.idempotence": True}))
c.subscribe([ENTREE])
silences = 0
try:
    while silences < 10:                 # 10 s sans message : on s'arrête
        msg = c.poll(1.0)
        if msg is None:
            silences += 1
            continue
        if msg.error():
            raise KafkaException(msg.error())
        silences = 0
        print("commande lue : offset", msg.offset(), json.loads(msg.value())["order_id"])

        if ESSAI == "1":                 # valider, puis écrire
            valider(msg)
            if ARRET:
                arret_brutal()
            ecrire(msg)
        else:                            # écrire, puis valider
            ecrire(msg)
            if ARRET:
                arret_brutal()
            valider(msg)
    print("plus rien à lire")
finally:
    c.close()
