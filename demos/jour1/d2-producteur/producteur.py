"""Démo D2 : un envoi commenté.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run producteur.py 1         produce() seul
    uv run producteur.py 2         un callback, mais ni poll() ni flush()
    uv run producteur.py 3         poll(0) dans la boucle, flush(10) à la fin
    uv run producteur.py compter   nombre de messages arrivés dans le topic

Chaque étape repart d'un topic vide.
"""
import sys
import time

from confluent_kafka import Producer
from labkafka import *

TOPIC = "demo.orders-d2"


def etape_1():
    """produce() seul : le programme se termine sans rien attendre."""
    p = Producer(conf())
    for cle, valeur in commandes():
        p.produce(TOPIC, key=cle, value=valeur)
    print("30 appels à produce(), fin du programme")


def etape_2():
    """Un callback, mais ni poll() ni flush() : personne ne l'exécute."""
    recus = []

    def rapport(err, msg):
        recus.append(msg)

    p = Producer(conf())
    for cle, valeur in commandes():
        p.produce(TOPIC, key=cle, value=valeur, on_delivery=rapport)
    print("après 30 produce()    :", len(recus), "confirmation(s)")
    time.sleep(2)
    print("2 secondes plus tard  :", len(recus), "confirmation(s)")
    p.poll(0)
    print("après un seul poll(0) :", len(recus), "confirmation(s)")


def etape_3():
    """poll(0) dans la boucle, flush(10) avant de quitter."""
    def rapport(err, msg):
        if err is not None:
            print("ÉCHEC", msg.key(), err)
        else:
            print(msg.key(), "partition", msg.partition(), "offset", msg.offset())

    p = Producer(conf(**{"acks": "all", "enable.idempotence": True}))
    for cle, valeur in commandes():
        p.produce(TOPIC, key=cle, value=valeur, on_delivery=rapport)
        p.poll(0)                 # exécute les callbacks déjà prêts
    print("--- fin de la boucle, appel à flush() ---")
    restants = p.flush(10)        # attend au plus 10 s
    print(restants, "message(s) non confirmé(s)")


def compter():
    """Ce que le topic contient vraiment, partition par partition."""
    par_partition = messages_par_partition(TOPIC)
    print(par_partition, "total :", sum(par_partition.values()))


if __name__ == "__main__":
    etapes = {"1": etape_1, "2": etape_2, "3": etape_3}
    choix = sys.argv[1] if len(sys.argv) > 1 else ""
    if choix == "compter":
        compter()
    elif choix in etapes:
        recreer_topic(TOPIC)      # topic vide, 3 partitions, 3 répliques
        etapes[choix]()
    else:
        sys.exit(__doc__)
