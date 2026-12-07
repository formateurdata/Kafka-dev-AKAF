"""TP 4 : où placer le commit. Le service Facturation lit une commande, écrit une facture.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run facturation.py 1 --arret    essai 1, avec un arrêt brutal sur la commande témoin
    uv run facturation.py 1            essai 1, reprise après l'arrêt
    uv run facturation.py 2 --arret    puis   uv run facturation.py 2
    uv run facturation.py 3 --arret    puis   uv run facturation.py 3

Chaque essai a son groupe et sa sortie : billing-essaiN et dev.invoices-essaiN.
Le script s'arrête seul après 5 secondes sans commande à lire.
Les zones à compléter sont marquées TODO.
"""
import json
import os
import signal
import sys

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from labkafka import conf

if len(sys.argv) < 2 or sys.argv[1] not in ("1", "2", "3"):
    sys.exit(__doc__)
ESSAI = sys.argv[1]
ARRET = "--arret" in sys.argv

ENTREE = "dev.orders"
SORTIE = f"dev.invoices-essai{ESSAI}"
GROUPE = f"billing-essai{ESSAI}"
TEMOIN = "O-1001"                     # la commande sur laquelle tombe l'arrêt brutal


# --- Fonctions fournies -------------------------------------------------------

def facture(msg):
    """La facture d'une commande, en JSON."""
    commande = json.loads(msg.value())
    return json.dumps({"invoice_for": commande["order_id"], "amount": commande["amount"]})


def ecrire(p, msg):
    """Écrit la facture dans SORTIE et attend la confirmation du broker."""
    p.produce(SORTIE, key=msg.key(), value=facture(msg))
    p.flush(10)
    print("    facture écrite")


def valider(c, msg):
    """Valide la position du groupe : l'offset de la commande, plus un."""
    c.commit(message=msg, asynchronous=False)
    print("    position validée :", msg.offset() + 1)


def panne(msg, p=None):
    """Avec --arret, tue le processus si la commande est le témoin. Sinon, ne fait rien."""
    if ARRET and json.loads(msg.value())["order_id"] == TEMOIN:
        if p is not None:
            p.flush(10)               # la panne tombe au pire moment : la facture est déjà partie
        print("    ARRÊT BRUTAL")
        os.kill(os.getpid(), signal.SIGKILL)      # ni finally, ni close() : une vraie panne


# --- Les trois essais -----------------------------------------------------------

def essai_1(c, p, msg):
    """Valider la position, PUIS écrire la facture."""
    # TODO 1 : appeler valider(c, msg) et ecrire(p, msg) dans l'ordre de cet essai,
    #          avec panne(msg) entre les deux.
    pass


def essai_2(c, p, msg):
    """Écrire la facture, PUIS valider la position."""
    # TODO 2 : les mêmes appels, dans l'ordre de cet essai, avec panne(msg) entre les deux.
    pass


def essai_3(c, p, msg):
    """Écrire la facture et valider la position dans une seule transaction."""
    # TODO 4 : la séquence transactionnelle, sur le producteur p.
    #   a. ouvrir la transaction
    #   b. produire la facture : p.produce(SORTIE, key=msg.key(), value=facture(msg))
    #   c. appeler panne(msg, p) : c'est ici que tombe l'arrêt brutal
    #   d. construire la position à valider : une liste contenant un TopicPartition
    #      (topic, partition, offset SUIVANT) pour la commande traitée
    #   e. la confier à la transaction, avec c.consumer_group_metadata()
    #   f. valider la transaction
    pass


# --- Programme principal ---------------------------------------------------------

# [TP] session de 6 s au lieu de 45 : après l'arrêt brutal, le groupe attend ce
# délai avant de confier les partitions au processus relancé.
c = Consumer(conf(**{"group.id": GROUPE,
                     "auto.offset.reset": "earliest",
                     "enable.auto.commit": False,
                     "session.timeout.ms": 6000}))

if ESSAI == "3":
    # TODO 3 : créer le producteur transactionnel de cette instance, puis l'initialiser.
    #   - réglage transactional.id : un identifiant stable d'un redémarrage à l'autre,
    #     par exemple "billing-1"
    #   - init_transactions() : une seule fois, au démarrage
    p = None
else:
    p = Producer(conf(**{"acks": "all", "enable.idempotence": True}))

traiter = {"1": essai_1, "2": essai_2, "3": essai_3}[ESSAI]
pret = []                             # rempli quand le groupe a confié ses partitions
c.subscribe([ENTREE], on_assign=lambda consommateur, partitions: pret.append(True))
print(f"essai {ESSAI} : groupe {GROUPE}, sortie {SORTIE}. J'attends mes partitions...")
silences = 0
try:
    while silences < 5:
        msg = c.poll(1.0)
        if msg is None:
            silences += 1 if pret else 0
            continue
        if msg.error():
            raise KafkaException(msg.error())
        silences = 0
        numero = json.loads(msg.value())["order_id"]
        print(f"commande lue : {numero} (partition {msg.partition()}, offset {msg.offset()})")
        traiter(c, p, msg)
    print("plus rien à lire depuis 5 secondes : fin")
finally:
    c.close()
