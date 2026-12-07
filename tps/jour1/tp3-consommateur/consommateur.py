"""TP 3 : le service Facturation lit dev.orders, en groupe.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run consommateur.py              un membre du groupe billing
    uv run consommateur.py loyalty      un membre d'un autre groupe, loyalty

Arrêt : Ctrl+C. Les zones à compléter sont marquées TODO.
"""
import json
import sys
import time

from confluent_kafka import Consumer, KafkaException
from labkafka import conf

TOPIC = "dev.orders"
GROUPE = sys.argv[1] if len(sys.argv) > 1 else "billing"


def affectation(consommateur, partitions):
    """Fournie. Appelée à chaque rééquilibrage, avec les partitions confiées à ce membre."""
    for tp in consommateur.committed(partitions, timeout=10):
        reprise = tp.offset if tp.offset >= 0 else "début (rien de validé)"
        print(f">>> partition {tp.partition} reçue, reprise à l'offset : {reprise}")


def retrait(consommateur, partitions):
    """Fournie. Appelée quand le groupe reprend des partitions à ce membre."""
    print(">>> partitions retirées :", [tp.partition for tp in partitions])


def traiter(msg):
    """Fournie. Le traitement d'une commande : ici, l'afficher. Il dure 0,1 seconde."""
    commande = json.loads(msg.value())
    time.sleep(0.1)
    print(f"partition {msg.partition()} | offset {msg.offset():2} | {msg.key().decode()} "
          f"| {commande['order_id']} | {commande['amount']:7.2f} €")


# TODO 1 : créer le consommateur, avec trois réglages ajoutés à conf() :
#   - group.id           : GROUPE
#   - auto.offset.reset  : earliest (où commencer quand le groupe n'a aucune position)
#   - enable.auto.commit : False (c'est le programme qui valide, après le traitement)
c = None

# Pour aller plus loin, après le TP : le nouveau protocole de groupe (KIP-848).
# Ajouter aux réglages   "group.protocol": "consumer"   et changer de nom de groupe.
# Le rééquilibrage est alors piloté par le broker : seules les partitions qui
# changent de membre sont retirées, les autres continuent d'être lues.

# TODO 2 : s'abonner à TOPIC, en passant les deux fonctions fournies :
#          on_assign=affectation et on_revoke=retrait
print(f"membre du groupe {GROUPE}, abonné à {TOPIC} : j'attends mes partitions")

try:
    # TODO 3 : la boucle de consommation. Sans fin, elle répète :
    #   a. demander un message, en attendant 1 seconde au plus
    #   b. aucun message pendant ce délai : recommencer, ce n'est pas une erreur
    #   c. message porteur d'une erreur : lever KafkaException(msg.error())
    #   d. traiter le message : traiter(msg)
    #   e. valider sa position, de façon synchrone
    pass
except KeyboardInterrupt:
    print("\narrêt demandé")
finally:
    # TODO 4 : quitter le groupe proprement
    pass
