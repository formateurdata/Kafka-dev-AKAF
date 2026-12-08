"""Démo D8 : le compte alice envoie une commande dans le topic.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run envoyer.py

Le script s'arrête à la réponse du broker : une confirmation, ou un refus.
"""
from confluent_kafka import Producer
from labkafka import *

TOPIC = "demo.orders-secure"

# Listener SECURE, compte alice : les six réglages de lecteur.py, sans rien fausser.
reglages = conf_scram("alice", "alice-secret")
# [Démo] journal de librdkafka coupé : il répéterait le refus.
reglages["log_level"] = 0


def rapport(err, msg):
    """Appelée par le client quand le broker a répondu pour ce message."""
    if err is None:
        print(f"ÉCRITURE CONFIRMÉE : partition {msg.partition()}, offset {msg.offset()}")
    else:
        print("REFUS À L'ÉCRITURE :", err.name())
        print(err.str())


cle, valeur = commandes()[0]
print("compte :", reglages["sasl.username"])
print("topic  :", TOPIC)
print("envoi  :", valeur)
print()

p = Producer(reglages)
p.produce(TOPIC, key=cle, value=valeur, on_delivery=rapport)
if p.flush(15):
    print("aucune réponse du broker en 15 s")
