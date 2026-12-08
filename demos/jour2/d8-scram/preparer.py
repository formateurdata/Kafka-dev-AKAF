"""Prépare la démo D8 : un topic avec une commande, et aucun droit pour alice.

    uv run preparer.py
"""
from confluent_kafka import Producer
from confluent_kafka.admin import (AclBindingFilter, AclOperation, AclPermissionType,
                                   ResourcePatternType, ResourceType)
from labkafka import *

TOPIC = "demo.orders-secure"

recreer_topic(TOPIC)
p = Producer(conf())                       # listener INTERNAL : sans authentification
cle, valeur = commandes()[0]
p.produce(TOPIC, key=cle, value=valeur)
print(p.flush(10), "message(s) non confirmé(s)")

# Retire les ACL d'alice, s'il en reste d'une autre démonstration.
filtre = AclBindingFilter(ResourceType.ANY, None, ResourcePatternType.ANY, "User:alice", None,
                          AclOperation.ANY, AclPermissionType.ANY)
retirees = admin().delete_acls([filtre])[filtre].result()
print(len(retirees), "ACL retirée(s) pour alice")
