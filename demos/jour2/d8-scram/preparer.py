"""Prépare la démo D8 : un topic vide, et aucun droit pour alice.

    uv run preparer.py
"""
from confluent_kafka.admin import (AclBindingFilter, AclOperation, AclPermissionType,
                                   ResourcePatternType, ResourceType)
from labkafka import *

TOPIC = "demo.orders-secure"

recreer_topic(TOPIC)
print("topic", TOPIC, "recréé, vide")

# Retire toutes les ACL d'alice : celles d'un passage précédent, ou d'une autre démonstration.
filtre = AclBindingFilter(ResourceType.ANY, None, ResourcePatternType.ANY, "User:alice", None,
                          AclOperation.ANY, AclPermissionType.ANY)
retirees = admin().delete_acls([filtre])[filtre].result()
print(len(retirees), "ACL retirée(s) pour alice")
