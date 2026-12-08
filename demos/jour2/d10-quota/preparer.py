"""Prépare la démo D10 : un topic, le droit d'y écrire pour alice, aucun quota.

    uv run preparer.py
"""
from confluent_kafka.admin import (AclBinding, AclOperation, AclPermissionType,
                                   ResourcePatternType, ResourceType)
from labkafka import *

TOPIC = "demo.quota"

recreer_topic(TOPIC)
droits = [AclBinding(ResourceType.TOPIC, TOPIC, ResourcePatternType.LITERAL, "User:alice", "*",
                     operation, AclPermissionType.ALLOW)
          for operation in (AclOperation.WRITE, AclOperation.DESCRIBE)]
for future in admin().create_acls(droits).values():
    future.result()
print("alice peut écrire dans", TOPIC)
tools("kafka-configs.sh --bootstrap-server $BS --entity-type users --entity-name alice "
      "--alter --delete-config producer_byte_rate", afficher=False)
print("aucun quota pour alice")
