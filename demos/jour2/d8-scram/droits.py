"""Démo D8 : pose ou montre les droits du compte alice.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run droits.py ecriture    4. alice peut écrire dans le topic
    uv run droits.py lecture     6. alice peut lire le topic, avec son groupe
    uv run droits.py voir        les droits d'alice, relus dans le cluster

Ce n'est pas alice qui se donne ses droits : le script passe par le listener
INTERNAL, celui de l'administrateur du cluster.
"""
import sys

from confluent_kafka.admin import (AclBinding, AclBindingFilter, AclOperation, AclPermissionType,
                                   ResourcePatternType, ResourceType)
from labkafka import *

TOPIC = "demo.orders-secure"
GROUPE = "demo-lecteur-alice"


def autoriser(ressource, nom, operation):
    """Une ACL : User:alice a le droit de faire cette opération sur cette ressource."""
    return AclBinding(ressource, nom, ResourcePatternType.LITERAL,
                      "User:alice", "*",              # le principal, depuis n'importe quelle machine
                      operation, AclPermissionType.ALLOW)


DROITS = {
    "ecriture": [autoriser(ResourceType.TOPIC, TOPIC, AclOperation.WRITE)],
    # lire avec un groupe demande deux droits : un sur le topic, un sur le groupe
    "lecture": [autoriser(ResourceType.TOPIC, TOPIC, AclOperation.READ),
                autoriser(ResourceType.GROUP, GROUPE, AclOperation.READ)],
    "voir": [],
}

choix = sys.argv[1] if len(sys.argv) > 1 else ""
if choix not in DROITS:
    sys.exit(__doc__)

for acl in DROITS[choix]:
    admin().create_acls([acl])[acl].result()           # la réponse du cluster, ou une exception
    print(f"ACL posée : User:alice, {acl.operation.name} sur {acl.restype.name} {acl.name}")

# Les droits d'alice, relus dans le cluster.
tout = AclBindingFilter(ResourceType.ANY, None, ResourcePatternType.ANY, "User:alice", None,
                        AclOperation.ANY, AclPermissionType.ANY)
relues = sorted((acl.restype.name, acl.name, acl.operation.name, acl.permission_type.name)
                for acl in admin().describe_acls(tout).result())
print()
print("droits de User:alice dans le cluster :")
for ressource, nom, operation, permission in relues:
    print(f"  {ressource:5} {nom:20} {operation:5} {permission}")
if not relues:
    print("  aucun")
