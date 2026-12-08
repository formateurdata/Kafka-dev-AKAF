# Source du notebook demo.ipynb (démo D5). Ne pas modifier le .ipynb à la main :
# le régénérer avec lab/jupyter/build_notebooks.py.

# %% [markdown]
# # Démo D5 : sujet, version, identifiant
#
# Une commande est sérialisée en Avro, puis suivie à la trace :
#
# 1. sérialiser : un dictionnaire devient des octets ;
# 2. lire ces octets : où est le schéma ?
# 3. interroger le registre en HTTP : sujet, version, identifiant, compatibilité ;
# 4. relire le message : ne pas confondre l'identifiant du schéma et l'offset.
#
# Lab en mode `full` : le Schema Registry doit tourner.

# %%
import json

import requests
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from labkafka import *

TOPIC = "demo.orders-avro"
SUJET = TOPIC + "-value"
recreer_topic(TOPIC, partitions=1)          # topic vide, pour pouvoir rejouer la démonstration

# %% [markdown]
# ## 1. Sérialiser une commande
#
# Le schéma décrit la commande : quatre champs, chacun avec son type.

# %%
schema_v1 = json.dumps({
    "type": "record", "name": "Order", "namespace": "novashop",
    "fields": [{"name": "order_id", "type": "string"},
               {"name": "customer", "type": "string"},
               {"name": "amount", "type": "double"},
               {"name": "city", "type": "string"}]})

commande = {"order_id": "O-1001", "customer": "C002", "amount": 15.03, "city": "Lille"}

# %% [markdown]
# Le sérialiseur a besoin de deux choses : le client du registre, et le schéma. Le contexte lui dit pour quel topic il travaille, et qu'il s'agit de la valeur du message.

# %%
sr = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
ctx = SerializationContext(TOPIC, MessageField.VALUE)

ecrire = AvroSerializer(sr, schema_v1)
octets = ecrire(commande, ctx)
octets

# %% [markdown]
# Les noms des champs ne sont plus dans le message. Comparons avec le même contenu en JSON.

# %%
en_json = json.dumps(commande, separators=(",", ":"))
print(len(octets), "octets en Avro")
print(len(en_json), "octets en JSON :", en_json)

# %% [markdown]
# ## 2. Lire les octets
#
# Le message commence par cinq octets qui ne sont pas de l'Avro : un octet à zéro, puis l'**identifiant du schéma** sur quatre octets. Les données viennent ensuite.

# %%
print("octet 0         :", octets[0])
print("octets 1 à 4    :", int.from_bytes(octets[1:5], "big"), "(identifiant du schéma)")
print("octets suivants :", octets[5:])

# %% [markdown]
# On envoie ces octets : pour Kafka, c'est une valeur comme une autre.

# %%
p = Producer(conf())
p.produce(TOPIC, key="C002", value=octets)
print(p.flush(10), "message(s) non confirmé(s)")

# %% [markdown]
# ## 3. Interroger le registre
#
# Le sérialiseur a enregistré le schéma. Le registre est un service HTTP : on l'interroge avec `requests`.
#
# Les **sujets** connus. Le nôtre porte le nom du topic, suivi de `-value`.

# %%
requests.get(SCHEMA_REGISTRY_URL + "/subjects").json()

# %% [markdown]
# La **dernière version** du sujet : son numéro de version, l'identifiant du schéma, et le schéma lui-même.

# %%
requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{SUJET}/versions/latest").json()

# %% [markdown]
# Le **mode de compatibilité** du registre : il décidera quelles évolutions du schéma seront acceptées.

# %%
requests.get(SCHEMA_REGISTRY_URL + "/config").json()

# %% [markdown]
# ## 4. Relire le message
#
# Le désérialiseur lit l'identifiant, demande le schéma au registre, puis décode.

# %%
lire = AvroDeserializer(sr)

msg = lire_topic(TOPIC)[0]
print("offset du message :", msg.offset())
lire(msg.value(), ctx)

# %% [markdown]
# **Question.** Une deuxième commande part avec le même schéma. Qu'est-ce qui change : l'offset, ou l'identifiant du schéma ?

# %%
suivante = {"order_id": "O-1003", "customer": "C002", "amount": 151.31, "city": "Paris"}
p.produce(TOPIC, key="C002", value=ecrire(suivante, ctx))
p.flush(10)

tableau([(m.offset(), int.from_bytes(m.value()[1:5], "big"), lire(m.value(), ctx)["order_id"])
         for m in lire_topic(TOPIC)],
        ["offset Kafka", "identifiant du schéma", "commande"])

# %% [markdown]
# L'offset avance à chaque message. L'identifiant ne changera que le jour où le schéma changera.
