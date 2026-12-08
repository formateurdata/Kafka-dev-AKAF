# Source du notebook demo.ipynb (démo D6). Ne pas modifier le .ipynb à la main :
# le régénérer avec lab/jupyter/build_notebooks.py.

# %% [markdown]
# # Démo D6 : de Kafka à Kibana, sans écrire de programme
#
# Kafka Connect se pilote en HTTP. On suit la commande `O-1001` d'un topic jusqu'à un document Elasticsearch :
#
# 1. interroger le worker : qui est-il, que sait-il faire ?
# 2. préparer un topic, avec le numéro de commande pour clé ;
# 3. créer un connecteur : une configuration, envoyée par `PUT` ;
# 4. lire son état, et celui de sa **tâche** ;
# 5. retrouver la commande dans Elasticsearch, puis dans Kibana ;
# 6. envoyer cinq autres commandes : le connecteur les copie à son tour.
#
# Lab en mode `full` : Connect, Elasticsearch et Kibana doivent tourner.

# %%
import json

import requests
from confluent_kafka import Producer
from labkafka import *

TOPIC = "demo.search-orders"
CONNECTEUR = "demo-es-orders"

# Pour pouvoir rejouer la démonstration : ni connecteur, ni index, et un topic vide.
requests.delete(f"{CONNECT_URL}/connectors/{CONNECTEUR}")
requests.delete(f"{ELASTICSEARCH_URL}/{TOPIC}")
recreer_topic(TOPIC)

# %% [markdown]
# ## 1. Interroger le worker
#
# Le worker est le processus qui exécute les connecteurs. Sa racine donne sa version et le cluster Kafka auquel il est relié.

# %%
requests.get(CONNECT_URL).json()

# %% [markdown]
# Les **plugins** installés : ce que ce worker sait faire. Un *sink* lit Kafka et écrit ailleurs, une *source* fait l'inverse.

# %%
plugins = requests.get(CONNECT_URL + "/connector-plugins").json()
tableau([(p["class"].split(".")[-1], p["type"], p["version"]) for p in plugins],
        ["plugin", "type", "version"])

# %% [markdown]
# Aucun connecteur pour l'instant.

# %%
requests.get(CONNECT_URL + "/connectors").json()

# %% [markdown]
# ## 2. Préparer le topic
#
# Trois commandes, avec le **numéro de commande pour clé** : la clé deviendra l'identifiant du document.

# %%
p = Producer(conf())
for client, valeur in commandes()[:3]:
    numero = json.loads(valeur)["order_id"]
    p.produce(TOPIC, key=numero, value=valeur)
    print(numero, valeur)
print(p.flush(10), "message(s) non confirmé(s)")

# %% [markdown]
# ## 3. Créer le connecteur
#
# Un connecteur est une **configuration**. On y lit, dans l'ordre : le plugin, le topic à lire, la destination, l'usage de la clé, puis les **convertisseurs**, qui disent dans quel format sont la clé et la valeur du message.

# %%
config = {
    "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
    "tasks.max": "1",
    "topics": TOPIC,
    "connection.url": ELASTICSEARCH_URL,
    "key.ignore": "false",                 # la clé du message devient l'identifiant du document
    "schema.ignore": "true",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
}

r = requests.put(f"{CONNECT_URL}/connectors/{CONNECTEUR}/config", json=config)
r.status_code

# %% [markdown]
# `201` : créé. Le même `PUT`, relancé avec une configuration modifiée, répondrait `200` : il crée ou il met à jour.
#
# ## 4. Lire l'état
#
# Le connecteur a un état. Chacune de ses tâches a le sien : c'est la tâche qui copie les données.

# %%
def etat():
    s = requests.get(f"{CONNECT_URL}/connectors/{CONNECTEUR}/status").json()
    return s["connector"]["state"], [t["state"] for t in s["tasks"]]


attendre(lambda: etat() == ("RUNNING", ["RUNNING"]), message="connecteur et tâche RUNNING")
requests.get(f"{CONNECT_URL}/connectors/{CONNECTEUR}/status").json()

# %% [markdown]
# ## 5. Retrouver la commande
#
# Dans Elasticsearch, l'index porte le nom du topic. Le document `O-1001` s'y trouve, sous l'identifiant qui était la clé du message.

# %%
attendre(lambda: requests.get(f"{ELASTICSEARCH_URL}/{TOPIC}/_doc/O-1001").json().get("found"),
         message="document O-1001 indexé")
requests.get(f"{ELASTICSEARCH_URL}/{TOPIC}/_doc/O-1001").json()

# %% [markdown]
# Combien de documents dans l'index ?

# %%
requests.post(f"{ELASTICSEARCH_URL}/{TOPIC}/_refresh")
requests.get(f"{ELASTICSEARCH_URL}/{TOPIC}/_count").json()["count"]

# %% [markdown]
# Pour voir ces documents dans **Kibana**, il lui faut une *data view* sur l'index. On la crée par son API, une fois.

# %%
vue = {"data_view": {"id": "demo-search-orders", "title": TOPIC, "name": "Démo D6 : commandes"},
       "override": True}
r = requests.post(KIBANA_URL + "/api/data_views/data_view", json=vue, headers={"kbn-xsrf": "true"})
print(r.status_code)
print("Ouvrir http://localhost:5601/app/discover , puis choisir la vue « Démo D6 : commandes ».")

# %% [markdown]
# ## 6. Envoyer cinq autres commandes
#
# Le connecteur tourne toujours : il lit le topic en continu. On produit cinq commandes de plus, sans toucher à Connect.

# %%
for client, valeur in commandes()[3:8]:
    numero = json.loads(valeur)["order_id"]
    p.produce(TOPIC, key=numero, value=valeur)
    print(numero, valeur)
print(p.flush(10), "message(s) non confirmé(s)")

# %% [markdown]
# L'index passe de trois à huit documents. Dans Kibana, actualiser la vue pour les voir.

# %%
def nombre():
    requests.post(f"{ELASTICSEARCH_URL}/{TOPIC}/_refresh")
    return requests.get(f"{ELASTICSEARCH_URL}/{TOPIC}/_count").json()["count"]


attendre(lambda: nombre() == 8, message="huit documents dans l'index")
nombre()

# %% [markdown]
# Le chemin est direct : Kafka, Connect, Elasticsearch. Aucun programme n'a été écrit, seulement une configuration.
