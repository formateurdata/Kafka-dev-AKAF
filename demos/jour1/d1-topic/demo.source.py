# Source du notebook demo.ipynb et du fichier commandes.sh (démo D1). Ne pas modifier
# ces deux fichiers à la main : les régénérer avec lab/jupyter/build_notebooks.py.

# %% [markdown]
# # Démo D1 : la vie d'un topic, au terminal et en Python
#
# Deux outils pour les mêmes gestes : la **ligne de commande** de Kafka et l'**API Admin** de `confluent-kafka`. Ils parlent au même cluster : ce que l'un fait, l'autre le voit.
#
# | Étape | Geste | Au terminal | En Python |
# |---|---|---|---|
# | 1 | Créer | `kafka-topics.sh --create` | |
# | 2 | Décrire | `kafka-topics.sh --describe` | `list_topics()` |
# | 3 | Créer une seconde fois | un refus | `create_topics()` : une future, puis une exception |
# | 4 | Ajouter une partition | `kafka-topics.sh --alter` | `create_partitions()` |
# | 5 | Régler la rétention | `kafka-configs.sh --alter` | `describe_configs()`, `incremental_alter_configs()` |
# | 6 | Supprimer | `kafka-topics.sh --delete` | |
# | 7 | Compacter | `kafka-configs.sh --alter`, puis une lecture | `create_topics()`, puis un envoi |
# | 8 | Supprimer | | `delete_topics()` |
#
# Les étapes 1 à 6 se font sur `demo.orders`, un historique de commandes. Les étapes 7 et 8 sur `demo.prices`, le prix courant de chaque produit.
#
# ## Avant de commencer
#
# Ouvrir un terminal à côté de ce notebook (*File > New > Terminal*, puis faire glisser son onglet vers la droite). Y entrer dans le conteneur qui contient la ligne de commande de Kafka :
#
# ```bash
# docker exec -it kafka-tools bash
# ```
#
# Dans ce conteneur, `$BS` contient l'adresse des trois brokers. Un encadré **Dans le terminal** donne les commandes à y copier. Elles sont aussi réunies dans `commandes.sh`.
#
# Côté Python, `admin()` rend un `AdminClient` connecté au même cluster.

# %%
import time

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import (AlterConfigOpType, ConfigEntry, ConfigResource, ConfigSource,
                                   NewPartitions, NewTopic, ResourceType)
from labkafka import *

ORDERS = "demo.orders"
PRICES = "demo.prices"
supprimer_topics(ORDERS, PRICES, "demo.impossible")      # pour pouvoir rejouer la démonstration

# %% [markdown]
# ## 1. Créer
#
# Trois décisions dans la commande : 2 partitions, 3 répliques, et un réglage du topic, `min.insync.replicas=2`.

# %% [terminal]
# kafka-topics.sh --bootstrap-server $BS --create --topic demo.orders \
#   --partitions 2 --replication-factor 3 --config min.insync.replicas=2

# %% [markdown]
# ## 2. Décrire
#
# Pour chaque partition : le broker **leader**, la liste des répliques, et celles qui sont synchronisées (`Isr`).

# %% [terminal]
# kafka-topics.sh --bootstrap-server $BS --describe --topic demo.orders

# %% [markdown]
# La même question en Python. La ligne de commande rend du texte à lire, `list_topics()` rend des objets : un programme peut s'en servir.

# %%
def decrire(topic):
    partitions = admin().list_topics(topic, timeout=10).topics[topic].partitions
    tableau([(p.id, p.leader, p.replicas, p.isrs) for p in partitions.values()],
            ["partition", "leader", "répliques", "répliques synchronisées"])


decrire(ORDERS)

# %% [markdown]
# ## 3. Créer une seconde fois
#
# On relance la création. La seconde commande ajoute `--if-not-exists`.

# %% [terminal]
# kafka-topics.sh --bootstrap-server $BS --create --topic demo.orders \
#   --partitions 2 --replication-factor 3
# kafka-topics.sh --bootstrap-server $BS --create --topic demo.orders \
#   --partitions 2 --replication-factor 3 --if-not-exists

# %% [markdown]
# En Python, la création se fait en deux temps. `create_topics()` envoie la demande et rend tout de suite un dictionnaire : une *future* par topic.

# %%
topic = NewTopic(ORDERS, num_partitions=2, replication_factor=3,
                 config={"min.insync.replicas": "2"})
futures = admin().create_topics([topic])
futures

# %% [markdown]
# La future ne dit rien tant qu'on ne l'interroge pas. `.result()` attend la réponse du contrôleur : elle rend `None` si le topic est créé, elle lève une `KafkaException` sinon.

# %%
try:
    futures[ORDERS].result()
    print(ORDERS, "créé")
except KafkaException as e:
    erreur = e.args[0]
    print("refus :", erreur.name())
    print(erreur.str())

# %% [markdown]
# Un script d'initialisation doit pouvoir être relancé : « existe déjà » n'est pas un échec. On range la création dans une fonction, qui trie les erreurs par leur **code**. C'est l'équivalent de `--if-not-exists`.

# %%
def creer(topic):
    future = admin().create_topics([topic])[topic.topic]
    try:
        future.result()
        print(topic.topic, "créé")
    except KafkaException as e:
        if e.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
            print(topic.topic, "existe déjà")
        else:
            raise


creer(topic)

# %% [markdown]
# Un véritable échec, lui, doit remonter. Le cluster a trois brokers : quatre répliques sont impossibles.

# %%
try:
    creer(NewTopic("demo.impossible", num_partitions=2, replication_factor=4))
except KafkaException as e:
    erreur = e.args[0]
    print("échec :", erreur.name())
    print(erreur.str())

# %% [markdown]
# ## 4. Ajouter une partition
#
# De 2 à 3 partitions, au terminal. La seconde commande demande de revenir à 2.

# %% [terminal]
# kafka-topics.sh --bootstrap-server $BS --alter --topic demo.orders --partitions 3
# kafka-topics.sh --bootstrap-server $BS --alter --topic demo.orders --partitions 2

# %% [markdown]
# En Python, `create_partitions()`. Comme au terminal, on donne le nouveau **total**, pas le nombre de partitions à ajouter. Le topic en a 3 : on passe à 4.

# %%
admin().create_partitions([NewPartitions(ORDERS, 4)])[ORDERS].result()
decrire(ORDERS)

# %% [markdown]
# Le nombre de partitions ne fait que monter. Et dès qu'il change, une clé peut changer de partition : les nouvelles commandes d'un client ne suivent plus les anciennes.

# %% [markdown]
# ## 5. Régler la rétention
#
# Sans réglage, le topic garde ses messages sept jours. `kafka-configs.sh` modifie un réglage d'un topic qui existe : ici, un jour.

# %% [terminal]
# kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name demo.orders \
#   --alter --add-config retention.ms=86400000
# kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name demo.orders --describe

# %% [markdown]
# En Python, `describe_configs()` rend chaque réglage avec son **origine** : fixé sur ce topic, ou valeur par défaut du broker.

# %%
def reglages(topic, *noms):
    ressource = ConfigResource(ResourceType.TOPIC, topic)
    lus = admin().describe_configs([ressource])[ressource].result()
    tableau([(nom, lus[nom].value, ConfigSource(lus[nom].source).name) for nom in noms],
            ["réglage", "valeur", "origine"])


reglages(ORDERS, "retention.ms", "cleanup.policy", "min.insync.replicas")

# %% [markdown]
# Et `incremental_alter_configs()` modifie un réglage sans toucher aux autres : la rétention passe à une heure.

# %%
une_heure = ConfigEntry("retention.ms", "3600000", incremental_operation=AlterConfigOpType.SET)
ressource = ConfigResource(ResourceType.TOPIC, ORDERS, incremental_configs=[une_heure])
admin().incremental_alter_configs([ressource])[ressource].result()
reglages(ORDERS, "retention.ms")

# %% [markdown]
# ## 6. Supprimer
#
# La suppression emporte les messages. Elle ne se rattrape pas.

# %% [terminal]
# kafka-topics.sh --bootstrap-server $BS --delete --topic demo.orders

# %% [markdown]
# Python ne le voit plus.

# %%
ORDERS in admin().list_topics(timeout=10).topics

# %% [markdown]
# ## 7. Compacter
#
# `demo.orders` gardait **tous** ses messages, un certain temps : c'est ce qu'il faut à un historique de commandes. Pour un prix, seule la dernière valeur compte.
#
# Le fichier `product-prices.txt` contient 20 révisions de prix, pour 4 produits.

# %%
prix = commandes("product-prices.txt")
print(len(prix), "révisions ; les six premières :")
prix[:6]

# %% [markdown]
# Cette fois, c'est Python qui crée le topic, avec la fonction de l'étape 3.

# %%
creer(NewTopic(PRICES, num_partitions=1, replication_factor=3))

# %% [markdown]
# Le terminal le passe en mode `compact`.
#
# **[Démo]** La seconde commande accélère la compaction pour qu'on la voie en quelques secondes. Avec les valeurs par défaut, un segment reste ouvert sept jours ou jusqu'à 1 Go, et la compaction attend que la moitié du journal soit à nettoyer.

# %% [terminal]
# kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name demo.prices \
#   --alter --add-config cleanup.policy=compact
# kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name demo.prices \
#   --alter --add-config segment.ms=1000,min.cleanable.dirty.ratio=0.01,max.compaction.lag.ms=1000

# %% [markdown]
# Python envoie les 20 révisions, avec le **produit pour clé**.

# %%
p = Producer(conf())
for produit, valeur in prix:
    p.produce(PRICES, key=produit, value=valeur)
p.flush(10)
print(len(lire_topic(PRICES, silence=1)), "messages dans le topic")

# %% [markdown]
# La compaction ne touche jamais au segment en cours d'écriture. Un cinquième produit arrive deux secondes plus tard : son message ouvre un nouveau segment, et le premier devient nettoyable.

# %%
time.sleep(2)
p.produce(PRICES, key="P-500", value="9.90")
p.flush(10)

for essai in range(30):                 # la compaction passe en quelques secondes
    messages = lire_topic(PRICES, silence=1)
    if len(messages) < 21:
        break
    time.sleep(2)
tableau([(m.offset(), m.key().decode(), m.value().decode()) for m in messages],
        ["offset", "produit", "prix"])

# %% [markdown]
# Il reste un message par produit : le dernier. Les offsets gardent leurs trous, un message ne change jamais d'offset.
#
# Le terminal relit le topic depuis le début : il voit la même chose.

# %% [terminal]
# kafka-console-consumer.sh --bootstrap-server $BS --topic demo.prices --from-beginning \
#   --formatter-property print.offset=true --formatter-property print.key=true --max-messages 5

# %% [markdown]
# Avec le client pour clé, compacter `dev.orders` ferait la même chose aux commandes : à terme, il ne resterait que la dernière commande de chaque client.

# %% [markdown]
# ## 8. Supprimer
#
# En Python, `delete_topics()` : encore une future par topic.

# %%
admin().delete_topics([PRICES])[PRICES].result()
print(PRICES, "supprimé")
