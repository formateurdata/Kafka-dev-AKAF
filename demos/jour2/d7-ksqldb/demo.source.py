# Source du notebook demo.ipynb (démo D7). Ne pas modifier le .ipynb à la main :
# le régénérer avec lab/jupyter/build_notebooks.py.

# %% [markdown]
# # Démo D7 : un flux, une table, une fenêtre, en direct
#
# ksqlDB lit un topic Kafka et y répond en SQL. La démonstration se joue sur deux écrans :
#
# - **ce notebook** crée le flux et les tables, puis envoie les commandes ;
# - **le terminal**, placé à côté, garde une requête ouverte : c'est là que les lignes s'affichent, à l'arrivée de chaque commande.
#
# 1. un **flux** au-dessus du topic des commandes ;
# 2. une **table** : le nombre de commandes et le montant total, par ville ;
# 3. une **fenêtre** : les mêmes chiffres, par tranche de 10 secondes ;
# 4. ce que ksqlDB a créé dans Kafka.
#
# Lab en mode `full` : ksqlDB doit tourner.

# %%
import itertools
import json
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from confluent_kafka import Producer
from labkafka import *

TOPIC = "demo.orders-ksql"
PARIS = ZoneInfo("Europe/Paris")


def heure(instant=None):
    """L'heure de Paris, celle qu'affiche la requête de la section 3."""
    return datetime.fromtimestamp(instant or time.time(), PARIS).strftime("%H:%M:%S")


def ksql(instruction, afficher=True, **proprietes):
    """Envoie une instruction à ksqlDB (créer, supprimer, lister) et affiche sa réponse."""
    r = requests.post(KSQLDB_URL + "/ksql",
                      json={"ksql": instruction, "streamsProperties": proprietes})
    reponse = r.json()
    if r.status_code != 200:
        print("ksqlDB refuse :", reponse.get("message"))
        return []
    if afficher:
        for element in reponse:
            if "commandStatus" in element:
                print("ksqlDB :", element["commandStatus"]["message"])
    return reponse

# %% [markdown]
# Pour pouvoir rejouer la démonstration : on retire le flux et les tables d'un passage précédent, et on repart d'un topic **vide**.

# %%
for requete in ksql("SHOW QUERIES;")[0]["queries"]:
    if "DEMO_ORDERS" in requete["queryString"]:
        ksql(f"TERMINATE {requete['id']};", afficher=False)
ksql("DROP TABLE IF EXISTS DEMO_ORDERS_BY_CITY_10S DELETE TOPIC;", afficher=False)
ksql("DROP TABLE IF EXISTS DEMO_ORDERS_BY_CITY DELETE TOPIC;", afficher=False)
ksql("DROP STREAM IF EXISTS DEMO_ORDERS;", afficher=False)
# ksqlDB retire les topics internes d'une requête arrêtée avec un peu de retard : on ne l'attend pas.
supprimer_topics(*[nom for nom in admin().list_topics(timeout=10).topics if "DEMO_ORDERS_BY_CITY" in nom])
recreer_topic(TOPIC)

p = Producer(conf())
suite = itertools.cycle(commandes())        # les 30 commandes de NovaShop, puis on recommence
envoyees = 0


def envoyer(nombre=10, pause=0.5, depart=None):
    """Envoie les commandes suivantes, une toutes les `pause` secondes. Relançable."""
    global envoyees
    premiere = envoyees + 1
    for i in range(nombre):
        if depart:
            time.sleep(max(0, depart + i * pause + 0.2 - time.time()))
        elif i:
            time.sleep(pause)
        client, valeur = next(suite)
        commande = {**json.loads(valeur), "order_id": f"O-{1001 + envoyees}"}
        p.produce(TOPIC, key=client, value=json.dumps(commande))
        p.flush(10)
        envoyees += 1
    print(f"{nombre} commandes envoyées, de O-{1000 + premiere} à O-{1000 + envoyees} : {envoyees} depuis le début")


print(sum(messages_par_partition(TOPIC).values()), "commande dans", TOPIC)

# %% [markdown]
# Dans un terminal de JupyterLab, placé à côté de ce notebook, ouvrir le client SQL de ksqlDB. Il reste ouvert pendant toute la démonstration.
#
# ```
# docker exec -it ksqldb-server ksql http://localhost:8088
# ```

# %% [markdown]
# ## 1. Un flux
#
# `CREATE STREAM` ne copie rien : il décrit le topic. Quatre colonnes, dont `customer`, marquée `KEY` : c'est la clé du message. Les trois autres sont lues dans la valeur, en JSON.

# %%
ksql(f"""
    CREATE STREAM DEMO_ORDERS (customer VARCHAR KEY, order_id VARCHAR,
                               amount DOUBLE, city VARCHAR)
    WITH (KAFKA_TOPIC='{TOPIC}', VALUE_FORMAT='JSON');""");

# %% [markdown]
# **Dans le terminal**, suivre le flux. `EMIT CHANGES` : la requête ne se termine pas, elle attend les commandes. C'est une requête *push*.
#
# ```sql
# SELECT * FROM DEMO_ORDERS EMIT CHANGES;
# ```
#
# Le topic est vide : seul l'en-tête des colonnes s'affiche, et `Press CTRL-C to interrupt` en bas du terminal. La requête est en place : envoyer dix commandes.

# %%
envoyer(10)

# %% [markdown]
# Dix lignes dans le terminal : une par commande, à mesure qu'elles arrivent. Dix de plus.

# %%
envoyer(10)

# %% [markdown]
# Le flux garde **chaque** commande : vingt commandes envoyées, vingt lignes. `Ctrl+C` arrête la requête du terminal.

# %% [markdown]
# ## 2. Une table
#
# `CREATE TABLE ... AS SELECT` démarre une requête **persistante** : elle tourne dans le serveur ksqlDB, et continue quand ce notebook est fermé. Pour chaque ville, elle tient à jour le nombre de commandes et leur montant total.
#
# `auto.offset.reset=earliest` la fait partir du début du topic : elle compte aussi les vingt commandes déjà envoyées.

# %%
depuis_le_debut = {"ksql.streams.auto.offset.reset": "earliest"}

ksql("""
    CREATE TABLE DEMO_ORDERS_BY_CITY AS
    SELECT city, COUNT(*) AS orders, ROUND(SUM(amount), 2) AS total
    FROM DEMO_ORDERS
    GROUP BY city
    EMIT CHANGES;""", **depuis_le_debut);

# %% [markdown]
# **Dans le terminal**, lire la table. Sans `EMIT CHANGES`, c'est une requête *pull* : elle rend la valeur courante et se termine. Le résultat existait déjà, personne ne l'a recalculé.
#
# ```sql
# SELECT * FROM DEMO_ORDERS_BY_CITY;
# ```
#
# Puis la suivre, par une requête *push*. Sur une table, une requête push commence par repasser toutes les mises à jour déjà faites. La première ligne lui demande de n'afficher que les suivantes : c'est le réglage `auto.offset.reset` du consommateur, vu hier.
#
# ```sql
# SET 'auto.offset.reset' = 'latest';
# SELECT * FROM DEMO_ORDERS_BY_CITY EMIT CHANGES;
# ```
#
# Quand l'en-tête des colonnes est affiché, envoyer dix commandes.

# %%
envoyer(10)

# %% [markdown]
# Dans le terminal, chaque commande fait apparaître une ligne : celle de **sa ville**, avec son nouveau compteur et son nouveau total. La table n'a pas dix lignes de plus : elle a toujours une ligne par ville, mise à jour.
#
# `Ctrl+C`, puis relire la table par la requête pull. Après ces 30 commandes :
#
# | CITY | ORDERS | TOTAL |
# |---|---|---|
# | Paris | 8 | 1164.92 |
# | Lille | 7 | 810.55 |
# | Lyon | 6 | 510.13 |
# | Nantes | 5 | 918.52 |
# | Bordeaux | 4 | 561.68 |

# %% [markdown]
# ## 3. Une fenêtre
#
# La table précédente compte depuis le début du topic : son total ne se ferme jamais. On ajoute une **fenêtre fixe** de 10 secondes : une ligne par ville et par tranche de 10 secondes.
#
# Cette requête est créée sans `earliest` : elle ne comptera que les commandes à venir.

# %%
ksql("""
    CREATE TABLE DEMO_ORDERS_BY_CITY_10S AS
    SELECT city, COUNT(*) AS orders, ROUND(SUM(amount), 2) AS total
    FROM DEMO_ORDERS
    WINDOW TUMBLING (SIZE 10 SECONDS)
    GROUP BY city
    EMIT CHANGES;""");

# %% [markdown]
# **Dans le terminal**, suivre cette table. `WINDOWSTART` est le début de la fenêtre.
#
# ```sql
# SELECT TIMESTAMPTOSTRING(WINDOWSTART, 'HH:mm:ss', 'Europe/Paris') AS debut, city, orders, total
#   FROM DEMO_ORDERS_BY_CITY_10S EMIT CHANGES;
# ```
#
# Quand l'en-tête des colonnes est affiché, exécuter la cellule suivante : elle attend le début d'une tranche de 10 secondes, puis envoie une commande par seconde pendant 20 secondes.

# %%
debut = (int(time.time()) // 10 + 1) * 10          # le prochain multiple de 10 secondes
if debut - time.time() < 3:
    debut += 10
print("première commande à", heure(debut))
envoyer(20, pause=1, depart=debut)

# %% [markdown]
# Dans le terminal, chaque commande met à jour la ligne de sa ville **dans la fenêtre en cours**. Au bout de 10 secondes, les compteurs repartent de 1 : une nouvelle fenêtre s'est ouverte, et les lignes de la précédente ne bougeront plus.
#
# `Ctrl+C` arrête la requête, `exit` quitte le client.

# %% [markdown]
# ## 4. Ce que ksqlDB a créé dans Kafka
#
# L'état des deux tables n'est pas dans le notebook, ni seulement dans la mémoire de ksqlDB : il est dans des topics.

# %%
sorted(nom for nom in admin().list_topics(timeout=10).topics if "DEMO_ORDERS_BY_CITY" in nom)

# %% [markdown]
# Pour chaque table :
#
# - `DEMO_ORDERS_BY_CITY`, `DEMO_ORDERS_BY_CITY_10S` : le topic de la table, une mise à jour par message. Une application s'y abonne comme à n'importe quel topic.
# - `...-repartition` : les commandes, réécrites avec la **ville pour clé**. Le topic d'origine a le client pour clé : pour compter par ville, il faut d'abord regrouper les commandes d'une même ville dans une même partition.
# - `...-changelog` : la sauvegarde du magasin d'état. Si ksqlDB redémarre, il reconstruit ses compteurs à partir de ce topic.
#
# La page **KSQL DB** de Kafka UI montre les flux, les tables et les requêtes en cours.
