"""TP 2, seconde partie : mesurer l'effet de linger.ms.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run mesure.py 0
    uv run mesure.py 100

Le script envoie la même charge à chaque lancement : 500 commandes par seconde
pendant 6 secondes, dans le topic dev.orders-mesure. Il relève deux choses :
le délai entre produce() et la confirmation de chaque message, et le nombre de
requêtes d'écriture envoyées aux brokers. Le résultat s'ajoute à mesures.json,
que le carnet affiche.

Une seule ligne est à compléter : TODO 5.
"""
import json
import statistics
import sys
import time

from confluent_kafka import Producer
from labkafka import commandes, conf

if len(sys.argv) != 2 or not sys.argv[1].isdigit():
    sys.exit(__doc__)
LINGER = int(sys.argv[1])                  # en millisecondes

TOPIC = "dev.orders-mesure"
RYTHME = 500                               # commandes par seconde
DUREE = 6                                  # secondes

reglages = {"acks": "all", "enable.idempotence": True}
# TODO 5 : ajouter à reglages le délai d'attente du producteur avant l'envoi
#          d'un lot, linger.ms, avec la valeur LINGER.

# --- La suite est fournie -----------------------------------------------------
delais = []                                # un délai par message confirmé, en secondes
requetes = {"ecriture": 0}


def rapport(err, msg, depart):
    if err is None:
        delais.append(time.perf_counter() - depart)


def statistiques(texte):
    """Appelée par le client toutes les 500 ms, avec ses compteurs internes en JSON."""
    brokers = json.loads(texte)["brokers"].values()
    requetes["ecriture"] = sum(b.get("req", {}).get("Produce", 0) for b in brokers)


p = Producer(conf(**reglages, **{"statistics.interval.ms": 500, "stats_cb": statistiques}))
lot = commandes()
total = RYTHME * DUREE
debut = time.perf_counter()
for i in range(total):
    while time.perf_counter() < debut + i / RYTHME:      # tenir le rythme
        p.poll(0.001)
    cle, valeur = lot[i % len(lot)]
    depart = time.perf_counter()
    p.produce(TOPIC, key=cle, value=valeur,
              on_delivery=lambda err, msg, depart=depart: rapport(err, msg, depart))
    p.poll(0)
restants = p.flush(30)
time.sleep(0.6)                            # le temps de recevoir les derniers compteurs
p.poll(0)

mesure = {
    "linger.ms": reglages.get("linger.ms", "non réglé"),
    "messages confirmés": len(delais),
    "délai médian (ms)": round(1000 * statistics.median(delais), 1),
    "requêtes d'écriture": requetes["ecriture"],
    "messages par requête": round(len(delais) / max(1, requetes["ecriture"]), 1),
}
with open("mesures.json", "a", encoding="utf-8") as f:
    f.write(json.dumps(mesure, ensure_ascii=False) + "\n")
for nom, valeur in mesure.items():
    print(f"{nom:22} : {valeur}")
if restants:
    print(restants, "message(s) non confirmé(s)")
if "linger.ms" not in reglages:
    print("TODO 5 non fait : linger.ms n'est pas dans les réglages, le client a pris sa valeur par défaut.")
