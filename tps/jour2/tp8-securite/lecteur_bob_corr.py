"""TP 8, première partie : bob lit dev.orders-secure sur le listener sécurisé.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run lecteur_bob.py

Le script s'arrête au premier message reçu, au premier refus, ou après 15 secondes.
Il est fourni : rien à compléter.
"""
from confluent_kafka import Consumer
from labkafka import conf_scram

TOPIC = "dev.orders-secure"
GROUPE = "billing-bob"

# conf_scram() remplit, pour le compte bob, les réglages de sécurité que vous avez
# écrits dans envoi_alice.py.
reglages = conf_scram("bob", "bob-secret")  # [TP] en clair ici ; ailleurs, lu dans un coffre ou l'environnement
reglages["group.id"] = GROUPE
reglages["auto.offset.reset"] = "earliest"
reglages["enable.auto.commit"] = False

refus = []                                 # erreurs de connexion, avant toute lecture
reglages["error_cb"] = refus.append
reglages["log_level"] = 0                  # [TP] journal du client coupé : il répéterait chaque erreur

c = Consumer(reglages)
c.subscribe([TOPIC])
try:
    for seconde in range(15):
        msg = c.poll(1.0)
        if refus:
            print("REFUS À LA CONNEXION :", refus[0].name())
            print(refus[0].str())
            break
        if msg is None:
            continue
        if msg.error():
            print("REFUS PENDANT LA LECTURE :", msg.error().name())
            print(msg.error().str())
            break
        print("message reçu :", msg.value().decode())
        c.commit(message=msg, asynchronous=False)
        print("position validée pour le groupe", GROUPE)
        break
    else:
        print("ni message ni refus en 15 secondes")
finally:
    c.close()
