"""TP 8, première partie : bob lit dev.orders-secure sur le listener sécurisé.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run lecteur_bob.py

Le script s'arrête au premier message reçu, au premier refus, ou après 15 secondes.
Une zone est à compléter : TODO 1.
"""
from confluent_kafka import Consumer
from labkafka import BS_SECURE, CA_PEM

TOPIC = "dev.orders-secure"
GROUPE = "billing-bob"

reglages = {
    "bootstrap.servers": BS_SECURE,        # le listener sécurisé du lab
    # TODO 1 : cinq réglages manquent.
    #   security.protocol : le chiffrement TLS, puis une authentification SASL
    #   sasl.mechanism    : le mécanisme SCRAM du lab
    #   sasl.username     : bob
    #   sasl.password     : bob-secret
    #   ssl.ca.location   : le certificat de l'autorité du lab, fourni par CA_PEM
    "group.id": GROUPE,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}

# --- La suite est fournie -----------------------------------------------------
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
