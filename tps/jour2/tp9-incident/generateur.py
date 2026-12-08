"""Le site NovaShop : 28 commandes par seconde dans dev.orders, sans fin. Fourni.

Lancé et arrêté par service.py. Chaque client passe 4 commandes par seconde.
"""
import json
import random
import time

from confluent_kafka import Producer
from labkafka import conf

TOPIC = "dev.orders"
RYTHME = 28                                # commandes par seconde
CLIENTS = ["C001", "C002", "C003", "C004", "C005", "C006", "C007"]
VILLES = ["Paris", "Lille", "Nantes", "Bordeaux", "Lyon"]

p = Producer(conf(**{"acks": "all", "enable.idempotence": True, "linger.ms": 20}))
print(time.strftime("%H:%M:%S"), f"générateur démarré : {RYTHME} commandes par seconde", flush=True)
debut = time.perf_counter()
envoyees = 0
try:
    while True:
        while time.perf_counter() < debut + envoyees / RYTHME:      # tenir le rythme
            p.poll(0.005)
        client = CLIENTS[envoyees % len(CLIENTS)]
        commande = {"order_id": f"O-{5000 + envoyees}", "customer": client,
                    "amount": round(random.uniform(10, 200), 2), "city": random.choice(VILLES)}
        p.produce(TOPIC, key=client, value=json.dumps(commande))
        envoyees += 1
        if envoyees % (RYTHME * 30) == 0:
            print(time.strftime("%H:%M:%S"), envoyees, "commandes envoyées", flush=True)
except KeyboardInterrupt:
    print(time.strftime("%H:%M:%S"), "arrêt demandé,", envoyees, "commandes envoyées", flush=True)
finally:
    p.flush(10)
