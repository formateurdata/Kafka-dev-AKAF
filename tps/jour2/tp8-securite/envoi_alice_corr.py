"""TP 8, première partie : alice envoie les 30 commandes dans dev.orders-secure.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run envoi_alice.py

Le script s'arrête quand le broker a répondu pour chaque commande, au premier refus
de connexion, ou après 15 secondes.
Une zone est à compléter : TODO 1.
"""
from confluent_kafka import Producer
from labkafka import BS_SECURE, CA_PEM, commandes

TOPIC = "dev.orders-secure"

reglages = {
    "bootstrap.servers": BS_SECURE,        # le listener sécurisé du lab
    "security.protocol": "SASL_SSL",       # TLS, puis une authentification SASL
    "sasl.mechanism": "SCRAM-SHA-512",
    "sasl.username": "alice",
    "sasl.password": "alice-secret",       # [TP] en clair ici ; ailleurs, lu dans un coffre ou l'environnement
    "ssl.ca.location": CA_PEM,             # l'autorité qui a signé le certificat des brokers
}

# --- La suite est fournie -----------------------------------------------------
refus = []                                 # erreurs de connexion, avant tout envoi
reglages["error_cb"] = refus.append
reglages["log_level"] = 0                  # [TP] journal du client coupé : il répéterait chaque erreur

confirmees, refusees = [], []


def rapport(err, msg):
    """Appelée par le client quand le broker a répondu pour une commande."""
    if err is None:
        confirmees.append(msg)
    else:
        refusees.append(err)


p = Producer(reglages)
for cle, valeur in commandes():
    p.produce(TOPIC, key=cle, value=valeur, on_delivery=rapport)
for seconde in range(15):
    en_attente = p.flush(1)                # exécute rapport() pour chaque réponse reçue
    if refus or not en_attente:
        break

if refus:
    print("REFUS À LA CONNEXION :", refus[0].name())
    print(refus[0].str())
else:
    if refusees:
        print("REFUS À L'ÉCRITURE :", refusees[0].name())
        print(refusees[0].str())
    if en_attente:
        print("aucune réponse du broker en 15 secondes")
    print(len(confirmees), "commande(s) confirmée(s),", len(refusees), "refusée(s)")
p.purge()                                  # [TP] abandonne ce qui attend encore, pour rendre la main
