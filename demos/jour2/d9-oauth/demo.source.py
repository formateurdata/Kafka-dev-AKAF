# Source du notebook demo.ipynb (démo D9). Ne pas modifier le .ipynb à la main :
# le régénérer avec lab/jupyter/build_notebooks.py.

# %% [markdown]
# # Démo D9 : le jeton de billing-service
#
# Avec OAuth, le client ne montre plus un mot de passe au broker, mais un **jeton** signé par un serveur d'identité : ici Keycloak.
#
# 1. demander un jeton à Keycloak, comme le fera le client Kafka ;
# 2. lire ce que le jeton contient ;
# 3. se connecter au listener OAUTH et tenter de lire : refus ;
# 4. poser les ACL, relire : la commande arrive.

# %%
import base64
import json

import requests
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import (AclBinding, AclBindingFilter, AclOperation, AclPermissionType,
                                   ResourcePatternType, ResourceType)
from labkafka import *

TOPIC = "demo.orders-oauth"
GROUPE = "demo-billing-service"
PRINCIPAL = "User:billing-service"

# %% [markdown]
# Pour pouvoir rejouer la démonstration : un topic neuf avec une commande, et aucune ACL pour ce principal.

# %%
recreer_topic(TOPIC)
p = Producer(conf())                    # listener INTERNAL : sans authentification
cle, valeur = commandes()[0]
p.produce(TOPIC, key=cle, value=valeur)
print(p.flush(10), "message(s) non confirmé(s)")

filtre = AclBindingFilter(ResourceType.ANY, None, ResourcePatternType.ANY, PRINCIPAL, None,
                          AclOperation.ANY, AclPermissionType.ANY)
print(len(admin().delete_acls([filtre])[filtre].result()), "ACL retirée(s)")

# %% [markdown]
# ## 1. Demander un jeton
#
# Le service s'identifie auprès de Keycloak avec son identifiant et son secret. C'est le flux *client credentials* : une application, sans utilisateur humain.

# %%
print(TOKEN_URL)
r = requests.post(TOKEN_URL, data={"grant_type": "client_credentials",
                                   "client_id": "billing-service",
                                   "client_secret": "billing-secret"})
reponse = r.json()
jeton = reponse["access_token"]
print("type :", reponse["token_type"], "| durée de vie :", reponse["expires_in"], "s")
print(jeton[:60], "...", len(jeton), "caractères")

# %% [markdown]
# ## 2. Lire le jeton
#
# Un jeton est un texte en trois parties, séparées par des points : un en-tête, un contenu, une signature. Le contenu est du JSON encodé en base64 : tout le monde peut le lire. Seule la signature prouve qu'il vient de Keycloak.

# %%
entete, contenu, signature = jeton.split(".")
champs = json.loads(base64.urlsafe_b64decode(contenu + "=" * (-len(contenu) % 4)))

tableau([("iss", champs["iss"], "l'émetteur : le broker n'accepte que celui-là"),
         ("aud", champs["aud"], "l'audience : le broker exige d'y trouver kafka"),
         ("azp", champs["azp"], "le client qui a demandé le jeton : il devient le principal Kafka"),
         ("exp - iat", champs["exp"] - champs["iat"], "la durée de vie, en secondes")],
        ["champ", "valeur", "rôle"])

# %% [markdown]
# ## 3. Se connecter, et tenter de lire
#
# Le client Kafka fait la même demande tout seul, puis renouvelle son jeton avant l'expiration. Il lui faut le mécanisme, l'identifiant, le secret et l'adresse du serveur de jetons. Dans le lab, `conf_oauth()` remplit ces réglages.

# %%
reglages = conf_oauth("billing-service", "billing-secret",
                      **{"group.id": GROUPE, "auto.offset.reset": "earliest"})
reglages

# %% [markdown]
# Une petite fonction pour la suite : elle s'abonne, puis rend la première chose que le client reçoit, un message ou une erreur.

# %%
def premiere_reponse(reglages):
    c = Consumer(reglages)
    c.subscribe([TOPIC])
    try:
        for seconde in range(30):
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                return "REFUS : " + msg.error().name() + " - " + msg.error().str()
            return "message reçu : " + msg.value().decode()
        return "ni message ni erreur en 30 s"
    finally:
        c.close()


premiere_reponse(reglages)

# %% [markdown]
# Le jeton est valide et l'authentification a réussi : sinon le refus aurait eu lieu à la connexion. Mais ce principal n'a aucun droit. **S'authentifier ne donne aucun droit.**
#
# ## 4. Poser les ACL, puis relire
#
# L'ACL se pose sur `User:billing-service`, exactement comme pour un compte SCRAM. Un consommateur a besoin de deux droits de lecture : sur le **topic**, et sur son **groupe**.

# %%
droits = [AclBinding(ResourceType.TOPIC, TOPIC, ResourcePatternType.LITERAL, PRINCIPAL, "*",
                     AclOperation.READ, AclPermissionType.ALLOW),
          AclBinding(ResourceType.GROUP, GROUPE, ResourcePatternType.LITERAL, PRINCIPAL, "*",
                     AclOperation.READ, AclPermissionType.ALLOW)]
for future in admin().create_acls(droits).values():
    future.result()

tableau([(a.principal, a.restype.name, a.name, a.operation.name, a.permission_type.name)
         for a in admin().describe_acls(filtre).result()],
        ["principal", "ressource", "nom", "opération", "permission"])

# %%
premiere_reponse(reglages)

# %% [markdown]
# Les ACL sont les mêmes que pour un compte SCRAM. Seule la façon de prouver son identité a changé.
