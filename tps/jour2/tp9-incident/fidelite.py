"""Client du service Fidélité, simulé pour le TP. NE PAS MODIFIER.

Ce service appartient à une autre équipe : vous l'appelez, vous ne le changez pas.

    remise(client)   rend le taux de remise du client, entre 0 et 1

Ce que garantit le service Fidélité :
  - la remise d'un client ne change pas en cours de journée ;
  - son temps de réponse dépend de la longueur de l'historique d'achats du client.
"""
import time

# Nombre d'achats dans l'historique de chaque client. Les autres en ont une quarantaine.
_ACHATS = {"C002": 4800}


def remise(client):
    """Interroge le service Fidélité. L'appel parcourt tout l'historique du client."""
    achats = _ACHATS.get(client, 40)
    time.sleep(0.004 + achats / 12000)       # la durée de l'appel, simulée
    return 0.10 if achats > 1000 else 0.02
