"""TP 2 : le service Commandes envoie les 30 commandes dans dev.orders.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run producteur.py

Les zones à compléter sont marquées TODO. Le carnet du TP donne l'ordre des étapes.
"""
from confluent_kafka import Producer
from labkafka import commandes, conf

TOPIC = "dev.orders"
bilan = {"confirmes": 0, "echecs": 0}       # tenu à jour par le callback


def rapport(err, msg):
    """Callback de livraison : appelé une fois par message, pendant poll() ou flush()."""
    # TODO 2 : err vaut None quand le broker a confirmé le message.
    #   - succès : compter, puis afficher la clé, la partition et l'offset du message
    #   - échec  : compter, puis afficher la clé et l'erreur
    pass


def main():
    # TODO 1 : créer le producteur. conf() donne l'adresse du cluster et accepte
    #          vos réglages : conf(**{"nom.du.reglage": valeur}).
    #          Ajoutez acks=all et l'idempotence.
    p = None

    # TODO 3 : envoyer les commandes. commandes() rend une liste de couples
    #          (clé, valeur) ; la clé est le client. Passez votre callback à
    #          produce(), puis laissez le producteur exécuter les callbacks
    #          déjà prêts, sans attendre.

    # TODO 4 : attendre les confirmations, 10 secondes au plus, et garder le
    #          nombre de messages restés sans confirmation.
    restants = None

    print(bilan["confirmes"], "confirmé(s),", bilan["echecs"], "échec(s),", restants, "en attente")


if __name__ == "__main__":
    main()
