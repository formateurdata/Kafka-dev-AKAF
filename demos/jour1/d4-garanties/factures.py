"""Compte les factures de chaque commande, pour les deux essais de la démo D4.

    uv run factures.py
"""
import json
from collections import Counter

from labkafka import *

TITRES = {"1": "essai 1, valider puis écrire", "2": "essai 2, écrire puis valider"}

for essai, titre in TITRES.items():
    factures = Counter(json.loads(m.value())["invoice_for"]
                       for m in lire_topic(f"demo.invoices-essai{essai}", silence=2))
    print(titre)
    for numero in ("O-1001", "O-1002", "O-1003"):
        print(f"    {numero} : {factures[numero]} facture(s)")
