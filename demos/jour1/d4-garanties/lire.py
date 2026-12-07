"""Lit le topic des factures de la transaction, avec les deux niveaux d'isolation.

    uv run lire.py
"""
from labkafka import *

SORTIE = "demo.invoices-tx"

for isolation in ("read_uncommitted", "read_committed"):
    factures = lire_topic(SORTIE, isolation, silence=2)
    print(f"{isolation:16} : {len(factures)} facture(s)")
