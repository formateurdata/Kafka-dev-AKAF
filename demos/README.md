# Démonstrations

Les fichiers que le formateur exécute devant le groupe. Vous pouvez les rejouer sur votre lab : ils n'écrivent que dans des objets dont le nom commence par `demo`, jamais dans ceux des TP.

| Démo | Sujet | À ouvrir |
|---|---|---|
| D0 | Suivre deux commandes dans le cluster, en ligne de commande (facultative) | `jour1/d0-premiere-commande/commandes.sh` |
| D1 | La vie d'un topic, au terminal et en Python | `jour1/d1-topic/demo.ipynb`, avec un terminal à côté |
| D2 | Un envoi commenté : callback, `poll()`, `flush()` | `jour1/d2-producteur/producteur.py` |
| D3 | Deux membres, un groupe | `jour1/d3-consommateur/consommateur.py` |
| D4 | Où placer le commit, puis une transaction ouverte | `jour1/d4-garanties/README.md`, qui donne l'ordre des cinq scripts |
| D5 | Avro : sujet, version, identifiant | `jour2/d5-avro/demo.ipynb` |
| D6 | De Kafka à Kibana avec Kafka Connect | `jour2/d6-connect/demo.ipynb` |
| D7 | Un flux, une table et une fenêtre ksqlDB | `jour2/d7-ksqldb/demo.ipynb` |
| D8 | Trois refus (TLS, authentification, autorisation), puis les droits d'écrire et de lire | `jour2/d8-scram/README.md`, qui donne la situation et les six étapes |
| D9 | Le jeton OAuth de `billing-service` | `jour2/d9-oauth/demo.ipynb` |
| D10 | Un producteur bridé par un quota | `jour2/d10-quota/README.md`, qui donne la situation et l'ordre des trois scripts |

## Rejouer une démonstration

- **Un notebook** (`demo.ipynb`) : l'ouvrir et exécuter les cellules dans l'ordre, avec `Maj+Entrée`. Ses premières cellules remettent la démonstration à zéro.
- **Un script** (`.py`) : ouvrir un terminal (*File > New > Terminal*), aller dans le dossier, puis suivre le mode d'emploi écrit en tête du fichier : chaque script se lance par `uv run`, par exemple `uv run producteur.py 3`. Quand le dossier contient un `preparer.py`, le lancer d'abord. Les scripts de D2, D3 et D4 se lancent aussi dans un terminal de la machine qui héberge le lab, avec la même commande ; ceux de D8 et D10 demandent JupyterLab, parce qu'ils passent par le listener sécurisé.
- **D0** : copier les commandes de `commandes.sh` une par une dans un terminal.
- **D4** : suivre `README.md`, dans le dossier de la démo. Il donne l'ordre des cinq scripts, étape par étape, avec ce que chaque commande doit afficher.
- **D8 et D10** : suivre `README.md`, dans le dossier de la démo. Il donne la situation, les commandes dans l'ordre et ce qu'il faut lire dans chaque sortie. Les sorties elles-mêmes n'y sont pas : elles se lisent dans le terminal.
- **D1** : le notebook alterne avec un terminal. Un encadré *Dans le terminal* donne la commande à y copier ; son début explique comment ouvrir ce terminal. Les mêmes commandes sont réunies dans `commandes.sh`.

Les démonstrations D5, D6 et D7 demandent le lab en mode `full`.

Dans les fichiers, la mention `[Démo]` signale un réglage choisi pour la démonstration, qu'on ne reprendrait pas tel quel en production.
