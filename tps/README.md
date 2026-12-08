# Travaux pratiques

Neuf TP et deux exercices courts, sur deux jours, plus un TP 0 facultatif de prise en main. Chaque dossier contient un carnet, `carnet.ipynb`, qui porte l'énoncé et les contrôles, et les fichiers Python à compléter quand le TP en a.

## Jour 1 · lab en mode `core`

| TP | Sujet | Dossier | Vous écrivez |
|---|---|---|---|
| 0 | Première commande (facultatif) | `jour1/tp0-premiere-commande` | des commandes Kafka, dans un terminal |
| 1 | Initialiser `dev.orders` | `jour1/tp1-topic` | la création d'un topic : en Python dans le carnet, ou en ligne de commande dans `terminal.md` |
| 2 | Les 30 commandes | `jour1/tp2-producteur` | `producteur.py`, puis une ligne de `mesure.py` |
| 3 | Consommer et reprendre | `jour1/tp3-consommateur` | `consommateur.py` |
| 4 | Zéro, deux, une | `jour1/tp4-garanties` | trois fonctions de `facturation.py` |
| Bilan | L'offset traité, l'offset à valider | `jour1/bilan` | deux nombres et une phrase |

## Jour 2 · lab en mode `full`

| TP | Sujet | Dossier | Vous écrivez |
|---|---|---|---|
| 5 | De la V1 à la V2 | `jour2/tp5-avro` | des schémas Avro et des appels au registre, dans le carnet |
| 6 | De Kafka à Kibana | `jour2/tp6-connect` | la configuration d'un connecteur, dans le carnet |
| Exercice | Le compteur Python | `jour2/tp7-ksqldb`, `compteur.ipynb` | deux lignes d'une boucle |
| 7 | Commandes par ville | `jour2/tp7-ksqldb` | deux requêtes ksqlDB, dans le carnet |
| 8 | bob, puis alice | `jour2/tp8-securite` | `lecteur_bob.py`, une ACL, `producteur_alice.py` |
| 9 | Incident : la facturation prend du retard | `jour2/tp9-incident` | un diagnostic, puis une correction de `facturation.py` |

## Comment travailler

**Le carnet.** Ouvrez `carnet.ipynb` et suivez-le de haut en bas. Une cellule s'exécute avec `Maj+Entrée`.

**Le TP 1 a deux versions.** `carnet.ipynb` se fait en Python, `terminal.md` en ligne de commande. Les questions sont les mêmes. Dans la fiche `terminal.md`, chaque étape dit ce qu'on cherche : vous écrivez la commande dans le bloc `bash`, vous la lancez dans un terminal, et vous collez ce que le terminal a affiché dans le bloc `text`. Les deux versions travaillent sur le même topic, et chacune commence par le supprimer : terminez l'une avant de commencer l'autre.

**Les zones à compléter.** Elles sont marquées `TODO`, dans le carnet ou dans un fichier `.py`. Tout le reste est fourni : la connexion au lab, la lecture des données, l'affichage.

**Les fichiers `.py`.** Ouvrez-les dans l'éditeur de JupyterLab, par un double-clic dans le panneau de gauche. Enregistrez (`Ctrl+S`), puis lancez-les dans un terminal (*File > New > Terminal*), depuis le dossier du TP :

```bash
cd tps/jour1/tp2-producteur
uv run producteur.py
```

Un programme qui tourne s'arrête par `Ctrl+C`.

**Sans JupyterLab.** Les mêmes fichiers `.py` se lancent aussi dans un terminal de la machine qui héberge le lab, avec la même commande, depuis le dossier du TP dans le dépôt cloné :

```bash
cd kafka-dev/tps/jour1/tp2-producteur
uv run producteur.py
```

Au premier lancement, `uv` prépare l'environnement Python de la machine, dans le dossier `.venv` à la racine du dépôt. Deux limites : les carnets s'ouvrent toujours dans JupyterLab, et les scripts du TP 8 ne tournent que dans un terminal de JupyterLab, parce que le listener sécurisé du lab n'est pas publié sur la machine. Un script qui en a besoin le dit et s'arrête.

**Les contrôles.** Une cellule de contrôle interroge le cluster et affiche `OK`, ou `A revoir` suivi d'une piste. Elle se relance autant de fois que nécessaire. Un contrôle regarde ce qui est réellement dans Kafka, pas vos variables : s'il passe, votre programme a fait ce qu'il fallait.

**Les prédictions.** Avant certaines étapes, le carnet vous demande d'écrire ce que vous attendez. Faites-le vraiment, à deux, avant de lancer : l'écart entre la prédiction et le résultat est ce qu'on retient le mieux.

**Recommencer.** Chaque carnet commence par une cellule de remise à zéro, qui recrée ses topics et supprime ses groupes. Les TP sont indépendants : vous pouvez en commencer un sans avoir terminé le précédent.

**Si un contrôle refuse de supprimer un groupe.** Un de vos consommateurs tourne encore dans un terminal. Arrêtez-le par `Ctrl+C`. S'il a été tué sans `Ctrl+C`, le groupe l'oublie au bout de 45 secondes.

## Repères

- `labkafka` est le module de la formation : `conf()` pour la connexion, `commandes()` pour les 30 commandes de NovaShop, `verifier()` pour les contrôles. Sa documentation est en tête de `lab/jupyter/labkafka.py`.
- La mention `[TP]` dans un fichier signale un réglage choisi pour le TP, qu'on ne reprendrait pas tel quel en production.
- La ligne de commande Kafka est dans le conteneur des outils : `docker exec -it kafka-tools bash`.
- Les corrigés sont publiés après la formation, dans le dossier `corriges/`.
