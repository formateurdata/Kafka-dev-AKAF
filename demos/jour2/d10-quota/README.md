# Démo D10 : un producteur bridé par un quota

## La situation

Le cluster de NovaShop est partagé entre plusieurs équipes. Un producteur qui envoie trop peut gêner tous les autres. Pour l'éviter, l'administrateur pose un **quota** sur le compte `alice` : 200 Ko par seconde en production.

Le client d'alice, lui, ne change pas. Il envoie 2000 messages de 1 Ko chaque seconde, soit environ 2 Mo par seconde : dix fois le quota.

La démo répond à une question : que se passe-t-il pour un client qui dépasse son quota ? Reçoit-il une erreur, perd-il des messages, ou autre chose ?

## Ce qu'on va faire

1. préparer : un topic `demo.quota`, le droit d'y écrire pour alice, et aucun quota ;
2. poser le quota de 200 Ko/s sur alice ;
3. lancer un envoi soutenu de 15 secondes, et lire ce que le client observe, seconde par seconde ;
4. retirer le quota.

## Les trois fichiers

| Fichier | Ce qu'il fait |
|---|---|
| `preparer.py` | Recrée le topic `demo.quota`, donne à alice le droit d'y écrire, retire tout quota |
| `quota.py` | Pose (`poser`), montre (`voir`) ou retire (`retirer`) le quota d'alice. Il lance la commande `kafka-configs.sh` et l'affiche avant de l'exécuter |
| `envoi_soutenu.py` | Le producteur d'alice : 2000 messages de 1 Ko par seconde pendant 15 secondes, avec une ligne de mesures par seconde |

Dans `envoi_soutenu.py`, deux fonctions sont à lire. Le client les appelle lui-même, pendant `poll()` :

- `rapport()`, à chaque message confirmé par le broker : elle compte les octets confirmés ;
- `attente_imposee()`, branchée sur le réglage `throttle_cb`, chaque fois que le broker annonce au client qu'il le fait attendre.

## Ce qu'on lit dans la sortie de l'envoi

Le script affiche une ligne par seconde, sur trois colonnes :

| Colonne | Ce qu'elle mesure |
|---|---|
| `seconde` | de 1 à 15 |
| `Ko confirmés` | ce que le broker a confirmé pendant cette seconde. Le script en demande 2000 |
| `attentes imposées par le broker` | les attentes annoncées pendant cette seconde, en secondes |

Puis deux lignes de bilan : le débit moyen confirmé sur les 15 secondes, et le nombre d'attentes avec la plus longue.

Trois choses sont à suivre pendant que les lignes s'affichent : le débit confirmé au fil des secondes, la longueur des attentes, et la présence ou non d'une erreur.

## Avant de commencer

Ouvrir un terminal dans JupyterLab (*File > New > Terminal*) et aller dans le dossier :

```bash
cd demos/jour2/d10-quota
uv run preparer.py
```

Le terminal doit être celui de JupyterLab : alice se connecte par le listener SECURE, qui n'est pas ouvert sur la machine qui héberge le lab.

## Étape 1. Poser le quota

```bash
uv run quota.py poser
```

La première ligne affichée, après `[tools]`, est la commande lancée : `producer_byte_rate=200000`, en octets par seconde, pour l'utilisatrice `alice`.

Pour relire le quota en place à tout moment :

```bash
uv run quota.py voir
```

## Étape 2. Un envoi soutenu de 15 secondes

```bash
uv run envoi_soutenu.py
```

Le script demande toujours 2 Mo par seconde, comme si le quota n'existait pas : rien n'a changé du côté du client.

## Étape 3. Retirer le quota

```bash
uv run quota.py retirer
```

À ne pas oublier : le quota est posé sur le compte `alice`, pas sur le topic. Tant qu'il reste en place, tout producteur qui se connecte avec ce compte est bridé, quel que soit le topic.

## Rejouer la démo

`uv run preparer.py` remet tout à zéro, quota compris. Les mesures changent d'un lancement à l'autre : le débit moyen et le nombre d'attentes ne sont jamais exactement les mêmes.

Pour comparer, lancer `uv run envoi_soutenu.py` juste après `preparer.py`, sans poser le quota.

Si l'envoi s'arrête sur `TOPIC_AUTHORIZATION_FAILED`, alice n'a plus le droit d'écrire : la préparation de la démo D8 retire tous ses droits. Relancer `uv run preparer.py`.
