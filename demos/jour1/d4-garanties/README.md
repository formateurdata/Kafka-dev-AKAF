# Démo D4 : où placer le commit, puis une transaction ouverte

Le service de facturation de NovaShop lit une commande dans `demo.orders-d4` et écrit une facture dans un autre topic. Pour chaque commande, il fait deux gestes : **écrire** la facture et **valider** l'offset de la commande. La démo répond à deux questions :

1. Le processus tombe entre les deux gestes. Que retrouve-t-on à la reprise, selon l'ordre choisi ?
2. Une facture est écrite dans une transaction qui n'est pas encore terminée. Qui la voit ?

## Les cinq fichiers

| Fichier | Ce qu'il fait | Partie |
|---|---|---|
| `preparer.py` | Remet la démo à zéro : trois commandes en entrée (O-1001, O-1002, O-1003), topics de sortie vides, groupes neufs | avant tout |
| `facturation.py` | Le service : lit une commande, écrit une facture. Son premier argument choisit l'ordre des deux gestes, `--arret` provoque la panne | 1 |
| `factures.py` | Compte les factures de chaque commande, pour les deux essais | 1 |
| `transaction_ouverte.py` | Écrit une facture dans une transaction, puis attend au clavier avant de la terminer | 2 |
| `lire.py` | Lit le topic de la transaction avec les deux niveaux d'isolation | 2 |

Le seul fichier à lire en détail est `facturation.py` : la différence entre les deux essais tient dans le bloc `if ESSAI == "1"`, à la fin de la boucle.

## Avant de commencer

Ouvrir un terminal dans JupyterLab (*File > New > Terminal*) et aller dans le dossier :

```bash
cd demos/jour1/d4-garanties
uv run preparer.py
```

```text
0 message(s) non confirmé(s)
demo.orders-d4 : 3 commandes
```

## Partie 1 : où placer le commit

### Étape 1. Essai 1, valider puis écrire, avec la panne

```bash
uv run facturation.py 1 --arret
```

```text
commande lue : offset 0 O-1001
    offset validé : 1
    ARRÊT BRUTAL
```

Le processus est tué juste après le commit. L'offset 1 est validé, la facture de O-1001 n'a pas été écrite.

### Étape 2. Reprise de l'essai 1

```bash
uv run facturation.py 1
```

Rien ne s'affiche pendant environ 6 secondes : le groupe attend la fin de la session du processus tué avant de confier la partition au nouveau.

```text
commande lue : offset 1 O-1002
    offset validé : 2
    facture écrite pour O-1002
commande lue : offset 2 O-1003
    offset validé : 3
    facture écrite pour O-1003
plus rien à lire
```

La reprise commence à l'offset 1 : O-1001 n'est pas relue. Le script s'arrête seul après 10 secondes sans message.

### Étape 3. Essai 2, écrire puis valider, avec la panne

```bash
uv run facturation.py 2 --arret
```

```text
commande lue : offset 0 O-1001
    facture écrite pour O-1001
    ARRÊT BRUTAL
```

Cette fois la facture de O-1001 est écrite, mais l'offset n'est pas validé.

### Étape 4. Reprise de l'essai 2

```bash
uv run facturation.py 2
```

```text
commande lue : offset 0 O-1001
    facture écrite pour O-1001
    offset validé : 1
commande lue : offset 1 O-1002
    facture écrite pour O-1002
    offset validé : 2
commande lue : offset 2 O-1003
    facture écrite pour O-1003
    offset validé : 3
plus rien à lire
```

Aucun offset n'était validé : la reprise repart de l'offset 0 et écrit une seconde facture pour O-1001.

### Étape 5. Compter les factures

```bash
uv run factures.py
```

```text
essai 1, valider puis écrire
    O-1001 : 0 facture(s)
    O-1002 : 1 facture(s)
    O-1003 : 1 facture(s)
essai 2, écrire puis valider
    O-1001 : 2 facture(s)
    O-1002 : 1 facture(s)
    O-1003 : 1 facture(s)
```

| Ordre des gestes | Après une panne entre les deux | Pour O-1001 |
|---|---|---|
| Valider, puis écrire | la commande n'est pas relue | 0 facture : une commande jamais facturée |
| Écrire, puis valider | la commande est relue | 2 factures : un client facturé deux fois |

Aucun des deux ordres ne donne exactement une facture par commande. La partie 2 montre l'outil qui sert à régler ce problème : la transaction.

## Partie 2 : une transaction ouverte

Il faut deux terminaux, tous les deux dans `demos/jour1/d4-garanties`.

### Étape 6. Terminal 1 : écrire dans une transaction, sans la terminer

```bash
uv run transaction_ouverte.py
```

```text
facture écrite dans demo.invoices-tx : la transaction reste ouverte
Entrée : valider la transaction.  a puis Entrée : l'abandonner.  >
```

Ne rien taper pour l'instant : le script attend, la transaction est ouverte.

### Étape 7. Terminal 2 : lire pendant que la transaction est ouverte

```bash
uv run lire.py
```

```text
read_uncommitted : 1 facture(s)
read_committed   : 0 facture(s)
```

La facture est bien dans le topic, le lecteur `read_uncommitted` la voit. Le lecteur `read_committed` ne la reçoit pas tant que la transaction n'est pas validée.

### Étape 8. Terminal 1 : valider, puis relire

Appuyer sur Entrée dans le terminal 1 :

```text
transaction validée
```

Puis, dans le terminal 2, `uv run lire.py` :

```text
read_uncommitted : 1 facture(s)
read_committed   : 1 facture(s)
```

### Étape 9. Recommencer en abandonnant la transaction

Dans le terminal 1, relancer `uv run transaction_ouverte.py`, et cette fois répondre `a` puis Entrée :

```text
transaction abandonnée
```

Puis, dans le terminal 2, `uv run lire.py` :

```text
read_uncommitted : 2 facture(s)
read_committed   : 1 facture(s)
```

La facture abandonnée reste écrite dans le topic, mais un lecteur `read_committed` ne la recevra jamais.

Le script attend au plus 5 minutes : passé ce délai, le broker abandonne lui-même la transaction.

## Rejouer la démo

`uv run preparer.py` remet tout à zéro, les deux parties comprises. Le lancer quand aucun `facturation.py` ne tourne. Sans lui, les compteurs des étapes 5 à 9 s'ajoutent à ceux du passage précédent.
