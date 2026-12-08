# Démo D8 : trois refus, puis les droits d'alice

## La situation

NovaShop ouvre son cluster à d'autres équipes par le listener **SECURE** (port 19094). Ce listener est chiffré et demande un compte. Le compte `alice` vient d'être créé. Alice veut envoyer une commande dans le topic `demo.orders-secure`, puis la relire.

Avant d'y arriver, son client traverse trois couches, toujours dans le même ordre :

| Ordre | Couche | Qui vérifie quoi | Réglages du client |
|---|---|---|---|
| 1 | TLS | le client vérifie le certificat du broker | `security.protocol`, `ssl.ca.location` |
| 2 | SASL, ici SCRAM | le broker vérifie le nom et le mot de passe du client | `sasl.mechanism`, `sasl.username`, `sasl.password` |
| 3 | ACL | le broker vérifie ce que ce compte a le droit de faire | aucun : les droits se posent sur le cluster |

Le sixième réglage, `bootstrap.servers`, désigne le port 19094 des trois brokers.

Chaque couche peut refuser, et chacune le dit à sa façon. Quand un client sécurisé n'obtient rien, la première chose à savoir est **quelle couche a répondu**.

La troisième couche ne se règle pas dans le client. Un compte qui vient d'être créé n'a aucun droit : c'est l'administrateur du cluster qui les lui donne, un par un, avec une **ACL**. Une ACL dit quatre choses : qui (`User:alice`), sur quelle ressource (un topic, un groupe), pour quelle opération (`WRITE`, `READ`), autorisé ou refusé.

## Ce qu'on va faire

**Premier temps : lire un refus.** On lance trois fois le même lecteur, avec le compte `alice`. À chaque lancement, une seule chose est fausse, et une couche différente refuse :

1. le client ne fait pas confiance à l'autorité qui a signé le certificat du broker ;
2. le certificat est reconnu, mais le mot de passe est faux ;
3. le certificat et le mot de passe sont justes, mais alice n'a aucun droit.

**Second temps : ouvrir les droits, un par un.** Le client d'alice ne change plus. Seules ses ACL changent, et on relance après chacune :

4. alice n'a pas le droit d'écrire ; on le lui donne, et elle envoie sa commande ;
5. elle tente de la relire : écrire ne donne pas le droit de lire ;
6. on lui donne le droit de lire ; elle relit sa commande.

## Ce qu'on lit dans chaque sortie

Le lecteur affiche d'abord les six réglages qu'il utilise, puis sa réponse. Dans un refus, deux choses sont à lire :

- **le moment** : `REFUS À LA CONNEXION`, `REFUS PENDANT LA LECTURE` ou `REFUS À L'ÉCRITURE` ;
- **le nom de l'erreur**, puis le message qui le suit : ils désignent la couche, et pour la troisième, la ressource refusée.

`droits.py` affiche chaque ACL qu'il pose, puis tous les droits d'alice, relus dans le cluster : une ligne par ACL, avec la ressource, son nom, l'opération et la permission.

## Les quatre fichiers

| Fichier | Ce qu'il fait |
|---|---|
| `preparer.py` | Recrée le topic `demo.orders-secure`, vide, et retire tous les droits d'alice |
| `lecteur.py` | Le lecteur d'alice. Son argument (`ca`, `mot-de-passe` ou `droits`) choisit ce qui est faux |
| `envoyer.py` | Le producteur d'alice : il envoie une commande et affiche la réponse du broker |
| `droits.py` | Pose le droit d'écrire (`ecriture`) ou de lire (`lecture`), ou montre les droits d'alice (`voir`) |

Trois passages sont à lire, tous courts :

- dans `lecteur.py`, l'appel à `conf_scram()`, qui remplit les six réglages, puis les deux `if` qui en faussent un selon l'argument ;
- dans `envoyer.py`, la fonction `rapport()` : le client l'appelle quand le broker a répondu, avec une confirmation ou un refus ;
- dans `droits.py`, la fonction `autoriser()`, qui construit une ACL, puis le dictionnaire `DROITS` : une ACL pour écrire, deux pour lire.

`lecteur.py` et `envoyer.py` se connectent avec le compte `alice`, par le listener SECURE. `droits.py` et `preparer.py` passent par le listener de l'administrateur : alice ne se donne pas ses droits elle-même.

## Avant de commencer

Ouvrir un terminal dans JupyterLab (*File > New > Terminal*) et aller dans le dossier :

```bash
cd demos/jour2/d8-scram
uv run preparer.py
```

Le terminal doit être celui de JupyterLab : le listener SECURE n'est pas ouvert sur la machine qui héberge le lab.

## Étape 1. Le certificat du broker n'est pas reconnu

```bash
uv run lecteur.py ca
```

Le réglage `ssl.ca.location` ne désigne plus l'autorité du lab, mais les autorités publiques du système. Le compte et le mot de passe sont justes.

## Étape 2. Le mot de passe est faux

```bash
uv run lecteur.py mot-de-passe
```

L'autorité est de nouveau celle du lab. Seul `sasl.password` change : `mauvais` à la place de `alice-secret`.

## Étape 3. Tout est juste, mais alice n'a aucun droit

```bash
uv run lecteur.py droits
```

Les six réglages sont ceux que `conf_scram()` a remplis, sans aucune modification. Le compte `alice` existe, mais aucune ACL ne le cite.

## Étape 4. Le droit d'écrire

Alice envoie sa commande, sans avoir reçu aucun droit :

```bash
uv run envoyer.py
```

L'administrateur lui donne le droit d'écrire dans le topic, puis alice relance le même envoi :

```bash
uv run droits.py ecriture
uv run envoyer.py
```

Entre les deux envois, rien n'a changé dans le client d'alice.

## Étape 5. Écrire ne donne pas le droit de lire

Alice tente de relire la commande qu'elle vient d'envoyer :

```bash
uv run lecteur.py droits
```

## Étape 6. Le droit de lire

L'administrateur lui donne le droit de lire, puis alice relance le lecteur :

```bash
uv run droits.py lecture
uv run lecteur.py droits
```

`droits.py` pose cette fois deux ACL : une sur le topic, une sur le groupe du lecteur, `demo-lecteur-alice`.

## Rejouer la démo

`uv run preparer.py` remet tout à zéro : le topic est vidé, alice n'a plus aucun droit.

Les étapes 1 à 3 sont indépendantes : elles se rejouent dans n'importe quel ordre, autant de fois qu'on veut. Les étapes 4 à 6 se suivent, puisque chacune part des droits posés par la précédente. `uv run droits.py voir` montre à tout moment où en sont les droits d'alice.

Le broker nommé dans un message d'erreur (`kafka-1`, `kafka-2` ou `kafka-3`) change d'un lancement à l'autre. Si un lancement affiche `ni message ni refus en 15 s`, le relancer.
