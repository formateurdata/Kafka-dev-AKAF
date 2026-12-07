# TP 1 · Initialiser `dev.orders`, au terminal

**En binôme.**

Cette fiche est la version « ligne de commande » du TP 1. Les questions sont celles du carnet `carnet.ipynb` ; ici, chaque réponse est une commande Kafka, lancée dans un terminal.

Le service Commandes a besoin de son topic. Vous écrivez les commandes qui le créent, comme le ferait un script de déploiement : on doit pouvoir les relancer sans erreur.

**Ce que vous devez montrer à la fin :** un leader et 3 répliques pour chaque partition de `dev.orders`, et votre réponse à la question sur la compaction.

## Comment travailler

1. Ouvrez un terminal (*File > New > Terminal*) et placez-le à côté de cette fiche, en faisant glisser son onglet vers le bord droit.
2. Dans le terminal, entrez dans le conteneur des outils Kafka :

   ```
   docker exec -it kafka-tools bash
   ```

   La variable `$BS` y contient l'adresse des trois brokers.
3. À chaque étape, la fiche dit ce qu'on cherche. Écrivez votre commande dans le bloc `bash`, lancez-la dans le terminal, puis collez ce que le terminal a affiché dans le bloc `text`. Enregistrez par `Ctrl+S`.

Quelques repères :

- les commandes sont celles de la démonstration D1, réunies dans `demos/jour1/d1-topic/commandes.sh`. Elles sont à adapter : ni le topic ni les valeurs ne sont les mêmes ;
- `kafka-topics.sh --help` et `kafka-configs.sh --help` donnent la liste des options ;
- `echo $?` affiche le code de retour de la dernière commande : `0` si elle a réussi, un autre nombre si elle a échoué. C'est ce code qu'un script de déploiement regarde pour savoir s'il continue ;
- chaque création affiche un avertissement, `WARNING: Due to limitations in metric names...`. Il est sans conséquence ici ;
- pour lire cette fiche mise en forme : clic droit dans l'éditeur, puis *Show Markdown Preview*.

## 0. Repartir de zéro

Ces deux commandes sont fournies. Elles suppriment les topics du TP s'ils existent, et n'affichent rien.

```bash
kafka-topics.sh --bootstrap-server $BS --delete --topic dev.orders --if-exists
kafka-topics.sh --bootstrap-server $BS --delete --topic dev.impossible --if-exists
```

## 1. Créer le topic

**Ce qu'on cherche.** Le topic `dev.orders`, avec 3 partitions, 3 répliques, et le réglage `min.insync.replicas` à 2.

**Votre commande :**

```bash

```

**Ce que le terminal a affiché :**

```text

```

**À vérifier.** La dernière ligne est `Created topic dev.orders.`

## 2. Relancer : « existe déjà » n'est pas un échec

Un script d'initialisation est relancé à chaque déploiement. La seconde fois, le topic est là.

**Ce qu'on cherche (a).** Ce que Kafka répond quand on relance exactement la même commande, et le code de retour de cette commande.

**Vos commandes** (la création, puis `echo $?`) :

```bash

```

**Ce que le terminal a affiché :**

```text

```

**À vérifier.** Une erreur `Topic 'dev.orders' already exists.`, et le code `1`.

**Ce qu'on cherche (b).** La même création, relançable : quand le topic existe déjà, la commande ne signale rien et rend le code `0`. Une option de `kafka-topics.sh` le permet.

**Vos commandes** (la création avec son option, puis `echo $?`) :

```bash

```

**Ce que le terminal a affiché :**

```text

```

**À vérifier.** Aucune erreur, et le code `0`.

## 3. Un véritable échec doit remonter

Le cluster a 3 brokers. Demander 4 répliques est impossible : cette erreur-là ne doit pas être masquée par l'option de l'étape 2.

**Ce qu'on cherche.** Ce que Kafka répond, et le code de retour, quand on crée `dev.impossible` avec 3 partitions et 4 répliques, **en gardant l'option de l'étape 2**.

**Vos commandes** (la création, puis `echo $?`) :

```bash

```

**Ce que le terminal a affiché :**

```text

```

**À vérifier.** Une erreur `InvalidReplicationFactorException`, et le code `1`.

## 4. Décrire le topic

**Ce qu'on cherche.** Pour chaque partition de `dev.orders` : son numéro, son leader, ses répliques et ses répliques synchronisées.

**Votre commande :**

```bash

```

**Ce que le terminal a affiché :**

```text

```

**À vérifier.** Trois lignes `Partition`. Sur chacune : un `Leader`, trois brokers dans `Replicas`, trois brokers dans `Isr`.

## 5. Lire un réglage du topic

**Ce qu'on cherche.** Le réglage `min.insync.replicas` de `dev.orders`, lu dans le cluster. La commande n'est plus `kafka-topics.sh`.

**Votre commande :**

```bash

```

**Ce que le terminal a affiché :**

```text

```

**À vérifier.** `min.insync.replicas=2`.

La commande suivante est fournie. Avec `--all`, la description donne aussi les réglages que vous n'avez pas choisis : ce sont les valeurs par défaut du broker. `grep` n'en garde que deux.

```bash
kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name dev.orders --describe --all \
  | grep -E '^ +(cleanup.policy|retention.ms)='
```

**Ce que le terminal a affiché :**

```text

```

`retention.ms` est en millisecondes. Combien de jours le topic garde-t-il ses messages ?

*Votre réponse :*

...

## 6. Question

`dev.orders` supprime ses messages après la durée de rétention : `cleanup.policy=delete`.

La clé d'une commande est son client. **Que deviendrait l'historique des commandes si l'on réglait ce topic sur `cleanup.policy=compact` ?**

*Votre réponse :*

...

## Pour aller plus loin

Kafka range les positions des groupes de consommateurs dans un topic interne, `__consumer_offsets`. Combien a-t-il de partitions ? Quelle est sa valeur de `cleanup.policy`, et pourquoi ?

La description d'un topic compte une ligne par partition. Ajoutez `| head -1` à votre commande pour n'en garder que la première.

**Votre commande :**

```bash

```

**Ce que le terminal a affiché :**

```text

```

*Votre réponse :*

...
