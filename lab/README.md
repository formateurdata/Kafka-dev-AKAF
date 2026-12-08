# Lab Kafka Développement (NovaShop)

Lab Docker Compose de la formation Kafka Développement (PLB AKAF, 2 jours). Il reprend le cluster du lab Kafka Administration et l'adapte au développement en Python : JupyterLab sert d'éditeur, de terminal et de carnet de notes, et les services du jour 2 (Schema Registry, Kafka Connect vers Elasticsearch, ksqlDB, OAuth) sont ajoutés.

État au 01/12/2026 : démarré depuis un lab vierge sur macOS arm64 (Docker Desktop 29.9.3, 16 Go), `validate.sh` sans échec et `selftest.sh` à 11 blocs sur 11. La version Azure n'a pas encore été déployée (`infra/azure/README.md`).

## 1. Démarrage

Depuis le dossier `lab/` :

```bash
bash scripts/prepare.sh        # une fois : images et certificats
bash scripts/start.sh core     # jour 1
bash scripts/jupyter-url.sh    # liens de JupyterLab, jeton compris : navigateur et VS Code
bash scripts/validate.sh
bash scripts/start.sh full     # jour 2 : ajoute les services, sans redémarrer le cluster
bash scripts/selftest.sh       # test de bout en bout, en mode full
```

| Script | Rôle |
|---|---|
| `prepare.sh` | Télécharge les images, construit celles du lab si elles ne sont pas publiées, génère les certificats |
| `start.sh [core\|full] [profil ...]` | Démarre le lab et crée les comptes SCRAM |
| `jupyter-url.sh` | Affiche les liens de JupyterLab, jeton compris, pour le navigateur et pour VS Code |
| `validate.sh` | Vérifie les services démarrés (35 contrôles en mode `full` sur le poste du formateur, 36 sur une machine de stagiaire : le cloisonnement de JupyterLab y est contrôlé ; 3 de plus avec le profil `load`) |
| `selftest.sh` | Rejoue en Python les gestes de la formation (détail en section 6) |
| `stop.sh [--down]` | Arrête les conteneurs, données conservées |
| `reset.sh [--yes]` | Supprime conteneurs et volumes : lab vierge |
| `build-images.sh [--push]` | Construit les deux images du lab (formateur) |
| `offline-bundle.sh save\|load` | Lot d'images pour un poste sans Internet |

Installation sur les machines de la session, depuis le dépôt git : [DEPLOIEMENT.md](DEPLOIEMENT.md).

Un port déjà pris sur le poste fait échouer `start.sh` avec le nom du port et de la variable à changer. Exemple pour Kafka UI : `KAFKA_UI_PORT=18080 bash scripts/start.sh core`, ou la même ligne dans `.env` (modèle : `env.template`).

## 2. Services

| Mode ou profil | Services | Usage dans la formation |
|---|---|---|
| `core` (aucun profil) | `keycloak`, `kafka-1` à `kafka-3`, `tools`, `kafka-ui`, `jupyter` | Jour 1 : Admin, producteur, consommateur, transactions. Sécurité SCRAM et OAuth |
| `schema` | `schema-registry` | Sérialisation Avro et évolution de schéma |
| `connect` | `connect`, `elasticsearch`, `kibana` | Kafka Connect piloté par REST, sink Elasticsearch |
| `ksql` | `ksqldb-server` (et `schema-registry`) | Flux et tables ksqlDB |
| `monitoring` | `prometheus`, `grafana`, `kafka-exporter` | Débit et lag des groupes |
| `full` | Tout ce qui précède | Jour 2 |
| `load` (à la demande) | `loadgen-producer`, `loadgen-consumer` | Trafic continu, pour montrer un topic qui reçoit des messages en permanence |

`bash scripts/start.sh core schema ksql` démarre le cœur et deux profils seulement, pour un poste limité en mémoire.

Le profil `load` ne fait partie ni de `core` ni de `full` : il se demande par son nom, `bash scripts/start.sh core load`, et peut s'ajouter à un lab déjà démarré. Un producteur envoie 100 messages par seconde dans le topic `loadgen` (6 partitions, 3 répliques, `min.insync.replicas=2`, volume borné à 10 Mo par partition), et le groupe `loadgen-consumers` les lit. Les deux conteneurs occupent 0,3 Go (mesure du 06/12/2026). Avec le profil `monitoring`, Prometheus collecte leurs métriques de client, affichées par deux panneaux du dashboard Grafana. Ce sont les scripts du lab Kafka Administration, déjà présents dans l'image Kafka.

Exemple, les répliques synchronisées pendant l'arrêt d'un broker (relevé du 06/12/2026) :

```bash
docker exec kafka-tools bash -c 'kafka-topics.sh --bootstrap-server $BS --describe --topic loadgen'   # Isr: 3,1,2
docker stop kafka-3      # la même commande donne Isr: 1,2 ; le producteur continue d'écrire
docker start kafka-3     # une dizaine de secondes plus tard : Isr: 1,2,3
```

Keycloak fait partie du cœur parce que les brokers téléchargent ses clés publiques à leur démarrage : sans lui, un broker dont le listener OAUTH est configuré s'arrête (`UnknownHostException: keycloak`, observé le 01/12/2026). Compose démarre donc Keycloak avant les brokers.

| Interface | Adresse | Identifiants |
|---|---|---|
| JupyterLab | lien affiché par `start.sh` et par `jupyter-url.sh` | jeton, compris dans le lien |
| Kafka UI | http://localhost:8080 | aucun |
| Keycloak | http://localhost:8180 | `admin` / `kafka-lab`, royaume `novashop` |
| Schema Registry | http://localhost:8081 | aucun |
| Kafka Connect | http://localhost:8083 | aucun |
| Elasticsearch | http://localhost:9200 | aucun |
| Kibana | http://localhost:5601 | aucun |
| ksqlDB | http://localhost:8088 | client SQL : `docker exec -it ksqldb-server ksql http://localhost:8088` |
| Grafana | http://localhost:3000 | `admin` / `kafka-lab`, ou consultation anonyme |
| Prometheus | http://localhost:9090 | aucun |

**Jeton de JupyterLab.** JupyterLab est toujours protégé par un jeton. Sans réglage, il en tire un nouveau à chaque démarrage de son conteneur : `start.sh` affiche le lien à ouvrir, et `bash scripts/jupyter-url.sh` le redonne à tout moment. Pour un lien qui ne change pas, fixer `JUPYTER_TOKEN` dans `.env`.

**VS Code.** Le script affiche le lien pour VS Code et le copie dans le presse-papiers :

```bash
bash scripts/jupyter-url.sh
```

```
Navigateur : http://localhost:8888/lab?token=<jeton>
VS Code    : http://localhost:8888/?token=<jeton>
Le lien pour VS Code est dans le presse-papiers.
```

Dans un notebook ouvert par VS Code : sélecteur de noyau, *Select Another Kernel*, *Existing Jupyter Server*, puis coller le lien. Avec un jeton tiré au démarrage, le lien est à recoller après chaque redémarrage du lab.

### Versions

| Composant | Image |
|---|---|
| Apache Kafka 4.3.2 (KRaft) | `m0uaad/kafka-lab-kafka:4.3.2-1`, image du lab Kafka Administration, reprise telle quelle |
| JupyterLab | `m0uaad/kafka-dev-lab-jupyter:2` : Python 3.13.15, uv 0.13.13, JupyterLab 4.6.4, confluent-kafka 2.16.0 avec les extras `avro` et `schemaregistry`, requests 2.34.2 |
| Kafka Connect | `m0uaad/kafka-dev-lab-connect:2` : image Kafka du lab, sink Elasticsearch de Confluent 16.0.1 et convertisseur Avro de Confluent 8.3.2 |
| Schema Registry, ksqlDB | `confluentinc/cp-schema-registry:8.3.2`, `confluentinc/cp-ksqldb-server:8.3.2` |
| Elasticsearch, Kibana | 8.19.26 (le sink 16.x demande Elasticsearch 8.x ou 9.x) |
| Keycloak | `quay.io/keycloak/keycloak:26.8.2` |
| Kafka UI, Prometheus, Grafana, kafka-exporter | `kafbat/kafka-ui:v1.5.0`, v3.15.1, 13.2.4, v1.9.0 |

Les images `kafka-dev-lab-jupyter` et `kafka-dev-lab-connect` ne sont **pas publiées** sur Docker Hub au 01/12/2026. `prepare.sh` les construit alors sur le poste (une à deux minutes, Internet requis). Pour les publier et éviter cette construction sur chaque VM : `docker login`, puis `bash scripts/build-images.sh --push --platform linux/amd64,linux/arm64`.

### Mémoire mesurée

Mesures du 01/12/2026, macOS arm64, Docker Desktop, par `docker stats`.

| Mode | Mémoire | Conditions |
|---|---|---|
| `core` | 2,2 Go | 45 s après le démarrage, lab vierge |
| `full` | 7,4 Go | après `selftest.sh` (26 Mo produits, index, requête ksqlDB) |

Postes les plus lourds en `full` : Elasticsearch 1,0 Go, chaque broker 0,8 Go, Kibana, ksqlDB et Keycloak 0,6 Go chacun. Prévoir 4 Go alloués à Docker pour `core` et 10 Go pour `full` ; une VM de 16 Go convient.

Durées observées : `core` depuis un lab vierge en 32 à 41 s, passage de `core` à `full` en 47 s.

## 3. Travailler dans JupyterLab

JupyterLab montre deux dossiers, `tps/` et `demos/`, et un troisième, `corriges/`, dès que ce dossier contient les corrigés (ils sont publiés après la session ; arrêter puis redémarrer le lab pour le voir apparaître). JupyterLab sert à trois choses :

- **éditer** les fichiers Python des TP (producteur, consommateur, transactions) ;
- **exécuter** ces fichiers dans un terminal (*File > New > Terminal*), par `uv run script.py`, deux terminaux côte à côte pour observer un rééquilibrage ou arrêter un processus par `Ctrl+C` ;
- **vérifier** dans un notebook : appels REST (Schema Registry, Connect, ksqlDB), API Admin, contrôles de fin d'étape.

Le module `labkafka` (`lab/jupyter/labkafka.py`), déjà dans le chemin Python, fournit les adresses et la connexion :

```python
from confluent_kafka import Producer
from labkafka import *

p = Producer(conf(**{"enable.idempotence": True, "acks": "all"}))
for cle, valeur in commandes():          # les 30 commandes de data/orders.txt
    p.produce("dev.orders", key=cle, value=valeur)
p.flush(10)
```

| Élément | Contenu |
|---|---|
| `conf(**reglages)` | Connexion sans authentification : listener INTERNAL dans JupyterLab, listener EXTERNAL sur la machine |
| `conf_scram(utilisateur, mot_de_passe, **reglages)` | Listener SECURE : TLS et SCRAM-SHA-512 |
| `conf_oauth(client_id, secret, **reglages)` | Listener OAUTH : TLS et OAUTHBEARER, jeton demandé à Keycloak par le client |
| `commandes()` | Couples (clé, valeur) de `data/orders.txt` |
| `admin()`, `tools(cmd)`, `hote(cmd)` | AdminClient neuf, commande dans le conteneur `tools`, commande dans `lab/` |
| `recreer_topic(nom, partitions, repliques, **reglages)`, `supprimer_topics()`, `supprimer_groupes()` | Remise à zéro d'une démonstration ou d'un TP, pour pouvoir le rejouer |
| `messages_par_partition(topic)`, `lire_topic(topic, isolation)` | Contenu d'un topic, lu sans groupe ni commit |
| `remplir(topic, fichier, cle)` | Envoie les lignes d'un fichier de `data/` dans un topic, et rend leur nombre |
| `metadonnees(topic)` | Partitions, leaders et répliques d'un topic, ou `None` s'il n'existe pas |
| `positions(groupe, topic)`, `retard(groupe, topic)`, `membres(groupe)` | Offsets validés d'un groupe, son retard par partition, ses membres et leurs partitions, lus sans rejoindre le groupe |
| `verifier()`, `attendre()`, `tableau()` | Contrôle d'étape, attente d'une condition, affichage en tableau |
| `BS`, `BS_SECURE`, `BS_OAUTH`, `SCHEMA_REGISTRY_URL`, `CONNECT_URL`, `KSQLDB_URL`, `ELASTICSEARCH_URL`, `KIBANA_URL`, `TOKEN_URL`, `CA_PEM`, `DATA_DIR` | Adresses et chemins |

La CLI Kafka (`kafka-topics.sh`, `kafka-console-consumer.sh`...) est dans le conteneur `tools` : `docker compose exec tools bash`, ou `tools("...")` depuis Python.

### Lancer un script : `uv run`, dans JupyterLab ou sur la machine

Tout script Python de la formation se lance par `uv run script.py`, jamais par `python script.py`.

| Où | Ce que fait `uv run` | Adresses visées par `labkafka` |
|---|---|---|
| Terminal de JupyterLab | Emploie le Python de l'image, qui contient déjà les dépendances (`jupyter/requirements.txt`). Rien n'est téléchargé, aucun `.venv` n'est créé (`UV_NO_PROJECT=1` dans l'image) | Noms des conteneurs : `kafka-1:19092`, `http://schema-registry:8081`... |
| Terminal de la machine qui héberge le lab | Lit `pyproject.toml` et `uv.lock`, à la racine de la formation, et crée `.venv/` au premier lancement (PyPI requis cette fois-là). `prepare.sh` le fait à l'installation | Ports publiés : `localhost:9092,localhost:9192,localhost:9292`, `http://localhost:8081`... Les ports changés dans `lab/.env` sont pris en compte |

```bash
# sur la machine, depuis le dépôt cloné
cd tps/jour1/tp2-producteur
uv run producteur.py
```

`labkafka` reconnaît où il tourne : dans JupyterLab, Compose lui donne les adresses par des variables d'environnement (`BS`...) ; sans elles, il vise les ports publiés.

Limites hors de JupyterLab :

- les listeners SECURE et OAUTH ne sont pas publiés sur la machine. `conf_scram()`, `conf_oauth()`, `BS_SECURE` et `BS_OAUTH` arrêtent alors le script avec un message qui renvoie à JupyterLab. Sont concernés le TP 8 et les démonstrations D8 et D10 ;
- les notebooks restent dans JupyterLab ;
- sur une machine Linux, un fichier créé par un script lancé dans JupyterLab appartient à `root` (`mesures.json`, `journaux/`) : pour un même TP, rester du même côté.

`prepare.sh` installe `uv` sur une machine Linux qui ne l'a pas, dans `~/.local/bin`, en copiant le binaire de l'image JupyterLab. Sur macOS : `brew install uv`.

Les versions de `pyproject.toml` et de `jupyter/requirements.txt` doivent rester les mêmes. Après un changement : `uv lock` à la racine, et une nouvelle image (`docker compose build jupyter`, en changeant son numéro dans `docker-compose.yml`, `env.template` et `scripts/lib.sh`).

Les notebooks de démonstration (`demos/jourN/dM-nom/demo.ipynb`) sont générés depuis `demo.source.py` par `jupyter/build_notebooks.py`. Mode d'emploi : `formateur/demos/README.md`.

Les TP (`tps/`) et leurs corrigés (`corriges/`) sont générés depuis une source unique, dans `formateur/tps/sources/`, par `formateur/tps/construire.py`, et rejoués par `formateur/tps/verifier_tps.py`. Mode d'emploi : `formateur/tps/README.md`.

### Ce que JupyterLab reçoit de la formation

Un terminal de JupyterLab lit tout ce qui est monté dans le conteneur `jupyter`. Le conteneur ne reçoit donc que ce dont un stagiaire a besoin :

| Monté dans le conteneur | Accès |
|---|---|
| `tps/`, `demos/` | Lecture et écriture, visibles dans JupyterLab |
| `corriges/` | Lecture et écriture ; visible dans JupyterLab dès qu'il n'est plus vide |
| `lab/jupyter/` (module `labkafka`), `lab/data/`, `lab/security/certs/ca.crt`, `lab/docker-compose.yml` | Lecture seule |

Le dossier parent n'est pas monté : `formateur/`, `plan/`, `slides/`, le reste de `lab/` et tout dossier ajouté plus tard à la formation restent hors du conteneur. `validate.sh` le contrôle.

**Mode formateur.** Les outils de `formateur/` et `build_notebooks.py` ont besoin de toute la formation dans le conteneur. Sur le poste du formateur seulement, ajouter à `lab/.env` :

```
COMPOSE_FILE=docker-compose.yml:docker-compose.formateur.yml
```

puis relancer `start.sh` : seul le conteneur `jupyter` est recréé. `validate.sh` signale ce mode par un avertissement. Sans cette ligne, `docker exec -w "$PWD" jupyter ...` échoue : le dossier de la formation n'existe pas dans le conteneur.

**Limite.** Le socket Docker reste monté dans JupyterLab, pour piloter le lab depuis un TP. Par lui, un stagiaire qui le cherche atteint tout fichier présent sur sa machine. Le cloisonnement évite la lecture par simple curiosité ; la protection sûre est que `formateur/`, `plan/`, `slides/` et les corrigés ne soient pas sur les machines des stagiaires. Ces machines clonent le dépôt git : il ne doit contenir que `lab/`, `infra/`, `tps/`, `demos/` et, après la formation, `corriges/`. `validate.sh` avertit si un autre dossier est présent à côté de `lab/`.

## 4. Listeners et comptes

| Listener | Adresse | Protocole | Usage |
|---|---|---|---|
| INTERNAL | `kafka-N:19092` (`BS`) | PLAINTEXT | TP du jour 1, services du lab |
| EXTERNAL | `localhost:9092`, `9192`, `9292` | PLAINTEXT | Client lancé sur l'hôte |
| SECURE | `kafka-N:19094` (`BS_SECURE`) | SASL_SSL, SCRAM-SHA-512 | Authentification, ACL, quotas |
| OAUTH | `kafka-N:19095` (`BS_OAUTH`) | SASL_SSL, OAUTHBEARER | Jetons délivrés par Keycloak |

| Compte | Mécanisme | Secret | Droits au démarrage |
|---|---|---|---|
| `admin` | SCRAM | `admin-secret` | Super-utilisateur |
| `alice` | SCRAM | `alice-secret` | Aucun : les ACL se posent pendant le TP |
| `bob` | SCRAM | `bob-secret` | Aucun |
| `orders-service` | OAuth (client Keycloak) | `orders-secret` | Aucun |
| `billing-service` | OAuth (client Keycloak) | `billing-secret` | Aucun |

Les comptes SCRAM sont créés par `start.sh` à chaque démarrage. Les clients OAuth viennent de `config/keycloak/novashop-realm.json`, importé au démarrage de Keycloak ; le principal Kafka est l'identifiant du client (`User:billing-service`, revendication `azp`), l'audience attendue est `kafka` et un jeton vit 5 minutes.

## 5. Données

| Fichier de `data/` | Contenu |
|---|---|
| `orders.txt` | 30 commandes NovaShop, une par ligne, au format `clé\|valeur` : clé client (`C001` à `C007`), valeur JSON (`order_id`, `customer`, `amount`, `city`). 18 commandes atteignent 100 € : Paris 6, Lille 4, Nantes 4, Bordeaux 3, Lyon 1 |
| `product-prices.txt` | Révisions de prix d'un même produit, pour illustrer la compaction |
| `clickstream-source.txt` | Lignes de texte pour le connecteur FileStream source |

## 6. Ce que vérifie `selftest.sh`

Chaque bloc correspond à un geste de la formation. Sorties relevées le 01/12/2026 :

| Bloc | Résultat observé |
|---|---|
| API Admin | Topics à 3 partitions, 3 répliques, `min.insync.replicas=2` |
| Producteur idempotent, `acks=all` | 30 commandes livrées, une seule partition par client |
| Consommateur, commit manuel | Offset 9 traité, 10 validé, 20 messages restants relus |
| Transaction lire-traiter-écrire | 1 message visible en `read_committed`, 2 en `read_uncommitted` |
| Avro | Champ sans défaut refusé en `BACKWARD`, défaut accepté, message V1 relu avec `currency=EUR` |
| Kafka Connect | 30 documents dans Elasticsearch, `O-1001` à Lille pour 15,03, toujours 30 après rejeu |
| ksqlDB | Paris 6, Lille 4 puis 5 après une commande de 100 €, Nantes 4, Bordeaux 3, Lyon 1 |
| SCRAM et ACL | `GROUP_AUTHORIZATION_FAILED` pour `bob`, puis lecture ; mauvais mot de passe refusé |
| OAuth | `billing-service` refusé sans ACL, puis lecture |
| Quota | `alice` à 200 Ko/s : 27 événements `throttle_cb`, attente maximale 11,3 s |
| Lag | Même valeur par l'API Admin et dans `kafka-exporter` |

Trois comportements à connaître pour préparer les TP, constatés pendant ces tests :

- **Quota.** Le broker mesure le débit sur une fenêtre d'environ 10 s. Une rafale de 5 Mo envoyée en 0,1 s passe sans aucun événement `throttle_cb` ; il faut une charge soutenue d'une dizaine de secondes.
- **Sink Elasticsearch.** Avec `key.ignore=false`, la version du document est l'offset Kafka du message, pas un compteur : après un rejeu elle augmente, le nombre de documents ne change pas.
- **ksqlDB.** Une requête pull envoyée à `/query` sans l'en-tête `Accept: application/vnd.ksql.v1+json` renvoie une suite de lignes, pas un tableau JSON.

## 7. Lab ou production

| Réglage du lab | En production |
|---|---|
| Nœuds combinés broker et contrôleur, 512 Mo de heap | Rôles séparés, 6 à 8 Go de heap |
| `super.users` contient `User:ANONYMOUS` ; listeners PLAINTEXT ouverts | Aucun listener anonyme |
| Mots de passe SCRAM et secrets OAuth en clair dans les scripts et le dépôt | Coffre de secrets, rotation |
| Keycloak en mode développement, en HTTP, base en mémoire | HTTPS, base externe, haute disponibilité |
| JWKS lu en HTTP par les brokers | HTTPS |
| Elasticsearch à un nœud, sans authentification ni TLS | Cluster sécurisé |
| ksqlDB sans cache, commit toutes les 500 ms | Valeurs par défaut (cache de 10 Mo, 2 s) |
| JupyterLab en HTTP, protégé par un seul jeton, socket Docker monté | Aucun équivalent : outil de formation |
| `group.initial.rebalance.delay.ms=0`, `log.retention.check.interval.ms=30000` | Valeurs par défaut (3 s, 5 min) |
| CA auto-signée, mot de passe unique des magasins de clés | PKI d'entreprise |

## 8. Différences avec le lab Kafka Administration

| Retiré | Ajouté |
|---|---|
| `kafka-4` (ajout d'un broker), `kafka-cloud` et MirrorMaker 2 | `ksqldb-server`, `elasticsearch`, `kibana`, `keycloak` |
| | Listener OAUTH sur les trois brokers |
| `incident.sh`, scripts du TP final, `selftest.sh` d'administration | `selftest.py`, écrit pour le parcours développement |
| Modes `extended` et profils `scale`, `mirror`, `ecosystem` | Profils `schema`, `connect`, `ksql`, `monitoring` |
| | Le générateur de charge `loadgen` est conservé, sous le profil `load`, à la demande |
| | Sink Elasticsearch dans l'image Connect ; Avro et Schema Registry dans l'image JupyterLab |
| | Comptes SCRAM créés au démarrage ; `conf()`, `conf_scram()`, `conf_oauth()`, `commandes()` dans `labkafka` |

Le projet Compose s'appelle `kafka-dev-lab`, mais les conteneurs gardent leurs noms (`kafka-1`, `jupyter`...) : les deux labs ne peuvent pas tourner en même temps sur un poste.
