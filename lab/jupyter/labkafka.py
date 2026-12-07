"""Outils communs aux scripts et aux notebooks des TP (lab Kafka Developpement).

Dans un script ou un notebook :

    from labkafka import *

Un script qui l'importe se lance par `uv run script.py`, dans un terminal de
JupyterLab ou sur la machine qui heberge le lab (voir HORS_CONTENEUR plus bas).

Le module expose :
  - les adresses du lab : BS, BS_SECURE, BS_OAUTH, SCHEMA_REGISTRY_URL, CONNECT_URL,
    KSQLDB_URL, ELASTICSEARCH_URL, KEYCLOAK_URL, TOKEN_URL ;
  - les chemins : LAB_DIR, DATA_DIR, CA_PEM (certificat de la CA du lab) ;
  - conf(), conf_scram(), conf_oauth() : configuration de connexion d'un client
    confluent-kafka, a completer par les reglages du TP ;
  - commandes() : les commandes NovaShop de data/orders.txt ;
  - admin()    : un AdminClient neuf, connecte au listener INTERNAL ;
  - recreer_topic(), supprimer_topics(), supprimer_groupes() : remise a zero d'une
    demonstration ou d'un TP, pour pouvoir le rejouer ;
  - remplir()  : envoie dans un topic les lignes d'un fichier de data/ ;
  - metadonnees() : partitions, leaders et repliques d'un topic ;
  - messages_par_partition(), lire_topic() : contenu d'un topic, sans groupe ;
  - positions(), membres(), retard() : etat d'un groupe de consommateurs ;
  - tools(cmd) : commande dans le conteneur tools (CLI kafka-*.sh) ;
  - hote(cmd)  : commande dans le dossier lab/ (docker compose) ;
  - verifier() : controle d'une cellule ou d'une etape de TP ;
  - attendre() : attente d'une condition, avec delai maximal ;
  - tableau()  : affichage d'une liste de lignes sous forme de tableau.
"""
import json
import os
import subprocess
import time
from collections import deque

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

# Dans JupyterLab, Compose fournit les adresses du lab par des variables
# d'environnement : ce sont les noms des conteneurs sur le reseau Docker.
# Hors conteneur (`uv run script.py` sur la machine), ces variables sont absentes :
# le module vise alors les ports publies sur la machine par docker-compose.yml.
HORS_CONTENEUR = "BS" not in os.environ

# Dossier de la formation : celui qui contient lab/jupyter/labkafka.py.
FORMATION_DIR = os.environ.get("FORMATION_DIR") or os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
LAB_DIR = os.path.join(FORMATION_DIR, "lab")
DATA_DIR = os.path.join(LAB_DIR, "data")
# CA du lab au format PEM : ssl.ca.location des clients sur SECURE et OAUTH.
CA_PEM = os.path.join(LAB_DIR, "security", "certs", "ca.crt")


def _ports_publies():
    """Ports publies sur la machine : valeurs de docker-compose.yml, ou celles de lab/.env."""
    ports = {"SCHEMA_REGISTRY_PORT": "8081", "CONNECT_PORT": "8083", "KSQLDB_PORT": "8088",
             "ELASTICSEARCH_PORT": "9200", "KEYCLOAK_PORT": "8180", "KIBANA_PORT": "5601",
             "PROMETHEUS_PORT": "9090", "KAFKA_UI_PORT": "8080"}
    try:
        with open(os.path.join(LAB_DIR, ".env"), encoding="utf-8") as f:
            for ligne in f:
                nom, egal, valeur = ligne.strip().partition("=")
                if egal and nom in ports and valeur.strip().isdigit():
                    ports[nom] = valeur.strip()
    except OSError:
        pass
    return ports


if HORS_CONTENEUR:
    _P = _ports_publies()
    # Listener EXTERNAL (PLAINTEXT) : ports fixes, annonces par les brokers sous localhost.
    BS = "localhost:9092,localhost:9192,localhost:9292"
    SCHEMA_REGISTRY_URL = "http://localhost:" + _P["SCHEMA_REGISTRY_PORT"]
    CONNECT_URL = "http://localhost:" + _P["CONNECT_PORT"]
    KSQLDB_URL = "http://localhost:" + _P["KSQLDB_PORT"]
    ELASTICSEARCH_URL = "http://localhost:" + _P["ELASTICSEARCH_PORT"]
    KEYCLOAK_URL = "http://localhost:" + _P["KEYCLOAK_PORT"]
    KIBANA_URL = "http://localhost:" + _P["KIBANA_PORT"]
    PROMETHEUS = "http://localhost:" + _P["PROMETHEUS_PORT"]
    KAFKA_UI = "http://localhost:" + _P["KAFKA_UI_PORT"]
    # BS_SECURE et BS_OAUTH ne sont pas definis : les listeners SECURE et OAUTH ne sont
    # pas publies sur la machine. Voir __getattr__ en fin de module.
else:
    BS = os.environ["BS"]
    BS_SECURE = os.environ.get("BS_SECURE", "kafka-1:19094,kafka-2:19094,kafka-3:19094")
    BS_OAUTH = os.environ.get("BS_OAUTH", "kafka-1:19095,kafka-2:19095,kafka-3:19095")
    SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
    CONNECT_URL = os.environ.get("CONNECT_URL", "http://connect:8083")
    KSQLDB_URL = os.environ.get("KSQLDB_URL", "http://ksqldb-server:8088")
    ELASTICSEARCH_URL = os.environ.get("ELASTICSEARCH_URL", "http://elasticsearch:9200")
    KEYCLOAK_URL = os.environ.get("KEYCLOAK_URL", "http://keycloak:8080")
    KIBANA_URL = os.environ.get("KIBANA_URL", "http://kibana:5601")
    PROMETHEUS = "http://prometheus:9090"
    KAFKA_UI = "http://kafka-ui:8080"
# Point d'acces qui delivre les jetons du royaume novashop (OAuth 2, client credentials).
TOKEN_URL = KEYCLOAK_URL + "/realms/novashop/protocol/openid-connect/token"
TOOLS = "kafka-tools"

# Reglages de connexion communs a tous les clients du module.
# Hors conteneur, les brokers s'annoncent sous le nom localhost, et le lab n'y publie
# ses ports qu'en IPv4 : sans broker.address.family, librdkafka essaie d'abord ::1 et
# ecrit une erreur « Connection refused » avant de reussir en IPv4.
_CONNEXION = {"bootstrap.servers": BS}
if HORS_CONTENEUR:
    _CONNEXION["broker.address.family"] = "v4"

__all__ = ["BS", "BS_SECURE", "BS_OAUTH", "SCHEMA_REGISTRY_URL", "CONNECT_URL", "KSQLDB_URL",
           "ELASTICSEARCH_URL", "KEYCLOAK_URL", "TOKEN_URL", "FORMATION_DIR", "LAB_DIR", "DATA_DIR",
           "CA_PEM", "PROMETHEUS", "KAFKA_UI", "KIBANA_URL", "conf", "conf_scram", "conf_oauth",
           "commandes", "Sortie", "ARevoir", "tools", "hote", "admin", "recreer_topic",
           "supprimer_topics", "supprimer_groupes", "remplir", "metadonnees", "messages_par_partition",
           "lire_topic", "positions", "membres", "retard", "verifier", "attendre", "tableau"]
if HORS_CONTENEUR:
    # `from labkafka import *` ne doit pas echouer sur deux adresses qui n'existent pas ici.
    __all__ = [nom for nom in __all__ if nom not in ("BS_SECURE", "BS_OAUTH")]


def __getattr__(nom):
    """Hors conteneur, BS_SECURE et BS_OAUTH n'existent pas : le dire clairement."""
    if nom in ("BS_SECURE", "BS_OAUTH"):
        raise SystemExit(_NON_PUBLIE % {"BS_SECURE": "SECURE (TLS et SCRAM)",
                                        "BS_OAUTH": "OAUTH (TLS et OAUTHBEARER)"}[nom])
    raise AttributeError("module 'labkafka' has no attribute %r" % nom)


_NON_PUBLIE = ("Le listener %s n'est pas publie sur la machine : il n'est joignable que "
               "depuis le reseau Docker du lab.\nLancez ce script dans un terminal de JupyterLab.")



def conf(**reglages):
    """Configuration d'un client sans authentification : listener INTERNAL dans JupyterLab,
    listener EXTERNAL (ports publies) hors conteneur.

    Les reglages du TP s'ajoutent en arguments ou par un dictionnaire :
    conf(**{"group.id": "billing", "enable.auto.commit": False}).
    """
    return {**_CONNEXION, **reglages}


def conf_scram(utilisateur, mot_de_passe, **reglages):
    """Configuration d'un client sur le listener SECURE (TLS et SCRAM-SHA-512)."""
    if HORS_CONTENEUR:
        raise SystemExit(_NON_PUBLIE % "SECURE (TLS et SCRAM)")
    return {"bootstrap.servers": BS_SECURE, "security.protocol": "SASL_SSL",
            "sasl.mechanism": "SCRAM-SHA-512", "sasl.username": utilisateur,
            "sasl.password": mot_de_passe, "ssl.ca.location": CA_PEM, **reglages}


def conf_oauth(client_id, secret, **reglages):
    """Configuration d'un client sur le listener OAUTH (TLS et OAUTHBEARER).

    Le client demande lui-meme son jeton a Keycloak (TOKEN_URL), puis le renouvelle
    avant son expiration.
    """
    if HORS_CONTENEUR:
        raise SystemExit(_NON_PUBLIE % "OAUTH (TLS et OAUTHBEARER)")
    return {"bootstrap.servers": BS_OAUTH, "security.protocol": "SASL_SSL",
            "sasl.mechanism": "OAUTHBEARER", "sasl.oauthbearer.method": "oidc",
            "sasl.oauthbearer.client.id": client_id, "sasl.oauthbearer.client.secret": secret,
            "sasl.oauthbearer.token.endpoint.url": TOKEN_URL, "ssl.ca.location": CA_PEM, **reglages}


def commandes(fichier="orders.txt"):
    """Commandes NovaShop de data/orders.txt : liste de couples (cle, valeur), en texte.

    Chaque ligne du fichier a la forme cle|valeur ; la valeur est un document JSON.
    """
    with open(os.path.join(DATA_DIR, fichier), encoding="utf-8") as f:
        return [tuple(ligne.rstrip("\n").split("|", 1)) for ligne in f if ligne.strip()]


class Sortie(str):
    """Texte produit par une commande, avec son code retour dans .code."""

    code = 0
    affichee = False

    def _ipython_display_(self):
        # En fin de cellule, Jupyter afficherait le texte une seconde fois.
        if not self.affichee:
            print(self)


class ARevoir(AssertionError):
    """Levee par verifier() quand le resultat attendu n'est pas obtenu."""


def _executer(args, timeout, afficher, cwd=None):
    try:
        r = subprocess.run(args, capture_output=True, text=True, timeout=timeout, cwd=cwd)
        texte, code = r.stdout + r.stderr, r.returncode
    except subprocess.TimeoutExpired as e:
        # Sortie partielle : toujours en octets, meme avec text=True.
        texte = "".join(f.decode(errors="replace") if isinstance(f, bytes) else f
                        for f in (e.stdout, e.stderr) if f)
        texte += "\n[delai de %d s depasse : commande interrompue]" % timeout
        code = 124
    sortie = Sortie(texte.rstrip("\n"))
    sortie.code = code
    if afficher and sortie:
        print(sortie)
        sortie.affichee = True
    return sortie


def tools(commande, timeout=120, afficher=True):
    """Execute une commande bash dans le conteneur tools ($BS, $BS_SECURE, kafka-*.sh)."""
    return _executer(["docker", "exec", TOOLS, "bash", "-c", commande], timeout, afficher)


def hote(commande, timeout=120, afficher=True):
    """Execute une commande bash dans le dossier lab/ (docker compose, fichiers du lab)."""
    return _executer(["bash", "-c", commande], timeout, afficher, cwd=LAB_DIR)


# Derniers clients crees : un AdminClient detruit avant la reponse fait echouer la
# requete (_DESTROY), comme dans admin().describe_cluster().result().
_CLIENTS = deque(maxlen=32)


def admin(**config):
    """AdminClient neuf sur le listener INTERNAL ; config complete ou remplace les reglages.

    Un client neuf a chaque appel (4 ms environ) : un client qui a deja servi garde le
    coordinateur de chaque groupe en cache. Quand ce coordinateur change de broker
    (reequilibrage des leaders 5 minutes apres le redemarrage d'un noeud), confluent-kafka
    2.16 renvoie alors NOT_COORDINATOR a describe_consumer_groups pendant plus d'une
    minute, et list_consumer_group_offsets arrete le noyau (erreur de segmentation).
    """
    # log_level 2 : sans le journal de librdkafka, qui s'afficherait dans le notebook.
    # Un broker arrete ferait ecrire a chaque client neuf une erreur de connexion (niveau 3) ;
    # les erreurs des requetes arrivent de toute facon par les futurs (.result()).
    client = AdminClient({**_CONNEXION, "log_level": 2, **config})
    _CLIENTS.append(client)
    return client


def supprimer_topics(*noms):
    """Supprime les topics qui existent, et attend qu'ils aient disparu."""
    presents = [n for n in noms if n in admin().list_topics(timeout=15).topics]
    if not presents:
        return
    for future in admin().delete_topics(presents, operation_timeout=30).values():
        try:
            future.result()
        except KafkaException as e:
            if e.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                raise
    attendre(lambda: not [n for n in presents if n in admin().list_topics(timeout=15).topics],
             pas=0.5, message="suppression de %s" % ", ".join(presents))


def recreer_topic(nom, partitions=3, repliques=3, **config):
    """Rend un topic vide : le supprime s'il existe, le cree, attend ses leaders.

    Les reglages du topic se donnent par un dictionnaire :
    recreer_topic("demo.prices", 1, **{"cleanup.policy": "compact"}).
    """
    supprimer_topics(nom)
    topic = NewTopic(nom, num_partitions=partitions, replication_factor=repliques,
                     config={k: str(v) for k, v in config.items()})
    debut = time.time()
    while True:
        try:
            admin().create_topics([topic], operation_timeout=30)[nom].result()
            break
        except KafkaException as e:
            # Juste apres une suppression, le controleur peut encore refuser le meme nom.
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS or time.time() - debut > 30:
                raise
            time.sleep(0.5)

    def pret():
        meta = admin().list_topics(nom, timeout=15).topics[nom]
        return len(meta.partitions) == partitions and all(p.leader >= 0 for p in meta.partitions.values())

    attendre(pret, pas=0.5, message="leaders de %s" % nom)


def supprimer_groupes(*noms):
    """Supprime des groupes de consommateurs sans membre ; sans erreur s'ils n'existent pas."""
    for future in admin().delete_consumer_groups(list(noms)).values():
        try:
            future.result()
        except KafkaException as e:
            if e.args[0].code() == KafkaError.NON_EMPTY_GROUP:
                raise SystemExit("Le groupe %s a encore des membres : arreter ses consommateurs "
                                 "(Ctrl+C), ou attendre 45 s apres un arret brutal." % ", ".join(noms))
            if e.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
                raise


def remplir(topic, fichier="orders.txt", cle=None):
    """Envoie dans un topic les lignes d'un fichier de data/, et renvoie leur nombre.

    La cle est celle du fichier (le client, pour orders.txt). cle="order_id" prend a la
    place un champ du document JSON.
    """
    p = Producer({**_CONNEXION, "acks": "all", "enable.idempotence": True,
                  "log_level": 2})
    lignes = commandes(fichier)
    for k, v in lignes:
        p.produce(topic, key=json.loads(v)[cle] if cle else k, value=v)
    restants = p.flush(30)
    if restants:
        raise RuntimeError("%d message(s) non confirme(s) dans %s" % (restants, topic))
    return len(lignes)


def metadonnees(topic, attente=5):
    """Metadonnees d'un topic (.partitions : leader, replicas, isrs), ou None s'il n'existe pas.

    Juste apres une creation, tous les brokers ne connaissent pas encore le topic :
    la lecture est retentee pendant `attente` secondes.
    """
    fin = time.time() + attente
    while True:
        meta = admin().list_topics(timeout=15).topics.get(topic)
        if meta is not None and meta.partitions and all(p.leader >= 0 for p in meta.partitions.values()):
            return meta
        if time.time() >= fin:
            return meta
        time.sleep(0.5)


def _partitions(consommateur, topic):
    meta = consommateur.list_topics(topic, timeout=15).topics[topic]
    if meta.error is not None:
        raise KafkaException(meta.error)
    return sorted(meta.partitions)


def messages_par_partition(topic):
    """Nombre d'offsets occupes dans chaque partition : {partition: fin - debut}.

    Lecture sans groupe. Dans un topic ecrit par transactions, chaque marqueur de
    commit ou d'abandon occupe un offset : le total depasse alors le nombre de messages.
    """
    c = Consumer({**_CONNEXION, "group.id": "labkafka-lecture", "log_level": 2})
    try:
        resultat = {}
        for p in _partitions(c, topic):
            debut, fin = c.get_watermark_offsets(TopicPartition(topic, p), timeout=15)
            resultat[p] = fin - debut
        return resultat
    finally:
        c.close()


def lire_topic(topic, isolation="read_committed", silence=3.0):
    """Tous les messages d'un topic, depuis le debut, sans groupe ni commit.

    La lecture s'arrete apres `silence` secondes sans message. isolation :
    "read_committed" (messages des transactions validees) ou "read_uncommitted".
    """
    c = Consumer({**_CONNEXION, "group.id": "labkafka-lecture", "log_level": 2,
                  "enable.auto.commit": False, "isolation.level": isolation})
    try:
        c.assign([TopicPartition(topic, p, 0) for p in _partitions(c, topic)])
        messages, dernier = [], time.time()
        while time.time() - dernier < silence:
            m = c.poll(0.5)
            if m is None:
                continue
            if m.error():
                raise KafkaException(m.error())
            messages.append(m)
            dernier = time.time()
        return messages
    finally:
        c.close()


def positions(groupe, topic):
    """Position validee par un groupe sur chaque partition : {partition: offset ou None}.

    None : le groupe n'a encore rien valide sur cette partition. La lecture ne rejoint
    pas le groupe : elle ne provoque aucun reequilibrage.
    """
    c = Consumer({**_CONNEXION, "group.id": groupe, "log_level": 2,
                  "enable.auto.commit": False})
    try:
        tps = [TopicPartition(topic, p) for p in _partitions(c, topic)]
        return {tp.partition: (tp.offset if tp.offset >= 0 else None)
                for tp in c.committed(tps, timeout=15)}
    finally:
        c.close()


def membres(groupe):
    """Membres actifs d'un groupe : liste de (client.id, identifiant du membre, [partitions])."""
    try:
        description = admin().describe_consumer_groups([groupe])[groupe].result()
    except KafkaException as e:
        if e.args[0].code() == KafkaError.GROUP_ID_NOT_FOUND:
            return []
        raise
    return sorted((m.client_id, m.member_id,
                   sorted(tp.partition for tp in m.assignment.topic_partitions))
                  for m in description.members)


def retard(groupe, topic):
    """Retard (lag) d'un groupe sur un topic : {partition: (position validee, fin, retard)}.

    Retard = dernier offset ecrit - position validee. Position et retard valent None
    tant que le groupe n'a rien valide sur la partition.
    """
    valides = positions(groupe, topic)
    c = Consumer({**_CONNEXION, "group.id": "labkafka-lecture", "log_level": 2})
    try:
        resultat = {}
        for p, valide in valides.items():
            fin = c.get_watermark_offsets(TopicPartition(topic, p), timeout=15)[1]
            resultat[p] = (valide, fin, None if valide is None else fin - valide)
        return resultat
    finally:
        c.close()


def verifier(condition, message, piste=None):
    """Affiche OK si la condition est vraie, sinon leve ARevoir avec le message.

    piste : conseil affiche seulement quand le controle echoue.
    """
    if not condition:
        raise ARevoir("A revoir : " + message + ("\nPiste : " + piste if piste else ""))
    print("OK  " + message)


def attendre(condition, timeout=60, pas=2, message="condition"):
    """Rappelle condition() jusqu'a obtenir une valeur vraie, et la renvoie."""
    debut = time.time()
    while True:
        try:
            valeur = condition()
        except Exception:
            valeur = None
        if valeur:
            return valeur
        if time.time() - debut >= timeout:
            raise TimeoutError("%s : non atteinte en %d s" % (message, timeout))
        time.sleep(pas)


def tableau(lignes, entetes):
    """Affiche des lignes (listes ou tuples) en tableau Markdown dans le notebook."""
    from IPython.display import Markdown, display

    def cellule(v):
        return str(v).replace("|", "\\|")

    md = ["| " + " | ".join(entetes) + " |", "|" + "---|" * len(entetes)]
    md += ["| " + " | ".join(cellule(v) for v in ligne) + " |" for ligne in lignes]
    display(Markdown("\n".join(md)))
