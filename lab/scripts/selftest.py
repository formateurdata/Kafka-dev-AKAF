"""Test de bout en bout du lab Kafka Developpement (lance par scripts/selftest.sh).

S'execute dans le conteneur jupyter, comme les scripts des TP. Chaque bloc
rejoue le geste technique d'une sequence de la formation, sur des topics,
groupes, sujets, connecteurs et flux prefixes par "selftest", supprimes a la fin.
Lab attendu : mode full.
"""
import json
import os
import sys
import time
import uuid

import requests
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import (AclBinding, AclBindingFilter, AclOperation, AclPermissionType,
                                   NewTopic, ResourcePatternType, ResourceType)
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from labkafka import (CONNECT_URL, ELASTICSEARCH_URL, KSQLDB_URL, SCHEMA_REGISTRY_URL, admin,
                      attendre, commandes, conf, conf_oauth, conf_scram, tools)

RUN = uuid.uuid4().hex[:6]
ORDERS = "selftest.orders"
BILLING = "selftest.billing"
AVRO = "selftest.orders-avro"
SEARCH = "selftest.search-orders"
SECURED = "selftest.secured"
TOPICS = [ORDERS, BILLING, AVRO, SEARCH, SECURED]
CONNECTOR = "selftest-es-sink"
EXPECTED = {"Paris": 6, "Lille": 4, "Nantes": 4, "Bordeaux": 3, "Lyon": 1}

results = []


def step(label):
    """Decorateur : execute un bloc, note OK ou ECHEC, continue avec le suivant."""
    def run(fn):
        try:
            detail = fn()
            results.append(True)
            print("[ OK ] %s%s" % (label, " : %s" % detail if detail else ""), flush=True)
        except Exception as e:  # noqa: BLE001 - un bloc en echec ne doit pas arreter les autres
            results.append(False)
            print("[FAIL] %s : %s: %s" % (label, type(e).__name__, e), flush=True)
    return run


def produce_all(config, topic, records):
    """Envoie des couples (cle, valeur) et renvoie {cle: {partitions}} des livraisons."""
    partitions, errors = {}, []

    def on_delivery(err, msg):
        if err:
            errors.append(err)
        else:
            partitions.setdefault(msg.key().decode(), set()).add(msg.partition())

    p = Producer(config)
    for key, value in records:
        p.produce(topic, key=key, value=value, on_delivery=on_delivery)
        p.poll(0)
    remaining = p.flush(30)
    if remaining or errors:
        raise RuntimeError("%d en attente, erreurs : %s" % (remaining, errors[:2]))
    return partitions


def read_all(config, topic, expected, timeout=30):
    """Lit un topic depuis le debut jusqu'a obtenir expected messages (ou le delai)."""
    c = Consumer({"auto.offset.reset": "earliest", "enable.auto.commit": False, **config})
    c.subscribe([topic])
    messages, deadline = [], time.time() + timeout
    try:
        while len(messages) < expected and time.time() < deadline:
            m = c.poll(1.0)
            if m is None:
                continue
            if m.error():
                raise KafkaException(m.error())
            messages.append(m)
    finally:
        c.close()
    return messages


def allow(principal, resource_type, name, operation):
    binding = AclBinding(resource_type, name, ResourcePatternType.LITERAL, principal, "*",
                         operation, AclPermissionType.ALLOW)
    for future in admin().create_acls([binding]).values():
        future.result()


def ksql(statement, **properties):
    r = requests.post(KSQLDB_URL + "/ksql", json={"ksql": statement, "streamsProperties": properties}, timeout=60)
    if r.status_code != 200:
        raise RuntimeError("ksqlDB %s : %s" % (r.status_code, r.text[:300]))
    return r.json()


def cleanup():
    """Supprime ce que le test a cree ; sans erreur si l'objet n'existe pas."""
    try:
        requests.delete("%s/connectors/%s" % (CONNECT_URL, CONNECTOR), timeout=15)
        requests.delete("%s/%s" % (ELASTICSEARCH_URL, SEARCH), timeout=15)
    except requests.RequestException:
        pass
    try:
        for row in ksql("SHOW QUERIES;")[0].get("queries", []):
            if "SELFTEST" in row.get("queryString", "").upper():
                ksql("TERMINATE %s;" % row["id"])
        ksql("DROP TABLE IF EXISTS SELFTEST_BIG_BY_CITY DELETE TOPIC;")
        ksql("DROP STREAM IF EXISTS SELFTEST_ORDERS;")
    except (requests.RequestException, RuntimeError, KeyError, IndexError):
        pass
    try:
        sr = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
        for subject in sr.get_subjects():
            if subject.startswith("selftest."):
                sr.delete_subject(subject)
                sr.delete_subject(subject, permanent=True)
    except Exception:  # noqa: BLE001
        pass
    a = admin()
    existing = [t for t in a.list_topics(timeout=15).topics if "selftest" in t.lower()]
    if existing:
        for future in a.delete_topics(existing, operation_timeout=30).values():
            try:
                future.result()
            except KafkaException:
                pass
    acl_filter = AclBindingFilter(ResourceType.ANY, None, ResourcePatternType.ANY, None, None,
                                  AclOperation.ANY, AclPermissionType.ANY)
    try:
        selftest_acls = [b for b in admin().describe_acls(acl_filter).result() if b.name.startswith("selftest")]
        for b in selftest_acls:
            exact = AclBindingFilter(b.restype, b.name, b.resource_pattern_type, b.principal, b.host,
                                     b.operation, b.permission_type)
            for future in admin().delete_acls([exact]).values():
                future.result()
    except KafkaException:
        pass
    tools("kafka-configs.sh --bootstrap-server $BS --alter --entity-type users --entity-name alice "
          "--delete-config producer_byte_rate", afficher=False)
    attendre(lambda: not [t for t in admin().list_topics(timeout=15).topics if "selftest" in t.lower()],
             timeout=60, message="suppression des topics selftest")


cleanup()


@step("API Admin : topics a 3 partitions, 3 repliques, min.insync.replicas=2")
def _():
    new = [NewTopic(t, num_partitions=3, replication_factor=3, config={"min.insync.replicas": "2"}) for t in TOPICS]
    for future in admin().create_topics(new, operation_timeout=30).values():
        future.result()
    meta = attendre(lambda: (lambda m: m if all(t in m.topics for t in TOPICS) else None)(admin().list_topics(timeout=15)),
                    message="topics visibles")
    for t in TOPICS:
        parts = meta.topics[t].partitions
        assert len(parts) == 3 and all(len(p.replicas) == 3 and p.leader >= 0 for p in parts.values()), t


@step("Producteur idempotent, acks=all : 30 commandes, une partition par client")
def _():
    partitions = produce_all(conf(**{"enable.idempotence": True, "acks": "all"}), ORDERS, commandes())
    assert sum(1 for _ in commandes()) == 30
    spread = {k: sorted(v) for k, v in partitions.items()}
    assert all(len(v) == 1 for v in spread.values()), spread
    return "%d clients, partitions utilisees %s" % (len(spread), sorted({v[0] for v in spread.values()}))


@step("Consommateur : commit manuel, reprise a l'offset suivant")
def _():
    config = conf(**{"group.id": "selftest-billing", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c = Consumer(config)
    c.subscribe([ORDERS])
    seen = []
    deadline = time.time() + 30
    while len(seen) < 10 and time.time() < deadline:
        m = c.poll(1.0)
        if m and not m.error():
            seen.append(m)
            c.commit(message=m, asynchronous=False)
    c.close()
    assert len(seen) == 10
    last = seen[-1]
    committed = Consumer(config).committed([TopicPartition(ORDERS, last.partition())], timeout=15)[0].offset
    assert committed == last.offset() + 1, (committed, last.offset())
    rest = read_all(conf(**{"group.id": "selftest-billing"}), ORDERS, 20)
    assert len(rest) == 20, len(rest)
    return "offset %d traite, %d valide, 20 messages restants relus" % (last.offset(), committed)


@step("Transaction lire-traiter-ecrire : abandon invisible en read_committed, commit visible")
def _():
    group = "selftest-tx"
    c = Consumer(conf(**{"group.id": group, "auto.offset.reset": "earliest", "enable.auto.commit": False,
                         "isolation.level": "read_committed"}))
    c.subscribe([ORDERS])
    p = Producer(conf(**{"transactional.id": "selftest-tx-%s" % RUN}))
    p.init_transactions(30)
    m = attendre(lambda: (lambda x: x if x and not x.error() else None)(c.poll(1.0)), timeout=30, message="message lu")
    offsets = [TopicPartition(m.topic(), m.partition(), m.offset() + 1)]
    # Premier essai : la sortie est ecrite, puis la transaction est abandonnee.
    p.begin_transaction()
    p.produce(BILLING, key=m.key(), value=b"abandonnee")
    p.send_offsets_to_transaction(offsets, c.consumer_group_metadata(), 30)
    p.abort_transaction(30)
    # Second essai : meme message, transaction validee.
    p.begin_transaction()
    p.produce(BILLING, key=m.key(), value=b"validee")
    p.send_offsets_to_transaction(offsets, c.consumer_group_metadata(), 30)
    p.commit_transaction(30)
    committed = c.committed([TopicPartition(m.topic(), m.partition())], timeout=15)[0].offset
    c.close()
    assert committed == m.offset() + 1, committed
    visible = [x.value() for x in read_all(conf(**{"group.id": "selftest-rc", "isolation.level": "read_committed"}), BILLING, 2, timeout=10)]
    everything = [x.value() for x in read_all(conf(**{"group.id": "selftest-ru", "isolation.level": "read_uncommitted"}), BILLING, 2, timeout=15)]
    assert visible == [b"validee"], visible
    assert sorted(everything) == [b"abandonnee", b"validee"], everything
    return "read_committed 1 message, read_uncommitted 2"


@step("Avro : champ sans defaut refuse (BACKWARD), defaut accepte, V1 relue avec le schema V2")
def _():
    def schema(*extra):
        fields = [{"name": "order_id", "type": "string"}, {"name": "customer", "type": "string"},
                  {"name": "amount", "type": "double"}, {"name": "city", "type": "string"}, *extra]
        return json.dumps({"type": "record", "name": "Order", "namespace": "novashop", "fields": fields})

    v1 = schema()
    v2_refused = schema({"name": "currency", "type": "string"})
    v2 = schema({"name": "currency", "type": "string", "default": "EUR"})
    subject = AVRO + "-value"
    sr = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    ctx = SerializationContext(AVRO, MessageField.VALUE)
    order = {"order_id": "O-1001", "customer": "C002", "amount": 15.03, "city": "Lille"}
    p = Producer(conf())
    p.produce(AVRO, key="C002", value=AvroSerializer(sr, v1)(order, ctx))
    assert p.flush(20) == 0
    level = requests.get("%s/config" % SCHEMA_REGISTRY_URL, timeout=15).json()["compatibilityLevel"]
    assert level == "BACKWARD", level
    assert sr.test_compatibility(subject, Schema(v2_refused, "AVRO")) is False
    assert sr.test_compatibility(subject, Schema(v2, "AVRO")) is True
    sr.register_schema(subject, Schema(v2, "AVRO"))
    assert sr.get_versions(subject) == [1, 2]
    m = read_all(conf(**{"group.id": "selftest-avro"}), AVRO, 1)[0]
    decoded = AvroDeserializer(sr, v2)(m.value(), ctx)
    assert decoded == {**order, "currency": "EUR"}, decoded
    return "versions 1 et 2, V1 relue avec currency=EUR"


@step("Kafka Connect : sink Elasticsearch, un document par order_id, rejeu sans doublon")
def _():
    records = [(json.loads(v)["order_id"], v) for _, v in commandes()]
    produce_all(conf(), SEARCH, records)
    config = {
        "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
        "tasks.max": "1",
        "topics": SEARCH,
        "connection.url": ELASTICSEARCH_URL,
        "key.ignore": "false",
        "schema.ignore": "true",
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }
    r = requests.put("%s/connectors/%s/config" % (CONNECT_URL, CONNECTOR), json=config, timeout=30)
    assert r.status_code in (200, 201), r.text[:300]

    def running():
        s = requests.get("%s/connectors/%s/status" % (CONNECT_URL, CONNECTOR), timeout=15).json()
        tasks = s.get("tasks", [])
        if any(t["state"] == "FAILED" for t in tasks):
            raise RuntimeError(tasks[0].get("trace", "")[:300])
        return s["connector"]["state"] == "RUNNING" and tasks and all(t["state"] == "RUNNING" for t in tasks)

    attendre(running, timeout=90, message="connecteur et tache RUNNING")

    def count():
        requests.post("%s/%s/_refresh" % (ELASTICSEARCH_URL, SEARCH), timeout=15)
        return requests.get("%s/%s/_count" % (ELASTICSEARCH_URL, SEARCH), timeout=15).json().get("count")

    attendre(lambda: count() == 30, timeout=90, message="30 documents indexes")
    def document():
        return requests.get("%s/%s/_doc/O-1001" % (ELASTICSEARCH_URL, SEARCH), timeout=15).json()

    first = document()
    assert first["_source"]["city"] == "Lille" and first["_source"]["amount"] == 15.03, first
    # Le connecteur donne a chaque document la version de son offset Kafka :
    # apres le rejeu, la version de O-1001 augmente, le nombre de documents non.
    produce_all(conf(), SEARCH, records[:1])
    attendre(lambda: document()["_version"] > first["_version"], timeout=60, message="rejeu de O-1001 indexe")
    assert count() == 30
    return "30 documents, O-1001 a Lille pour 15,03, toujours 30 apres rejeu"


@step("ksqlDB : commandes d'au moins 100 EUR par ville, puis une commande de plus a Lille")
def _():
    ksql("CREATE STREAM SELFTEST_ORDERS (customer VARCHAR KEY, order_id VARCHAR, amount DOUBLE, city VARCHAR) "
         "WITH (KAFKA_TOPIC='%s', VALUE_FORMAT='JSON');" % ORDERS)
    ksql("CREATE TABLE SELFTEST_BIG_BY_CITY AS SELECT city, COUNT(*) AS orders FROM SELFTEST_ORDERS "
         "WHERE amount >= 100 GROUP BY city EMIT CHANGES;", **{"ksql.streams.auto.offset.reset": "earliest"})

    def table():
        # Requete pull : valeur courante de la table. Sans cet en-tete Accept,
        # la reponse est une suite de lignes et non un tableau JSON.
        r = requests.post(KSQLDB_URL + "/query", json={"ksql": "SELECT city, orders FROM SELFTEST_BIG_BY_CITY;"},
                          headers={"Accept": "application/vnd.ksql.v1+json"}, timeout=30)
        if r.status_code != 200:
            return None
        return {row["row"]["columns"][0]: row["row"]["columns"][1] for row in r.json() if "row" in row}

    attendre(lambda: table() == EXPECTED, timeout=120, message="table egale a %s" % EXPECTED)
    extra = json.dumps({"order_id": "O-9001", "customer": "C002", "amount": 100, "city": "Lille"})
    produce_all(conf(), ORDERS, [("C002", extra)])
    attendre(lambda: table() == {**EXPECTED, "Lille": 5}, timeout=60, message="Lille a 5")
    return "Paris 6, Lille 4 puis 5, Nantes 4, Bordeaux 3, Lyon 1"


def first_error(config, topic, timeout=30):
    """Code de la premiere erreur de consommation, ou None si un message arrive."""
    c = Consumer({"auto.offset.reset": "earliest", "enable.auto.commit": False, **config})
    c.subscribe([topic])
    deadline = time.time() + timeout
    try:
        while time.time() < deadline:
            m = c.poll(1.0)
            if m is None:
                continue
            return m.error().code() if m.error() else None
        raise TimeoutError("ni message ni erreur en %d s" % timeout)
    finally:
        c.close()


@step("SCRAM et ACL : bob authentifie, refuse sur le groupe, puis autorise")
def _():
    produce_all(conf(), SECURED, [("C002", "commande")])
    bob = conf_scram("bob", "bob-secret", **{"group.id": "selftest-bob"})
    allow("User:bob", ResourceType.TOPIC, SECURED, AclOperation.READ)
    code = first_error(bob, SECURED)
    assert code == KafkaError.GROUP_AUTHORIZATION_FAILED, code
    allow("User:bob", ResourceType.GROUP, "selftest-bob", AclOperation.READ)
    assert attendre(lambda: first_error(bob, SECURED) is None, timeout=45, message="lecture autorisee")
    try:
        # log_level 0 : sans le journal de librdkafka, qui repete l'echec a chaque essai.
        Consumer(conf_scram("bob", "mauvais", **{"group.id": "selftest-bob", "log_level": 0})).list_topics(timeout=10)
        raise AssertionError("mauvais mot de passe accepte")
    except KafkaException as e:
        assert e.args[0].code() in (KafkaError._AUTHENTICATION, KafkaError._TRANSPORT, KafkaError._TIMED_OUT), e
    return "GROUP_AUTHORIZATION_FAILED, puis message recu ; mauvais mot de passe refuse"


@step("OAuth : principal User:billing-service, refuse sur le topic, puis autorise")
def _():
    oauth = conf_oauth("billing-service", "billing-secret", **{"group.id": "selftest-oauth"})
    code = first_error(oauth, SECURED)
    assert code in (KafkaError.TOPIC_AUTHORIZATION_FAILED, KafkaError.GROUP_AUTHORIZATION_FAILED), code
    allow("User:billing-service", ResourceType.TOPIC, SECURED, AclOperation.READ)
    allow("User:billing-service", ResourceType.GROUP, "selftest-oauth", AclOperation.READ)
    assert attendre(lambda: first_error(oauth, SECURED) is None, timeout=45, message="lecture autorisee")
    return "refus avant ACL, message recu apres"


@step("Quota : producteur alice bride, evenements throttle_cb recus")
def _():
    allow("User:alice", ResourceType.TOPIC, SECURED, AclOperation.WRITE)
    allow("User:alice", ResourceType.TOPIC, SECURED, AclOperation.DESCRIBE)
    out = tools("kafka-configs.sh --bootstrap-server $BS --alter --entity-type users --entity-name alice "
                "--add-config producer_byte_rate=200000", afficher=False)
    assert out.code == 0, out
    time.sleep(3)
    throttles = []
    p = Producer(conf_scram("alice", "alice-secret", **{"enable.idempotence": False, "linger.ms": 50,
                                                         "throttle_cb": lambda event: throttles.append(event.throttle_time)}))
    # Le broker mesure le debit sur une fenetre d'environ 10 s et ne retarde que
    # les reponses suivantes : une rafale breve passe sans attente. Il faut une
    # charge soutenue, ici 12 s d'envoi a un rythme bien superieur au quota.
    payload = os.urandom(1000)
    start = time.time()
    sent = 0
    while time.time() - start < 12:
        for _ in range(500):
            p.produce(SECURED, key=str(sent), value=payload)
            sent += 1
        p.poll(0.5)
    assert p.flush(180) == 0
    p.poll(1.0)
    elapsed = time.time() - start
    assert throttles and max(throttles) > 0, throttles
    return "%.1f Mo en %.0f s, %d evenements throttle_cb, attente maximale %.1f s" % (
        sent / 1000, elapsed, len(throttles), max(throttles))


@step("Lag : meme valeur par l'API Admin et dans kafka-exporter")
def _():
    from confluent_kafka import ConsumerGroupTopicPartitions
    group = "selftest-tx"  # un seul message valide, par la transaction
    future = admin().list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)])[group]
    committed = [tp for tp in future.result().topic_partitions if tp.topic == ORDERS and tp.offset >= 0]
    assert len(committed) == 1, committed
    tp = committed[0]
    c = Consumer(conf(**{"group.id": "selftest-lag"}))
    lag = c.get_watermark_offsets(TopicPartition(ORDERS, tp.partition), timeout=15)[1] - tp.offset
    c.close()
    assert lag > 0, lag
    wanted = 'kafka_consumergroup_lag{consumergroup="%s",partition="%d",topic="%s"} %d' % (group, tp.partition, ORDERS, lag)

    # kafka-exporter donne -1 aux partitions ou le groupe n'a rien valide.
    attendre(lambda: wanted in requests.get("http://kafka-exporter:9308/metrics", timeout=15).text.splitlines(),
             timeout=120, pas=5, message="ligne %s" % wanted)
    return "partition %d du groupe %s : %d messages de retard" % (tp.partition, group, lag)


cleanup()
passed = sum(results)
print()
print("%d/%d blocs reussis" % (passed, len(results)))
sys.exit(0 if passed == len(results) else 1)
