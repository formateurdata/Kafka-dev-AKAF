# Demo D1 : les commandes du terminal.
#
# Fichier genere depuis demo.source.py par lab/jupyter/build_notebooks.py :
# ne pas le modifier a la main.
#
# Il ne se lance pas d'un bloc : copier les commandes une par une dans un terminal
# de JupyterLab (File > New > Terminal), au fil du notebook demo.ipynb.

# Entrer d'abord dans le conteneur tools : il contient la CLI Kafka.
# La variable $BS y vaut kafka-1:19092,kafka-2:19092,kafka-3:19092.
docker exec -it kafka-tools bash

# 1. Creer
kafka-topics.sh --bootstrap-server $BS --create --topic demo.orders \
  --partitions 2 --replication-factor 3 --config min.insync.replicas=2

# 2. Decrire
kafka-topics.sh --bootstrap-server $BS --describe --topic demo.orders

# 3. Creer une seconde fois
kafka-topics.sh --bootstrap-server $BS --create --topic demo.orders \
  --partitions 2 --replication-factor 3
kafka-topics.sh --bootstrap-server $BS --create --topic demo.orders \
  --partitions 2 --replication-factor 3 --if-not-exists

# 4. Ajouter une partition
kafka-topics.sh --bootstrap-server $BS --alter --topic demo.orders --partitions 3
kafka-topics.sh --bootstrap-server $BS --alter --topic demo.orders --partitions 2

# 5. Regler la retention
kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name demo.orders \
  --alter --add-config retention.ms=86400000
kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name demo.orders --describe

# 6. Supprimer
kafka-topics.sh --bootstrap-server $BS --delete --topic demo.orders

# 7. Compacter
kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name demo.prices \
  --alter --add-config cleanup.policy=compact
kafka-configs.sh --bootstrap-server $BS --entity-type topics --entity-name demo.prices \
  --alter --add-config segment.ms=1000,min.cleanable.dirty.ratio=0.01,max.compaction.lag.ms=1000

kafka-console-consumer.sh --bootstrap-server $BS --topic demo.prices --from-beginning \
  --formatter-property print.offset=true --formatter-property print.key=true --max-messages 5
