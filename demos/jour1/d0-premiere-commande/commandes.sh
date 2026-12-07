# Demo D0 : suivre O-1001 et O-1003 dans le cluster.
#
# Ce fichier ne se lance pas d'un bloc : copier les commandes une par une
# dans un terminal de JupyterLab (File > New > Terminal).

# 1. Entrer dans le conteneur tools : il contient la CLI Kafka.
#    La variable $BS y vaut kafka-1:19092,kafka-2:19092,kafka-3:19092.
docker exec -it kafka-tools bash

# 2. Creer un topic d'essai, puis le decrire.
kafka-topics.sh --bootstrap-server $BS --create --topic demo.orders --partitions 3 --replication-factor 3
kafka-topics.sh --bootstrap-server $BS --describe --topic demo.orders

# 3. Envoyer deux commandes du client C002. La cle est a gauche de la barre.
#    Coller les deux lignes de deux-commandes.txt, puis terminer par Ctrl+D.
kafka-console-producer.sh --bootstrap-server $BS --topic demo.orders \
  --reader-property parse.key=true --reader-property 'key.separator=|'

# 4. Relire, avec la partition, l'offset et la cle. Arreter par Ctrl+C.
kafka-console-consumer.sh --bootstrap-server $BS --topic demo.orders --from-beginning \
  --formatter-property print.key=true --formatter-property print.partition=true \
  --formatter-property print.offset=true

# 5. Relancer la commande 4 : les deux messages sont toujours la.

# Variante sans copier-coller de l'etape 3 : les deux lignes viennent du fichier de commandes.
grep -E 'O-1001|O-1003' /opt/lab/data/orders.txt | kafka-console-producer.sh --bootstrap-server $BS \
  --topic demo.orders --reader-property parse.key=true --reader-property 'key.separator=|'

# Remise a zero, pour rejouer la demonstration.
kafka-topics.sh --bootstrap-server $BS --delete --topic demo.orders
