# ------------------------------------------------------------------
# Kafka Connect du lab : image Kafka du lab + connecteur sink Elasticsearch
# + convertisseur Avro.
#
# L'image Kafka ne livre que les connecteurs FileStream. Le sink
# Elasticsearch de Confluent (Confluent Community License) est telecharge
# depuis Confluent Hub et controle par son empreinte.
# Elasticsearch 8.x ou 9.x requis par la version 16 du connecteur.
#
# Le convertisseur Avro de Confluent (licence Apache 2.0) lit les messages
# ecrits avec le Schema Registry : il est pris dans la version du registre
# du lab (cp-schema-registry 8.3.2).
# ------------------------------------------------------------------
ARG KAFKA_IMAGE=m0uaad/kafka-lab-kafka:4.3.2-1
FROM ${KAFKA_IMAGE}

ARG ES_SINK_VERSION=16.0.1
ARG ES_SINK_SHA256=8bb4077b27d143828898ca8ec8a56c74703f3596dc305d4a2c9a6f0e9cb86f6a
ARG AVRO_CONVERTER_VERSION=8.3.2
ARG AVRO_CONVERTER_SHA256=f849f49ae500d1c02f94a50d1dd4b3e63d26433843007ac114a7f8e9fb3d6be8

USER root
RUN mkdir -p /opt/connect-plugins \
 && wget -q -O /tmp/es-sink.zip "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-elasticsearch/versions/${ES_SINK_VERSION}/confluentinc-kafka-connect-elasticsearch-${ES_SINK_VERSION}.zip" \
 && echo "${ES_SINK_SHA256}  /tmp/es-sink.zip" | sha256sum -c - \
 && unzip -q /tmp/es-sink.zip -d /opt/connect-plugins \
 && rm /tmp/es-sink.zip \
 && wget -q -O /tmp/avro-converter.zip "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${AVRO_CONVERTER_VERSION}/confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}.zip" \
 && echo "${AVRO_CONVERTER_SHA256}  /tmp/avro-converter.zip" | sha256sum -c - \
 && unzip -q /tmp/avro-converter.zip -d /opt/connect-plugins \
 && rm /tmp/avro-converter.zip \
 && chown -R appuser /opt/connect-plugins
USER appuser
