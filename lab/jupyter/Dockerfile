# ------------------------------------------------------------------
# JupyterLab des TP : client Python Kafka (confluent-kafka, Avro et
# Schema Registry compris), requests, uv et CLI Docker.
#
# La CLI Kafka n'est pas installee ici : les exemples en ligne de
# commande s'executent dans le conteneur tools (docker exec), avec les
# memes outils que dans les enonces Markdown.
# ------------------------------------------------------------------
FROM docker:29.9.0-cli AS docker-cli
FROM ghcr.io/astral-sh/uv:0.13.13 AS uv

# confluent-kafka ne publie pas de wheel pour Alpine (musl) : image Debian.
FROM python:3.13.15-slim-trixie

# CLI Docker et plugin Compose : binaires statiques, independants de la distribution.
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins/docker-compose \
     /usr/local/libexec/docker/cli-plugins/docker-compose

# uv : binaire statique. Les scripts des TP et des demonstrations se lancent par
# `uv run script.py`, dans JupyterLab comme sur la machine.
COPY --from=uv /uv /uvx /usr/local/bin/

# Les dependances sont installees dans le Python de l'image : c'est lui que
# `uv run` emploie ici (voir UV_NO_PROJECT ci-dessous), sans rien telecharger.
COPY requirements.txt /tmp/requirements.txt
RUN uv pip install --system --no-cache -r /tmp/requirements.txt && rm /tmp/requirements.txt

# UV_NO_PROJECT : `uv run` n'utilise pas le pyproject.toml de la formation, qui
# sert a l'execution hors conteneur. Sans ce reglage, en mode formateur, uv
# creerait un .venv Linux dans le depot du poste.
# UV_PYTHON_DOWNLOADS : uv ne telecharge jamais d'autre interpreteur.
ENV PYTHONUNBUFFERED=1 \
    UV_NO_PROJECT=1 \
    UV_PYTHON_DOWNLOADS=never
EXPOSE 8888
