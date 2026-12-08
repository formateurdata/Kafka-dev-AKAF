# Déployer le lab Kafka Développement

Guide pour le technicien qui installe le lab sur les machines de la session. Le détail du lab (comptes, listeners, données) est dans [README.md](README.md) ; il n'est pas nécessaire pour déployer.

## 1. Ce que nous proposons

Le lab est l'environnement de travaux pratiques d'une formation Kafka de deux jours. C'est un projet Docker Compose de 15 conteneurs : un cluster Kafka de trois brokers et les outils qui l'entourent. Tout tourne sur une seule machine, sans dépendance extérieure une fois les images présentes.

Le déploiement proposé :

- **un serveur Linux par stagiaire**, sur lequel tourne le lab ;
- **un accès par SSH** : le stagiaire ouvre un tunnel SSH depuis son poste, puis travaille dans JupyterLab, avec son navigateur. Il n'installe rien et n'a pas besoin de VS Code ;
- **aucun port du lab ouvert sur le réseau** : seul le port SSH du serveur est joignable.

Un déploiement sur Windows n'est pas prévu : les conteneurs et les scripts du lab sont faits pour Linux, et rien n'a été essayé sur Windows.

## 2. Machine à prévoir

| Élément | Valeur |
|---|---|
| Système | Linux x86_64 (Ubuntu 24.04 prévu) |
| Taille | 4 cœurs, 16 Go de mémoire, 64 Go de disque |
| Logiciels | Docker Engine et le plugin Docker Compose v2, `git`, `bash`. `uv` est installé par `prepare.sh` |
| Nombre | Une machine par stagiaire. Les noms de conteneurs sont fixes : un seul lab par machine |
| Entrée réseau | SSH uniquement (port 22) |
| Sortie réseau, à l'installation | `github.com`, Docker Hub, `ghcr.io`, `quay.io`, `docker.elastic.co`, PyPI, `hub-downloads.confluent.io` |

Le compte qui lance les scripts doit pouvoir utiliser Docker (groupe `docker`).

Pour une VM Azure, le dossier `infra/azure/` du dépôt contient une configuration Terraform qui crée la machine et fait toute l'installation décrite ici : [infra/azure/README.md](../infra/azure/README.md). Elle n'a pas encore été appliquée pour ce lab.

## 3. Installation

Le lab s'installe en clonant le dépôt git de la formation :

```bash
git clone https://github.com/formateurdata/Kafka-dev-AKAF.git kafka-dev
cd kafka-dev/lab
cp env.template .env
```

Le dépôt contient `lab/` (le lab) et `infra/` (l'installation automatisée sur Azure, facultative). Les énoncés des TP, dans `tps/` et `demos/`, y sont ajoutés par le formateur avant la session : ils arrivent par un `git pull` (section 8). Le lab s'installe et se vérifie sans eux : en attendant, JupyterLab montre deux dossiers vides.

Dans `.env`, modifier deux lignes, et laisser la ligne `COMPOSE_FILE` en commentaire :

```
LAB_BIND_ADDRESS=127.0.0.1
JUPYTER_TOKEN=<jeton choisi pour la session>
```

Le jeton choisi donne aux stagiaires un lien qui ne change pas. Si la ligne reste vide, JupyterLab tire un jeton à chaque démarrage : le lire sur la machine par `bash scripts/jupyter-url.sh`.

Puis :

```bash
bash scripts/prepare.sh       # images, certificats et uv, une seule fois
bash scripts/start.sh full    # démarre les 15 conteneurs
```

`prepare.sh` télécharge dix images et en construit deux sur place ; c'est l'étape qui demande Internet. Il installe aussi `uv` dans `~/.local/bin` et prépare l'environnement Python de la machine (`.venv` à la racine du dépôt), pour que les stagiaires puissent lancer un script par `uv run` dans un terminal SSH, sans JupyterLab. `start.sh full` prend une à deux minutes et se termine par `Lab demarre (mode full)`.

## 4. Vérifier que le lab fonctionne

```bash
bash scripts/validate.sh      # une minute environ
bash scripts/selftest.sh      # une minute et demie environ
```

| Script | Résultat attendu |
|---|---|
| `validate.sh` | 37 lignes `[ OK ]`, aucune ligne `[FAIL]` ni `[WARN]`, puis `Environnement valide.` |
| `selftest.sh` | `11/11 blocs reussis` |

Le lab est prêt quand les deux réussissent. `validate.sh` contrôle l'état des services et le cloisonnement de JupyterLab ; `selftest.sh` rejoue les manipulations de la formation (production, consommation, Avro, Kafka Connect, ksqlDB, sécurité, quotas).

## 5. Services et ports

Avec `LAB_BIND_ADDRESS=127.0.0.1`, tous les ports n'écoutent que sur la machine elle-même.

| Service | Port | Rôle |
|---|---|---|
| `kafka-1`, `kafka-2`, `kafka-3` | 9092, 9192, 9292 | Cluster Kafka 4.3 (KRaft) |
| `jupyter` | 8888 | JupyterLab : poste de travail des stagiaires |
| `kafka-ui` | 8080 | Console web du cluster |
| `keycloak` | 8180 | Émetteur de jetons OAuth |
| `schema-registry` | 8081 | Registre de schémas Avro |
| `connect` | 8083 | Kafka Connect |
| `elasticsearch`, `kibana` | 9200, 5601 | Destination de Kafka Connect et sa console |
| `ksqldb-server` | 8088 | ksqlDB |
| `prometheus`, `grafana` | 9090, 3000 | Métriques et tableaux de bord |
| `kafka-tools`, `kafka-exporter` | aucun | Ligne de commande Kafka, mesure du retard des consommateurs |

Mémoire mesurée, tous services démarrés : 7,3 Go.

## 6. Ce que le stagiaire peut lire

JupyterLab donne au stagiaire un terminal. Le conteneur `jupyter` ne reçoit que `tps/`, `demos/`, un dossier `corriges/` vide et quelques fichiers de `lab/` en lecture seule. `validate.sh` le contrôle, dans sa rubrique « Cloisonnement de JupyterLab ».

Ce terminal pilote aussi Docker, pour les besoins des TP : par ce moyen, un stagiaire qui le cherche atteint tout fichier présent sur la machine. La règle est donc de n'avoir sur la machine que le clone du dépôt, sans y copier d'autre dossier de la formation.

| Ligne `[WARN]` de `validate.sh` | Cause | Action |
|---|---|---|
| `Dossiers presents a cote de lab/` | Le clone contient un dossier autre que `lab/`, `infra/`, `tps/`, `demos/` et `corriges/` | S'il a été copié à la main, le supprimer. S'il vient du dépôt, prévenir le formateur |
| `corriges/ n'est pas vide` | Les corrigés sont sur la machine | Normal après la formation, quand le formateur les a publiés. Avant, le prévenir |
| `Mode formateur` | La ligne `COMPOSE_FILE` de `.env` est active | La remettre en commentaire, puis `bash scripts/start.sh full` |

## 7. Accès des stagiaires

Le stagiaire ouvre un tunnel SSH depuis son poste, puis utilise son navigateur :

```bash
ssh -N -L 8888:127.0.0.1:8888 -L 8080:127.0.0.1:8080 -L 5601:127.0.0.1:5601 \
    -L 8180:127.0.0.1:8180 -L 3000:127.0.0.1:3000 <compte>@<adresse de la machine>
```

JupyterLab est alors à l'adresse `http://localhost:8888/lab?token=<jeton>`.

À prévoir : un compte ou une clé SSH par stagiaire, et un poste stagiaire qui peut joindre le port 22 de la machine. Windows 10 et 11 fournissent la commande `ssh`.

## 8. Exploitation courante

Toutes les commandes se lancent depuis `lab/`.

| Besoin | Commande |
|---|---|
| Arrêter, données conservées | `bash scripts/stop.sh` |
| Redémarrer | `bash scripts/start.sh full` |
| Recevoir les TP ou une mise à jour des supports | `git pull`, lab en marche ou arrêté |
| Remettre à neuf entre deux sessions | Voir ci-dessous |

Le lab ne redémarre pas seul après un redémarrage de la machine : relancer `start.sh full`, puis `validate.sh`.

Après un `git pull`, les fichiers apparaissent dans JupyterLab sans redémarrer le lab. Relancer `validate.sh` : le résultat attendu reste celui de la section 4.

Entre deux sessions, il faut vider Kafka et effacer le travail des stagiaires précédents :

```bash
sudo git clean -fdx ../tps ../demos    # fichiers créés par les stagiaires
git checkout -- ../tps ../demos        # énoncés modifiés, remis dans l'état du dépôt
bash scripts/reset.sh --yes            # Kafka et les autres services, remis à vide
bash scripts/start.sh full
```

`sudo` est nécessaire parce que JupyterLab tourne sous le compte root dans son conteneur : les fichiers créés par les stagiaires appartiennent à root sur la machine.

## 9. En cas de problème

| Symptôme | Action |
|---|---|
| `start.sh` annonce un port déjà utilisé | Le message nomme le port et la variable à changer dans `.env` |
| `Certains services ne sont pas sains` | `docker ps -a` pour trouver le conteneur, puis `docker logs <conteneur>` |
| `Image indisponible` ou `Construction ... impossible` dans `prepare.sh` | Vérifier la sortie réseau vers les sites de la section 2 |
| Le journal d'`elasticsearch` cite `vm.max_map_count` | `sudo sysctl -w vm.max_map_count=262144`, puis relancer `start.sh full` |
| Un conteneur s'arrête en cours de session | `docker stats` : la machine doit laisser au moins 10 Go à Docker |

## 10. Ce qui a été testé

| Point | État au 04/12/2026 |
|---|---|
| Lab complet depuis une installation vierge | Validé sur macOS arm64 : `validate.sh` sans échec, `selftest.sh` 11 sur 11 |
| Installation depuis un clone du dépôt réduit à `lab/` et `infra/`, réglages de la section 3 | Validée sur le même poste : 34 contrôles, aucun avertissement, `selftest.sh` 11 sur 11 |
| Arrivée de `tps/` et `demos/` par `git pull`, lab en marche | Validée sur le même poste |
| Remise à neuf entre deux sessions (section 8) | Validée sur le même poste, sans `sudo` : macOS ne reproduit pas les fichiers appartenant à root |
| Cloisonnement de JupyterLab (section 6) | Validé sur le même poste |
| Construction des deux images pour x86_64 | Réussie par émulation |
| Installation sur une machine Linux x86_64 | Jamais faite : la première machine sert de pilote |
| Windows | Jamais essayé |

## 11. Sécurité

C'est un outil de formation. Les mots de passe sont en clair dans les fichiers, et JupyterLab donne un accès équivalent à root sur le moteur Docker de la machine. Ne publier aucun port du lab sur Internet et garder `LAB_BIND_ADDRESS=127.0.0.1`.
