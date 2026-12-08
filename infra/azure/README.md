# Lab Kafka Développement sur une VM Azure

Ce dossier provisionne avec Terraform une VM Azure dédiée à un participant (ou à un binôme) et y installe le lab tel qu'il tourne en local : mêmes conteneurs, même `docker-compose.yml`, mêmes scripts.

Terraform ne traduit pas le lab en services Azure. Il crée une machine, et le lab y tourne dans Docker Compose : les TP fonctionnent donc sans adaptation.

État au 01/12/2026 : configuration reprise du lab Kafka Administration, où elle a été déployée et validée le 13/11/2026. Pour ce lab, `terraform validate` réussit, mais **aucun déploiement n'a encore été fait** : voir la section 11.

## 1. Ce qui est créé

- Un groupe de ressources `kafka-dev-lab-rg`, un réseau virtuel `10.42.0.0/24` et un sous-réseau `10.42.0.0/27`.
- Un groupe de sécurité qui n'autorise en entrée que SSH (port 22), depuis les adresses de `allowed_ssh_cidrs`.
- Une VM Ubuntu 24.04 x86_64 de 4 cœurs et 16 Go (`Standard_D4s_v5` par défaut), disque de 64 Go, adresse publique fixe.
- Une clé SSH générée, écrite dans `.ssh/kafka-dev-lab_id_rsa`.
- Un arrêt automatique quotidien à 19 h (heure de Paris), dans les régions où ce service existe.

Au premier démarrage, cloud-init lance `scripts/bootstrap.sh` sur la VM :

1. installation de Docker Engine et de Docker Compose depuis le dépôt officiel de Docker ;
2. ajout du compte `kafka` au groupe `docker` ;
3. clone du dépôt des supports (`repo_url`) dans `~/kafka-dev` ;
4. `prepare.sh` : téléchargement des images, construction sur la VM des images JupyterLab et Kafka Connect si elles ne sont pas publiées, génération des certificats propres à la VM, installation de `uv` et de l'environnement Python de la machine (`.venv`), pour les scripts lancés hors de JupyterLab ;
5. `.env` créé depuis `env.template`, avec `LAB_BIND_ADDRESS=127.0.0.1` et le jeton de JupyterLab (`JUPYTER_TOKEN`) ;
6. `start.sh full` (ou le mode de `lab_mode`), puis `validate.sh`.

Les interfaces du lab n'écoutent que sur `127.0.0.1` dans la VM. On les atteint par un tunnel SSH, jamais par un port ouvert sur Internet.

## 2. Contenu du dossier

| Fichier | Rôle |
|---|---|
| `versions.tf` | Version de Terraform, providers `azurerm`, `tls` et `local` |
| `variables.tf` | Variables et leurs contrôles de validité |
| `network.tf` | Groupe de ressources, réseau, groupe de sécurité, adresse publique, carte réseau |
| `vm.tf` | Clé SSH, VM, cloud-init, arrêt automatique |
| `outputs.tf` | Adresse de la VM et commandes prêtes à lancer |
| `scripts/bootstrap.sh` | Préparation de la VM, exécutée une fois par cloud-init |
| `terraform.tfvars.example` | Modèle du fichier de valeurs |
| `.terraform.lock.hcl` | Versions exactes des providers, à suivre dans git |

Fichiers locaux, à ne jamais ajouter à git. Le dépôt ne contient pas de `.gitignore` : sur un clone, git les montre comme non suivis, sans les ignorer.

| Fichier | Contenu | Précaution |
|---|---|---|
| `terraform.tfvars` | Abonnement, région, adresses IP autorisées, dépôt | Propre à chaque poste |
| `terraform.tfstate` | État du déploiement, clé privée SSH comprise | Secret. Ne pas le supprimer avant `terraform destroy` |
| `.ssh/kafka-dev-lab_id_rsa` | Clé privée SSH de la VM | Secret |
| `.terraform/` | Providers téléchargés | Se régénère par `terraform init` |

L'état Terraform de ce dossier est indépendant de celui du lab Kafka Administration : les deux déploiements peuvent coexister (préfixes `kafka-lab` et `kafka-dev-lab`).

## 3. Prérequis

- Terraform 1.9 ou plus, en version stable (testé avec 1.17.2).
- Azure CLI connecté (`az login`) et l'abonnement désigné : `export ARM_SUBSCRIPTION_ID=...` ou `subscription_id` dans `terraform.tfvars`.
- Un quota d'au moins 4 vCPU pour la famille de la VM dans la région :

  ```bash
  az vm list-usage -l spaincentral -o table | grep -E "Standard DSv[45] Family|Total Regional vCPUs"
  ```

- Les supports de la formation poussés dans un dépôt git lisible en HTTPS sans authentification : c'est `repo_url`, sans valeur par défaut. Le dépôt doit contenir `lab/` à sa racine ; `tps/` et `demos/` peuvent y être poussés plus tard, un `git pull` sur la VM les fait apparaître dans JupyterLab sans redémarrer le lab.
- L'arrêt automatique n'existe pas dans toutes les régions (absent de `spaincentral`) : mettre alors `auto_shutdown_time = ""` et arrêter la VM à la main (section 7).

## 4. Déployer

```bash
cd infra/azure
cp terraform.tfvars.example terraform.tfvars   # renseigner allowed_ssh_cidrs et repo_url
terraform init
terraform plan
terraform apply
```

Votre adresse IP publique, à mettre dans `allowed_ssh_cidrs` suivie de `/32` :

```bash
curl -s -4 https://ifconfig.me
```

`terraform plan` doit annoncer 11 ressources à créer (10 sans l'arrêt automatique). `terraform apply` demande une confirmation, puis rend la main dès que la VM existe.

La préparation de la VM continue ensuite toute seule. Pour attendre la fin et lire le résultat (attendu : `status: done`, puis `OK`) :

```bash
eval "$(terraform output -raw bootstrap_check_command)"
```

En cas d'échec, le journal est sur la VM : `/var/log/kafka-lab-bootstrap.log`.

Pour plusieurs VM (une par binôme), utiliser un espace de travail Terraform et un préfixe par VM :

```bash
terraform workspace new binome2
terraform apply -var name_prefix=kafka-dev-b2
```

## 5. Se connecter au lab

Ouvrir un terminal sur la VM :

```bash
eval "$(terraform output -raw ssh_command)"
```

Ouvrir le tunnel vers les interfaces web (la commande reste ouverte, `Ctrl+C` la ferme) :

```bash
eval "$(terraform output -raw tunnel_command)"
```

Sur le poste du formateur, les ports locaux du tunnel sont préfixés par 1, pour ne pas les confondre avec ceux d'un lab qui tourne en local :

| Interface | Lab Azure (tunnel) | Lab local | Identifiants |
|---|---|---|---|
| JupyterLab | http://localhost:18888/?token=kafka-lab | lien donné par `bash lab/scripts/jupyter-url.sh` | jeton `kafka-lab` sur Azure, jeton tiré au démarrage en local |
| Kafka UI | http://localhost:18080 | http://localhost:8080 | aucun |
| Kibana | http://localhost:15601 | http://localhost:5601 | aucun |
| Keycloak | http://localhost:18180 | http://localhost:8180 | `admin` / `kafka-lab` |
| Grafana | http://localhost:13000 | http://localhost:3000 | `admin` / `kafka-lab` |
| Prometheus | http://localhost:19090 | http://localhost:9090 | aucun |
| Schema Registry | http://localhost:18081 | http://localhost:8081 | aucun |
| Kafka Connect | http://localhost:18083 | http://localhost:8083 | aucun |
| ksqlDB | http://localhost:18088 | http://localhost:8088 | aucun |
| Elasticsearch | http://localhost:19200 | http://localhost:9200 | aucun |

Les ports Kafka ne passent pas par le tunnel : les clients Python tournent sur la VM, dans le conteneur `jupyter` (terminaux et notebooks de JupyterLab).

Le JupyterLab de la VM est protégé par le jeton fixé par `jupyter_token` dans `terraform.tfvars`. L'adresse complète :

```bash
terraform output -raw jupyter_url
```

## 6. Donner l'accès au stagiaire

1. Ajouter son adresse IP publique, suivie de `/32`, à `allowed_ssh_cidrs`, puis `terraform apply` : seule la règle du groupe de sécurité change, la VM continue de tourner.
2. Lui remettre la clé `.ssh/kafka-dev-lab_id_rsa` par un canal sûr, ou ajouter sa clé publique à `~/.ssh/authorized_keys` sur la VM.
3. Il ouvre le tunnel avec les ports d'origine, ceux que citent les énoncés :

   ```bash
   ssh -N -i kafka-dev-lab_id_rsa \
     -L 8888:127.0.0.1:8888 -L 8080:127.0.0.1:8080 -L 5601:127.0.0.1:5601 \
     -L 8180:127.0.0.1:8180 -L 3000:127.0.0.1:3000 \
     kafka@ADRESSE_VM
   ```

4. Lui donner le lien de JupyterLab, jeton compris. Le jeton change à chaque démarrage du conteneur : le lire sur la VM, puis lui envoyer la ligne « Navigateur ».

   ```bash
   ssh -i .ssh/kafka-dev-lab_id_rsa kafka@ADRESSE_VM 'bash ~/kafka-dev/lab/scripts/jupyter-url.sh'
   ```

   Avec `jupyter_token` renseigné à la création de la VM, le jeton est fixe : le lien est celui de la sortie `jupyter_url`, sur le port 8888.

Pour retirer l'accès : enlever l'adresse de `allowed_ssh_cidrs`, puis `terraform apply`.

## 7. Travailler sur la VM, l'arrêter, la supprimer

Les supports sont dans `~/kafka-dev`. Les commandes du lab se lancent depuis `~/kafka-dev/lab`, comme en local (`lab/README.md`).

| Besoin | Commande |
|---|---|
| Vérifier le lab | `bash scripts/validate.sh` |
| Jour 1 seulement | `bash scripts/start.sh core` |
| Tous les services du jour 2 | `bash scripts/start.sh full` |
| Repartir d'un lab vierge | `bash scripts/reset.sh --yes`, puis `bash scripts/start.sh full` |
| Mettre à jour les supports | `git pull` dans `~/kafka-dev` |
| Mettre à jour le lab après un changement d'image (`lab/images/`, version dans `docker-compose.yml`) | `git pull` dans `~/kafka-dev`, puis dans `lab/` : `bash scripts/prepare.sh`, `bash scripts/start.sh full` et `bash scripts/validate.sh` |

Une VM allumée est facturée. Le soir, la libérer ; le lendemain, la rallumer puis redémarrer le lab, qui ne repart pas seul :

```bash
az vm deallocate -g kafka-dev-lab-rg -n kafka-dev-lab-vm
az vm start -g kafka-dev-lab-rg -n kafka-dev-lab-vm
# sur la VM
cd ~/kafka-dev/lab && bash scripts/start.sh full && bash scripts/validate.sh
```

En fin de session, tout supprimer (VM, disque, adresse, réseau, groupe de ressources), puis vérifier :

```bash
terraform destroy
az group exists -n kafka-dev-lab-rg    # attendu : false
```

## 8. Variables

Les valeurs se mettent dans `terraform.tfvars`. `allowed_ssh_cidrs` et `repo_url` sont obligatoires.

| Variable | Défaut | Rôle |
|---|---|---|
| `allowed_ssh_cidrs` | aucun | Adresses autorisées en SSH, en CIDR. `/0` refusé |
| `repo_url` | aucun | Dépôt des supports cloné sur la VM, en lecture anonyme |
| `repo_ref` | `main` | Branche, tag ou commit installé ; un tag fige la version des supports |
| `subscription_id` | `null` | Abonnement Azure ; `null` : lu dans `ARM_SUBSCRIPTION_ID` |
| `location` | `francecentral` | Région Azure |
| `vm_size` | `Standard_D4s_v5` | Taille de la VM : 4 cœurs, 16 Go, x86_64 |
| `os_disk_size_gb` | `64` | Disque système, 40 Go au minimum |
| `name_prefix` | `kafka-dev-lab` | Préfixe des noms de ressources |
| `admin_username` | `kafka` | Compte Linux de la VM |
| `extra_ssh_public_keys` | `[]` | Clés publiques en plus de la clé générée, à la création seulement |
| `lab_mode` | `full` | Mode démarré à la création : `core` ou `full` |
| `start_lab` | `true` | `false` : la VM est préparée, le lab n'est pas démarré |
| `jupyter_token` | chaîne vide | Jeton de JupyterLab ; vide : jeton tiré à chaque démarrage, à lire sur la VM par `bash lab/scripts/jupyter-url.sh` |
| `auto_shutdown_time` | `1900` | Heure de l'arrêt quotidien (HHMM) ; chaîne vide : aucun arrêt |
| `auto_shutdown_timezone` | `Romance Standard Time` | Fuseau de l'arrêt, heure de Paris |
| `tags` | `{}` | Étiquettes ajoutées aux ressources |

`repo_ref`, `lab_mode`, `start_lab`, `jupyter_token` et `extra_ssh_public_keys` ne servent qu'à la création de la VM. Pour rejouer la préparation avec de nouvelles valeurs (tout ce qui a été fait sur la VM est perdu, l'adresse publique est conservée) :

```bash
terraform apply -replace=azurerm_linux_virtual_machine.lab
```

## 9. Sorties

| Sortie | Contenu |
|---|---|
| `public_ip` | Adresse publique de la VM |
| `ssh_command` | Connexion SSH |
| `tunnel_command` | Tunnel vers les interfaces, ports locaux préfixés par 1 |
| `jupyter_url` | Adresse de JupyterLab par le tunnel, jeton compris |
| `bootstrap_check_command` | Attend la fin de la préparation et affiche son résultat |
| `ssh_private_key_path` | Emplacement de la clé privée |

## 10. Lab ou production

| Choix du lab | En production |
|---|---|
| Une VM unique qui porte tout le cluster | Brokers sur des machines et des zones distinctes, ou service géré |
| Clé SSH générée et stockée dans l'état Terraform | Clés personnelles, état distant chiffré |
| Jeton JupyterLab fixe, socket Docker monté dans JupyterLab | Aucun équivalent : outil de formation |
| Accès par tunnel SSH et liste d'adresses IP | Bastion ou VPN, authentification centralisée |

## 11. Non testé

- Aucun `terraform apply` n'a été lancé pour ce lab. La préparation de la VM n'a donc pas été observée avec les nouveaux services, ni sa durée mesurée.
- La construction des images JupyterLab et Kafka Connect sur une VM x86_64 (le lab a été construit et validé sur macOS arm64).
- L'occupation mémoire du mode `full` sur une VM de 16 Go (mesure locale dans `lab/README.md`).
