# Configuration de JupyterLab dans le lab (montee dans /etc/jupyter).
import os

c = get_config()  # noqa: F821

# [LAB] aucune authentification par defaut : port publie sur 127.0.0.1 seulement.
# JUPYTER_TOKEN, facultatif, protege le serveur par un jeton. VS Code en a besoin :
# sans jeton, il n'obtient pas de cookie XSRF et la creation du noyau est refusee (403).
c.IdentityProvider.token = os.environ.get("JUPYTER_TOKEN", "")
c.ServerApp.password = ""

# Les participants ne voient que tps/ et demos/, montes dans /notebooks par
# docker-compose.yml : notebooks, fichiers Python et terminaux y travaillent.
# Le conteneur ne recoit rien d'autre de la formation que le module labkafka, les
# donnees et le certificat de la CA, au chemin qu'ils ont sur l'hote.
c.ServerApp.root_dir = "/notebooks"

# *.source.py : sources des notebooks de demonstration, generes par build_notebooks.py.
# Les sources des TP sont hors de JupyterLab, dans formateur/tps/sources/.
c.ContentsManager.hide_globs = ["__pycache__", "*.pyc", "*.pyo", ".DS_Store", "*~", ".gitkeep",
                                 "*.source.py"]

# Les corriges des TP sont publies apres la formation, dans corriges/. Le dossier est
# toujours monte, vide avant la publication : il apparait dans JupyterLab, a cote de
# tps/ et demos/, des qu'il contient quelque chose.
_corriges = os.path.join(os.environ.get("FORMATION_DIR", "/formation"), "corriges")
if (os.path.isdir(_corriges) and any(not n.startswith(".") for n in os.listdir(_corriges))
        and not os.path.lexists("/notebooks/corriges")):
    os.symlink(_corriges, "/notebooks/corriges")

# Terminaux de JupyterLab : bash, ouvert dans /notebooks.
c.ServerApp.terminado_settings = {"shell_command": ["/bin/bash"]}
