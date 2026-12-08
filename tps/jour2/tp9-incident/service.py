"""Lance et arrête le service Facturation du TP 9 et le générateur de commandes. Fourni.

Dans un terminal de JupyterLab, depuis ce dossier :

    uv run service.py demarrer      le générateur et les trois instances de facturation.py
    uv run service.py redemarrer    arrête puis relance les trois instances : après une correction
    uv run service.py etat          ce qui tourne, et la dernière ligne de chaque journal
    uv run service.py arreter       arrête tout

Les processus tournent en arrière-plan. Leurs journaux sont dans journaux/ :

    tail -n 20 journaux/facturation-1.log
"""
import os
import signal
import subprocess
import sys
import time

ICI = os.path.dirname(os.path.abspath(__file__))
JOURNAUX = os.path.join(ICI, "journaux")
INSTANCES = {f"facturation-{n}": ["facturation.py", str(n)] for n in (1, 2, 3)}
GENERATEUR = {"generateur": ["generateur.py"]}


def pid(nom):
    """Numéro du processus s'il tourne encore, sinon None."""
    try:
        with open(os.path.join(JOURNAUX, nom + ".pid"), encoding="utf-8") as f:
            numero = int(f.read())
        with open(f"/proc/{numero}/cmdline", encoding="utf-8") as f:
            return numero if INSTANCES.get(nom, GENERATEUR.get(nom))[0] in f.read() else None
    except (OSError, ValueError):
        return None


def lancer(nom, commande):
    if pid(nom):
        print(f"{nom} tourne déjà")
        return
    os.makedirs(JOURNAUX, exist_ok=True)
    with open(os.path.join(JOURNAUX, nom + ".log"), "a", encoding="utf-8") as sortie:
        processus = subprocess.Popen(
            [sys.executable, "-u", *commande], cwd=ICI, stdout=sortie, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, start_new_session=True,
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))
    with open(os.path.join(JOURNAUX, nom + ".pid"), "w", encoding="utf-8") as f:
        f.write(str(processus.pid))
    print(f"{nom} lancé, journal : journaux/{nom}.log")


def arreter(noms):
    """Arrête proprement (l'équivalent de Ctrl+C), et attend la fin des processus."""
    en_cours = {nom: pid(nom) for nom in noms if pid(nom)}
    for numero in en_cours.values():
        os.kill(numero, signal.SIGINT)
    limite = time.time() + 20
    while any(pid(nom) for nom in en_cours) and time.time() < limite:
        time.sleep(0.5)
    for nom in en_cours:
        if pid(nom):
            os.kill(pid(nom), signal.SIGKILL)
            print(f"{nom} ne s'arrêtait pas : tué. Le groupe l'oubliera dans 45 secondes.")
        else:
            print(f"{nom} arrêté")


def derniere_ligne(nom):
    try:
        with open(os.path.join(JOURNAUX, nom + ".log"), encoding="utf-8") as f:
            lignes = f.read().splitlines()
        return lignes[-1] if lignes else "(journal vide)"
    except OSError:
        return "(pas de journal)"


def effacer_journaux():
    for nom in list(INSTANCES) + list(GENERATEUR):
        chemin = os.path.join(JOURNAUX, nom + ".log")
        if os.path.exists(chemin):
            os.remove(chemin)


action = sys.argv[1] if len(sys.argv) > 1 else ""
if action == "demarrer":
    effacer_journaux()
    for nom, commande in {**GENERATEUR, **INSTANCES}.items():
        lancer(nom, commande)
elif action == "redemarrer":
    arreter(INSTANCES)
    for nom, commande in INSTANCES.items():
        lancer(nom, commande)
elif action == "etat":
    for nom in list(GENERATEUR) + list(INSTANCES):
        print(f"{nom:14} {'en marche' if pid(nom) else 'arrêté':10} {derniere_ligne(nom)}")
elif action == "arreter":
    arreter(list(INSTANCES) + list(GENERATEUR))
else:
    sys.exit(__doc__)
