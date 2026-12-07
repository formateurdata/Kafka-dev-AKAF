#!/usr/bin/env bash
# ------------------------------------------------------------------
# Affiche les liens de JupyterLab, jeton compris.
#
# Usage : scripts/jupyter-url.sh
#
# Sans JUPYTER_TOKEN dans .env, JupyterLab tire un jeton a chaque demarrage
# de son conteneur : relancer ce script apres chaque demarrage du lab.
#
# Le lien pour VS Code est aussi copie dans le presse-papiers quand le
# poste le permet (pbcopy, wl-copy, xclip ou clip.exe). Dans VS Code :
# selecteur de noyau > Select Another Kernel > Existing Jupyter Server,
# puis coller le lien.
# ------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/lib.sh"

token="$(jupyter_token)" || true
[[ -n "$token" ]] || die "JupyterLab ne repond pas : demarrer le lab (scripts/start.sh), puis relancer ce script."

base="http://localhost:${JUPYTER_PORT}"
vscode="$base/?token=$token"
echo "Navigateur : $base/lab?token=$token"
echo "VS Code    : $vscode"

for copier in pbcopy wl-copy "xclip -selection clipboard" clip.exe; do
  if command -v "${copier%% *}" >/dev/null 2>&1; then
    # shellcheck disable=SC2086
    if printf '%s' "$vscode" | $copier 2>/dev/null; then
      echo "Le lien pour VS Code est dans le presse-papiers."
    fi
    break
  fi
done
