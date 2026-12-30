#!/usr/bin/env bash
# Entrena con la imagen de ModelArts en este equipo, tal como lo haría el servicio: sin red, sin base de datos, con el
# usuario 1000 y las rutas entregadas de las dos formas posibles.
#
#   python -m models.versiones exportar datos_modelo
#   bash infra/pruebas/modelarts.sh datos_modelo version_modelo
set -euo pipefail
export MSYS_NO_PATHCONV=1                                   # Git Bash no debe tocar rutas del contenedor
[ $# -eq 2 ] || { echo "Uso: $0 CARPETA_DE_DATOS CARPETA_DE_SALIDA" >&2; exit 2; }
ruta() { (cd "$1" && { pwd -W 2>/dev/null || pwd; }); }     # en Windows, la ruta que entiende Docker
mkdir -p "$2"
datos=$(ruta "$1") salida=$(ruta "$2")
cd "$(dirname "$0")/../.."
commit=$(git rev-parse HEAD)
imagen="alpa-modelo:$commit"

docker build --quiet --platform linux/amd64 --file infra/modelarts/Dockerfile --build-arg COMMIT_CODIGO="$commit" --tag "$imagen" . >/dev/null
[ "$(docker run --rm "$imagen" id -u)" = 1000 ] || { echo "La imagen no corre con el usuario 1000." >&2; exit 1; }

correr() { docker run --rm --network none --volume "$datos:/entrada:ro" --volume "$salida:/salida" "$@"; }
if correr "$imagen" 2>/dev/null; then echo "Sin rutas debía fallar." >&2; exit 1; fi
correr "$imagen" python /home/ma-user/entrenar.py --data_url=/entrada --train_url=/salida --otro=1
rm "$salida"/version.json "$salida"/pronosticos.parquet
correr --env data_url=/entrada --env train_url=/salida "$imagen" >/dev/null
grep -q "\"commit_codigo\": \"$commit\"" "$salida/version.json" || { echo "La versión no dice con qué commit se entrenó." >&2; exit 1; }
echo "Versión lista en $2 ($(docker image inspect --format '{{.Size}}' "$imagen" | awk '{printf "%.0f MB", $1/1e6}') de imagen)."
