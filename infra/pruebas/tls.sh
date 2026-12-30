#!/usr/bin/env bash
# Comprueba, con un PostgreSQL real, que la web y el ETL solo confían en el certificado de su CA.
# Requiere docker, openssl, python (requirements.txt) y node (npm ci en web/).
#
#   bash infra/pruebas/tls.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1                                   # Git Bash no debe tocar rutas del contenedor ni /CN=...
cd "$(dirname "$0")/../.."
dir=$(mktemp -d)
contenedor="alpa-tls-$$"
trap 'docker rm -f "$contenedor" >/dev/null 2>&1; rm -rf "$dir"' EXIT

# Dos autoridades (la propia y una ajena) y un certificado para "localhost" firmado por la propia.
( cd "$dir"
  printf '[req]\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\n[ca]\nbasicConstraints=critical,CA:TRUE\n[san]\nsubjectAltName=DNS:localhost\n' > openssl.cnf
  export OPENSSL_CONF=openssl.cnf
  for ca in propia ajena; do
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=$ca" -keyout $ca.key -out $ca.pem 2>/dev/null
  done
  openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout servidor.key -out servidor.csr 2>/dev/null
  openssl x509 -req -days 2 -in servidor.csr -CA propia.pem -CAkey propia.key -CAcreateserial \
    -extfile openssl.cnf -extensions san -out servidor.pem 2>/dev/null )

docker create --name "$contenedor" -e POSTGRES_PASSWORD=postgres -p 127.0.0.1::5432 --entrypoint sh postgres:16-alpine -c '
  cp /servidor.* /tmp/ && chown postgres /tmp/servidor.* && chmod 600 /tmp/servidor.key &&
  exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/servidor.pem -c ssl_key_file=/tmp/servidor.key' >/dev/null
( cd "$dir" && docker cp -q servidor.pem "$contenedor:/" && docker cp -q servidor.key "$contenedor:/" )
docker start "$contenedor" >/dev/null
puerto=$(docker port "$contenedor" 5432 | head -1 | sed 's/.*://')
for _ in $(seq 60); do
  docker logs "$contenedor" 2>&1 | grep -q "PostgreSQL init process complete" && docker exec "$contenedor" pg_isready -q && break
  sleep 0.5
done

export DB_PORT=$puerto DB_NAME=postgres DB_USER=postgres DB_PASSWORD=postgres
export SUPABASE_DB_PORT=$puerto SUPABASE_DB_NAME=postgres SUPABASE_DB_USER=postgres SUPABASE_DB_PASSWORD=postgres
etl='from sqlalchemy import text
from load.db import get_engine
with get_engine().connect() as c: print(c.execute(text("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")).scalar())'
web='import { consultar } from "./web/lib/db.js";
const [r] = await consultar("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()");
console.log(r.ssl); await globalThis._alpaPool.end();'

cas=$(cd "$dir" && { pwd -W 2>/dev/null || pwd; })          # en Git Bash, la ruta tal como la ve Windows
fallos=0
comprobar() {  # esperado(conecta|rechaza) host modo CA descripción
  for cliente in etl web; do
    if [ $cliente = etl ]; then orden=(python -c "$etl"); else orden=(node --input-type=module -e "$web"); fi
    if DB_HOST=$2 SUPABASE_DB_HOST=$2 DB_SSL=$3 DB_SSL_CA="$cas/$4.pem" "${orden[@]}" 2>"$dir/error.txt" | grep -qi '^true'; then r=conecta; else r=rechaza; fi
    # Un rechazo solo vale si lo causó el certificado, no otro fallo.
    if [ $r = rechaza ] && ! grep -qiE 'certificate|altnames' "$dir/error.txt"; then r="falla por otra causa"; tail -3 "$dir/error.txt"; fi
    [ "$r" = "$1" ] && marca="✓" || { marca="✗"; fallos=$((fallos + 1)); }
    echo "  $marca $cliente · $5: $r"
  done
}
echo "PostgreSQL con TLS en el puerto $puerto"
comprobar conecta localhost verify-full propia "verify-full con la CA correcta"
comprobar rechaza localhost verify-full ajena  "verify-full con otra CA"
comprobar rechaza localhost verify-ca   ajena  "verify-ca con otra CA"
comprobar rechaza 127.0.0.1 verify-full propia "verify-full con un nombre que no está en el certificado"
comprobar conecta 127.0.0.1 verify-ca   propia "verify-ca no mira el nombre"
[ $fallos = 0 ] && echo "Todo correcto." || { echo "$fallos comprobaciones fallaron."; exit 1; }
