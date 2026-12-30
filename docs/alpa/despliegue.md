# Despliegue en Huawei Cloud

> **Estado: todavía no se ha desplegado nada en Huawei Cloud.** El recorrido completo está probado en local con la misma imagen y los mismos guiones. [Qué está probado y qué falta](#qué-está-probado-y-qué-falta) lo detalla.

```
navegador ──HTTPS──▶ ECS (Caddy ▶ web) ──TLS, red privada──▶ RDS PostgreSQL
                       ▲
CodeArts: Build ──▶ SWR (imagen por commit) ──▶ Deploy
```

| Carpeta | Contenido |
|---|---|
| `web/Dockerfile` | Imagen de la web. No lleva configuración ni claves |
| `infra/terraform/` | Red, servidor, base, registro de imágenes y bucket |
| `infra/ecs/` | Lo que se copia al servidor: `compose.yaml`, `Caddyfile`, `.env` y `desplegar.sh` |
| `.cloudbuild/` | Compilación y pipeline de CodeArts |
| `.codeartsdoer/skills/desplegar-alpa/` | Instrucciones para el agente de CodeArts |
| `infra/pruebas/despliegue.sh` | Ensayo completo en local; también corre en el CI |

## Qué necesita de una persona

Nada de esto lo puede hacer un guion ni un agente:

- [ ] Cuenta de Huawei Cloud verificada, con medio de pago o cupón del concurso. El servidor, la base, la IP pública y el tráfico **se cobran mientras existan**.
- [ ] Usuario de IAM con clave de acceso (AK/SK) para Terraform. No usar la cuenta principal.
- [ ] Un dominio o subdominio que se pueda apuntar a la IP del servidor. Sin él no hay certificado público.
- [ ] Clave SSH RSA: `ssh-keygen -m PEM -t rsa -b 4096 -f alpa_despliegue` (CodeArts no acepta el formato OPENSSH ni frase de paso).
- [ ] Clave de Anthropic o Groq, si la demo lleva asistente.
- [ ] Revisar y aprobar el plan de Terraform antes de aplicarlo.

Las claves van en variables de entorno o en el `.env` del servidor. Nunca en el repositorio, en un chat ni en una captura.

## 1. Crear la infraestructura

La región por defecto es `sa-brazil-1` (São Paulo): en Santiago CodeArts no se conecta con GitHub.

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars     # completar; origenes_ssh es tu IP pública con /32
export HW_ACCESS_KEY=… HW_SECRET_KEY=… TF_VAR_clave_base=…
terraform init
terraform plan -out plan.bin                     # revisar qué crea antes de seguir
terraform apply plan.bin
terraform output
```

El estado (`terraform.tfstate`) guarda la contraseña de la base sin cifrar: se queda en el equipo de una sola persona y git lo ignora. `plan.bin` también la lleva; bórralo al terminar. Al acabar el concurso, `terraform destroy` elimina los recursos y sus cobros.

Apunta el dominio a `ip_publica` antes del paso 3.

## 2. Preparar la base

La base no tiene dirección pública; se llega por un túnel a través del servidor. Descarga la CA en la consola de RDS (*Connectivity & Security*, junto a SSL) y guarda `ca.pem`.

```bash
ssh -N -L 55433:<ip de base_de_datos>:5432 root@<ip_publica>      # dejar abierto en otra terminal

export SUPABASE_DB_HOST=localhost SUPABASE_DB_PORT=55433 SUPABASE_DB_NAME=alpa SUPABASE_DB_USER=root SUPABASE_DB_PASSWORD=…
export DB_SSL=verify-ca DB_SSL_CA=ca.pem
# aquí se restaura la copia de los datos; ver Base de datos > Roles
python -m load.migrate
ALPA_WEB_PASSWORD=… python -m load.migrate --clave-rol alpa_web
```

Los datos salen de una copia de la base actual y se restauran **antes** de `load.migrate`: [Base de datos](base-de-datos.md#roles) explica por qué. No cargues la semilla sintética: con el túnel la base parece local y el guion no lo distingue.

## 3. Preparar el servidor (una vez)

```bash
scp infra/ecs/{compose.yaml,Caddyfile,desplegar.sh,.env.example} root@<ip_publica>:/opt/alpa/
scp ca.pem root@<ip_publica>:/opt/alpa/rds-ca.pem
ssh root@<ip_publica>
cd /opt/alpa && cp .env.example .env && chmod 600 .env && chmod 644 rds-ca.pem && chmod +x desplegar.sh
nano .env
docker login …        # SWR > Generate Login Command
```

`rds-ca.pem` es público y debe ser legible: el contenedor no corre como root. El inicio de sesión que genera la consola es temporal; para CodeArts usa el [de larga duración](https://support.huaweicloud.com/intl/en-us/usermanual-swr/swr_01_1000.html).

## 4. Publicar una versión

Con CodeArts la imagen se construye sola. A mano, desde un commit ya subido y con el CI en verde:

```bash
commit=$(git rev-parse HEAD)
docker buildx build --provenance=false --platform linux/amd64 --build-arg APP_VERSION=$commit \
  -t <imagen>:$commit --output=type=image,push=true,oci-mediatypes=false web
ssh root@<ip_publica> "cd /opt/alpa && ./desplegar.sh $commit"
```

SWR rechaza el formato OCI, por eso las opciones `--provenance=false` y `oci-mediatypes=false`.

`desplegar.sh` hace esto:

1. Arranca la imagen nueva junto a la que está sirviendo, sin visitas, y le corre la prueba de humo del piloto.
2. Si pasa, la publica. Las peticiones que llegan durante el cambio esperan.
3. Comprueba por HTTPS que responde el commit pedido.
4. Si falla en 1, los visitantes no lo notan. Si falla en 2 o 3, restaura la versión anterior; en ese caso sí hay un corte (33 segundos en el ensayo).

Comprobación desde fuera:

```bash
cd web && BASE_URL=https://<dominio> VERSION_ESPERADA=${commit:0:12} npm run test:api
```

## 5. Volver atrás

```bash
./desplegar.sh --estado      # versión activa, anterior e historial
./desplegar.sh --volver      # publica la anterior
./desplegar.sh <commit>      # publica cualquier otra que siga en SWR
```

Esto cambia solo la web. Las migraciones de la base no se deshacen solas: ver [Base de datos](base-de-datos.md#cómo-se-organiza).

## 6. Automatizar con CodeArts

Los YAML de CodeArts solo funcionan con el código en CodeArts Repo, así que ese repositorio es un segundo remoto. No actives su sincronización programada: lo deja en solo lectura.

1. **Repo:** crear el repositorio y subir `main`: `git remote add codearts <dirección>` y `git push codearts main`.
2. **Build:** completar los dos valores entre `< >` de `.cloudbuild/build.yml` y crear una tarea que lo use.
3. **Deploy:** agregar `159.138.214.24/32` a `origenes_ssh` y aplicar; registrar el servidor con la clave SSH; crear una aplicación con el parámetro `version` y un paso *Run Shell Commands*: `cd /opt/alpa && ./desplegar.sh ${version}`.
4. **Pipeline:** poner en `.cloudbuild/pipeline.yml` los identificadores de las dos tareas y crearla en modo YAML con ese archivo y el alias `web`.

Si `desplegar.sh` termina con error, el paso y la pipeline deben quedar en rojo, aunque la demo siga en pie con la versión anterior.

## 7. Evidencia para el concurso

Una fila por despliegue. Se puede publicar porque no lleva direcciones IP, identificadores de cuenta o proyecto, nombres de usuario ni claves; tápalos también en las capturas.

| Fecha (UTC) | Región | Commit | Ejecución de la pipeline | Trabajo de ModelArts | Prueba de humo | Resultado |
|---|---|---|---|---|---|---|
| — | — | — | — | — | — | *Ninguno todavía* |

| Dato | De dónde sale |
|---|---|
| Fecha, commit y resultado | `./desplegar.sh --estado` |
| Región | `terraform output region` |
| Ejecución de la pipeline | Número de ejecución en CodeArts Pipeline |
| Trabajo de ModelArts | Id del trabajo de entrenamiento (`metadata.id` en la API) |
| Prueba de humo | Última línea de `npm run test:api` contra el dominio |

Capturas que conviene guardar: pipeline en verde, imagen en SWR con el commit, `/api/health` en el navegador con el candado y el mismo commit, y la regla de seguridad que solo deja entrar a la base desde la web.

## Qué está probado y qué falta

`bash infra/pruebas/despliegue.sh` repite toda la primera columna en unos tres minutos, sin cuenta. Necesita Docker, Python y curl.

| | Probado en local | Falta en Huawei Cloud |
|---|---|---|
| Imagen | Se construye, corre sin root y con el sistema de archivos de solo lectura, y no lleva configuración | Publicarla en SWR |
| HTTPS | Caddy con una CA local; la prueba de humo verifica el certificado | Certificado público con el dominio real |
| Base | PostgreSQL 16 con TLS y `verify-full`; la web entra como `alpa_web`, no modifica datos y se recupera si la base se cae | RDS: `verify-ca` por IP, permisos de `root` para migrar y restauración de los datos |
| Despliegue | Publicar, rechazar una imagen rota, restaurar sola y volver a mano | En la ECS |
| Límite del asistente | Un visitante no lo evade con encabezados inventados | — |
| Terraform | Formato, validación y prueba con un proveedor simulado | `plan` y `apply`: tamaños, imagen de Ubuntu y versiones disponibles en la región |
| CodeArts | Nada: los YAML y la habilidad siguen la documentación oficial, pero no se han ejecutado | Todo |

Si un tamaño o una versión no existe en la región, `terraform plan` lo dice; se ajusta en `terraform.tfvars` con `servidor` y `base`.
