---
name: desplegar-alpa
description: Publica una versión de la web de Alpa en la ECS, comprueba que funciona, vuelve a la anterior y reúne la evidencia del despliegue. Usar cuando pidan desplegar, publicar, revertir o saber qué versión está activa.
---

# Desplegar Alpa

La guía completa es `docs/alpa/despliegue.md`. Todo se hace con `infra/ecs/desplegar.sh`, que en el servidor está en `/opt/alpa`.

## Antes de publicar

1. Confirma con la persona qué commit se publica. La etiqueta de la imagen es el commit completo (`git rev-parse HEAD`).
2. Comprueba que el CI de ese commit terminó bien.
3. Si el commit trae migraciones nuevas en `load/migrations/`, la base se actualiza primero: `docs/alpa/base-de-datos.md`.

## Publicar

```bash
ssh root@<ip> 'cd /opt/alpa && ./desplegar.sh <commit>'
```

El guion prueba la imagen sin visitas, la publica, comprueba el HTTPS y, si algo falla, deja la versión anterior. No repitas el comando a ciegas: si termina con error, lee el motivo que imprime y explícalo.

## Comprobar, volver atrás y consultar

```bash
cd web && BASE_URL=https://<dominio> VERSION_ESPERADA=<primeros 12 caracteres del commit> npm run test:api
ssh root@<ip> 'cd /opt/alpa && ./desplegar.sh --volver'
ssh root@<ip> 'cd /opt/alpa && ./desplegar.sh --estado'
```

## Reglas

- Nunca muestres ni copies el contenido de `.env`, `terraform.tfvars` o el estado de Terraform.
- No ejecutes `terraform apply` ni `terraform destroy` sin que la persona haya revisado el plan y lo apruebe: crean o borran recursos que se cobran.
- No abras el puerto 22 ni el 5432 a Internet.
- Da por hecho un despliegue solo después de ver pasar la prueba de humo contra el dominio.
- Anota el resultado en el registro de `docs/alpa/despliegue.md`, sin direcciones IP, identificadores de cuenta ni claves.
