# Contrato de la API del pronóstico

Lo acuerdan producto (tarjeta de revisión), datos (versión y procedencia) y plataforma (rutas). Si cambia un campo, el PR lo dice y lo revisan los tres. La especificación completa de las rutas está en `/api/openapi`.

## Recorrido

1. `GET /api/municipios` → `[{ id, nombre, departamento }]`, solo municipios con pronóstico.
2. `GET /api/cultivos?muni=<DIVIPOLA>` → `[{ id, nombre, ciclo }]`, solo cultivos con pronóstico en ese municipio.
3. `POST /api/prediccion` con `{ id_municipio, id_cultivo, anio }`.

`id_municipio` es el código DIVIPOLA **como texto de cinco dígitos**: enviado como número pierde el cero inicial (`05001` → `5001`) y se rechaza. `id_cultivo` y `anio` son enteros; también se aceptan como texto (`"87"`).

## Respuestas de `/api/prediccion`

| Caso | HTTP | Cuerpo |
|---|---|---|
| Hay pronóstico | 200 | pronóstico, evidencia y prioridad |
| Combinación válida sin pronóstico | 200 | `sin_datos: true` y `motivo` |
| Entrada inválida | 400 | `error` con el motivo |
| PostgreSQL no disponible | 503 | `error` genérico y `request_id` |

Nunca se rellena un valor que falte. El detalle de un fallo queda en el registro del servidor con el mismo `request_id`.

### Pronóstico

| Campo | Contenido |
|---|---|
| `municipio`, `cultivo`, `anio` | la combinación consultada |
| `yhat`, `low`, `high` | rendimiento esperado y rango probable del 90 %, en t/ha |
| `escenarios[]` | `escenario` (`Neutral`, `El Niño`, `La Niña`), `yhat`, `low`, `high` |
| `historia[]` | `anio`, `real` (producción ÷ área cosechada; `null` si no hubo cosecha) y `backtest` |
| `ultimo_real` | último rendimiento publicado en la EVA: `{ anio, valor }` o `null` |

### `evidencia`

| Campo | Contenido |
|---|---|
| `version_modelo` | versión activa en `model_version` |
| `fecha_corte` | `YYYY-MM-DD`: hasta cuándo había información al hacer el pronóstico. No es el año pronosticado |
| `unidad` | siempre `t/ha` |
| `fuentes[]` | `nombre`, `fecha_disponible` (`YYYY-MM-DD`) y `referencia` |

Lo que la versión no registró llega como `null` o lista vacía.

### `prioridad_revision`

| `nivel` | Cuándo |
|---|---|
| `revisar` | `high` es menor que `referencia_t_ha`: ni el límite superior del pronóstico alcanza el rendimiento observado de referencia |
| `monitorear` | hay evidencia completa y no se cumple lo anterior |
| `sin_evidencia` | falta la versión, el corte, la procedencia, la referencia o el rango. `motivo` dice qué falta y `referencia_t_ha` es `null` |

`referencia_t_ha` es el último rendimiento observado que el modelo aceptó y que ya se conocía en la fecha de corte, y `referencia_anio` su año. La guarda el entrenador en `pred_pronostico`; la API no la deduce. Puede ser distinta de `ultimo_real`, que es el último valor de la EVA tal como se publicó, aunque el modelo lo haya descartado por parecer un error de reporte.

`referencia_anio` puede ser de varios años atrás si el municipio dejó de reportar ese cultivo. Por eso aparece también en `motivo` y la interfaz debe mostrarlo.

**Condición para que haya prioridad:** el entrenador tiene que guardar `fecha_corte` y `fuentes` en `model_version`, y `referencia_t_ha` y `referencia_anio` en `pred_pronostico`. En una versión que no los tenga, todos los pronósticos responden `sin_evidencia`.

La prioridad ordena qué revisar primero. No es una alerta agronómica ni una recomendación, y **la regla está pendiente de validar con un técnico** antes de presentarla como definitiva.

## Ejemplos

Con cifras inventadas, **no son evidencia del concurso**. Cada archivo trae la petición, el código HTTP y la respuesta exacta:

- [`prediccion-disponible.json`](ejemplos/prediccion-disponible.json)
- [`prediccion-sin-datos.json`](ejemplos/prediccion-sin-datos.json)
- [`prediccion-falla-bd.json`](ejemplos/prediccion-falla-bd.json)

Las pruebas los comparan con la API real, así que no pueden quedar desactualizados. Para reproducirlos en la interfaz:

```bash
docker compose up -d db
python -m load.migrate
python -m load.semilla_prueba      # datos sintéticos; solo en una base local y vacía
cd web && npm ci && npm run dev
```

La semilla trae los cuatro casos para maíz: Espinal (`monitorear`), Saldaña (`revisar`), Flandes (`sin_datos`) e Ibagué (`sin_evidencia`). Para ver el fallo de la base: `docker compose stop db`.

En la semilla son sintéticos todos los rendimientos, el clima, los precios y las métricas. Son reales los códigos, nombres y coordenadas aproximadas de los municipios.

## Pruebas

```bash
cd web
npm run build && npm test                              # contra la base con la semilla (variables DB_*)
BASE_URL=https://… npm run test:api                    # prueba de humo de un servidor publicado
BASE_URL=https://… npm run test:api -- --bd-caida      # con PostgreSQL detenido
```
