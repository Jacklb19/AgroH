# Tableros de Power BI

Los tableros leen las **vistas** de PostgreSQL, nunca las tablas. Las vistas ya traen los nombres, las unidades y los cruces hechos, y ninguna columna sale vacía salvo el valor real de los años que todavía no ocurren.

## 1. Conectar

En Power BI Desktop: **Obtener datos → Base de datos PostgreSQL**, modo **Importar**. Usa el rol `alpa_web`, que solo puede leer (`docs/alpa/base-de-datos.md` dice cómo habilitarlo). La contraseña se escribe en la ventana de Power BI; no la guardes en el `.pbix` ni en el repositorio.

Si el tablero ya existía, después de migrar y recargar la base usa **Actualizar**. Las cuatro vistas anteriores conservan sus nombres y columnas.

Para los colores del proyecto: **Vista → Temas → Examinar temas** y elige `web/powerbi-tema.json`.

## 2. Elegir las vistas

| Tablero | Vistas |
|---|---|
| Producción | `v_dashboard_agro` |
| Pronóstico | `v_pronosticos` |
| Calidad del modelo | `v_predicciones_modelo` |
| Clima y sequía | `v_clima_municipal`, `v_alertas_climaticas`, `v_enso_mensual` |
| Lluvia medida por el IDEAM | `v_monitor_climatico` |
| Mercado | `v_precios_mayoristas`, `v_abastecimiento` |
| Insumos | `v_precios_insumos` |
| Suelo | `v_aptitud_suelo`, `v_censo_agropecuario` |

Las columnas de cada una están en el [diccionario de datos](../docs/diccionario_datos.md).

## 3. Relacionar

- `v_municipio[codigo_divipola]` (uno) → `codigo_divipola` de las demás (varios). Usa los filtros de municipio, departamento y región de `v_municipio`.
- Un calendario por mes para las vistas mensuales y uno por año para `v_dashboard_agro` y `v_pronosticos`.
- **`codigo_divipola` es texto.** Si Power BI lo convierte en número se pierde el cero inicial de Antioquia y Atlántico: cámbialo a *Texto* al importar.
- Para mapas, marca `latitud_centroide` y `longitud_centroide` como latitud y longitud. Es la cabecera del municipio.

## 4. Medidas

El rendimiento **no se promedia**: se divide la producción total entre el área total. El promedio simple le da el mismo peso a una finca que a un municipio arrocero.

```dax
Rendimiento t/ha =
DIVIDE ( SUM ( v_dashboard_agro[produccion_total_ton] ), SUM ( v_dashboard_agro[area_cosechada_ha] ) )

Pronóstico t/ha =            -- un municipio y un cultivo a la vez
CALCULATE ( AVERAGE ( v_pronosticos[rendimiento_predicho] ), v_pronosticos[escenario] = "Neutral" )

Error medio t/ha =
CALCULATE ( AVERAGE ( v_predicciones_modelo[error_absoluto] ), v_predicciones_modelo[tipo] = "backtest" )

Lluvia frente a lo normal % =
DIVIDE ( SUM ( v_clima_municipal[precipitacion_mm] ), SUM ( v_clima_municipal[precipitacion_normal_mm] ) ) - 1

Municipios en sequía =
CALCULATE ( DISTINCTCOUNT ( v_clima_municipal[codigo_divipola] ), v_clima_municipal[spi_3] <= -1 )
```

## 5. Evitar errores frecuentes

| Vista | Cuidado |
|---|---|
| `v_dashboard_agro` | Con `estado_cosecha = "Sin cosecha"` el rendimiento es 0, como lo publica la EVA. La medida de arriba lo maneja; un promedio no |
| `v_pronosticos` | Trae tres filas por municipio, cultivo y año, una por escenario. Filtra siempre `escenario` |
| `v_pronosticos` | No sumes ni compares t/ha de cultivos distintos: el tomate rinde muchas veces más que el café |
| `v_precios_insumos` | Es un índice (enero de 2021 = 100), no pesos. Los `total_…` son índices de grupo: no los mezcles con los insumos |
| `v_alertas_climaticas` | Trae todos los meses, también los normales (`nivel_riesgo = "BAJO"`). Describe lo que ya ocurrió: no es una alerta oficial |
| `v_predicciones_modelo` | `rendimiento_real` y `error_absoluto` están vacíos en los años por venir. Para medir el error, filtra `tipo = "backtest"` |
| `v_clima_municipal` | Es una estimación en la cabecera, no una medición. `docs/alpa/datos.md` trae el error |
| `v_precios_mayoristas` | Es el precio en la central de abastos, no el que recibe quien produce |
| `v_censo_agropecuario` | Es de 2014 |

## 6. Mostrarlos en la página

El reporte actual está publicado con **Archivo → Insertar informe → Publicar en la web** desde la cuenta de Power BI del equipo, y su enlace está en `BASE_PBI`, en `app/components/PageDatos.jsx`.

- Publicar en la web hace el reporte visible para cualquiera. Todos los datos son públicos, pero no incluyas nada más.
- La copia pública se refresca sola al actualizar el modelo semántico en powerbi.com, con hasta una hora de retraso.
- Si el reporte se publica de nuevo desde otra cuenta, cambia el enlace en `BASE_PBI` y el nombre de cada página en la misma lista.
- El `.pbix` no está en el repositorio. Conviene agregarlo sin credenciales para que otra persona del equipo pueda mantenerlo.
