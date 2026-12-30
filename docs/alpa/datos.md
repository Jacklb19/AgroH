# Datos: cómo se cargan y qué tan completos están

Las fuentes, sus licencias y sus fechas están en [Fuentes de datos](../fuentes_datos.md). El significado de cada columna, en el [diccionario](../diccionario_datos.md).

## Actualizar

```bash
python -m load.migrate                         # deja la base al día; el ETL no migra una base con datos
python run_pipeline.py --once                  # descarga todo, carga y entrena
python run_pipeline.py --once --mode extended  # solo clima, precios, insumos, suelo y censo
python -m validate.auditar_nulos               # comprueba que no queden huecos
```

La primera vez descarga cerca de 40 años de clima y tarda más. Después reutiliza lo guardado en `data/raw/`.

- Cada fuente es un paso independiente. Si una falla, su tabla queda como estaba y el comando termina con código 1.
- Cada tabla se reemplaza en una sola transacción. Si la carga trae menos del 80 % de las filas que había, se rechaza y la tabla queda como estaba.
- La primera carga sobre una base de una versión anterior sí trae menos filas, porque aquella incluía datos simulados. Solo esa vez se agrega `--aceptar-menos`.
- Un cultivo o municipio que no se reconoce detiene la carga con su nombre. Un producto nuevo del SIPSA queda fuera, con un aviso en `logs/etl_run.log`.
- **No se genera ningún dato simulado.** Lo que ninguna fuente publica queda vacío y dice por qué.

Una actualización de prueba conviene hacerla en una base local. Cargar en la base de producción es una decisión del equipo.

## Qué hay cargado (30 de diciembre de 2026)

| Tabla | Filas | Hasta |
|---|---:|---|
| Producción agrícola | 109.878 | 2025 |
| Clima de cada municipio | 268.158 | noviembre de 2026 |
| Lluvia medida en estaciones | 23.381 | octubre de 2026 |
| El Niño / La Niña (ONI) | 1.190 | octubre de 2026 |
| Precios mayoristas | 141.311 | noviembre de 2026 |
| Abastecimiento | 118.177 | noviembre de 2026 |
| Índice de precios de insumos | 26.275 | octubre de 2026 |
| Aptitud del suelo | 22.420 | mapas vigentes |
| Censo agropecuario | 1.121 | 2014 |

## Cómo se llega a cada dato

### Producción (EVA)

Se suman los semestres y las variedades de un mismo cultivo y año. El rendimiento es la producción entre el área cosechada, y queda vacío si no hubo cosecha. La carga anterior recortaba el área cosechada para que no superara la sembrada. En cultivos de dos cosechas al año eso inflaba el rendimiento de 2022 a 2024: el maíz de Saldaña aparecía con 16,7 t/ha en 2022 cuando la EVA reporta 5,6.

La EVA repite muchas cifras de un año a otro: el 56 % de los rendimientos de 2025 es idéntico al anterior. Es una característica de la fuente y afecta lo que un modelo puede aprender. Ver [Modelo de pronóstico](../modelo_pronostico.md).

### Clima de cada municipio

El IDEAM publica en abierto lluvia de estaciones automáticas, que cubren pocos municipios, y las normales de 1991 a 2020. No publica series mensuales de temperatura. Por eso el clima municipal es una **estimación** en la cabecera, y así se presenta:

- **Lluvia:** CHIRPS v3, que combina satélite y estaciones.
- **Temperatura, humedad y sol:** la normal del IDEAM de las estaciones cercanas, llevada a la altitud de la cabecera, más cuánto se apartó ese mes de lo normal según NASA POWER. POWER no sirve sola: sus celdas de 50 km promedian montaña y valle.
- **Sequía:** Índice Estandarizado de Precipitación de tres meses (SPI-3) frente a 1991-2020, con las clases de la Organización Meteorológica Mundial.

Error medio, medido en cada estación sin usarla en el cálculo:

| Variable | Error |
|---|---|
| Temperatura media | 0,60 °C |
| Temperatura máxima | 0,91 °C |
| Temperatura mínima | 0,77 °C |
| Humedad relativa | 3,9 puntos |
| Brillo solar | 0,58 horas al día |
| Lluvia (CHIRPS frente a las normales) | 19,3 mm al mes, con correlación de 0,979 |

El error es el de los valores normales. El de un mes concreto puede ser mayor.

### Lluvia medida en estaciones

Solo quedan los meses con al menos el 90 % de los días y de las lecturas. Se descartan los pluviómetros descompuestos (el de Malpelo llegó a marcar 455.000 mm en un mes) y los tapados, comparándolos con el satélite. La temperatura de esa tabla es estimada y `temperatura_estimada` lo indica.

La fuente tiene dos trampas que inflan la lluvia, y las dos se corrigen: algunos meses repite todas las lecturas, y 28 estaciones tienen dos sensores que miden lo mismo. Se usa uno por mes: el que cubre más días y, si empatan, el más cercano al satélite.

**Meses sin ninguna estación:** enero de 2021; marzo, noviembre y diciembre de 2022; febrero de 2024; febrero y mayo de 2025; julio, agosto y noviembre de 2026. En ellos el IDEAM perdió varios días y ninguna llega al 90 %. El clima de cada municipio no tiene ese hueco.

Cada estación queda en el municipio que declara el IDEAM. Si el nombre no está en DIVIPOLA ni en `config/synonyms_municipios.csv`, queda en la cabecera más cercana y se avisa.

### Regiones

Cada departamento pertenece completo a su región predominante, porque no hay una clasificación oficial y abierta por municipio. Es una simplificación: Pasto y Popayán salen en Pacífico, y Turbo, en Andina. Afecta sobre todo a la lluvia del Pacífico con El Niño: es −8,6 % así, y −5,3 % si sus 106 municipios de más de 1.000 metros se cuentan en la región Andina.

### Precios y abastecimiento

Los precios mayoristas juntan dos consultas del SIPSA: la diaria (36 productos desde 2020) y la mensual (unos 360 desde febrero de 2023). El DANE no publicó abril de 2023, agosto de 2024 ni abril de 2025 en la mensual, y en diciembre de 2024 la repite con cifras distintas; esos meses solo tienen los productos de la diaria. Cada producto apunta al cultivo de la EVA que le corresponde. Los importados y procesados se excluyen.

Por eso el promedio de un cultivo salta en esos meses: entran menos productos, no cambia el precio. En abril de 2023 el maíz pasa de 2.652 a 1.706 pesos por kilogramo solo porque queda un producto de siete. Las series se comparan **por producto**.

**Abastecimiento, meses que faltan:** diciembre de 2020, todo 2021, enero, abril, agosto y diciembre de 2022, enero, abril, agosto y diciembre de 2023, y abril, agosto y diciembre de 2024 y de 2025. El DANE no los publica o entrega una parte mínima: abril de 2024 trae 19.544 toneladas frente a unas 480.000 habituales. Los incompletos se omiten.

De los insumos solo hay un **índice** nacional (enero de 2021 = 100), no pesos.

### Aptitud del suelo

Son los mapas de la UPRA que hay en datos.gov.co para 20 cultivos. Se suma el área de cada clase por municipio. Varios evalúan una sola variedad o sistema, y `alcance` lo dice: el de arroz es el secano mecanizado, así que **no describe el arroz con riego** del Tolima.

## Valores vacíos

`python -m validate.auditar_nulos` busca vacíos, tablas sin datos, meses que faltan o están a medias y filas repetidas, y falla si aparece algo sin explicación. Los únicos vacíos aceptados son:

| Dónde | Por qué |
|---|---|
| `fact_produccion_agricola.rendimiento_t_ha` (2.258 filas) | Ese año no hubo cosecha: no hay rendimiento que calcular |
| Valor real y error de los años pronosticados | Todavía no ocurren |
| Referencia y factores de los años de validación | Solo se usan en los años por venir |
| Commit o ejecución de una versión del modelo | Se entrenó con cambios sin guardar o en un equipo propio |

En las vistas de Power BI no hay ningún vacío, salvo el valor real de los años por venir. Los meses que las fuentes no publicaron no aparecen como filas vacías, sino que no están: conviene saberlo al graficar una serie.

**Lo que no se pudo completar:** Nuevo Belén de Bajirá (27493) no está en el Censo de 2014 ni en los mapas de la UPRA, que son anteriores a su creación. No tiene fila en esas dos tablas. Barrancominas (94343) sí: usa los datos de Mapiripana, el código que tenía antes.

## Trazabilidad

`fuente_dato` guarda de cada fuente la fecha de versión, la de descarga, las filas, una huella SHA-256, la licencia y la completitud. De ahí salen `/api/catalogo`, `/api/calidad` y las fuentes que cita cada versión del modelo.
