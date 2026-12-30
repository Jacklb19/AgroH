# Guion del video de Alpa

Voz principal: narrador colombiano. Segunda voz (**A**): una asesora ilustrada, que no representa a una persona real.
Se escribe como se dice: las cifras de la voz van redondeadas y la pantalla muestra la cifra exacta.

| # | Escena | Voz |
|---|---|---|
| 1 | relieve | Colombia siembra desde la orilla del mar hasta la montaña fría. Y el clima no le llega igual a todos. |
| 2 | seco | Hoy El Niño está activo. En noviembre, 675 de los 1.122 municipios estaban en sequía, según la lluvia de los últimos tres meses. |
| 3 | asesora | Ahora ponte en el lugar de quien asesora a los productores en una alcaldía o en una secretaría de agricultura. **A:** No puedo visitar todo a la vez. ¿Por dónde empiezo? |
| 4 | disperso | La información existe, pero está regada: la producción en un portal, la lluvia en otro, los precios en otro. Y cada uno con sus propios códigos y nombres. |
| 5 | alpa | Para eso hicimos Alpa: un solo lugar que reúne los datos públicos del campo y ayuda a decidir qué revisar primero. |
| 6 | prioridades | Todo empieza con una lista. Arriba quedan los casos en los que ni el valor más alto del pronóstico alcanza el último rendimiento conocido. Son muy pocos, y ahí conviene mirar primero. |
| 7 | pronostico | Luego eliges un municipio y un cultivo. Maíz en El Espinal, Tolima: para 2026 se esperan 5,1 toneladas por hectárea, dentro de un rango de 4,4 a 6,3. En 2025 fueron 5,1. Aquí basta con monitorear. |
| 8 | porque | Y no tienes que creerle a ciegas: Alpa muestra qué movió el resultado y de dónde salió cada dato, con su fuente y su fecha. |
| 9 | datos | También están los precios mayoristas, los insumos, la lluvia, la sequía y las gráficas para explorar el país. |
| 10 | asistente | **A:** ¿Qué rendimiento se espera para maíz en El Espinal? — El asistente está hecho para entender preguntas así y responder con esos mismos datos. Y si algo no está, decirlo, no inventarlo. |
| 11 | modelo | ¿Y cómo lo calcula? El modelo aprende sobre todo de las cosechas de 2019 a 2025, y también del clima habitual y del suelo de cada municipio. Con eso pronostica más de dieciséis mil combinaciones de municipio y cultivo. |
| 12 | prueba | Para probarlo, lo entrenamos con los años anteriores y lo comparamos con 2025. Frente a repetir la última cifra, el error cuadrático bajó un 11 %, porque evita errores grandes. Y el rango contuvo el valor real en casi el 97 % de los casos. |
| 13 | limites | También decimos lo que no logra. En error promedio, todavía no le gana a repetir el dato anterior. No ve una granizada ni una plaga. Y con siete años de cosechas, no puede medir cuánto pega El Niño. Alpa ordena qué revisar, con una regla que todavía debe validar un técnico. No es una alerta oficial ni reemplaza a quien conoce la finca. |
| 14 | recorrido | Por dentro es un solo recorrido: datos abiertos, limpieza, modelo, API y página. La arquitectura para Huawei Cloud ya está preparada. Ensayamos en local el despliegue y el entrenamiento, y falta llevarlos a la nube. |
| 15 | cierre | Nadie puede adivinar una cosecha. Pero sí podemos saber por dónde empezar. Alpa: datos abiertos para mirar primero donde más importa. |

## De dónde sale cada afirmación

| Afirmación | Respaldo |
|---|---|
| El Niño activo; ONI +2,73 °C, sep–nov 2026 | NOAA; la página lo rotula «octubre de 2026» |
| 675 de 1.122 municipios en sequía (SPI-3 ≤ −1) en noviembre de 2026; por debajo de lo normal (SPI-3 < 0) hay 989 | `docs/planteamiento_problema.md`; recalculado con `clean/clima_municipal.py` y CHIRPS v3 |
| Datos en portales distintos, con códigos y nombres distintos | `docs/planteamiento_problema.md` |
| Regla de la lista: límite superior por debajo del último rendimiento | página «Qué revisar primero» |
| 8 pronósticos de 32.538 quedan arriba (se lee de la captura); el mapa muestra 7 puntos porque Curumaní sale dos veces | página «Qué revisar primero» y API pública `/api/prioridades` |
| La regla aún debe validarla un técnico | página «Qué revisar primero», `docs/conclusiones.md` |
| El mismo lugar con tres nombres: «73268 · Espinal», estación «0021185090 · NATAIMA», «Espinal, Fedearroz» | EVA (UPRA), catálogo de estaciones del IDEAM, precios del DANE |
| Pesa más la historia de cosechas que el clima habitual (1991-2020) y el suelo | tabla de variables de `docs/modelo_pronostico.md` |
| El Espinal, maíz: 5,09 (4,3604 a 6,3465, o sea 4,4 a 6,3); 2025: 5,13; «Monitorear» | API pública `/api/prediccion`; los límites sin redondear, `web/public/datos/pronostico.parquet` de AgroIA |
| 16.269 combinaciones, 158 cultivos, 1.102 municipios | página y `docs/modelo_pronostico.md` |
| RMSE 3,21 frente a 3,61 (−11 %); MAE 0,76 frente a 0,74; rango 96,8 %, y 92,7 % donde la cifra cambió; 15.355 casos | `docs/modelo_pronostico.md`, `docs/conclusiones.md` |
| No ve granizo ni plagas; siete años no bastan para medir El Niño | página «Cómo funciona», `docs/conclusiones.md` |
| Huawei Cloud: nada desplegado; despliegue y entrenamiento ensayados en local; CodeArts sin ejecutar | `docs/alpa/despliegue.md`, `docs/alpa/modelarts.md` |

2025 no es una prueba del todo ciega, así que el video dice «lo comparamos con 2025», no «prueba ciega».
