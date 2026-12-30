# Revisión

Una persona o un agente que no hizo el video debe poder repetir esto. Fecha: 30 de diciembre de 2026.

## Cómo se revisó

1. Un agente independiente comparó el video con la página, la API pública y los documentos, y dejó una lista de hallazgos.
2. Se corrigió, se volvió a renderizar todo y se repitieron las medidas.
3. Con la página nueva ya publicada (`1110eb3`, modelo versión 3) se actualizó el video y se comparó cada cifra con ella.

**El sonido se midió, no se escuchó.** Falta que una persona lo oiga completo.

## Qué se encontró y qué se hizo

| Hallazgo | Corrección |
|---|---|
| El cierre señalaba El Espinal como «por dónde empezar», y el video dice que allí basta con monitorear | Señala el municipio de la lista más cercano al valle del Magdalena; hoy es La Peña, Cundinamarca |
| La lista aparecía sobre la mancha de sequía, como si saliera de ella | La sequía se apaga antes; la regla no la usa |
| No se decía que la regla sigue sin validar | Lo dicen la voz y la pantalla (143 a 152 s) |
| «Aprende de las cosechas, del clima y del suelo» les daba el mismo peso | «Sobre todo de las cosechas, y también del clima habitual y del suelo» |
| Las cifras de lluvia por región salían un segundo y sin que la voz las nombrara | Se quitaron |
| Subtítulos y notas pequeños en un celular vertical | Subtítulo de 46 a 58 px y notas de 30 a 40 px o más |
| El mapa por zonas parecía de límites oficiales | Se quitaron los bordes entre zonas y se aclara en pantalla |
| El eje de El Espinal no empieza en cero | La gráfica lo dice |
| «Tableros» mostraba otra pestaña | «Resumen por cultivo», y la voz dice «gráficas» |
| El 96,8 % incluye las cifras que no cambiaron | Se suma «Donde la cifra cambió, 92,7 %» |
| Contadores de error que pasaban por valores falsos | La cifra aparece fija |
| Detalles: cuenta de los 675 tarde, tirón en la lista, bandas en el cielo, comas, pantallas vacías | Corregidos |

Se dejó como está una línea real de la página: «Rendimiento esperado en 2026, sin El Niño ni La Niña». El pronóstico
principal de Alpa es el de un año normal, y los tres escenarios de ese caso dan 5,1.

## Medidas de la entrega

| Qué | Resultado |
|---|---|
| Archivo | H.264 High, 1920 × 1080, 30 cuadros por segundo, 179,87 s, 38,3 MB, empieza a verse sin descargarse entero |
| Imagen | 5.396 cuadros de 5.396; ninguno en negro; se miró una hoja con un cuadro cada 2,4 s |
| Volumen | −15,1 LUFS; pico real −2,7 dBTP; la música va unos 14 dB por debajo de la voz |
| Voz frente al guion | transcripción automática del tramo regrabado: sin frases omitidas; 198 de 202 palabras emparejadas. Las dos frases corregidas se transcriben completas |
| Subtítulos | 84 en pantalla, 61 en el `.vtt`; el más rápido va a 24 caracteres por segundo |
| `hyperframes lint` y `check` | sin errores; quedan 11 avisos, revisados uno por uno |

Los avisos son letras que solo quedan pequeñas cuando la cámara se aleja (antes se leen grandes), notas cortas que cambian
al ritmo de la voz y una línea de la cuadrícula que pasa detrás de un «5,1».

### Cifras comparadas con la página publicada

| Cifra | Video | Página o API |
|---|---|---|
| Pronósticos por revisar | 8 de 32.538 | igual; son 7 municipios, porque Curumaní sale en 2026 y en 2027 |
| Maíz en El Espinal, 2026 | 5,1 (4,4 a 6,3); 2025: 5,1 | la API da 5,09 (4,36 a 6,35), pero la página escribe «4,4 a 6,4» |
| Error cuadrático, Alpa y repetir la última cifra | 3,21 y 3,61 | igual |
| Error promedio, Alpa y repetir la última cifra | 0,76 y 0,74 | igual |
| Casos dentro del rango; donde la cifra cambió | 96,8 %; 92,7 % | igual |
| Casos de prueba; combinaciones de municipio y cultivo | 15.355; 16.269 | igual |
| ONI de octubre de 2026 | +2,73 °C | igual |
| Municipios en sequía (SPI-3 de −1 o menos) | 675 de 1.122 | la página no la trae; coincide con `README.md` y con los datos de lluvia |

El máximo sin redondear es 6,3465, así que con un decimal es 6,3. La página llega a 6,4 porque la API redondea a 6,35 y la
pantalla vuelve a redondear. Mientras no se corrija, el video se acerca a la cifra de 5,1 y no deja ver ese rango; el
rango sale en la gráfica propia. No se cambió ninguna cifra de la captura: lo que va debajo del encabezado solo se tapa.

## Qué no se pudo comprobar

- Cómo suena al oído y si gustan la voz y la música.
- El reproductor dentro de la página publicada y en un celular real.

## Antes de publicar

El asistente público no responde: el 30 de diciembre de 2026 contestó «no está configurado en este servidor» (503) a la
pregunta del video, también después de publicar la versión nueva. Falta su clave en Vercel (`docs/alpa/vercel.md`). El video dice para qué está hecho y no muestra una
respuesta, así que no afirma nada falso, pero quien lo vea querrá probarlo.
