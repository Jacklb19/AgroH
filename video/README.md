# Video de Alpa

Explica en 2 min 58 s qué problema atiende Alpa, qué hace la página, cuánto se equivoca el modelo y cómo está hecho.
La entrega queda en `web/public/video/`: `alpa.mp4` (1080p, H.264), `alpa.jpg` (portada) y `alpa.vtt` (subtítulos).

## Ponerlo en la página

```html
<video controls preload="none" poster="/video/alpa.jpg" width="1920" height="1080">
  <source src="/video/alpa.mp4" type="video/mp4" />
  <track kind="captions" src="/video/alpa.vtt" srclang="es" label="Español" />
</video>
```

El `<track>` va **sin** `default`: el video ya trae los subtítulos dibujados y saldrían dos veces.
El archivo `.vtt` queda para lectores de pantalla, buscadores y quien quiera agrandar el texto.

## Rehacerlo cuando cambie la página

Las escenas leen la posición y las cifras de cada elemento en la captura, así que no hay que moverlas a mano.
Desde `video/`, con Python, Playwright (Chromium), ffmpeg y Node:

```bash
python herramientas/capturas.py                      # todas las páginas, unos 30 s
python herramientas/ver.py salida/ver 50 57 85       # mirar algunos segundos antes de renderizar
python herramientas/render.py prioridades pronostico porque datos asistente
```

`capturas.py` acepta otra dirección y páginas sueltas: `python herramientas/capturas.py http://localhost:3000 datos-1`.
Si falta un elemento, avisa y no guarda una captura a medias.

La lista de «Qué revisar primero» también aparece en el mapa del segundo 46. Si cambia, hay que actualizar
`datos/prioridades.json` y repetir los pasos del mapa.

## Qué hay en cada carpeta

| Ruta | Contenido |
|---|---|
| `GUION.md` | El texto de la voz y el respaldo de cada cifra |
| `SPEC.md` | Decisiones de imagen, movimiento y sonido |
| `REVIEW.md` | Qué se revisó y con qué resultado |
| `compositions/` | Una escena por archivo |
| `datos/` | Copia de los datos públicos que se dibujan |
| `assets/audio/tomas/` | Voces originales y su transcripción |
| `herramientas/` | Los programas que arman todo |

## Todo el proceso, desde cero

```bash
python herramientas/voz.py                                             # voz.wav, tiempos.json y alpa.vtt
python herramientas/mezcla.py                                          # mezcla.wav
python herramientas/mundo/relieve.py cache                             # alturas reales del terreno
python herramientas/mundo/capas.py cache datos                         # capas de datos
python herramientas/mundo/mundo.py cache three.module.js tomas anclas  # posición de los rótulos
python herramientas/mundo/mundo.py cache three.module.js tomas video mundo 0 47.8
python herramientas/mundo/mundo.py cache three.module.js tomas video cierre 163.8 177.9
python herramientas/capturas.py
python herramientas/armar.py
npx --yes hyperframes@0.10.82 check
python herramientas/render.py
```

`three.module.js` es el de three.js 0.170. Los dos clips del mapa van en `assets/video/`. No se guardan en git
(180 MB) ni las capturas ni los `.wav`: se generan de nuevo.

## Con qué se hizo

- **Voz, música, efectos e ilustración de la asesora:** ElevenLabs. Las voces son del catálogo; no se clonó la de nadie.
  La asesora es un dibujo y no representa a una persona real.
- **Mapa:** alturas de Terrain Tiles (SRTM, GMTED2010 y ETOPO1) y límites de Natural Earth.
- **Animación:** HyperFrames, GSAP y three.js.
- **Tipografías:** Inter Tight y JetBrains Mono, las de la página.
