"""Arma index.html y los subtítulos a partir de tiempos.json. Uso: python herramientas/armar.py"""
import html, json
from pathlib import Path
R = Path(__file__).resolve().parent.parent; T = json.load(open(R / "tiempos.json", encoding="utf8")); E = T["escenas"]; TOTAL = int(T["total"] * 30) / 30
D = R / "assets" / "datos"; D.mkdir(parents=True, exist_ok=True); js = lambda n, v: (D / f"{n}.js").write_text(f"window.{n.upper()}=" + json.dumps(v, ensure_ascii=False, separators=(",", ":")) + ";\n", encoding="utf8")
js("tiempos", {"total": TOTAL, "escenas": E, "palabras": T["palabras"]}); js("espinal", json.load(open(R / "datos/espinal.json", encoding="utf8")))
# escena: segundos que entra antes de su voz, segundos que se queda después, capa
COLA = {"relieve": .57}  # los rótulos de las regiones se quedan un poco más
ENTRA = {"prioridades": (.45, 0, 4), "pronostico": (.35, 0, 5), "porque": (.35, 0, 6), "datos": (.4, 0, 7), "asistente": (.4, 0, 8), "modelo": (.45, 0, 9), "prueba": (.4, 0, 10), "limites": (.45, 0, 11), "recorrido": (.45, 0, 12), "cierre": (.17, 0, 13)}
ids = list(E); hosts = []
for i, n in enumerate(ids):
    a, _, z = ENTRA.get(n, (0, 0, 3)); ini = E[n]["ini"] - a; fin = E[n]["fin"] if i + 1 == len(ids) else E[n]["fin"] + (.35 if ids[i + 1] in ENTRA else 0); fin = min(fin + COLA.get(n, 0), TOTAL)
    hosts.append(f'    <div id="{n}" class="clip" data-composition-id="{n}" data-composition-src="compositions/{n}.html" data-start="{ini:.3f}" data-duration="{fin - ini:.3f}" data-track-index="{2 + i % 2}" data-track-kind="graphics" data-width="1920" data-height="1080" style="z-index:{z}"></div>')
c = E["cierre"]["ini"] - .167
(R / "index.html").write_text(f'''<!doctype html>
<html lang="es">
  <head>
    <meta charset="utf-8" />
    <title>Alpa: por dónde empezar</title>
    <link rel="stylesheet" href="assets/lib/alpa.css" />
    <script src="assets/lib/gsap.min.js"></script>
    <script src="assets/datos/tiempos.js"></script>
    <script src="assets/datos/anclas.js"></script>
    <script src="assets/datos/espinal.js"></script>
    <script src="assets/pagina/rects.js"></script>
    <script src="assets/lib/alpa.js"></script>
    <style>
      #root {{ position: relative; width: 1920px; height: 1080px; overflow: hidden; background: #0e2e4f; }}
      #root > * {{ position: absolute; inset: 0; }}
      #root video {{ width: 1920px; height: 1080px; object-fit: cover; }}
    </style>
  </head>
  <body>
    <div id="root" data-composition-id="main" data-start="0" data-duration="{TOTAL}" data-width="1920" data-height="1080">
      <video id="v-mundo" class="clip" src="assets/video/mundo.mp4" muted playsinline data-start="0" data-duration="47.8" data-track-index="0" style="z-index:1"></video>
      <video id="v-cierre" class="clip" src="assets/video/cierre.mp4" muted playsinline data-start="{c:.3f}" data-duration="{TOTAL - c:.3f}" data-track-index="0" style="z-index:12"></video>
{chr(10).join(hosts)}
      <div id="subtitulos" class="clip" data-composition-id="subtitulos" data-composition-src="compositions/subtitulos.html" data-start="0" data-duration="{TOTAL}" data-track-index="5" data-track-kind="captions" data-width="1920" data-height="1080" style="z-index:50"></div>
      <audio id="mezcla" src="assets/audio/mezcla.wav" data-start="0" data-duration="{TOTAL}" data-track-index="10" data-volume="1"></audio>
    </div>
    <script>
      window.__timelines = window.__timelines || {{}};
      window.__timelines["main"] = gsap.timeline({{ paused: true }});
    </script>
  </body>
</html>
''', encoding="utf8")
TAPA = [("asesora", "¿Por dónde"), ("cierre", "Alpa"), ("cierre", "datos"), ("cierre", "donde")]  # ya se lee en grande en la escena
G = [g for g in T["subtitulos"] if not any(g[3] == e and g[2].lstrip("— ").startswith(t) for e, t in TAPA)]
filas = "\n".join(f'    <div class="sb" id="sb{i}"><span>{html.escape(x)}</span></div>' for i, (_, _, x, _) in enumerate(G))
(R / "compositions/subtitulos.html").write_text(f'''<template>
  <style>
    #root {{ position: absolute; inset: 0; font-family: "Inter Tight", sans-serif; }}
    .sb {{ position: absolute; left: 0; right: 0; bottom: 54px; text-align: center; opacity: 0; }}
    .sb span {{ display: inline-block; padding: 9px 32px 14px; border-radius: 16px; background: rgba(5, 26, 18, .90); color: #fff; font-size: 58px; font-weight: 600; line-height: 1.14; letter-spacing: -.015em; }}
  </style>
  <div id="root" data-composition-id="subtitulos" data-width="1920" data-height="1080" data-layout-allow-overlap>
{filas}
  </div>
  <script>
    const tl = gsap.timeline({{ paused: true }});
    {json.dumps([[round(a, 3), round(b, 3)] for a, b, *_ in G])}.forEach(([a, b], i) => {{ tl.set("#sb" + i, {{ opacity: 1 }}, a); tl.set("#sb" + i, {{ opacity: 0 }}, b); }});
    window.__timelines["subtitulos"] = tl;
  </script>
</template>
''', encoding="utf8")
print(len(G), "subtítulos;", len(hosts), "escenas")
