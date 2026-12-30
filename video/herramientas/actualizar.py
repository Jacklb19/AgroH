"""Pone el video al día cuando cambia la página publicada: captura, mapa, escenas y entrega. Tarda unos 6 minutos, 10 si cambió la lista.

Uso (desde video/): python herramientas/actualizar.py [https://alpa-colombia.vercel.app] [--sin-render]
La voz no dice cuántos casos hay en la lista («son muy pocos»), así que no hay que volver a grabarla.
"""
import json, shutil, subprocess, sys, urllib.request
from pathlib import Path
R = Path(__file__).resolve().parent.parent; S = R / "salida"; C = S / "mundo"; T = S / "tomas"; THREE = S / "three.module.js"
URL = next((a for a in sys.argv[1:] if a.startswith("http")), "https://alpa-colombia.vercel.app").rstrip("/"); py = sys.executable
def corre(*a): print("·", *[Path(str(x)).name for x in a[1:6]], flush=True); subprocess.run([str(x) for x in a], check=True, cwd=R)
def mundo(*a): corre(py, "herramientas/mundo/mundo.py", C, THREE, T, *a)
for d in (C, T, R / "assets/video"): d.mkdir(parents=True, exist_ok=True)

corre(py, "herramientas/capturas.py", URL)
D = R / "datos/prioridades.json"; clave = lambda j: sorted((f["municipio"]["id"], f["cultivo"]["id"], f["anio"]) for f in j["filas"] if f["prioridad_revision"]["nivel"] == "revisar")
nuevo = json.load(urllib.request.urlopen(URL + "/api/prioridades", timeout=60)); distinta = clave(nuevo) != clave(json.load(open(D, encoding="utf8")))
if distinta: D.write_text(json.dumps(nuevo, ensure_ascii=False), encoding="utf8")
M = R / "assets/video/mundo.mp4"; cambio = distinta or (M.exists() and M.stat().st_mtime < D.stat().st_mtime)  # lo segundo: una vez anterior se cortó
print("casos por revisar:", nuevo["conteo"]["revisar"], "· cambió la lista:", cambio)
clips = [n for n in ("mundo", "cierre") if not (R / f"assets/video/{n}.mp4").exists()]
if cambio or clips:
    if not THREE.exists(): urllib.request.urlretrieve("https://cdn.jsdelivr.net/npm/three@0.170.0/build/three.module.js", THREE)
    if not (C / "colombia.h.bin").exists(): corre(py, "herramientas/mundo/relieve.py", C)
    corre(py, "herramientas/mundo/capas.py", C, "datos"); mundo("anclas")
    mundo("video", "cierre"); shutil.copy(T / "cierre.mp4", R / "assets/video/cierre.mp4")  # apunta a un municipio de la lista
    for n, a, b in (("a", 0, 16), ("b", 16, 32), ("c", 32, 47.8)):
        if n == "c" or not (T / f"{n}.mp4").exists(): mundo("video", n, a, b)
    (T / "l.txt").write_text("".join(f"file '{n}.mp4'\n" for n in "abc")); corre("ffmpeg", "-y", "-v", "error", "-f", "concat", "-safe", "0", "-i", T / "l.txt", "-c", "copy", R / "assets/video/mundo.mp4")
corre(py, "herramientas/armar.py")
if "--sin-render" not in sys.argv: corre(py, "herramientas/render.py", *(["alpa", "cierre"] if cambio else []), "prioridades", "pronostico", "porque", "datos", "asistente")
