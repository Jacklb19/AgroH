"""Renderiza el video por tramos y arma la entrega.

Uso (desde video/):
  python herramientas/render.py                      todo el video
  python herramientas/render.py asesora datos        solo esas escenas; el resto sale de la copia maestra
  python herramientas/render.py --entrega            solo vuelve a codificar la entrega
Deja salida/maestro.mp4 (sin sonido, calidad alta) y ../web/public/video/{alpa.mp4,alpa.jpg}.
"""
import json, re, subprocess, sys
from pathlib import Path
R = Path(__file__).resolve().parent.parent; S = R / "salida"; W = R.parent / "web/public/video"; S.mkdir(exist_ok=True); W.mkdir(parents=True, exist_ok=True)
FPS = 30; N = int(json.load(open(R / "tiempos.json", encoding="utf8"))["total"] * FPS); PORTADA = N / FPS - 1.2; HF = "npx --yes hyperframes@0.10.82"; M = S / "maestro.mp4"
def corre(c, **k): subprocess.run(c, check=True, cwd=R, shell=isinstance(c, str), **k)
def ff(*a): corre(["ffmpeg", "-y", "-v", "error", *map(str, a)])
def render(a, b, f): corre(f'{HF} render . -o "{f}" --fps {FPS} --quality looks --workers 4 --browser-gpu --quiet' + (f" --start {a / FPS:.4f} --end {b / FPS:.4f}" if (a, b) != (0, N) else ""))
def cuadros(f): return int(subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v", "-count_packets", "-show_entries", "stream=nb_read_packets", "-of", "csv=p=0", str(f)], capture_output=True, text=True, check=True).stdout.strip().strip(","))

quiero = [a for a in sys.argv[1:] if not a.startswith("--")]
if "--entrega" not in sys.argv:
    if quiero and M.exists():
        # las escenas se solapan unas décimas al entrar y salir: el margen las cubre
        E = {m[0]: (float(m[1]), float(m[1]) + float(m[2])) for m in re.findall(r'data-composition-id="(\w+)".*?data-start="([\d.]+)" data-duration="([\d.]+)"', (R / "index.html").read_text(encoding="utf8"))}
        T = []
        for a, b in sorted((max(0, int(E[q][0] * FPS) - 2), min(N, int(E[q][1] * FPS) + 3)) for q in quiero):
            if T and a <= T[-1][1]: T[-1][1] = max(b, T[-1][1])
            else: T.append([a, b])
        P, p = [], 0
        for a, b in T:
            f = S / f"tramo-{a}-{b}.mp4"; render(a, b, f); P += [(M, p, a)] if a > p else []; P.append((f, 0, b - a)); p = b
        if p < N: P.append((M, p, N))
        ent = [x for f, *_ in P for x in ("-i", f)]; g = "".join(f"[{i}:v]trim=start_frame={a}:end_frame={b},setpts=PTS-STARTPTS[v{i}];" for i, (_, a, b) in enumerate(P)) + "".join(f"[v{i}]" for i in range(len(P))) + f"concat=n={len(P)}:v=1[v]"
        ff(*ent, "-filter_complex", g, "-map", "[v]", "-r", FPS, "-c:v", "libx264", "-preset", "medium", "-crf", 12, "-pix_fmt", "yuv420p", S / "nuevo.mp4"); (S / "nuevo.mp4").replace(M)
    else:
        render(0, N, S / "todo.mp4"); ff("-i", S / "todo.mp4", "-an", "-c:v", "copy", M)
assert cuadros(M) == N, f"faltan cuadros: {cuadros(M)} de {N}"
ff("-i", M, "-i", R / "assets/audio/mezcla.wav", "-map", "0:v", "-map", "1:a", "-c:v", "libx264", "-preset", "slow", "-tune", "animation", "-crf", 23.5, "-maxrate", "4M", "-bufsize", "8M", "-profile:v", "high", "-level", "4.1", "-pix_fmt", "yuv420p", "-g", 60, "-color_primaries", "bt709", "-color_trc", "bt709", "-colorspace", "bt709", "-c:a", "aac", "-b:a", "160k", "-ar", 48000, "-t", N / FPS, "-movflags", "+faststart", "-metadata", "title=Alpa: mirar primero donde más importa", "-metadata", "language=spa", W / "alpa.mp4")
ff("-ss", PORTADA, "-i", M, "-frames:v", 1, "-q:v", 3, W / "alpa.jpg")
print(f"alpa.mp4 {(W / 'alpa.mp4').stat().st_size / 1e6:.1f} MB · alpa.jpg {(W / 'alpa.jpg').stat().st_size / 1e3:.0f} kB")
