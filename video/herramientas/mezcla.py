"""Mezcla voz, música y efectos: python herramientas/mezcla.py  →  assets/audio/mezcla.wav (48 kHz, estéreo)"""
import json, re, subprocess
from pathlib import Path
import numpy as np
from scipy.ndimage import minimum_filter1d
from scipy.signal import butter, oaconvolve, sosfiltfilt
R = Path(__file__).resolve().parent.parent; A = R / "assets/audio"; SR = 48000
T = json.load(open(R / "tiempos.json", encoding="utf8")); TOTAL = int(T["total"] * 30) / 30; N = int(SR * TOTAL); I = {n: e["ini"] for n, e in T["escenas"].items()}; db = lambda x: 10 ** (x / 20)
def lee(f, *filtro): return np.frombuffer(subprocess.run(["ffmpeg", "-v", "error", "-i", str(f), *filtro, "-f", "f32le", "-ac", "2", "-ar", str(SR), "-"], capture_output=True, check=True).stdout, np.float32).reshape(-1, 2).astype(np.float64)
def lufs(x):
    p = subprocess.run(["ffmpeg", "-hide_banner", "-f", "f32le", "-ar", str(SR), "-ac", "2", "-i", "-", "-af", "ebur128=peak=true", "-f", "null", "-"], input=x.astype(np.float32).tobytes(), capture_output=True).stderr.decode(errors="ignore")
    return float(re.findall(r"I:\s+(-?[\d.]+) LUFS", p)[-1]), float(re.findall(r"Peak:\s+(-?[\d.]+) dBFS", p)[-1])
def pal(e, p, n=0): return [w for w in T["palabras"] if w["e"] == e and w["p"].lower().strip("—¿«¡").startswith(p)][n]["t"]
def suave(x, ms): k = int(SR * ms / 1000); v = np.hanning(2 * k + 1); return oaconvolve(np.pad(x, (k, k), "edge"), v / v.sum(), "same")[k:-k]
filt = lambda x, t, f: sosfiltfilt(butter(2, f, t, fs=SR, output="sos"), x, axis=0)

voz = np.zeros((N, 2)); v = lee(A / "voz.wav")[:N]; voz[: len(v)] = v
# música: empalme de 8 compases (94,60 s vuelve a 73,75 s) y un ajuste mínimo de tempo para que el acorde final llegue con el cierre
est = TOTAL / 177.8; m = lee(A / "musica.mp3", "-af", f"rubberband=tempo={1 / est:.6f}"); a, b, x = int(94.60 * est * SR), int(73.75 * est * SR), int(.06 * SR); k = np.linspace(0, np.pi / 2, 2 * x)[:, None]
m = np.vstack([m[: a - x], m[a - x : a + x] * np.cos(k) + m[b - x : b + x] * np.sin(k), m[b + x :]])[:N]; m = np.vstack([m, np.zeros((max(0, N - len(m)), 2))])
m = filt(m, "high", 70); m = m - .30 * (filt(m, "low", 260) - filt(m, "low", 110)) + .9 * filt(m, "high", 2600)
m *= db(-20 - lufs(m)[0]); t = np.arange(N) / SR; lp = lambda x: np.interp(t, *zip(*x))
# tramos de tensión más delgados (sin graves) y apertura cuando aparece Alpa
delg = lp([(0, .35), (17, .55), (19, .9), (38.6, .9), (39.9, 0), (I["limites"] - .4, 0), (I["limites"] + .4, .55), (I["recorrido"] - .8, .55), (I["recorrido"] + .4, 0), (TOTAL, 0)])[:, None]; m = m * (1 - delg) + filt(m, "high", 330) * 1.12 * delg
g = np.interp(t, *zip((0, -3), (17.5, -3.5), (19, -5), (38, -5), (39.4, 1), (43, 0), (I["modelo"] - .5, 0), (I["modelo"] + 1.5, .8), (I["limites"] - .5, .8), (I["limites"] + .5, -3), (I["recorrido"] - .4, -3), (I["recorrido"] + .6, 1), (I["cierre"] - .5, 1), (I["cierre"] + 1, -.5), (pal("cierre", "alpa") - .2, 1.5), (TOTAL, 1.5)))
hab = np.zeros(N)
for w in T["palabras"]: hab[int((w["t"] - .18) * SR) : int((w["f"] + .28) * SR)] = 1
m *= db(g + suave(np.where(hab > 0, -10.5, -2.0), 260))[:, None] * (np.clip(t / .5, 0, 1) * np.clip((TOTAL - .05 - t) / 2.2, 0, 1) ** 1.3)[:, None]
# efectos: pocos y con causa en pantalla
fx = np.zeros((N, 2)); E = {f.stem: lee(f) for f in (A / "efectos").glob("*.mp3")}
for n, e in E.items(): E[n] = (filt(e, "high", 180) if n in ("teclas", "paso", "hojas", "clic") else e); E[n] /= np.abs(E[n]).max()
PICO = {"paso": .67, "madera": .14, "clic": .39}
def pon(n, cu, nivel, tono=1.0, pan=0.0, dur=None, entra=.004, sale=.03):
    e = E[n]
    if tono != 1: i = np.arange(0, len(e) - 1, tono); e = np.column_stack([np.interp(i, np.arange(len(e)), e[:, c]) for c in (0, 1)])
    if dur: e = e[: int(dur * SR)]
    e = e.copy(); L = len(e); q = np.arange(L) / SR; e *= (np.clip(q / entra, 0, 1) * np.clip((L / SR - q) / sale, 0, 1))[:, None] * db(nivel); e *= [min(1, 1 - pan), min(1, 1 + pan)]
    i = int((cu - PICO.get(n, 0) / tono) * SR); j = max(0, -i); i = max(0, i); q = min(N - i, L - j); fx[i : i + q] += e[j : j + q]
pon("mar", 0, -21, dur=8.6, entra=.6, sale=3)
for cu, nv, to, pa in ((I["prioridades"] - .15, -20, .85, .2), (I["pronostico"] - .1, -23, 1, .3), (I["porque"] - .1, -25, 1.1, 0), (I["datos"] - .18, -23, .95, 0), (I["asistente"] - .18, -23, 1.05, -.3), (I["modelo"] - .2, -22, .8, 0), (I["prueba"] - .18, -24, 1, 0), (I["limites"] - .25, -24, .92, .3), (I["recorrido"] - .22, -22, .85, 0), (pal("recorrido", "huawei") - .4, -20, .75, 0)): pon("paso", cu, nv, to, pa)
al = pal("alpa", "alpa")
for i in range(3): pon("madera", al + .10 + .30 * i, -17 - i, 1 - .07 * i, (-.3, 0, .3)[i])
no = pal("asesora", "no")
for i in range(6): pon("madera", no + .15 + i * .16, -30, 1.5 + .06 * i, .1 * i)
pon("madera", pal("prioridades", "último"), -19, .8, .3); pon("madera", pal("prueba", "11"), -21, .9, .3)
d, en = pal("recorrido", "despliegue"), pal("recorrido", "entrenamiento"); pon("madera", d + .1, -19, 1, -.4); pon("madera", d + .28, -20, .95, -.2); pon("madera", en + .1, -19, .9, .2)
pon("clic", pal("pronostico", "2026") + .95, -17); pon("teclas", pal("asistente", "qué") - .05, -25, dur=2.8, sale=.3); pon("granizo", pal("limites", "granizada") - .55, -21, dur=2.7, entra=.2, sale=.7, pan=-.4)
for i, w in enumerate(("limpieza", "modelo", "api", "página")): pon("hojas", pal("recorrido", w) - .45, -24 + i, 1.15 - .08 * i, -.3 + .2 * i)
pon("hojas", pal("limites", "siete") - .45, -22, .95)
mez = voz + m + fx; mez *= db(-15.0 - lufs(mez)[0])
# limitador con anticipación: techo −1,5 dBFS
tope = db(-1.6); p = np.abs(mez).max(1); w = int(.004 * SR); red = np.minimum(1, tope / np.maximum(p, 1e-9))
mez *= suave(minimum_filter1d(red, 2 * w + 1), 4)[:, None]
subprocess.run(["ffmpeg", "-y", "-v", "error", "-f", "f32le", "-ar", str(SR), "-ac", "2", "-i", "-", "-c:a", "pcm_s24le", str(A / "mezcla.wav")], input=mez.astype(np.float32).tobytes(), check=True)
h = hab > 0; r = lambda x, q: round(20 * np.log10(np.sqrt((x[q] ** 2).mean()) + 1e-9), 1)
print("mezcla", lufs(mez), "| voz", lufs(voz)[0], "| música bajo la voz", r(m, h), "en pausas", r(m, ~h), "| voz hablada", r(voz, h), "| efectos", lufs(fx)[0])
