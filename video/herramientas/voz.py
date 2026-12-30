"""Arma la voz del video: corta cada tramo de las tomas, pone las pausas y escribe los tiempos.

Uso (desde video/):  python herramientas/voz.py
Lee  assets/audio/tomas/*.mp3 y sus transcripciones de Whisper (*.json).
Deja assets/audio/voz.wav, tiempos.json (escenas y palabras) y ../web/public/video/alpa.vtt.
"""
import difflib, json, re, subprocess, sys, unicodedata
from pathlib import Path
import numpy as np, soundfile as sf

RAIZ = Path(__file__).resolve().parent.parent
TOMAS = RAIZ / "assets/audio/tomas"
SR, COLA = 48000, 3.2
TEMPO = lambda esc: 1.04 if esc in ("relieve", "seco", "asesora", "disperso", "alpa") else 1.06  # lo justo para no pasar de tres minutos

# escena, toma, desde, hasta (segundos en la toma), pausa previa, texto (| separa los subtítulos)
TRAMOS = [
 ("relieve", "narrador", 0.00, 6.14, 1.40, "Colombia siembra desde la orilla del mar|hasta la montaña fría.|Y el clima no le llega igual a todos."),
 ("seco", "narrador", 6.62, 16.51, .75, "Hoy El Niño está activo.|En noviembre, 675 de los 1.122 municipios|estaban en sequía, según la lluvia|de los últimos tres meses."),
 ("asesora", "narrador", 16.95, 22.65, .60, "Ahora ponte en el lugar de quien asesora|a los productores en una alcaldía|o en una secretaría de agricultura."),
 ("asesora", "asesora", 0.00, 3.98, .40, "—No puedo visitar todo a la vez.|—¿Por dónde empiezo?"),
 ("disperso", "narrador", 24.00, 34.13, .80, "La información existe, pero está regada:|la producción en un portal,|la lluvia en otro, los precios en otro.|Y cada uno con sus propios|códigos y nombres."),
 ("alpa", "narrador", 34.70, 41.91, .70, "Para eso hicimos Alpa:|un solo lugar que reúne|los datos públicos del campo|y ayuda a decidir qué revisar primero."),
 ("prioridades", "narrador", 42.40, 53.05, .60, "Todo empieza con una lista.|Arriba quedan los casos en los que|ni el valor más alto del pronóstico|alcanza el último rendimiento conocido.|Son muy pocos,|y ahí conviene mirar primero."),
 ("pronostico", "narrador", 53.44, 70.65, .55, "Luego eliges un municipio y un cultivo.|Maíz en El Espinal, Tolima:|para 2026 se esperan|5,1 toneladas por hectárea,|dentro de un rango de 4,4 a 6,3.|En 2025 fueron 5,1.|Aquí basta con monitorear."),
 ("porque", "narrador", 71.02, 78.57, .50, "Y no tienes que creerle a ciegas:|Alpa muestra qué movió el resultado|y de dónde salió cada dato,|con su fuente y su fecha."),
 ("datos", "narrador-2", 0.00, 7.10, .45, "También están los precios mayoristas,|los insumos, la lluvia, la sequía|y las gráficas para explorar el país."),
 ("asistente", "asesora", 5.22, 8.12, .60, "—¿Qué rendimiento se espera|para maíz en El Espinal?"),
 ("asistente", "narrador", 86.55, 94.57, .40, "El asistente está hecho para entender|preguntas así y responder|con esos mismos datos.|Y si algo no está,|decirlo, no inventarlo."),
 ("modelo", "narrador-2", 7.60, 23.10, .60, "¿Y cómo lo calcula?|El modelo aprende sobre todo|de las cosechas de 2019 a 2025,|y también del clima habitual|y del suelo de cada municipio.|Con eso pronostica más de|dieciséis mil combinaciones|de municipio y cultivo."),
 ("prueba", "narrador", 108.54, 124.63, .50, "Para probarlo, lo entrenamos|con los años anteriores|y lo comparamos con 2025.|Frente a repetir la última cifra,|el error cuadrático bajó un 11 %,|porque evita errores grandes.|Y el rango contuvo el valor real|en casi el 97 % de los casos."),
 ("limites", "narrador", 124.95, 136.95, .65, "También decimos lo que no logra.|En error promedio, todavía no le gana|a repetir el dato anterior.|No ve una granizada ni una plaga.|Y con siete años de cosechas,|no puede medir cuánto pega El Niño."),
 ("limites", "narrador-2", 23.45, 32.40, .45, "Alpa ordena qué revisar,|con una regla que todavía|debe validar un técnico.|No es una alerta oficial|ni reemplaza a quien conoce la finca."),
 ("recorrido", "narrador-cierre", 0.00, 14.50, .75, "Por dentro es un solo recorrido:|datos abiertos, limpieza, modelo,|API y página.|La arquitectura para Huawei Cloud|ya está preparada.|Ensayamos en local|el despliegue y el entrenamiento,|y falta llevarlos a la nube."),
 ("cierre", "narrador-cierre", 15.30, 25.30, .90, "Nadie puede adivinar una cosecha.|Pero sí podemos saber por dónde empezar.|Alpa:|datos abiertos para mirar primero|donde más importa."),
]

# Frases regrabadas: toma, corte en silencio (desde, hasta), toma nueva, desde, hasta.
# La frase nueva ocupa el mismo hueco que la vieja, así que nada más se mueve.
PARCHES = [
 ("narrador", 8.35, 16.70, "narrador-3", 1.85, 10.40),
 ("narrador", 62.28, 65.85, "narrador-3", 17.90, 21.30),
]

def llano(p):
    p = unicodedata.normalize("NFD", p.lower())
    return re.sub(r"[^a-z0-9]", "", "".join(c for c in p if unicodedata.category(c) != "Mn"))

def ffmpeg(entrada, filtro):
    r = subprocess.run(["ffmpeg", "-v", "error", "-i", str(entrada), "-af", filtro, "-ar", str(SR), "-ac", "1", "-f", "f32le", "-"],
                       capture_output=True, check=True)
    return np.frombuffer(r.stdout, np.float32).copy()

def bordes(x, desde, hasta):
    """Ajusta el corte al sonido: del primer al último instante a menos de 38 dB del nivel del tramo."""
    a, b = int(desde * SR), min(int(hasta * SR), len(x))
    v = SR // 100
    e = np.array([np.sqrt(np.mean(x[i:i + v] ** 2) + 1e-12) for i in range(a, b - v, v)])
    s = np.nonzero(20 * np.log10(e) > 20 * np.log10(np.percentile(e, 95)) - 38)[0]
    return max(a + s[0] * v - int(.04 * SR), 0), min(a + (s[-1] + 1) * v + int(.10 * SR), len(x))

def alinear(texto, palabras):
    """Da a cada palabra del guion el tiempo de la palabra transcrita que le corresponde."""
    g = texto.split()
    A, B = [llano(p) for p in g], [llano(p["word"]) for p in palabras]
    t = [None] * len(g)
    for a, b, n in difflib.SequenceMatcher(None, A, B, autojunk=False).get_matching_blocks():
        for k in range(n):
            t[a + k] = [palabras[b + k]["start"], palabras[b + k]["end"]]
    i = 0
    while i < len(g):                       # reparte los huecos entre las palabras vecinas
        if t[i] is None:
            j = i
            while j < len(g) and t[j] is None: j += 1
            ini = t[i - 1][1] if i else palabras[0]["start"]
            fin = t[j][0] if j < len(g) else palabras[-1]["end"]
            for k in range(i, j): t[k] = [ini + (fin - ini) * (k - i) / (j - i), ini + (fin - ini) * (k - i + 1) / (j - i)]
            i = j
        else: i += 1
    return g, t

def nivel(x):
    """Volumen de lo hablado, sin contar los silencios."""
    v = SR // 100; e = np.array([np.mean(x[i:i + v] ** 2) for i in range(0, len(x) - v, v)])
    return np.sqrt(e[e > np.percentile(e, 95) * 10 ** -2.5].mean())

def parchar(crudo, voces):
    """Pone cada frase nueva en el sitio exacto de la vieja: mismo comienzo, misma duración y mismo volumen."""
    for toma, c0, c1, nueva, d0, d1 in PARCHES:
        A, B = bordes(crudo[toma], c0, c1); a, b = bordes(crudo[nueva], d0, d1); ritmo = (b - a) / (B - A)
        sf.write(RAIZ / "assets/audio/_t.wav", crudo[nueva][a:b], SR)
        x = ffmpeg(RAIZ / "assets/audio/_t.wav", f"rubberband=tempo={ritmo:.6f}")[: B - A]; x = np.pad(x, (0, B - A - len(x)))
        x *= nivel(crudo[toma][A:B]) / nivel(x); f = int(.012 * SR); k = np.linspace(0, 1, f)
        y = crudo[toma]; y[A:A + f] = y[A:A + f] * (1 - k) + x[:f] * k; y[B - f:B] = x[-f:] * (1 - k) + y[B - f:B] * k; y[A + f:B - f] = x[f:-f]
        pasa = lambda s: A / SR + (s - a / SR) / ritmo
        ws = [{"word": w["word"], "start": pasa(w["start"]), "end": pasa(w["end"])} for w in voces[nueva] if d0 < w["end"] - .08 and w["end"] < d1 + .1]
        voces[toma] = [w for w in voces[toma] if w["end"] <= c0 + .05] + ws + [w for w in voces[toma] if w["start"] >= c1 - .05]
        print(f"parche {nueva} en {A / SR:.2f}-{B / SR:.2f} s de {toma}, ritmo x{ritmo:.3f}:", "".join(w["word"] for w in ws))

def main():
    crudo = {n: ffmpeg(TOMAS / f"{n}.mp3", "anull") for n in {t[1] for t in TRAMOS} | {p[3] for p in PARCHES}}
    voces = {n: [p for s in json.load(open(TOMAS / f"{n}.json", encoding="utf8"))["segments"] for p in s["words"]] for n in crudo}
    parchar(crudo, voces)
    pista, reloj, escenas, palabras, subt = [], 0.0, {}, [], []
    for esc, toma, desde, hasta, pausa, texto in TRAMOS:
        a, b = bordes(crudo[toma], desde, hasta)
        x = crudo[toma][a:b]; f = int(.012 * SR)
        x = x.copy(); x[:f] *= np.linspace(0, 1, f); x[-f * 3:] *= np.linspace(1, 0, f * 3)
        sf.write(RAIZ / "assets/audio/_t.wav", x, SR)
        eq = "highpass=f=75,equalizer=f=260:t=q:w=1.1:g=-1.5,equalizer=f=3400:t=q:w=1.0:g=2" if toma != "asesora" else "highpass=f=110,equalizer=f=3200:t=q:w=1.0:g=1.5"
        x = ffmpeg(RAIZ / "assets/audio/_t.wav", f"rubberband=tempo={TEMPO(esc)},{eq},acompressor=threshold=-26dB:ratio=2.4:attack=12:release=160:makeup=1")
        hueco = np.zeros(int(pausa * SR), np.float32)
        ini = reloj + pausa
        pista += [hueco, x]; fin = ini + len(x) / SR
        e = escenas.setdefault(esc, {"voz": [ini, fin]}); e["voz"][1] = fin
        ws = [w for w in voces[toma] if w["end"] > a / SR + .08 and w["end"] <= b / SR + .15]
        g, t = alinear(texto.replace("|", " "), ws)
        t = [[ini + max(u - a / SR, 0) / TEMPO(esc), ini + max(v - a / SR, 0) / TEMPO(esc)] for u, v in t]
        palabras += [{"p": p, "t": round(u, 3), "f": round(v, 3), "e": esc, "voz": toma.split("-")[0]} for p, (u, v) in zip(g, t)]
        k = 0
        for linea in texto.split("|"):
            n = len(linea.split()); subt.append([t[k][0], t[k + n - 1][1], linea, esc]); k += n
        reloj = fin
    pista.append(np.zeros(int(COLA * SR), np.float32))
    y = np.concatenate(pista); total = len(y) / SR
    sf.write(RAIZ / "assets/audio/_t.wav", y, SR)
    med = subprocess.run(["ffmpeg", "-hide_banner", "-nostats", "-i", str(RAIZ / "assets/audio/_t.wav"), "-af", "ebur128=framelog=quiet", "-f", "null", "-"], capture_output=True, text=True).stderr
    lufs = float(re.search(r"I:\s+(-[\d.]+) LUFS", med).group(1))
    y = ffmpeg(RAIZ / "assets/audio/_t.wav", f"volume={-16 - lufs}dB,alimiter=limit=0.75:attack=4:release=60:level=false")
    sf.write(RAIZ / "assets/audio/voz.wav", y, SR, subtype="PCM_16"); (RAIZ / "assets/audio/_t.wav").unlink()
    nombres = list(escenas)                 # el corte cae a mitad de la pausa, un poco antes de la voz
    for i, n in enumerate(nombres):
        prev = escenas[nombres[i - 1]]["voz"][1] if i else 0
        escenas[n]["ini"] = round((prev + (escenas[n]["voz"][0] - prev) * .45) * 30) / 30 if i else 0
    for i, n in enumerate(nombres):
        escenas[n]["fin"] = escenas[nombres[i + 1]]["ini"] if i + 1 < len(nombres) else round(int(total * 30) / 30, 4)
        escenas[n] = {k: (round(v, 3) if not isinstance(v, list) else [round(q, 3) for q in v]) for k, v in escenas[n].items()}
    for i, s in enumerate(subt):            # cada línea dura hasta la siguiente si está cerca
        sig = subt[i + 1][0] if i + 1 < len(subt) else total
        s[1] = sig - .02 if sig - s[1] < .5 else s[1] + .35
    json.dump({"total": round(total, 3), "escenas": escenas, "palabras": palabras, "subtitulos": [[round(a, 3), round(b, 3), c, e] for a, b, c, e in subt]},
              open(RAIZ / "tiempos.json", "w", encoding="utf8"), ensure_ascii=False, indent=1)
    hms = lambda s: f"{int(s // 3600):02d}:{int(s // 60) % 60:02d}:{s % 60:06.3f}"
    vtt = RAIZ.parent / "web/public/video/alpa.vtt"; vtt.parent.mkdir(parents=True, exist_ok=True)
    pares, i = [], 0
    while i < len(subt):                    # el archivo de subtítulos junta dos líneas cortas de la misma escena
        a, b, c, e = subt[i]
        if i + 1 < len(subt) and subt[i + 1][3] == e and c[0] != "—" and len(c) + len(subt[i + 1][2]) < 78 and not re.search(r"[.?:]$", c):
            b, c = subt[i + 1][1], c + "\n" + subt[i + 1][2]; i += 1
        pares.append((a, b, c)); i += 1
    vtt.write_text("WEBVTT\n\n" + "\n\n".join(f"{k + 1}\n{hms(a)} --> {hms(b)}\n{c}" for k, (a, b, c) in enumerate(pares)) + "\n", encoding="utf8", newline="\n")
    print(f"total {total:.2f} s"); [print(f"{n:12s} {e['ini']:7.2f} {e['fin']:7.2f}  voz {e['voz'][0]:.2f}-{e['voz'][1]:.2f}") for n, e in escenas.items()]

if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf8"); main()
