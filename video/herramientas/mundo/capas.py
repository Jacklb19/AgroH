"""Texturas de las tres capas que se separan y se vuelven a unir, con datos reales por municipio.

Uso: python capas.py <carpeta_cache> <carpeta_datos>
<carpeta_datos> trae mapa.json y economia.json (API pública de Alpa) y municipios_spi.json (lat, lon, altitud, SPI-3 de noviembre de 2026).
Cada celda toma el valor de la cabecera municipal más cercana: es un dibujo, no el límite oficial del municipio.
"""
import json, sys, unicodedata
from pathlib import Path
import numpy as np
from PIL import Image, ImageDraw
from scipy.ndimage import gaussian_filter
from scipy.spatial import cKDTree

W, H, CAJA = 1600, 1680, (-84, -64, -6, 15)
rgb = lambda s: np.array([int(s[i:i + 2], 16) for i in (1, 3, 5)], float)
llano = lambda s: "".join(c for c in unicodedata.normalize("NFD", s.lower()) if unicodedata.category(c) != "Mn")

def rampa(v, cortes, colores):
    return np.array([rgb(c) for c in colores])[np.searchsorted(cortes, v, side="right")]

def main(cache, datos):
    L = np.fromfile(cache / "colombia.l.bin", np.uint8).reshape(2520, 2400, 4)
    r = lambda a: np.asarray(Image.fromarray(a).resize((W, H), Image.LANCZOS))
    alfa, dep = r(L[..., 2]), r(L[..., 3])
    lon = np.linspace(CAJA[0], CAJA[1], W); lat = np.linspace(CAJA[3], CAJA[2], H); X, Y = np.meshgrid(lon, lat)
    mapa = json.load(open(datos / "mapa.json", encoding="utf8"))["puntos"]; spi = np.array(json.load(open(datos / "municipios_spi.json")))
    eco = json.load(open(datos / "economia.json", encoding="utf8"))["mayoristas"]
    cerca = lambda p: cKDTree(p).query(np.c_[X.ravel(), Y.ravel()], workers=-1)[1].reshape(H, W)
    def guardar(n, C, puntos=()):
        C = C * (1 - .30 * dep[..., None] / 255)
        im = Image.fromarray(np.dstack([C.clip(0, 255), alfa]).astype(np.uint8), "RGBA")
        if len(puntos):
            g = Image.new("RGBA", (W * 2, H * 2), (0, 0, 0, 0)); d = ImageDraw.Draw(g)
            for a, b, q in puntos:
                x, y = (a - CAJA[0]) / 20 * W * 2, (CAJA[3] - b) / 21 * H * 2
                d.ellipse([x - q - 5, y - q - 5, x + q + 5, y + q + 5], fill=(10, 37, 64, 255)); d.ellipse([x - q, y - q, x + q, y + q], fill=(251, 250, 247, 255))
            im.alpha_composite(g.resize((W, H), Image.LANCZOS))
        im.save(cache / f"capa-{n}.png")
    p = np.array([[a["lon"], a["lat"]] for a in mapa]); cerca_actual = cerca(p)
    guardar("produccion", rampa(np.array([a["cultivos"] for a in mapa])[cerca_actual], [6, 11, 16, 22, 30], ["#d6ecdf", "#a5d9bd", "#6ec99a", "#22a35f", "#1a7a4a", "#155436"]))
    p = spi[:, [1, 0]]; cerca_actual = cerca(p)
    guardar("lluvia", rampa(spi[cerca_actual, 3], [-2, -1.5, -1, 1], ["#b45309", "#d97706", "#f0b25a", "#dbe7ee", "#5b9bd5"]))
    Image.open(cache / "capa-lluvia.png").resize((1200, 1260), Image.LANCZOS).save(datos.parent / "assets/img/sequia.png", optimize=True)  # el mismo mapa, para la escena de datos
    nombres = {}
    for a in mapa: nombres.setdefault(llano(a["municipio"]), (a["lon"], a["lat"]))
    alias = {"cucuta": "san jose de cucuta", "cartagena": "cartagena de indias", "tolu": "santiago de tolu", "cali": "santiago de cali", "penol": "el penol", "bogota, d.c.": None}
    pts, faltan = [], []
    for c in eco["ciudades"]:
        k = llano(c); q = nombres.get(k) or nombres.get(alias.get(k) or "") or ((-74.08, 4.65) if k.startswith("bogota") else None)
        (pts.append((*q, 17)) if q else faltan.append(c))
    guardar("precios", np.tile(rgb("#3f78a8"), (H, W, 1)) * 1.0, pts)
    P = {"municipios": [[round(float(a[0]), 4), round(float(a[1]), 4), int(a[2]), round(float(a[3]), 2)] for a in spi], "ciudades_precios": len(pts)}
    json.dump(P, open(cache / "puntos.json", "w"))
    # campo de sequía (proporción local de municipios secos) y silueta borrosa para las sombras
    g = lambda q: np.linspace(*q); gx, gy = np.meshgrid(g((-84, -64, 600)), g((15, -6, 630))); q = np.c_[gx.ravel(), gy.ravel()]
    D, I = cKDTree(p).query(q, k=24); w = np.exp(-(D / .30) ** 2); seco = (w * (spi[I, 3] <= -1)).sum(1) / (w.sum(1) + .02)
    (seco.reshape(630, 600) * 255).astype(np.uint8).tofile(cache / "seco.bin")
    gaussian_filter(np.asarray(Image.fromarray(L[..., 2]).resize((600, 630))).astype(np.float32), 7).astype(np.uint8).tofile(cache / "sombra.bin")
    # municipios de la lista «Qué revisar primero»
    lista = json.load(open(datos / "prioridades.json", encoding="utf8"))["filas"]; pr = {}
    for f in lista:
        if f["prioridad_revision"]["nivel"] != "revisar": continue
        m = next(a for a in mapa if llano(a["municipio"]) == llano(f["municipio"]["nombre"]) and llano(a["departamento"]) == llano(f["municipio"]["departamento"]))
        i = int(np.argmin(np.hypot(spi[:, 0] - m["lat"], spi[:, 1] - m["lon"]))); pr.setdefault(i, {"i": i, "nombre": m["municipio"], "casos": 0})["casos"] += 1
    json.dump(list(pr.values()), open(cache / "prioridades.json", "w", encoding="utf8"), ensure_ascii=False); print("por revisar:", [a["nombre"] for a in pr.values()]); print("ciudades con precio", len(pts), "sin ubicar", faltan, "secos", int((spi[:, 3] <= -1).sum()))

if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
