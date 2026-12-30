"""Relieve real de Colombia para las escenas 3D: alturas, luz horneada, máscara del país y capas de datos.

Fuentes: Terrain Tiles (AWS Open Data; SRTM, GMTED2010, ETOPO1) y Natural Earth 1:10m, de dominio público.
Uso: python relieve.py <carpeta_cache>    Deja <zona>.h.bin (altura, float32) y <zona>.l.bin (RGBA de 8 bits).
"""
import io, json, math, sys, urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import numpy as np
from PIL import Image, ImageDraw
from scipy.ndimage import gaussian_filter, map_coordinates

# nombre: (lon0, lon1, lat0, lat1, zoom, ancho, alto, exageración de la luz)
ZONAS = {"colombia": (-84, -64, -6, 15, 7, 2400, 2520, 7.0),
         "sierra": (-74.75, -72.65, 10.15, 12.25, 10, 2048, 2048, 2.6),
         "tolima": (-76.4, -73.9, 3.0, 5.5, 10, 2048, 2048, 2.6)}
NE = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/"

def xy(lon, lat, z):
    n = 2 ** z
    return (lon + 180) / 360 * n, (1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2 * n

def tesela(a):
    z, x, y = a
    for i in range(5):
        try:
            d = urllib.request.urlopen(f"https://s3.amazonaws.com/elevation-tiles-prod/terrarium/{z}/{x}/{y}.png", timeout=20).read()
            im = np.asarray(Image.open(io.BytesIO(d)).convert("RGB")).astype(np.float32)
            return a, im[..., 0] * 256 + im[..., 1] + im[..., 2] / 256 - 32768
        except Exception as e: err = e
    raise err

def alturas(lon0, lon1, lat0, lat1, z, w, h):
    x0, y0 = xy(lon0, lat1, z); x1, y1 = xy(lon1, lat0, z); X0, Y0, X1, Y1 = int(x0), int(y0), int(x1), int(y1)
    M = np.zeros(((Y1 - Y0 + 1) * 256, (X1 - X0 + 1) * 256), np.float32)
    with ThreadPoolExecutor(16) as ex:
        for (_, x, y), im in ex.map(tesela, [(z, x, y) for x in range(X0, X1 + 1) for y in range(Y0, Y1 + 1)]):
            M[(y - Y0) * 256:(y - Y0 + 1) * 256, (x - X0) * 256:(x - X0 + 1) * 256] = im
    px = np.array([(xy(l, 0, z)[0] - X0) * 256 for l in np.linspace(lon0, lon1, w)]) - .5
    py = np.array([(xy(0, l, z)[1] - Y0) * 256 for l in np.linspace(lat1, lat0, h)]) - .5
    return map_coordinates(M, np.meshgrid(py, px, indexing="ij"), order=1, mode="nearest").astype(np.float32)

def luz(H, paso_grados, exag):
    """Luz del noroeste con sombra proyectada suave y oclusión de los valles (0 a 1)."""
    h = np.maximum(H, 0) / 111320 * exag / paso_grados              # en celdas
    gy, gx = np.gradient(h); n = np.sqrt(gx ** 2 + gy ** 2 + 1)
    az, alt = math.radians(315), math.radians(36)
    sx, sy, sz = math.sin(az) * math.cos(alt), -math.cos(az) * math.cos(alt), math.sin(alt)
    lam = np.clip((-gx * sx - gy * sy + sz) / n, 0, 1)
    dx, dy, t = math.sin(az), -math.cos(az), math.tan(alt)
    s = np.zeros_like(h)
    for k in (1, 2, 3, 4, 6, 8, 11, 15, 20, 26, 33, 41, 50, 62, 76, 92, 110):
        ox, oy = int(round(dx * k)), int(round(dy * k))
        r = np.roll(h, (-oy, -ox), (0, 1)) - h - math.hypot(ox, oy) * t
        s = np.maximum(s, np.clip(r / (1 + k * .10), 0, 1))
    s = gaussian_filter(s, 1.1)
    ao = sum(np.clip((gaussian_filter(h, q) - h) / (q * .9), 0, 1) for q in (6, 18, 50)) / 3
    return np.clip(lam * (1 - .82 * s), 0, 1), np.clip(1 - 1.5 * ao, 0, 1)

def anillos(g):
    return [p for p in ([g["coordinates"]] if g["type"] == "Polygon" else g["coordinates"])]

def mascara(pol, z, w, h, linea=0, sup=2):
    lon0, lon1, lat0, lat1 = z
    im = Image.new("L", (w * sup, h * sup), 0); d = ImageDraw.Draw(im)
    f = lambda r: [((a - lon0) / (lon1 - lon0) * w * sup, (lat1 - b) / (lat1 - lat0) * h * sup) for a, b in r]
    for p in pol:
        if linea: [d.line(f(r), fill=255, width=linea, joint="curve") for r in p]
        else:
            d.polygon(f(p[0]), fill=255); [d.polygon(f(r), fill=0) for r in p[1:]]
    return np.asarray(im.resize((w, h), Image.BOX))

def main(cache):
    cache.mkdir(parents=True, exist_ok=True)
    for n, f in (("ne_admin0", "ne_10m_admin_0_countries"), ("ne_admin1", "ne_10m_admin_1_states_provinces")):
        if not (cache / f"{n}.geojson").exists(): (cache / f"{n}.geojson").write_bytes(urllib.request.urlopen(NE + f + ".geojson", timeout=90).read())
    p0 = [f for f in json.load(open(cache / "ne_admin0.geojson", encoding="utf8"))["features"] if f["properties"].get("ADMIN", "Colombia") == "Colombia" and f["properties"].get("NAME", "Colombia") == "Colombia"]
    p1 = [f for f in json.load(open(cache / "ne_admin1.geojson", encoding="utf8"))["features"] if f["properties"].get("admin", "Colombia") == "Colombia"]
    pais = [a for f in p0 for a in anillos(f["geometry"])]; deptos = [a for f in p1 for a in anillos(f["geometry"])]
    for n, (a, b, c, d, z, w, h, ex) in ZONAS.items():
        r = cache / f"{n}.h.bin"
        H = np.fromfile(r, np.float32).reshape(h, w) if r.exists() else alturas(a, b, c, d, z, w, h)
        H.tofile(r)
        L, O = luz(H, (b - a) / w, ex); caja = (a, b, c, d)
        P = mascara(pais, caja, w, h); D = mascara(deptos, caja, w, h, linea=2 if n == "colombia" else 3)
        np.dstack([L * 255, O * 255, P, D]).astype(np.uint8).tofile(cache / f"{n}.l.bin")
        print(n, H.shape, round(float(H.min())), round(float(H.max())), "país", round(float((P > 127).mean()), 3))

if __name__ == "__main__":
    main(Path(sys.argv[1]))
