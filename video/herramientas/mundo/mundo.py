"""Renderiza el mundo 3D. Uso: python mundo.py <cache> <three.module.js> <salida> cuadros 1.5 12 ...   |   video <nombre> <desde> <hasta>   |   video cierre"""
import base64, json, subprocess, sys, time
from pathlib import Path
from playwright.sync_api import sync_playwright

AQUI = Path(__file__).resolve().parent; RAIZ = AQUI.parent.parent; FPS = 30
T = json.load(open(RAIZ / "tiempos.json", encoding="utf8")); CI, FIN = round(T["escenas"]["cierre"]["ini"] - .167, 3), round(T["total"] + .1, 3)  # clip del cierre
LUGARES = json.load(open(AQUI / "lugares.json", encoding="utf8"))

def abrir(p, cache, three):
    b = p.chromium.launch(channel="chromium", headless=True, args=["--use-angle=d3d11", "--enable-gpu", "--ignore-gpu-blocklist", "--force_high_performance_gpu"])
    g = b.new_page(viewport={"width": 1920, "height": 1080})
    g.on("console", lambda m: print("consola:", m.text[:600]) if m.type in ("error", "warning") else None); g.on("pageerror", lambda e: print("error:", e))
    def servir(r):
        u = r.request.url.split("mundo.local")[1].split("?")[0]
        f = {"/": AQUI / "mundo.html", "/three.js": three, "/tiempos.json": RAIZ / "tiempos.json"}.get(u) or cache / u.replace("/cache/", "")
        r.fulfill(path=str(f), content_type={".html": "text/html", ".js": "text/javascript", ".json": "application/json", ".png": "image/png"}.get(Path(f).suffix, "application/octet-stream")) if Path(f).exists() else r.abort()
    g.route("**/*", servir)
    g.goto("http://mundo.local/?ss=" + ("0.2" if "anclas" in sys.argv else "2") + "&lugares=" + json.dumps([l["p"] for l in LUGARES]).replace(" ", "")); g.wait_for_function("window.listo===true", timeout=90000)
    return b, g

def main():
    cache, three, sal, modo, *a = sys.argv[1:]; cache, sal = Path(cache), Path(sal); sal.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        b, g = abrir(p, cache, three)
        if modo == "cuadros":
            for t in a:
                d, i = g.evaluate("t=>window.cuadro(t)", float(t)); (sal / f"m{float(t):06.2f}.jpg").write_bytes(base64.b64decode(d.split(",")[1])); print(t, json.dumps(i)[:420])
        elif modo == "anclas":  # posición en pantalla de cada lugar, cuadro a cuadro, para los rótulos
            r = {}
            for n, t0, t1 in (("mundo", 0, 47.8), ("cierre", CI, FIN)):
                q = [g.evaluate("t=>window.dibuja(t)", t0 + k / FPS) for k in range(round((t1 - t0) * FPS))]; f2 = lambda c: [[round(a) if abs(a) < 9999 and v else -9999 for a in (x, y)] for x, y, v in c]
                r[n] = {"desde": t0, "secos": [a["secos"] for a in q], "lug": {l["n"]: f2([a["lug"][i] for a in q]) for i, l in enumerate(LUGARES)}, "cap": [f2([a["cap"][i] for a in q]) for i in range(3)], "esp": [f2([a["esp"][i] for a in q]) for i in range(3)], "pri": [f2([a["pri"][i] for a in q]) for i in range(len(q[0]["pri"]))]}
            (RAIZ / "assets/datos/anclas.js").write_text("window.ANCLAS=" + json.dumps(r, separators=(",", ":"), ensure_ascii=False) + ";\n", encoding="utf8")
        else:
            n = a[0]; t0, t1 = (CI, FIN) if n == "cierre" else (float(a[1]), float(a[2])); N = round((t1 - t0) * FPS); ini = time.time()
            f = subprocess.Popen(["ffmpeg", "-y", "-v", "error", "-f", "image2pipe", "-c:v", "mjpeg", "-r", str(FPS), "-i", "-", "-vf", "scale=in_range=full:out_range=tv:out_color_matrix=bt709,format=yuv420p", "-c:v", "libx264", "-preset", "medium", "-crf", "13", "-g", "15", "-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709", str(sal / f"{n}.mp4")], stdin=subprocess.PIPE)
            pista = []
            for k in range(N):
                d, i = g.evaluate("t=>window.cuadro(t)", t0 + k / FPS); f.stdin.write(base64.b64decode(d.split(",")[1])); pista.append(i)
            f.stdin.close(); f.wait(); json.dump({"desde": t0, "cuadros": pista}, open(sal / f"{n}.json", "w")); print(n, N, "cuadros en", round(time.time() - ini), "s")
        b.close()

if __name__ == "__main__":
    main()
