"""Cuadros sueltos de la película sin renderizarla: python herramientas/ver.py <salida> <t1> <t2> ...
Monta las escenas de index.html, lleva cada línea de tiempo a su instante y fotografía a mitad de tamaño."""
import re, sys
from pathlib import Path
from playwright.sync_api import sync_playwright
R = Path(__file__).resolve().parent.parent; sal = Path(sys.argv[1]); sal.mkdir(parents=True, exist_ok=True); TT = [float(x) for x in sys.argv[2:]]
ix = (R / "index.html").read_text(encoding="utf8")
H = [(m[0], float(m[1]), float(m[2]), int(m[3])) for m in re.findall(r'<div id="([\w]+)" class="clip"[^>]*data-start="([\d.]+)" data-duration="([\d.]+)"[^>]*z-index:(\d+)', ix)]
usa = {h[0] for h in H for t in TT if h[1] <= t < h[1] + h[2]}; cuerpo = ""
for n, a, d, z in H:
    f = R / "compositions" / f"{n}.html"
    if n not in usa or not f.exists(): continue
    c = re.search(r"<template>(.*)</template>", f.read_text(encoding="utf8"), re.S)[1]
    est = "".join(re.findall(r"<style>(.*?)</style>", c, re.S)).replace("#root", f"#r-{n}"); c = re.sub(r"<style>.*?</style>", "", c, flags=re.S).replace('id="root"', f'id="r-{n}"')
    c = re.sub(r"<script>(.*?)</script>", lambda m: "<script>(()=>{" + m[1].replace("#root", f"#r-{n}") + "})()</script>", c, flags=re.S); cuerpo += f'<style>{est}</style><div class="h" data-n="{n}" data-a="{a}" data-d="{d}" style="position:absolute;inset:0;z-index:{z}">{c}</div>'
vid = "".join(f'<video class="v" src="/{s}" muted preload="auto" data-a="{a}" data-d="{d}" style="position:absolute;inset:0;z-index:{z}"></video>' for s, a, d, z in re.findall(r'<video[^>]*src="([^"]+)"[^>]*data-start="([\d.]+)" data-duration="([\d.]+)"[^>]*z-index:(\d+)', ix))
cab = re.search(r"<head>(.*?)</head>", ix, re.S)[1]
doc = f"<!doctype html><html><head><base href='/'>{cab}</head><body><div style='position:relative;width:1920px;height:1080px;overflow:hidden;background:#0e2e4f'><script>window.__timelines={{}}</script>{vid}{cuerpo}</div></body></html>"
import http.server, threading, functools
class Q(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        if self.path == "/ver": b = doc.encode(); self.send_response(200); self.send_header("Content-Type", "text/html; charset=utf-8"); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b); return
        f = R / self.path.lstrip("/").split("?")[0]; rg = self.headers.get("Range")
        if rg and f.is_file():
            n = f.stat().st_size; a, b = re.match(r"bytes=(\d+)-(\d*)", rg).groups(); a = int(a); b = min(int(b) if b else a + 4_000_000, n - 1); self.send_response(206); self.send_header("Content-Type", "video/mp4"); self.send_header("Accept-Ranges", "bytes"); self.send_header("Content-Range", f"bytes {a}-{b}/{n}"); self.send_header("Content-Length", str(b - a + 1)); self.end_headers()
            with open(f, "rb") as h: h.seek(a); self.wfile.write(h.read(b - a + 1))
            return
        super().do_GET()
srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Q, directory=str(R))); threading.Thread(target=srv.serve_forever, daemon=True).start()
with sync_playwright() as p:
    b = p.chromium.launch(); g = b.new_page(viewport={"width": 1920, "height": 1080}); g.on("pageerror", lambda e: print("ERROR", str(e)[:300])); g.on("console", lambda m: print("consola", m.text[:200]) if m.type == "error" else None)
    g.goto(f"http://127.0.0.1:{srv.server_port}/ver", wait_until="load"); g.evaluate("document.fonts.ready")
    for t in TT:
        g.evaluate("""async t=>{for(const h of document.querySelectorAll('.h')){const a=+h.dataset.a,d=+h.dataset.d,on=t>=a&&t<a+d;h.style.display=on?'':'none';const l=window.__timelines[h.dataset.n];if(on&&l){l.totalTime(t-a,false)}}
          for(const v of document.querySelectorAll('.v')){const a=+v.dataset.a,on=t>=a&&t<a+ +v.dataset.d;v.style.display=on?'':'none';if(on){if(v.readyState<1)await new Promise(r=>v.onloadedmetadata=r);await new Promise(r=>{v.onseeked=r;v.currentTime=t-a+.001;setTimeout(r,2500)})}}
          await Promise.all([...document.images].map(i=>i.decode().catch(()=>0)))}""", t)
        g.screenshot(path=str(sal / f"v{t:06.2f}.jpg"), type="jpeg", quality=88)
    b.close()
