"""Captura la página de Alpa para el video. Uso: python capturas.py [https://alpa-colombia.vercel.app] [prediccion datos-1 …]
Guarda assets/pagina/<nombre>.jpg y assets/pagina/rects.js (posición de cada elemento, en px de página).
Sin nombres captura todo; con nombres repite solo esas páginas. Se puede repetir cuando la página cambie: las escenas leen las posiciones, no las llevan escritas."""
import asyncio, json, re, sys
from pathlib import Path
from playwright.async_api import async_playwright

RAIZ = Path(__file__).resolve().parent.parent; SAL = RAIZ / "assets" / "pagina"; ANCHO, DSF = 1280, 3
ARG = sys.argv[1:]; BASE = (ARG.pop(0) if ARG and ARG[0].startswith("http") else "https://alpa-colombia.vercel.app").rstrip("/"); R = {}

async def caja(loc):
    b = await loc.bounding_box()
    return [round(b[k], 1) for k in ("x", "y", "width", "height")] if b else None

async def quieta(p, texto=None):
    """Espera el contenido (no un tiempo fijo): el texto pedido, sin esqueletos de carga y con la altura estable 1,5 s."""
    if texto: await p.get_by_text(texto, exact=True).first.wait_for(state="visible", timeout=45000)
    antes, igual = None, 0
    for _ in range(90):
        ahora = await p.evaluate("[document.documentElement.scrollHeight, document.querySelectorAll('main .animate-pulse, main [aria-busy=true]').length]"); igual = igual + 1 if ahora == antes and not ahora[1] else 0; antes = ahora
        if igual >= 5: return
        await p.wait_for_timeout(300)
    raise RuntimeError(f"la página no se quedó quieta: {antes}")

async def abrir(nav, ruta, dsf=DSF):
    c = await nav.new_context(viewport={"width": ANCHO, "height": 720}, device_scale_factor=dsf, locale="es-CO", reduced_motion="reduce"); p = await c.new_page()
    await p.goto(BASE + ruta, wait_until="networkidle", timeout=60000); await quieta(p); return p

async def foto(p, n, y0, alto):
    await p.evaluate("()=>{window.scrollTo(0,0);document.querySelectorAll('header').forEach(h=>{if(getComputedStyle(h).position!=='static')h.style.position='relative'})}"); await p.wait_for_timeout(250)
    alto = min(alto, await p.evaluate("document.documentElement.scrollHeight") - y0)
    await p.screenshot(path=str(SAL / f"{n}.jpg"), type="jpeg", quality=93, full_page=True, clip={"x": 0, "y": y0, "width": ANCHO, "height": alto}); R[n] = {"y0": y0, "alto": alto}

async def prioridades(nav):
    p = await abrir(nav, "/prioridades"); await p.get_by_text("Ver pronóstico").first.wait_for(timeout=30000); await foto(p, "prioridades", 0, 1800)
    r = R["prioridades"]; r["titulo"] = await caja(p.locator("h1")); r["regla"] = await caja(p.get_by_text(re.compile("cumplen la regla")).first); r["orden"] = await caja(p.get_by_text(re.compile("Es un orden")).first)
    r["texto"] = await p.get_by_text(re.compile("cumplen la regla")).first.inner_text(); r["filas"] = []
    v = p.get_by_text("Ver pronóstico")
    for i in range(min(9, await v.count())):
        f = v.nth(i).locator("xpath=ancestor::*[self::li or self::article or self::tr][1]")
        if not await f.count(): f = v.nth(i).locator("xpath=ancestor::div[2]")
        d = {"caja": await caja(f), "texto": (await f.inner_text()).split("\n")}
        for k, t in (("pronostico", "Pronóstico"), ("referencia", "Referencia"), ("cambio", "Cambio esperado")):
            e = f.get_by_text(t, exact=True).first; d[k] = await caja(e.locator("xpath=..")) if await e.count() else None
        r["filas"].append(d)

async def prediccion(nav):
    p = await abrir(nav, "/prediccion"); await foto(p, "prediccion-antes", 0, 1100)
    b = p.get_by_role("button", name="Ver pronóstico"); r = R["prediccion-antes"]; r["boton"] = await caja(b); r["campos"] = [await caja(x) for x in await p.locator("main select, main input").all()]; r["titulo"] = await caja(p.locator("h1"))
    await b.click(); await quieta(p, "Rango estimado"); await foto(p, "prediccion", 0, 3400); r = R["prediccion"]; r["bloques"] = []
    for h in await p.locator("main h2, main h3, main dt, main summary").all():
        if await h.is_visible(): r["bloques"].append([(await h.inner_text()).strip()[:70], await caja(h), await caja(h.locator("xpath=ancestor::*[self::section or self::article or contains(@class,'rounded')][1]")) if await h.locator("xpath=ancestor::*[self::section or self::article or contains(@class,'rounded')][1]").count() else None])

    e = p.get_by_text("Fuentes de evidencia", exact=True).first; r["fuentes"] = await caja(e.locator("xpath=..")); r["fuentes_titulo"] = await caja(e); r["lista"] = [[(await x.inner_text()).strip(), await caja(x), await caja(x.locator("a").first)] for x in await e.locator("xpath=..").locator("li").all()]
    e = p.get_by_text("Rango estimado", exact=True).first; r["rango"] = await caja(e.locator("xpath=.."))
    e = p.get_by_text("Por qué este resultado", exact=True).first; r["porque"] = await caja(e.locator("xpath=.."))

async def cerca(nav):
    """El encabezado del resultado al doble de resolución, para el acercamiento a la cifra."""
    p = await abrir(nav, "/prediccion", 2 * DSF); await p.get_by_role("button", name="Ver pronóstico").click(); await quieta(p, "Rango estimado")
    await p.evaluate("()=>{window.scrollTo(0,0);document.querySelectorAll('header').forEach(h=>{if(getComputedStyle(h).position!=='static')h.style.position='relative'})}"); await p.wait_for_timeout(250)
    m = await caja(p.locator("main h2, main h3").filter(has_text="Maíz").first); g = await caja(p.get_by_text("Rango estimado", exact=True).first); f = await caja(p.get_by_text(re.compile("^Rendimiento esperado en")).first)
    x, y = round(m[0]) - 35, round(m[1]) - 31; w, h = round(g[0]) - 4 - x, round(f[1] + f[3]) + 36 - y
    await p.screenshot(path=str(SAL / "prediccion-cerca.jpg"), type="jpeg", quality=93, full_page=True, clip={"x": x, "y": y, "width": w, "height": h}); R["prediccion-cerca"] = {"caja": [x, y, w, h], "cifra": await caja(p.get_by_text("5,1", exact=True).first)}

async def datos(nav, i):
    p = await abrir(nav, "/datos"); t = p.get_by_role("tab"); n = await t.count()
    if i >= n: return
    nombre = (await t.nth(i).inner_text()).strip(); await t.nth(i).click(); await p.wait_for_timeout(800); await quieta(p); k = f"datos-{i}"; await foto(p, k, 0, 2650)
    R[k].update(pestana=nombre, pestanas=[[(await t.nth(j).inner_text()).strip(), await caja(t.nth(j))] for j in range(n)], bloques=[[(await h.inner_text()).strip()[:70], await caja(h), await caja(h.locator("xpath=ancestor::*[self::section or self::article or contains(@class,'rounded')][1]"))] for h in await p.locator("main h2, main h3").all() if await h.is_visible() and await h.locator("xpath=ancestor::*[self::section or self::article or contains(@class,'rounded')][1]").count()])

async def asistente(nav):
    p = await abrir(nav, "/asistente"); await foto(p, "asistente", 0, 1000); r = R["asistente"]; r["hacer"] = await caja(p.get_by_text("Qué puede hacer").first.locator("xpath=..")); r["campo"] = await caja(p.locator("main textarea, main input").first); r["titulo"] = await caja(p.locator("h1"))
    r["ejemplos"] = [[(await b.inner_text()).strip(), await caja(b)] for b in await p.locator("main button").all() if (await b.inner_text()).strip()]
    b = p.locator("main button"); r["botones"] = [await caja(b.nth(i)) for i in range(await b.count()) if not (await b.nth(i).inner_text()).strip()]

async def main():
    SAL.mkdir(parents=True, exist_ok=True)
    async with async_playwright() as pw:
        nav = await pw.chromium.launch(); sem = asyncio.Semaphore(3)
        async def turno(c):
            async with sem: await c
        fallos = []; T = {"prioridades": lambda: prioridades(nav), "prediccion": lambda: prediccion(nav), "prediccion-cerca": lambda: cerca(nav), "asistente": lambda: asistente(nav), **{f"datos-{i}": lambda i=i: datos(nav, i) for i in range(6)}}; T = {k: f() for k, f in T.items() if not ARG or k in ARG}
        for t, e in zip(T, await asyncio.gather(*map(turno, T.values()), return_exceptions=True)):
            if e: fallos.append(t); print("falló", t, repr(e)[:300])
        await nav.close()
    if fallos: sys.exit("No se guardó rects.js: repite la captura.")
    f = SAL / "rects.js"; previo = json.loads(f.read_text(encoding="utf8")[14:].rstrip().rstrip(";")) if ARG and f.exists() else {}; R.update({k: v for k, v in previo.items() if k not in R})
    f.write_text("window.PAGINA=" + json.dumps(R, ensure_ascii=False) + ";\n", encoding="utf8"); print(json.dumps(R, ensure_ascii=False)[:9000])
asyncio.run(main())
