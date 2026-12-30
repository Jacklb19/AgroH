/* Utilidades de las escenas. Todo es función del tiempo de la línea de tiempo (sin relojes ni azar). */
(function () {
  const T = window.TIEMPOS, E = T.escenas, A = (window.A = { T, E, FPS: 30 });
  const llano = s => s.toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "").replace(/^[^a-z0-9]+/, "");
  // instante (en segundos de la película) en que se dice la enésima palabra que empieza por p
  A.pal = (e, p, n = 0) => { const w = T.palabras.filter(w => w.e === e && llano(w.p).startsWith(llano(p)))[n]; if (!w) throw new Error("no está «" + p + "» en " + e); return w.t; };
  A.escena = (id, ade = 0) => { const ini = E[id].ini - ade; return { ini, fin: E[id].fin - ini, t: (p, n) => A.pal(id, p, n) - ini }; };
  A.num = (v, d = 0) => { const [a, b] = Math.abs(v).toFixed(d).split("."); return (v < 0 ? "−" : "") + a.replace(/\B(?=(\d{3})+$)/g, ".") + (b ? "," + b : ""); };
  A.lim = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x)); A.mez = (a, b, k) => a + (b - a) * k;
  A.azar = i => { const x = Math.sin(i * 127.1 + 11.7) * 43758.5453; return x - Math.floor(x); };
  A.sua = k => k * k * (3 - 2 * k);
  // fn(k) dibujada desde un tween: sirve al avanzar y al retroceder
  A.rige = (tl, ini, dur, fn, ease = "none") => { let v = 0; const o = { get k() { return v; }, set k(x) { v = x; fn(x); } }; tl.fromTo(o, { k: 0 }, { k: 1, duration: dur, ease }, ini); fn(0); };
  A.cuenta = (tl, el, a, b, ini, dur, d = 0, ease = "power2.out") => A.rige(tl, ini, dur, k => { el.textContent = A.num(A.mez(a, b, k), d); }, ease);
  // rótulo que sigue un punto del mapa (anclas.js, un valor por cuadro)
  A.sigue = (tl, el, pista, desde, ini, dur, abs0, dx = 0, dy = 0, tope = 1e4) => A.rige(tl, ini, dur, k => {
    const f = A.lim((abs0 + ini + k * dur - desde) * A.FPS, 0, pista.length - 1), i = Math.floor(f), p = pista[i], q = pista[Math.min(i + 1, pista.length - 1)], r = f - i;
    if (p[0] < -9000 || q[0] < -9000) { el.style.visibility = "hidden"; return; }
    el.style.visibility = "visible"; el.style.left = Math.min(tope, A.mez(p[0], q[0], r) + dx) + "px"; el.style.top = A.mez(p[1], q[1], r) + dy + "px"; });
  // cámara sobre una captura: encuadre = [x, y, ancho] en px de página; el alto sale del formato 16:9
  A.enc = ([x, y, w], alto = 1080) => { const s = 1920 / w; return { x: -x * s, y: -y * s, scale: s }; };
  A.pagina = (img, n) => { const r = window.PAGINA[n]; img.style.width = "1280px"; img.style.height = r.alto + "px"; return r; };
  A.traza = (tl, sel, ini, dur, ease = "power2.inOut") => document.querySelectorAll(sel).forEach(e => { const L = Math.ceil(e.getTotalLength()) + 2; e.style.strokeDasharray = L; tl.fromTo(e, { strokeDashoffset: L }, { strokeDashoffset: 0, duration: dur, ease }, ini); });
  // texto que sube detrás de su propia línea
  A.sube = (tl, sel, ini, dur = 0.55, cada = 0.07, ease = "power4.out") => tl.fromTo(sel, { yPercent: 112 }, { yPercent: 0, duration: dur, ease, stagger: cada }, ini);
  A.LOGO = '<svg viewBox="0 0 32 32"><rect width="32" height="32" rx="8" fill="#155436"/><g transform="translate(4 4)" fill="none" stroke="#fff" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path class="l1" d="M7 20h10"/><path class="l2" d="M12 20v-8"/><path class="l3" d="M12 12c0-4 3-6 7-6 0 4-3 6-7 6z"/><path class="l4" d="M12 12c0-3-2-5-6-5 0 3 2 5 6 5z"/></g></svg>';
  // mata de maíz: g de 0 (semilla) a 1 (mazorca); origen en el suelo
  A.maiz = (g, o = {}) => {
    const alto = 560 * Math.pow(A.lim((g - .06) / .94), .85), nh = Math.round(A.mez(2, 10, A.lim((g - .08) / .8))), c1 = o.c1 || "#1a7a4a", c2 = o.c2 || "#22a35f", c3 = o.c3 || "#155436"; let s = "";
    if (g < .05) return '<ellipse cx="0" cy="34" rx="17" ry="13" fill="#f2b632"/><path d="M-9 30q9-9 18 0" fill="none" stroke="#b97a12" stroke-width="3" stroke-linecap="round"/>';
    const w = A.mez(7, 22, g), xs = y => Math.sin(y / alto * 1.5) * 10 * g, hoja = i => {
      const f = nh < 2 ? .5 : i / (nh - 1), y = -alto * A.mez(.10, .86, f), lado = i % 2 ? 1 : -1, L = A.mez(60, 250, g) * (1 - Math.abs(f - .45) * .75), x = xs(-y), sube = L * A.mez(.42, .72, f), cae = L * A.mez(.30, -.02, f), an = A.mez(8, 25, g);
      const px = x + lado * L, py = y + cae, t = i % 3 === 0 ? c2 : c1; return `<path d="M${x} ${y} C${x + lado * L * .28} ${y - sube} ${x + lado * L * .68} ${y - sube * .95} ${px} ${py} C${x + lado * L * .70} ${y - sube * .55} ${x + lado * L * .34} ${y - sube * .45 + an} ${x} ${y + an}Z" fill="${t}"/><path d="M${x} ${y + an * .4} C${x + lado * L * .30} ${y - sube * .72 + an * .4} ${x + lado * L * .68} ${y - sube * .76} ${px} ${py}" fill="none" stroke="${c3}" stroke-width="${A.mez(1.5, 3, g)}" opacity=".55"/>`; };
    for (let i = 0; i < nh; i += 2) s += hoja(i);
    s += `<path d="M${-w / 2} 6 L${xs(alto) - w * .28} ${-alto} h${w * .56} L${w / 2} 6Z" fill="${c3}"/>`;
    for (let i = 1; i < nh; i += 2) s += hoja(i);
    if (g > .62) { const k = A.lim((g - .62) / .3), x = xs(alto); for (let i = -3; i <= 3; i++) s += `<path d="M${x} ${-alto + 8} q${i * 9 * k} ${-52 * k} ${i * 21 * k} ${(-84 + Math.abs(i) * 11) * k}" fill="none" stroke="#d9a441" stroke-width="${5 * k}" stroke-linecap="round"/>`; }
    if (g > .8) { const k = A.lim((g - .8) / .2), y = -alto * .47, x = xs(alto * .47) + 12; let gr = ""; for (let a = 0; a < 9; a++) for (let b = -1; b <= 1; b++) gr += `<circle cx="${b * 11}" cy="${-16 - a * 11.5}" r="5.6" fill="${(a + b) % 2 ? "#f6c445" : "#f2b632"}"/>`;
      s += `<g transform="translate(${x} ${y}) rotate(24) scale(${k * 1.22})"><path d="M-21 0C-30 -48 -20 -112 0 -128C20 -112 30 -48 21 0Z" fill="#f2b632"/>${gr}<path d="M-25 8C-46 -34 -34 -80 -20 -98C-22 -58 -8 -22 4 8Z" fill="${c2}"/><path d="M25 8C44 -30 34 -66 23 -82C22 -50 10 -20 -2 8Z" fill="${c1}"/><path d="M-4 -126q-12 -22 -26 -20M0 -128q0 -24 8 -34M4 -126q12 -18 26 -14" fill="none" stroke="#b45309" stroke-width="3" stroke-linecap="round"/></g>`; }
    return s; };
})();
