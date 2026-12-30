"use client";
import { useEffect, useRef, useState } from "react";
import ConfidenceBar from "./charts/ConfidenceBar";
import ForecastReview from "./ForecastReview";
import SerieChart from "./charts/SerieChart";
import TourOverlay from "./TourOverlay";
import { Icon } from "./icons";
import { numero, plural } from "./lecturas";
import { Panel, Tabs } from "./Tabs";
import { Estado, Fallo, SectionHead, RiskBadge } from "./ui";
import useConsulta from "./useConsulta";
import { fmtNum, signed, temporadasDisponibles } from "@/lib/format";
import { labelFeature } from "@/lib/labels";

/* Caso piloto con el que abre la página si está en los datos: maíz en El Espinal, Tolima. */
const PILOTO = { municipio: "73268", cultivo: /^ma[ií]z\b/i };

const TOUR_STEPS = [
  { refKey: "muni",      placement: "right", title: "Dónde vas a sembrar",
    desc: "Elige el departamento y luego el municipio. Verás también el clima de hoy en ese lugar." },
  { refKey: "cultivo",   placement: "right", title: "Qué vas a sembrar",
    desc: "Consulta los cultivos disponibles para el municipio seleccionado." },
  { refKey: "temporada", placement: "right", title: "Cuándo vas a sembrar",
    desc: "Solo se ofrecen temporadas cuya ventana de siembra sigue abierta. El pronóstico es del rendimiento de ese año; el semestre ajusta las recomendaciones." },
  { refKey: "submit",    placement: "top",   title: "Consultar", desc: "El resultado aparece en segundos." },
  { refKey: "result",    placement: "left",  title: "Tu resultado",
    desc: "Rendimiento esperado, rango estimado, cómo ha variado en el pasado y qué tan preciso ha sido el modelo con este cultivo." },
];

const VARIAB = {
  BAJO:  { label: "Variabilidad baja",  texto: "El rendimiento ha sido estable" },
  MEDIO: { label: "Variabilidad media", texto: "El rendimiento cambia de un año a otro" },
  ALTO:  { label: "Variabilidad alta",  texto: "El rendimiento ha sido muy irregular" },
};
const VARIAB_RIESGO = { BAJO: "bajo", MEDIO: "medio", ALTO: "alto" };

/* ── Resultado ───────────────────────────────────────────────────────── */
function ResultPanel({ r, temporada, aniosDatos }) {
  const v = r.variabilidad ? VARIAB[r.variabilidad.nivel] : null;
  const u = r.ultimo_real;
  const cambio = u?.valor > 0 ? ((r.yhat - u.valor) / u.valor) * 100 : null;
  const serie = [
    ...r.historia.map((h) => ({ anio: h.anio, real: h.real, backtest: h.backtest })),
    { anio: r.anio, pronostico: r.yhat, low: r.low, high: r.high },
  ];

  return (
    <div className="result-filled fade-in">
      <div className="result-head">
        <div>
          <h2>{r.cultivo.nombre}</h2>
          <div className="sub">{r.municipio.nombre}, {r.municipio.departamento} · cosecha {r.anio}</div>
        </div>
        {v && <RiskBadge nivel={VARIAB_RIESGO[r.variabilidad.nivel]} label={v.label} />}
      </div>

      <div className="result-main">
        <div>
          <div className="result-num">{fmtNum(r.yhat)}<small>t/ha</small></div>
          <div className="result-lbl">Rendimiento esperado en {r.anio}</div>
        </div>
        <div className="ci-block">
          <div className="ci-title">Rango estimado</div>
          <ConfidenceBar low={r.low} mid={r.yhat} high={r.high} vmin={Math.max(0, r.low * 0.8)} vmax={r.high * 1.08} />
        </div>
      </div>

      <p className="result-summary">
        Para {r.anio} se esperan unas <strong>{fmtNum(r.yhat)} toneladas por hectárea</strong> cosechada.
        {cambio != null && (
          <> En {u.anio} se registraron {fmtNum(u.valor)} t/ha
            {Math.abs(cambio) < 3 ? ", así que se espera un rendimiento similar." :
              <>, así que se espera un cambio de <strong className={cambio >= 0 ? "pos" : "neg"}>{signed(cambio, 0)} %</strong>.</>}
          </>
        )}
        {" "}El rango estimado va de <strong>{fmtNum(r.low)}</strong> a <strong>{fmtNum(r.high)}</strong> t/ha.
      </p>

      <ForecastReview evidence={r.evidencia} priority={r.prioridad_revision} />

      <div className="metrics-3">
        <div className={`metric-mini risk-${v ? VARIAB_RIESGO[r.variabilidad.nivel] : ""}`}>
          <div className="v">{r.variabilidad ? `±${r.variabilidad.cv} %` : "—"}</div>
          <div className="l">{v ? `${v.texto} (${plural(r.variabilidad.anios, "año", "años")} con datos)` : "Faltan años de datos para saber cuánto varía"}</div>
        </div>
        <div className="metric-mini">
          <div className="v">{r.precision_cultivo ? `${r.precision_cultivo.error_relativo} %` : "—"}</div>
          <div className="l">{r.precision_cultivo ? "Error típico del modelo" : "El modelo no se ha probado"} en {r.cultivo.nombre.toLowerCase()}</div>
        </div>
        <div className="metric-mini">
          <div className="v">{u ? fmtNum(u.valor) : "—"}</div>
          <div className="l">{u ? `Último dato real (${u.anio}), t/ha` : "No hay un dato real de este cultivo aquí"}</div>
        </div>
      </div>

      <div className="result-chart">
        <h3 className="mini-title">Historia y pronóstico en {r.municipio.nombre}</h3>
        <SerieChart titulo={`${r.cultivo.nombre} en ${r.municipio.nombre}`} rows={serie} height={210} />
      </div>

      <Escenarios escenarios={r.escenarios} anio={r.anio} aniosDatos={aniosDatos} />
      <ShapPanel shap={r.shap} />
      <p className="panel-foot">
        Pronóstico del rendimiento anual de {r.anio}. Siembra en el {temporada.semestre === "A" ? "primer" : "segundo"} semestre:
        revisa la pestaña “Qué hacer” para la ventana de siembra.
      </p>
    </div>
  );
}

/* Los tres pronósticos que calculó el modelo para ese año: normal, con El Niño y con La Niña. Que se parezcan no prueba
   que El Niño no afecte el cultivo, y la nota lo dice. */
function Escenarios({ escenarios, anio, aniosDatos: [desde, hasta] }) {
  const lista = ["La Niña", "Neutral", "El Niño"].map((e) => escenarios.find((x) => x.escenario === e)).filter(Boolean);
  if (lista.length < 2) return null;
  const valores = lista.map((e) => e.yhat);
  const parecidos = Math.max(...valores) - Math.min(...valores) < 0.03 * Math.max(...valores);
  return (
    <div className="scen-panel">
      <h3 className="mini-title">¿Y si hay El Niño o La Niña en {anio}?</h3>
      <ul className="scen-row">
        {lista.map((e) => (
          <li key={e.escenario} className={`scen ${e.escenario === "Neutral" ? "base" : ""}`}>
            <span>{e.escenario === "Neutral" ? "Año normal" : e.escenario}</span>
            <strong>{fmtNum(e.yhat)} <small>t/ha</small></strong>
            <span>entre {fmtNum(e.low)} y {fmtNum(e.high)}</span>
          </li>
        ))}
      </ul>
      <p className="scen-note">
        {parecidos
          ? `Los escenarios casi no se diferencian. No significa que El Niño no afecte este cultivo: con ${desde ? `solo ${plural(hasta - desde + 1, "año", "años")} de cosechas` : "tan pocos años de cosechas"}, los datos no permiten medir un efecto mayor.`
          : "Son pronósticos del modelo para cada escenario, a partir de las cosechas registradas en años con El Niño y con La Niña."}
      </p>
    </div>
  );
}

function ShapPanel({ shap }) {
  if (!Array.isArray(shap) || shap.length === 0) return null;
  const maxAbs = Math.max(...shap.map((s) => Math.abs(s.shap || 0)), 0.001);
  return (
    <div className="shap-panel">
      <h3 className="shap-title">Por qué este resultado</h3>
      <p className="shap-sub">
        El modelo parte de lo que ya rindió el cultivo en el municipio y lo ajusta. Estos factores fueron los que más
        movieron el resultado:
      </p>
      {shap.map((s, i) => {
        const val = Number(s.shap || 0);
        const pct = (Math.abs(val) / maxAbs) * 100;
        const up = val >= 0;
        return (
          <div key={i} className="shap-row">
            <div className="shap-meta">
              <span>{labelFeature(s.feature)}</span>
              {Math.abs(val) < 0.005
                ? <span>Casi no lo cambia</span>
                : <span className={up ? "pos" : "neg"}>{up ? "Sube" : "Baja"} {fmtNum(Math.abs(val), 2)} t/ha</span>}
            </div>
            <div className="diverge-track">
              <span className={up ? "pos" : "neg"} style={up ? { left: "50%", width: `${pct / 2}%` } : { left: `${50 - pct / 2}%`, width: `${pct / 2}%` }} />
              <i />
            </div>
          </div>
        );
      })}
    </div>
  );
}

/* ── Qué hacer ───────────────────────────────────────────────────────── */
const REC_ICON = { calendario: Icon.calendar, suelo: Icon.layers, clima: Icon.cloudRain };

function Recomendacion({ muni, cultivo, semestre }) {
  const consulta = useConsulta("/api/recomendacion", { id_municipio: muni, id_cultivo: cultivo, semestre });
  if (!consulta.datos) return <Estado consulta={consulta} cargando="Preparando recomendaciones…" fallo="No pudimos preparar las recomendaciones." />;
  return (
    <>
      <div className="rec-grid">
        {consulta.datos.recomendaciones.map((r) => {
          const I = r.alerta ? Icon.alert : REC_ICON[r.tipo] || Icon.checkCircle;
          return (
            <div key={r.tipo} className={`rec-card ${r.alerta ? "warn" : ""}`}>
              <span className="icon-chip"><I size={18} /></span>
              <h3>{r.titulo}</h3>
              <p>{r.detalle}</p>
              <p className="rec-src">{r.fuente}</p>
            </div>
          );
        })}
      </div>
      <p className="panel-foot">Orientación general basada en datos públicos. Consulta siempre con un asistente técnico local antes de sembrar.</p>
    </>
  );
}

/* ── Comparar con la región ──────────────────────────────────────────── */
function Comparativo({ r }) {
  const consulta = useConsulta(`/api/comparativo?muni=${r.municipio.id}&cultivo=${r.cultivo.id}&anio=${r.anio}`);
  const data = consulta.datos;
  const cultivo = r.cultivo.nombre.toLowerCase();
  if (!data) return <Estado consulta={consulta} cargando="Buscando municipios para comparar…" fallo="No pudimos hacer la comparación." />;
  if (data.filas.length < 2) {
    return <p className="panel-empty">No hay otros municipios de {data.departamento ?? "este departamento"} con pronóstico de {cultivo} para {r.anio}.</p>;
  }
  return (
    <>
      <p className="panel-lead">
        {data.posicion
          ? <>En {data.departamento}, <strong>{r.municipio.nombre}</strong> ocupa el puesto <strong>{data.posicion} de {data.total}</strong> municipios
            por rendimiento esperado de {cultivo} en {r.anio}.</>
          : <>Rendimiento esperado de {cultivo} en {r.anio} en municipios de {data.departamento}.</>}
      </p>
      <div className="table-scroll" tabIndex={0} role="group" aria-label="Tabla comparativa">
        <table className="data-table">
          <thead><tr><th scope="col">Municipio</th><th scope="col">Rendimiento esperado {r.anio}</th><th scope="col">Frente a su último año</th></tr></thead>
          <tbody>
            {data.filas.map((f) => (
              <tr key={f.id} className={f.actual ? "current" : ""}>
                <th scope="row">{f.municipio}{f.actual && <span className="tag-current">Tu consulta</span>}</th>
                <td className="num">{fmtNum(f.rendimiento)} <span className="muted">t/ha</span></td>
                <td className={`num ${f.cambio_pct == null ? "" : f.cambio_pct >= 0 ? "pos" : "neg"}`}>
                  {f.cambio_pct == null ? "—" : `${signed(f.cambio_pct)} %`}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p className="panel-foot">Las diferencias entre municipios reflejan lo que cada uno ha reportado en las Evaluaciones Agropecuarias Municipales (EVA).</p>
    </>
  );
}

/* ── Clima en vivo (Open-Meteo) ──────────────────────────────────────── */
function ClimaActual({ id }) {
  const { datos, error } = useConsulta(id && `/api/clima/actual?id=${id}`);
  const a = datos?.actual;
  if (!a) return <p className="field-hint">{error || datos ? "El clima de hoy no está disponible en este momento." : "Consultando el clima de hoy…"}</p>;
  const Sky = a.es_de_dia ? Icon.sun : Icon.moon;
  return (
    <div className="weather-now">
      <Sky size={20} />
      <div className="weather-place">
        <strong>Clima ahora</strong>
        <span>Open-Meteo · en vivo</span>
      </div>
      <div className="weather-vals">
        <span><Icon.thermo size={13} /> <span className="solo-lector">Temperatura:</span> {numero(a.temperatura_c)} °C</span>
        <span><Icon.drop size={13} /> <span className="solo-lector">Humedad:</span> {numero(a.humedad_pct)} %</span>
        <span><Icon.cloudRain size={13} /> <span className="solo-lector">Lluvia:</span> {numero(a.precipitacion_mm)} mm</span>
        <span><Icon.wind size={13} /> <span className="solo-lector">Viento:</span> {numero(a.viento_kmh)} km/h</span>
      </div>
    </div>
  );
}

/* ── Siguientes pasos ────────────────────────────────────────────────── */
const FOLLOW_TABS = [
  { id: "hacer",    label: "Qué hacer",              icon: Icon.checkCircle },
  { id: "comparar", label: "Comparar con la región", icon: Icon.barChart },
];

function FollowUp({ r, temporada }) {
  const [tab, setTab] = useState("hacer");
  return (
    <div className="card followup fade-in">
      <div className="followup-head">
        <h2>Siguientes pasos</h2>
        <Tabs grupo="pasos" etiqueta="Siguientes pasos" opciones={FOLLOW_TABS} activa={tab} onCambio={setTab} />
      </div>
      <div className="card-body">
        <Panel grupo="pasos" id="hacer" activa={tab}><Recomendacion muni={r.municipio.id} cultivo={r.cultivo.id} semestre={temporada.semestre} /></Panel>
        <Panel grupo="pasos" id="comparar" activa={tab}><Comparativo r={r} /></Panel>
      </div>
    </div>
  );
}

/* ── Página ──────────────────────────────────────────────────────────── */
export default function PagePrediccion() {
  const lista = useConsulta("/api/municipios");
  const modelo = useConsulta("/api/modelo");
  const [eleccion, setEleccion] = useState({});       // lo que la persona cambió: { municipio, cultivo, temporada }
  const [enviada, setEnviada] = useState(null);       // cuerpo de la última consulta; null si el formulario cambió después
  const [tourActive, setTourActive] = useState(false);

  /* Lo elegido o, si no hay elección o no está disponible, el caso piloto y luego la primera opción. */
  const municipios = lista.datos ?? [];
  const muni = municipios.find((m) => m.id === eleccion.municipio) ?? municipios.find((m) => m.id === PILOTO.municipio) ?? municipios[0];
  const deptos = [...new Set(municipios.map((m) => m.departamento))].sort((a, b) => a.localeCompare(b, "es"));
  const catalogo = useConsulta(muni && `/api/cultivos?muni=${encodeURIComponent(muni.id)}`);
  const cultivos = catalogo.datos ?? [];
  const cultivo = cultivos.find((c) => String(c.id) === eleccion.cultivo) ?? cultivos.find((c) => PILOTO.cultivo.test(c.nombre)) ?? cultivos[0];
  const temporadas = temporadasDisponibles((modelo.datos?.anios ?? []).filter((a) => a.escenarios.length > 1).map((a) => a.anio));
  const temporada = temporadas.find((t) => t.id === eleccion.temporada) ?? temporadas[0];

  const pronostico = useConsulta(enviada && "/api/prediccion", enviada);
  const r = pronostico.datos?.sin_datos ? null : pronostico.datos;
  const caidas = [lista, modelo].filter((c) => c.error);
  const sinPronosticos = lista.datos && modelo.datos && (!municipios.length || !temporadas.length);

  const tourRefs = {
    muni: useRef(null), cultivo: useRef(null), temporada: useRef(null),
    submit: useRef(null), result: useRef(null),
  };

  /* Cambiar el formulario descarta el pronóstico anterior y cancela el que esté en camino. */
  const elegir = (cambio) => {
    setEnviada(null);
    setEleccion((actual) => ({ ...actual, ...cambio }));
  };

  const onSubmit = (e) => {
    e.preventDefault();
    if (!cultivo || !temporada) return;
    setEnviada({ id_municipio: muni.id, id_cultivo: String(cultivo.id), anio: temporada.anio });
    pronostico.reintentar();     // aunque la consulta sea la misma, se pide de nuevo
  };

  /* En pantallas angostas el resultado queda debajo del formulario. */
  useEffect(() => {
    if ((pronostico.datos || pronostico.error) && window.innerWidth < 900) tourRefs.result.current.scrollIntoView();
  }, [pronostico.datos, pronostico.error]);

  return (
    <>
      {tourActive && <TourOverlay steps={TOUR_STEPS} refs={tourRefs} onClose={() => setTourActive(false)} />}
      <section className="section page-top">
        <div className="container">
          <SectionHead principal eyebrow="Predicción" title="¿Cuánto rendirá tu cultivo?">
            Elige dónde, qué y cuándo vas a sembrar. Consulta el rendimiento estimado, su rango y la evidencia disponible
            en la ficha de revisión.
          </SectionHead>

          {caidas.length > 0 && (
            <Fallo reintentar={() => caidas.forEach((c) => c.reintentar())}>El servicio de predicción no está disponible. {caidas[0].error}</Fallo>
          )}
          {sinPronosticos && (
            <p className="notice-bar info"><Icon.info size={16} /> Todavía no hay pronósticos cargados para las próximas temporadas, así que no se puede hacer una consulta.</p>
          )}

          <div className="predict-grid">
            <form className="form-card" onSubmit={onSubmit}>
              <h2><span className="icon-chip sm"><Icon.filter size={15} /></span> Tu consulta</h2>

              <div className="form-row" ref={tourRefs.muni}>
                <div className="form-row cols2" style={{ marginBottom: 0 }}>
                  <div className="field">
                    <label htmlFor="f-depto">Departamento</label>
                    <select id="f-depto" value={muni?.departamento ?? ""} disabled={!muni}
                      onChange={(e) => elegir({ municipio: municipios.find((m) => m.departamento === e.target.value).id })}>
                      {!muni && <option value="">{lista.error ? "No disponible" : lista.datos ? "Sin municipios" : "Cargando…"}</option>}
                      {deptos.map((d) => <option key={d}>{d}</option>)}
                    </select>
                  </div>
                  <div className="field">
                    <label htmlFor="f-muni">Municipio</label>
                    <select id="f-muni" value={muni?.id ?? ""} disabled={!muni} onChange={(e) => elegir({ municipio: e.target.value })}>
                      {!muni && <option value="">—</option>}
                      {municipios.filter((m) => m.departamento === muni.departamento).map((m) => <option key={m.id} value={m.id}>{m.nombre}</option>)}
                    </select>
                  </div>
                </div>
                {muni && <ClimaActual id={muni.id} />}
              </div>

              <div className="form-row" ref={tourRefs.cultivo}>
                <div className="field">
                  <label htmlFor="f-cultivo">Cultivo</label>
                  <select id="f-cultivo" value={cultivo ? String(cultivo.id) : ""} disabled={!cultivo} onChange={(e) => elegir({ cultivo: e.target.value })}>
                    {!cultivo && <option value="">{!muni || catalogo.error ? "—" : catalogo.datos ? "Sin cultivos con datos" : "Cargando cultivos…"}</option>}
                    {cultivos.map((c) => <option key={c.id} value={c.id}>{c.nombre}</option>)}
                  </select>
                  {cultivo && <p className="field-hint">{plural(cultivos.length, "cultivo", "cultivos")} con pronóstico en {muni.nombre}.</p>}
                  {catalogo.error && <Fallo reintentar={catalogo.reintentar}>No pudimos cargar los cultivos. {catalogo.error}</Fallo>}
                </div>
              </div>

              <div className="form-row" ref={tourRefs.temporada}>
                <div className="field">
                  <label htmlFor="f-temp">¿Cuándo vas a sembrar?</label>
                  <select id="f-temp" value={temporada?.id ?? ""} disabled={!temporada} onChange={(e) => elegir({ temporada: e.target.value })}>
                    {!temporada && <option value="">—</option>}
                    {temporadas.map((t) => <option key={t.id} value={t.id}>{t.label}</option>)}
                  </select>
                  <p className="field-hint">Solo aparecen temporadas cuya ventana de siembra sigue abierta.</p>
                </div>
              </div>

              <button ref={tourRefs.submit} type="submit" className="btn-block" disabled={!cultivo || !temporada}>
                Ver pronóstico <Icon.arrow className="arrow" />
              </button>
            </form>

            <div className="result-card" ref={tourRefs.result}>
              <p className="solo-lector" role="status">
                {r && `Pronóstico listo: ${r.cultivo.nombre} en ${r.municipio.nombre}, ${fmtNum(r.yhat)} toneladas por hectárea en ${r.anio}.`}
              </p>
              {!enviada && (
                <div className="result-empty">
                  <div className="lupa"><Icon.search size={30} strokeWidth={1.6} /></div>
                  <h2 className="head">Tu resultado aparecerá aquí</h2>
                  <ul className="empty-list">
                    <li><Icon.check size={14} /> Toneladas por hectárea que se esperan cosechar</li>
                    <li><Icon.check size={14} /> Rango estimado y qué tan estable ha sido el cultivo</li>
                    <li><Icon.check size={14} /> Los factores que más influyen y qué hacer</li>
                  </ul>
                  <button type="button" className="btn-tour-start" onClick={() => setTourActive(true)}>
                    <Icon.play /> Ver guía paso a paso
                  </button>
                </div>
              )}
              {enviada && !pronostico.datos && (
                <Estado consulta={pronostico} cargando="Consultando el pronóstico…" fallo="No pudimos obtener el pronóstico." />
              )}
              {pronostico.datos?.sin_datos && (
                <div className="result-empty" role="status">
                  <div className="lupa"><Icon.info size={28} /></div>
                  <h2 className="head">Sin pronóstico para esta combinación</h2>
                  <p className="sub">{pronostico.datos.motivo} Prueba con otro cultivo o temporada.</p>
                </div>
              )}
              {r && <ResultPanel r={r} temporada={temporada} aniosDatos={modelo.datos?.metricas?.anios_datos ?? []} />}
            </div>
          </div>

          {r && <FollowUp r={r} temporada={temporada} />}
        </div>
      </section>
    </>
  );
}
