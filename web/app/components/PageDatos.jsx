"use client";
import Link from "next/link";
import { useState } from "react";
import SerieChart from "./charts/SerieChart";
import HBars from "./charts/HBars";
import PreciosInsumos from "./PreciosInsumos";
import { Icon } from "./icons";
import { aniosDePrueba, balance, comparacion, enLista, lecturaEnso, numero, plural, porQueAnio, sobreRepetidas } from "./lecturas";
import { Panel, Tabs } from "./Tabs";
import { Estado, SectionHead, Source } from "./ui";
import useConsulta from "./useConsulta";
import { fmtNum } from "@/lib/format";
import { CAMBIO_ESTABLE_PCT } from "@/lib/modelo";

const BASE_PBI = "https://app.powerbi.com/view?r=eyJrIjoiYTU5ODY5MmMtNzVmNy00MTQ0LWFhODItZTg0ODIzNDI0MTk5IiwidCI6IjhkMzY4MzZlLTZiNzUtNGRlNi1iYWI5LTVmNGIxNzc1NDI3ZiIsImMiOjR9";

const TABS = [
  { id: "resumen",    label: "Resumen",            icon: Icon.barChart },
  { id: "precios",    label: "Precios e insumos",  icon: Icon.trend },
  { id: "panorama",   label: "Panorama general",   icon: Icon.target, pageName: "56b0cd0922bc5dea7a03",
    guia: ["Municipios, cultivos y registros cubiertos.", "Mapa por municipio y evolución del rendimiento.", "Filtra por año, departamento, municipio o cultivo."] },
  { id: "produccion", label: "Producción",         icon: Icon.wheat, pageName: "d1e8cfb98623cb22537b",
    guia: ["Producción total y área sembrada por año.", "Municipios y cultivos con mayor producción.", "Comparación entre regiones."] },
  { id: "clima",      label: "Clima",              icon: Icon.cloudRain, pageName: "763fb90f5adea074007a",
    guia: ["Lluvia y temperatura mensual por estación.", "Fase de El Niño / La Niña en cada periodo.", "Distribución territorial del clima."] },
];

const pbiUrl = (t) => `${BASE_PBI}&pageName=${t.pageName}`;

/* ── Calidad del modelo ──────────────────────────────────────────────── */
function CalidadModelo({ metricas }) {
  const m = metricas?.modelo;
  const anios = aniosDePrueba(metricas);
  const [todas] = comparacion(metricas);
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h2>¿Qué tan bien predice el modelo?</h2>
          {m && (
            <p className="panel-sub">
              Lo probamos con {anios.length ? `cosechas de ${enLista(anios)}` : "cosechas"} que no había visto:
              {" "}{plural(m.n, "pronóstico comparado", "pronósticos comparados")} con lo que realmente pasó.
            </p>
          )}
        </div>
      </div>
      <div className="card-body">
        {!m && <p className="panel-empty">Esta versión del modelo no guardó sus métricas de prueba.</p>}
        {m && (
          <div className="kpi-row">
            <div className="kpi"><div className="v">{numero(metricas.cobertura_rango_90 * 100)} %</div><div className="l">Casos en que el valor real cayó dentro del rango estimado</div></div>
            <div className="kpi"><div className="v">{fmtNum(m.mae, 2)} <small>t/ha</small></div><div className="l">Error medio frente al valor real</div></div>
            <div className="kpi"><div className="v">{fmtNum(m.r2, 2)}</div><div className="l">R²: explica el {fmtNum(m.r2 * 100, 0)} % de las diferencias de rendimiento</div></div>
          </div>
        )}
        {todas && (
          <>
            <div className="compare-bars">
              <div className="compare-head"><span>Frente a métodos simples</span><span>Error grande (RMSE, t/ha)</span></div>
              {todas.filas.map((f) => (
                <div key={f.metodo} className={`cmp ${f.propio ? "main" : ""}`}>
                  <span className="cmp-lbl">{f.metodo}</span>
                  <div className="cmp-track"><span style={{ width: `${(f.rmse / Math.max(...todas.filas.map((x) => x.rmse))) * 100}%` }} /></div>
                  <span className="cmp-val">{fmtNum(f.rmse, 2)}</span>
                </div>
              ))}
            </div>
            <p className="panel-foot">
              {balance(todas)} {sobreRepetidas(metricas)} <Link href="/metodologia#precision">Ver la comparación completa</Link>
            </p>
          </>
        )}
      </div>
    </div>
  );
}

/* ── El Niño / La Niña ───────────────────────────────────────────────── */
/* Dónde cae el índice en una escala de −3 a +3; ±0,5 separa las fases. */
function EscalaOni({ oni }) {
  const izquierda = ((Math.max(-3, Math.min(3, oni)) + 3) / 6) * 100;
  return (
    <div className="oni" aria-hidden="true">
      <div className="oni-barra"><i style={{ left: `${izquierda}%` }} /></div>
      <div className="oni-zonas"><span>La Niña</span><span>Neutral</span><span>El Niño</span></div>
    </div>
  );
}

function Enso({ enso }) {
  const e = lecturaEnso(enso);
  return (
    <div className="card">
      <div className="card-head">
        <div><h2>El Niño / La Niña</h2><p className="panel-sub">Índice oceánico ONI de la NOAA</p></div>
      </div>
      <div className="card-body">
        {!e && <p className="panel-empty">No hay un dato del índice ONI cargado, así que no sabemos en qué fase está.</p>}
        {e && (
          <>
            <div className={`enso-phase ${e.clase}`}>
              {e.clase === "nina" ? <Icon.cloudRain size={22} /> : <Icon.sun size={22} />}
              <div><strong>{e.nombre}</strong><span>ONI {fmtNum(e.oni, 2)} · {e.periodo}</span></div>
            </div>
            <p className="body-text">{e.texto}</p>
            <EscalaOni oni={e.oni} />
            {e.antiguo && <p className="panel-foot">Es el último dato cargado y ya tiene varios meses: la fase actual puede ser otra.</p>}
            <p className="panel-foot">Se considera El Niño desde +0,5 y La Niña desde −0,5.</p>
          </>
        )}
      </div>
    </div>
  );
}

/* ── Explorar un cultivo ─────────────────────────────────────────────── */
function ExplorarCultivo({ anio, nota }) {
  const lista = useConsulta("/api/cultivo");
  const [elegido, setElegido] = useState(null);
  const cultivos = lista.datos ?? [];
  const cultivo = cultivos.find((c) => c.id === elegido) ?? cultivos[0];
  const detalle = useConsulta(cultivo && `/api/cultivo?id=${cultivo.id}&anio=${anio}`);
  const nombre = cultivo?.nombre;
  const { serie, top, cambios } = detalle.datos ?? {};

  return (
    <div className="card">
      <div className="card-head column">
        <div>
          <h2>Explora un cultivo</h2>
          <p className="panel-sub">Rendimiento típico en Colombia (mediana de los municipios), qué habría predicho el modelo y su pronóstico.</p>
        </div>
        {cultivo && (
          <div className="chip-row" role="group" aria-label="Cultivo">
            {cultivos.map((c) => (
              <button key={c.id} type="button" aria-pressed={c === cultivo} className={`chip ${c === cultivo ? "active" : ""}`} onClick={() => setElegido(c.id)}>
                {c.nombre}
              </button>
            ))}
          </div>
        )}
      </div>
      <div className="card-body">
        {!lista.datos && <Estado consulta={lista} cargando="Cargando cultivos…" fallo="No pudimos cargar los cultivos." />}
        {lista.datos && !cultivo && <p className="panel-empty">Todavía no hay cultivos con pronóstico.</p>}
        {cultivo && !detalle.datos && <Estado consulta={detalle} cargando={`Cargando ${nombre.toLowerCase()}…`} fallo="No pudimos cargar este cultivo." />}
        {serie && (
          <div className="explore-grid fade-in">
            <div>
              <h3 className="mini-title">{nombre}: rendimiento típico por año (t/ha)</h3>
              <SerieChart titulo={`${nombre}, mediana de los municipios`} rows={serie} height={250} />
            </div>
            <div>
              <h3 className="mini-title">¿Qué se espera en {anio}?</h3>
              {cambios.total > 0 ? (
                <>
                  <div className="stack-bar" aria-hidden="true">
                    {["sube", "estable", "baja"].filter((k) => cambios[k] > 0).map((k) => <span key={k} className={k} style={{ flex: cambios[k] }} />)}
                  </div>
                  <div className="stack-legend">
                    <span><i className="sube" /> Sube <strong>{fmtNum(cambios.sube, 0)}</strong></span>
                    <span><i className="estable" /> Estable <strong>{fmtNum(cambios.estable, 0)}</strong></span>
                    <span><i className="baja" /> Baja <strong>{fmtNum(cambios.baja, 0)}</strong></span>
                  </div>
                  <p className="panel-foot">Municipios según el cambio esperado frente al último rendimiento que aceptó el modelo. Estable: hasta ±{CAMBIO_ESTABLE_PCT} %. {nota}</p>
                </>
              ) : <p className="panel-foot">Ningún municipio tiene a la vez pronóstico y una cifra de referencia para compararlo.</p>}
              <h3 className="mini-title spaced">Mayor rendimiento esperado en {anio} (t/ha)</h3>
              {top.length > 0 ? (
                <>
                  <HBars items={top.map((t) => ({ l: t.municipio, v: t.rendimiento }))} />
                  <p className="panel-foot">Municipios con al menos 3 años de datos. Se excluyen cifras muy por encima de lo registrado para el cultivo, que suelen ser errores de reporte.</p>
                </>
              ) : <p className="panel-foot">Ningún municipio tiene al menos 3 años de datos de este cultivo.</p>}
            </div>
          </div>
        )}
        <Source>Evaluaciones Agropecuarias Municipales (EVA), UPRA · pronósticos de Alpa</Source>
      </div>
    </div>
  );
}

function Resumen() {
  const modelo = useConsulta("/api/modelo");
  if (!modelo.datos) return <Estado consulta={modelo} cargando="Cargando el resumen…" fallo="El resumen no está disponible." />;
  const { sin_modelo, metricas, anio_proximo: anio, enso } = modelo.datos;
  if (sin_modelo) return <p className="panel-empty">Todavía no hay un modelo entrenado en la base de datos, así que no hay pronósticos que mostrar.</p>;
  return (
    <div className="fade-in">
      <div className="panel-grid-2">
        <CalidadModelo metricas={metricas} />
        <Enso enso={enso} />
      </div>
      {anio && <ExplorarCultivo anio={anio} nota={porQueAnio(modelo.datos)} />}
    </div>
  );
}

/* ── Tablero Power BI con guía de lectura ────────────────────────────── */
function PowerBI({ tab }) {
  const [cargado, setCargado] = useState(false);
  return (
    <div className="pbi-layout fade-in">
      <aside className="pbi-guide">
        <h2 className="pbi-guide-title"><Icon.compass size={15} /> Qué encontrarás</h2>
        <ul>{tab.guia.map((g) => <li key={g}>{g}</li>)}</ul>
        <p className="pbi-guide-tip">
          Pasa el cursor sobre los gráficos para ver el detalle y haz clic en un elemento para filtrar el resto del tablero.
        </p>
        <p className="pbi-guide-tip">
          Los tableros de Power BI se actualizan por separado: sus cifras pueden no coincidir con las de Resumen, que
          salen de la base de datos de Alpa.
        </p>
        <a href={pbiUrl(tab)} target="_blank" rel="noopener noreferrer" className="btn-outline">
          <Icon.maximize /> Abrir en pantalla completa
        </a>
      </aside>
      <div className="pbi-panel">
        <div className="pbi-frame-wrap">
          {!cargado && (
            <div className="pbi-loading" role="status"><div className="lupa spin"><Icon.refresh size={24} /></div>Cargando tablero de Power BI…</div>
          )}
          <iframe title={`Tablero de Power BI: ${tab.label}`} src={pbiUrl(tab)} allowFullScreen
            className="pbi-iframe" onLoad={() => setCargado(true)} />
        </div>
      </div>
    </div>
  );
}

function Contenido({ tab }) {
  if (tab.id === "resumen") return <Resumen />;
  if (tab.id === "precios") return <PreciosInsumos />;
  return <PowerBI tab={tab} />;
}

export default function PageDatos() {
  const [activa, setActiva] = useState("resumen");
  return (
    <section className="section page-top">
      <div className="container">
        <SectionHead principal eyebrow="Explorar datos" tone="blue" title="El agro colombiano en datos">
          Empieza por el resumen: qué tan confiable es el modelo y qué se espera para cada cultivo. Luego revisa precios
          e insumos, o profundiza en los tableros interactivos.
        </SectionHead>
        <Tabs grupo="datos" etiqueta="Vistas de datos" opciones={TABS} activa={activa} onCambio={setActiva} />
        {TABS.map((t) => (
          <Panel key={t.id} grupo="datos" id={t.id} activa={activa}>{t.id === activa && <Contenido tab={t} />}</Panel>
        ))}
      </div>
    </section>
  );
}
