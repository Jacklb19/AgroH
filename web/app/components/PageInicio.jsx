"use client";
import Link from "next/link";
import ColombiaMap from "./charts/ColombiaMap";
import { ENTIDADES, PARA_QUIEN, PROBLEMA, PRUEBAS, VIDEO } from "./contenido";
import { Icon } from "./icons";
import { anioPronostico } from "./lecturas";
import { Estado, SectionHead } from "./ui";
import useConsulta from "./useConsulta";
import { fmtCompact } from "@/lib/format";

const USOS = [
  {
    href: "/prediccion", icon: "target", tono: "green",
    titulo: "Pronostica un cultivo",
    texto: "Elige municipio, cultivo y temporada. Obtén el rendimiento esperado, su rango estimado y qué tan estable ha sido.",
    cta: "Probar predicción",
  },
  {
    href: "/prediccion", icon: "compass", tono: "blue",
    titulo: "Compara con tu región",
    texto: "Mira qué puesto ocupa el municipio en su departamento y cuánto cambiaría frente a su último año registrado.",
    cta: "Abrir predicción",
  },
  {
    href: "/asistente", icon: "message", tono: "amber",
    titulo: "Pregunta en lenguaje natural",
    texto: "“¿Qué sembrar en Manizales?” o “compara Espinal y Saldaña”. El asistente responde con los datos.",
    cta: "Hablar con el asistente",
  },
  {
    href: "/datos", icon: "barChart", tono: "violet",
    titulo: "Explora los datos",
    texto: "Qué tan bien predice el modelo, qué se espera por cultivo, precios de insumos y tableros interactivos.",
    cta: "Explorar datos",
  },
];

const TENDENCIAS = [["sube", "Sube"], ["estable", "Estable"], ["baja", "Baja"]];

function PronosticoMapa({ consulta, anio }) {
  const { puntos, resumen } = consulta.datos ?? {};
  const pct = (k) => Math.round((resumen[k] / resumen.total) * 100);
  return (
    <div className="hero-panel">
      <h2 className="hero-panel-title">Pronóstico de cosecha {anio}</h2>
      <p className="hero-panel-sub">Cambio esperado frente al último año registrado, por municipio</p>
      <div className="map-frame">
        {resumen?.total > 0
          ? <ColombiaMap puntos={puntos} resumen={resumen} height={260} />
          : <div className="map-loading">
              {consulta.datos
                ? <p>Todavía no hay pronósticos cargados para dibujar el mapa.</p>
                : <Estado consulta={consulta} cargando="Cargando mapa…" fallo="El mapa no está disponible." />}
            </div>}
      </div>
      {resumen?.total > 0 && (
        <>
          <div className="stack-legend">
            {TENDENCIAS.map(([k, nombre]) => (
              <span key={k}><i className={k} /> {nombre} <strong>{resumen[k].toLocaleString("es-CO")}</strong></span>
            ))}
          </div>
          <p className="hero-panel-note">
            {pct("estable") >= 60
              ? `En el ${pct("estable")} % de los municipios se espera un rendimiento similar al último registrado (±3 %).`
              : `El rendimiento esperado sube en el ${pct("sube")} % de los municipios y baja en el ${pct("baja")} %, frente al último año registrado.`}
          </p>
        </>
      )}
    </div>
  );
}

/* Cobertura de la base. Si no se puede consultar no se inventa ni se deja en blanco. */
function Cobertura({ consulta: { datos, error } }) {
  if (error || datos?.combinaciones === 0) {
    return <p className="hero-stats-aviso">{error ? "Las cifras de cobertura no están disponibles en este momento." : "Todavía no hay pronósticos cargados."}</p>;
  }
  const cifras = [
    ["Municipios con pronóstico", datos && fmtCompact(datos.municipios)],
    ["Cultivos", datos && fmtCompact(datos.cultivos)],
    ["Pronósticos municipio × cultivo", datos && fmtCompact(datos.combinaciones)],
    ["Cosechas registradas", datos?.anio_desde && `${datos.anio_desde}–${String(datos.anio_hasta).slice(2)}`],
  ];
  return (
    <dl className="hero-stats">
      {cifras.map(([nombre, valor]) => (
        <div key={nombre} className="hero-stat"><dt className="lbl">{nombre}</dt><dd className="num">{valor || "—"}</dd></div>
      ))}
    </dl>
  );
}

export default function PageInicio() {
  const cobertura = useConsulta("/api/resumen");
  const modelo = useConsulta("/api/modelo");
  const anio = anioPronostico(modelo.datos?.anios);
  const mapa = useConsulta(anio && `/api/mapa?anio=${anio}`);
  const [desde, hasta] = modelo.datos?.metricas?.anios_datos ?? [];

  return (
    <>
      {/* ── Hero ─────────────────────────────────────────────── */}
      <section className="hero">
        <div className="container hero-grid">
          <div className="hero-copy">
            <div className="badge-glass"><span className="dot" /> Datos abiertos de Colombia</div>
            <h1>
              Sabe qué esperar de tu cosecha <em>antes de sembrar</em>
            </h1>
            <p className="lede">
              Alpa cruza la historia de producción oficial, el suelo, el clima y el fenómeno de El Niño para pronosticar
              el rendimiento de los cultivos en los municipios de Colombia, y muestra qué tan seguro es cada pronóstico.
            </p>
            <div className="hero-actions">
              <Link href="/prediccion" className="btn-primary">
                Probar predicción <Icon.arrow className="arrow" />
              </Link>
              <Link href="/datos" className="btn-outline-white">Explorar datos</Link>
            </div>
            <Cobertura consulta={cobertura} />
          </div>
          <PronosticoMapa consulta={anio ? mapa : modelo} anio={anio} />
        </div>
      </section>

      {VIDEO && (
        <section className="section-tight" aria-labelledby="video-titulo">
          <div className="container">
            <h2 id="video-titulo" className="video-titulo">Alpa explicada en un video</h2>
            <video className="video" controls preload="none" playsInline poster={VIDEO.portada}>
              <source src={VIDEO.src} type="video/mp4" />
              <track kind="captions" src={VIDEO.subtitulos} srcLang="es" label="Español" default />
            </video>
          </div>
        </section>
      )}

      {/* ── El problema ──────────────────────────────────────── */}
      <section className="section">
        <div className="container">
          <SectionHead eyebrow="El problema" tone="amber" title="El agro colombiano enfrenta el clima con poca información">
            En Colombia se siembra en regiones con climas muy distintos, y tres brechas impiden anticiparse a una mala
            temporada.
          </SectionHead>
          <div className="grid-3">
            {PROBLEMA.map((p) => {
              const I = Icon[p.icon];
              return (
                <article key={p.titulo} className={`problem-card ${p.tono}`}>
                  <div className="problem-top">
                    <span className="icon-chip"><I size={18} /></span>
                    <span className="problem-figure">{p.cifra}</span>
                  </div>
                  <h3>{p.titulo}</h3>
                  <p>{p.texto}</p>
                </article>
              );
            })}
          </div>
          <p className="solution-line">
            <Icon.checkCircle size={18} />
            <span><strong>Alpa reúne esas fuentes en un solo lugar</strong> y las convierte en un pronóstico por municipio y cultivo, explicado en lenguaje simple.</span>
          </p>
        </div>
      </section>

      {/* ── Qué puedes hacer ─────────────────────────────────── */}
      <section className="section section-gray">
        <div className="container">
          <SectionHead eyebrow="Qué puedes hacer" title="Cuatro formas de usar Alpa" />
          <div className="grid-4">
            {USOS.map((u) => {
              const I = Icon[u.icon];
              return (
                <Link key={u.titulo} href={u.href} className={`use-card ${u.tono}`}>
                  <span className="icon-chip"><I size={20} /></span>
                  <h3>{u.titulo}</h3>
                  <p>{u.texto}</p>
                  <span className="use-cta">{u.cta} <Icon.arrow className="arrow" /></span>
                </Link>
              );
            })}
          </div>
        </div>
      </section>

      {/* ── Hallazgos ────────────────────────────────────────── */}
      <section className="section">
        <div className="container">
          <div className="head-row">
            <SectionHead eyebrow="Lo que dicen los datos" tone="blue" title="La lluvia cambia con El Niño, la época y la región">
              Lo comprobamos con pruebas estadísticas. El valor p indica qué tan raro sería ver diferencias así si los
              grupos fueran iguales: cuanto más cerca de cero, más sólida es la evidencia.
            </SectionHead>
            <Link href="/metodologia#evidencia" className="link-arrow">Ver la evidencia completa <Icon.arrow className="arrow" /></Link>
          </div>
          <div className="grid-3">
            {PRUEBAS.map((t) => (
              <article key={t.clave} className={`finding-card ${t.tono}`}>
                <h3>{t.titulo}</h3>
                <p>{t.hallazgo}</p>
                <div className="finding-foot">
                  <span className="sig-pill">p {t.p}</span>
                  <span className="finding-src">{t.datos}</span>
                </div>
              </article>
            ))}
          </div>
        </div>
      </section>

      {/* ── Cómo funciona ────────────────────────────────────── */}
      <section className="section section-gray">
        <div className="container">
          <SectionHead eyebrow="Cómo funciona" title="De datos públicos a una decisión en tres pasos" />
          <div className="steps">
            <div className="step">
              <div className="step-head"><div className="step-num">1</div><span className="step-pill">Datos</span></div>
              <h3>Reunimos datos abiertos</h3>
              <p>Producción agrícola oficial, clima, precios, aptitud de suelos y el índice El Niño / La Niña, unificados por municipio.</p>
            </div>
            <div className="step">
              <div className="step-head"><div className="step-num">2</div><span className="step-pill">Modelo</span></div>
              <h3>Un modelo aprende del pasado</h3>
              <p>Un modelo de aprendizaje automático (XGBoost) aprende de las cosechas registradas{desde && ` de ${desde} a ${hasta}`} y antes de usarse se prueba con años que no vio.</p>
            </div>
            <div className="step">
              <div className="step-head"><div className="step-num">3</div><span className="step-pill">Decisión</span></div>
              <h3>Tú decides con más información</h3>
              <p>Recibes el rendimiento esperado, su rango estimado, qué tan estable ha sido el cultivo y recomendaciones de siembra.</p>
            </div>
          </div>
          <div className="sources-strip">
            <span className="sources-label">Fuentes</span>
            {ENTIDADES.map((f) => <span key={f} className="source-chip">{f}</span>)}
            <Link href="/metodologia#fuentes" className="link-arrow small">Ver todas las fuentes <Icon.arrow className="arrow" /></Link>
          </div>
        </div>
      </section>

      {/* ── Para quién ───────────────────────────────────────── */}
      <section className="section">
        <div className="container">
          <SectionHead eyebrow="Para quién" title="Pensado para quienes deciden sobre el campo">
            Una misma fuente de información para quien siembra, quien financia y quien planifica.
          </SectionHead>
          <div className="grid-4">
            {PARA_QUIEN.map((p) => {
              const I = Icon[p.icon];
              return (
                <article key={p.titulo} className="audience-card">
                  <span className="icon-chip"><I size={20} /></span>
                  <h3>{p.titulo}</h3>
                  <p>{p.texto}</p>
                </article>
              );
            })}
          </div>
        </div>
      </section>

      {/* ── CTA final ────────────────────────────────────────── */}
      <section className="section-tight">
        <div className="container">
          <div className="cta-band">
            <div>
              <h2>Prueba un pronóstico en menos de un minuto</h2>
              <p>Elige un municipio y un cultivo. Sin registro.</p>
            </div>
            <Link href="/prediccion" className="btn-primary">
              Probar predicción <Icon.arrow className="arrow" />
            </Link>
          </div>
        </div>
      </section>
    </>
  );
}
