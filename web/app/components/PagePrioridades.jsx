"use client";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { useState } from "react";
import { STATES } from "./ForecastReview";
import { Icon } from "./icons";
import { cifraDescartada, mesDe, numero, plural, porQueAnio } from "./lecturas";
import { Estado, SectionHead, Source } from "./ui";
import useConsulta from "./useConsulta";
import { fmtNum, signed } from "@/lib/format";

const PRIMERAS = 20, MAXIMO = 100;

const tHa = (v) => fmtNum(v, 2);     // con un decimal, el rango y la referencia podrían verse iguales sin serlo
const porNombre = (a, b) => a[1].localeCompare(b[1], "es");

/* Lo que hay con ese filtro, sin adornos: cuántos cumplen la regla y qué se muestra si no hay ninguno. */
function Balance({ conteo: { revisar, monitorear, sin_evidencia, total }, filas }) {
  const conPrioridad = revisar + monitorear;
  if (!total) return <p className="prior-balance">No hay pronósticos con ese filtro. Prueba con otro departamento, cultivo o año.</p>;
  if (!conPrioridad) {
    return <p className="prior-balance">Ninguno de los {plural(total, "pronóstico", "pronósticos")} con ese filtro tiene evidencia suficiente para darle una prioridad.</p>;
  }
  return (
    <>
      <p className="prior-balance">
        {revisar > 0 ? (
          <><strong>{plural(revisar, "pronóstico", "pronósticos")} de {fmtNum(total, 0)}</strong> {revisar === 1 ? "cumple" : "cumplen"} la
            regla de «{STATES.revisar.label}»: ni el extremo alto de su rango alcanza el último rendimiento que aceptó el modelo.</>
        ) : (
          <><strong>{total === 1 ? "El único pronóstico" : `Ninguno de los ${fmtNum(total, 0)} pronósticos`}</strong> con ese
            filtro {total === 1 && "no "}cumple la regla de «{STATES.revisar.label}». {filas[0].cambio_pct < 0
              ? "La lista empieza por los que más bajarían." : "Tampoco se espera una caída frente a la referencia."}</>
        )}
      </p>
      <p className="body-text">
        Es un orden, no un puntaje ni una alerta: primero los que cumplen la regla y después los de mayor caída esperada. La
        regla está pendiente de validar con un técnico.
        {sin_evidencia > 0 && ` Otros ${fmtNum(sin_evidencia, 0)} no aparecen porque les falta evidencia.`}
      </p>
    </>
  );
}

function Dato({ nombre, children }) {
  return <div><dt>{nombre}</dt><dd>{children}</dd></div>;
}

function Fila({ f }) {
  const { nivel, referencia_t_ha: referencia, referencia_anio: anioReferencia } = f.prioridad_revision;
  const estado = STATES[nivel];
  const descartada = cifraDescartada(f.ultimo_real, anioReferencia);
  const destino = new URLSearchParams({ municipio: f.municipio.id, cultivo: f.cultivo.id, anio: f.anio });
  return (
    <li className={`prior-fila ${nivel}`}>
      <div className="prior-quien">
        <h2>{f.cultivo.nombre} en {f.municipio.nombre}</h2>
        <p>{f.municipio.departamento} · cosecha {f.anio}</p>
        <p className="prior-estado"><estado.icon size={14} /> {estado.label}</p>
      </div>
      <dl className="prior-datos">
        <Dato nombre="Pronóstico"><strong>{tHa(f.yhat)} t/ha</strong><small>entre {tHa(f.low)} y {tHa(f.high)}</small></Dato>
        <Dato nombre="Referencia"><strong>{tHa(referencia)} t/ha</strong><small>en {anioReferencia}</small></Dato>
        <Dato nombre="Cambio esperado">
          <strong className={f.cambio_pct < 0 ? "neg" : "pos"}>{f.cambio_pct == null ? "—" : `${signed(f.cambio_pct)} %`}</strong>
          <small>frente a la referencia</small>
        </Dato>
        <Dato nombre="Área cosechada">
          {f.area ? <><strong>{numero(f.area.ha)} ha</strong><small>en {f.area.anio}</small></> : <small>Sin dato</small>}
        </Dato>
        <Dato nombre="Sequía observada">
          {f.sequia
            ? <><strong>{f.sequia.clase}</strong><small>SPI-3 {signed(f.sequia.spi_3)}, {mesDe(f.sequia.anio, f.sequia.mes)}</small></>
            : <small>Sin dato</small>}
        </Dato>
      </dl>
      {descartada && <p className="prior-nota">{descartada}</p>}
      <Link href={`/prediccion?${destino}`} className="link-arrow small" aria-label={`Ver el pronóstico de ${f.cultivo.nombre} en ${f.municipio.nombre}, ${f.anio}`}>
        Ver pronóstico <Icon.arrow className="arrow" />
      </Link>
    </li>
  );
}

function Filtro({ id, etiqueta, todos, valor, opciones, onCambio }) {
  return (
    <div className="field">
      <label htmlFor={id}>{etiqueta}</label>
      <select id={id} value={opciones.some(([v]) => String(v) === valor) ? valor : ""} onChange={(e) => onCambio(e.target.value)}>
        <option value="">{todos}</option>
        {opciones.map(([v, nombre]) => <option key={v} value={v}>{nombre}</option>)}
      </select>
    </div>
  );
}

/* Los filtros viven en la dirección: recargar, compartir o volver desde un pronóstico los conserva. */
export default function PagePrioridades() {
  const direccion = useSearchParams();
  const [limite, setLimite] = useState(PRIMERAS);
  const municipios = useConsulta("/api/municipios");
  const cultivos = useConsulta("/api/cultivos");
  const modelo = useConsulta("/api/modelo");

  const filtros = Object.fromEntries(["departamento", "cultivo", "anio"].map((k) => [k, direccion.get(k) ?? ""]));
  const pedidos = Object.entries(filtros).filter(([, v]) => v);
  const consulta = useConsulta(`/api/prioridades?${new URLSearchParams([...pedidos, ["limite", limite]])}`);
  const { conteo, filas } = consulta.datos ?? {};

  const filtrar = (cambio) => {
    const nuevos = new URLSearchParams(Object.entries({ ...filtros, ...cambio }).filter(([, v]) => v));
    setLimite(PRIMERAS);
    window.history.replaceState(null, "", nuevos.size ? `?${nuevos}` : window.location.pathname);
  };

  const departamentos = [...new Map((municipios.datos ?? []).map((m) => [m.id.slice(0, 2), m.departamento]))].sort(porNombre);
  const anios = (modelo.datos?.anios ?? []).map((a) => [a.anio, a.anio]);
  const faltanFilas = filas && filas.length < Math.min(conteo.revisar + conteo.monitorear, MAXIMO);

  return (
    <section className="section page-top">
      <div className="container">
        <SectionHead principal eyebrow="Prioridades" title="Qué revisar primero">
          Los pronósticos de todo el país, ordenados para decidir dónde mirar antes. Filtra por departamento, cultivo o año y abre
          cada uno para ver su evidencia.
        </SectionHead>

        <div className="card prior-filtros">
          <Filtro id="p-depto" etiqueta="Departamento" todos="Todo el país" valor={filtros.departamento} opciones={departamentos}
            onCambio={(departamento) => filtrar({ departamento })} />
          <Filtro id="p-cultivo" etiqueta="Cultivo" todos="Todos los cultivos" valor={filtros.cultivo}
            opciones={(cultivos.datos ?? []).map((c) => [c.id, c.nombre])} onCambio={(cultivo) => filtrar({ cultivo })} />
          <Filtro id="p-anio" etiqueta="Año del pronóstico" todos="Todos los años" valor={filtros.anio} opciones={anios}
            onCambio={(anio) => filtrar({ anio })} />
        </div>

        {!consulta.datos && <Estado consulta={consulta} cargando="Buscando qué revisar primero…" fallo="No pudimos cargar las prioridades." />}
        <div role="status">{conteo && <Balance conteo={conteo} filas={filas} />}</div>
        {filas?.length > 0 && (
          <>
            <ol className="prior-lista">
              {filas.map((f) => <Fila key={`${f.municipio.id}-${f.cultivo.id}-${f.anio}`} f={f} />)}
            </ol>
            {faltanFilas && limite < MAXIMO && (
              <button type="button" className="btn-outline" onClick={() => setLimite(MAXIMO)}>Ver hasta {MAXIMO}</button>
            )}
            <p className="fine-print">
              La referencia es el último rendimiento observado que aceptó el modelo. {porQueAnio(modelo.datos)} El área y la sequía son
              contexto: no cambian el orden ni entran en la regla. La sequía es la del último mes con datos, no la del año
              pronosticado; el SPI-3 compara la lluvia de tres meses con la habitual, y los valores negativos indican menos lluvia.
            </p>
            <Source>Evaluaciones Agropecuarias Municipales (EVA), UPRA · CHIRPS v3.0 · pronósticos de Alpa</Source>
          </>
        )}
      </div>
    </section>
  );
}
