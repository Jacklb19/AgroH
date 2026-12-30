/* Evidencia y prioridad de revisión de un pronóstico. El acuerdo está en docs/alpa/contrato-api.md. */

export const UNIDAD = "t/ha";

const tieneTexto = (v) => typeof v === "string" && v.trim().length > 0;

function esFecha(v) {
  if (typeof v !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(v)) return false;
  const fecha = new Date(v);
  return Number.isFinite(fecha.getTime()) && fecha.toISOString().slice(0, 10) === v;
}

const formato = new Intl.NumberFormat("es-CO", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const enLista = new Intl.ListFormat("es", { type: "conjunction" });

/* version: { id, fecha_corte, fuentes } tal como sale de model_version. Lo que falte queda en null o vacío. */
export function evidenciaDe(version) {
  const fuentes = Array.isArray(version?.fuentes) ? version.fuentes : [];
  return {
    version_modelo: version?.id ?? null,
    fecha_corte:    esFecha(version?.fecha_corte) ? version.fecha_corte : null,
    unidad:         UNIDAD,
    fuentes: fuentes.map((f) => ({
      nombre: f?.nombre ?? null, fecha_disponible: f?.fecha_disponible ?? null, referencia: f?.referencia ?? null,
    })),
  };
}

function faltantes(evidencia) {
  const falta = [];
  if (evidencia.version_modelo == null) falta.push("la versión del modelo");
  if (!evidencia.fecha_corte) falta.push("la fecha de corte de los datos");
  const completas = evidencia.fuentes.length > 0 && evidencia.fuentes.every(
    (f) => tieneTexto(f.nombre) && tieneTexto(f.referencia) && esFecha(f.fecha_disponible),
  );
  if (!completas) falta.push("la procedencia de los datos");
  return falta;
}

/* Último rendimiento observado que ya se conocía al hacer el pronóstico: anterior al año pronosticado y dentro de
   los años con los que se entrenó la versión. */
export function referenciaDe(historia, anio, ultimoAnioDatos) {
  const tope = Math.min(anio - 1, ultimoAnioDatos ?? Infinity);
  return historia.filter((h) => h.real != null && h.anio <= tope).reduce((a, b) => (a && a.anio > b.anio ? a : b), null);
}

/* revisar: ni el límite superior del pronóstico alcanza la referencia. monitorear: hay evidencia y no se cumple lo
   anterior. sin_evidencia: falta algún insumo, y el motivo dice cuál. */
export function prioridadDe({ evidencia, high, referencia }) {
  const falta = faltantes(evidencia);
  if (!referencia) falta.push("un rendimiento observado anterior al pronóstico");
  if (high == null) falta.push("el rango del pronóstico");
  if (falta.length) {
    return { nivel: "sin_evidencia", motivo: `Falta ${enLista.format(falta)}.`, referencia_t_ha: null, referencia_anio: null };
  }
  const limite = `El límite superior del pronóstico (${formato.format(high)} ${UNIDAD})`;
  const observado = `último rendimiento observado (${formato.format(referencia.real)} ${UNIDAD} en ${referencia.anio})`;
  const revisar = high < referencia.real;
  return {
    nivel: revisar ? "revisar" : "monitorear",
    motivo: `${limite} ${revisar ? "queda" : "no queda"} por debajo del ${observado}.`,
    referencia_t_ha: referencia.real,
    referencia_anio: referencia.anio,
  };
}
