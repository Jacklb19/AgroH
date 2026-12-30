/* Convierte lo que responde la API en textos y años para mostrar. Si falta el dato, estas funciones devuelven null o una
   lista vacía: ninguna página escribe a mano una cifra que la API entrega. */
import { fmtNum } from "../../lib/format.js";

const lista = new Intl.ListFormat("es", { type: "conjunction" });
const mesLargo = new Intl.DateTimeFormat("es-CO", { month: "long", year: "numeric", timeZone: "UTC" });
const diaLargo = new Intl.DateTimeFormat("es-CO", { dateStyle: "long", timeZone: "UTC" });

export const enLista = (elementos) => lista.format(elementos.map(String));
export const plural = (n, uno, varios) => `${fmtNum(n, 0)} ${n === 1 ? uno : varios}`;

/* Hasta un decimal, sin ceros de relleno: 24,3 · 12 */
export const numero = (v) => (v == null ? "—" : Number(v).toLocaleString("es-CO", { maximumFractionDigits: 1 }));

/* (2026, 10) → "octubre de 2026" */
export const mesDe = (anio, mes) => mesLargo.format(new Date(Date.UTC(anio, mes - 1)));

/* "2026-08-28" → "28 de agosto de 2026"; null si no es una fecha real. */
export function fechaDe(iso) {
  const fecha = /^\d{4}-\d{2}-\d{2}$/.test(iso) ? new Date(iso) : null;
  return fecha && !Number.isNaN(fecha.getTime()) && fecha.toISOString().startsWith(iso) ? diaLargo.format(fecha) : null;
}

/* Año que muestran Inicio y Explorar datos: el primero con pronóstico desde el actual o, si todos pasaron, el último. */
export function anioPronostico(anios, hoy = new Date()) {
  const ordenados = (anios ?? []).map((a) => a.anio).sort((a, b) => a - b);
  return ordenados.find((a) => a >= hoy.getFullYear()) ?? ordenados.at(-1) ?? null;
}

/* Años con los que se probó el modelo. El entrenador los guarda dentro de un texto: "…, años [2022, 2023]". */
export const aniosDePrueba = (metricas) => [...new Set(metricas?.validacion?.match(/\b20\d{2}\b/g))].sort();

const METODOS = [
  ["modelo", "Modelo Alpa"], ["anio_anterior", "Repetir la última cifra"],
  ["mediana_historica", "Mediana histórica"], ["promedio_historico", "Promedio histórico"],
];

function grupo(titulo, errores) {
  if (!errores?.modelo || !errores.anio_anterior) return [];
  const filas = METODOS.filter(([clave]) => errores[clave] && !(clave === "promedio_historico" && errores.mediana_historica))
    .map(([clave, metodo]) => ({ metodo, propio: clave === "modelo", ...errores[clave] }));
  return [{ titulo, n: errores.modelo.n, filas }];
}

/* Error del modelo y de métodos simples sobre los mismos casos. Solo trae los grupos que guardó la versión del modelo. */
export function comparacion(metricas) {
  const r = metricas?.referencias;
  return [
    ...grupo("Todas las cifras", r && { ...r, modelo: r.modelo_mismas_filas }),
    ...grupo("Solo las cifras que cambiaron", metricas?.actualizadas),
    ...grupo("Todas, a dos años", metricas?.a_dos_anios),
  ];
}

/* Qué dice un grupo de la comparación, gane o pierda el modelo. */
export function balance({ filas: [alpa, repetir] }) {
  const medio = `${fmtNum(alpa.mae, 2)} frente a ${fmtNum(repetir.mae, 2)} t/ha`;
  const [menosMedio, menosGrandes] = [alpa.mae < repetir.mae, alpa.rmse < repetir.rmse];
  if (menosMedio && menosGrandes) return `El modelo se equivoca menos que repetir la última cifra, en promedio (${medio}) y en los errores grandes.`;
  if (menosMedio) return `El modelo se equivoca menos en promedio que repetir la última cifra (${medio}), pero no en los errores grandes.`;
  if (menosGrandes) return `En promedio, el modelo no le gana a repetir la última cifra (${medio}), pero reduce los errores grandes.`;
  return `En esta versión, repetir la última cifra se equivoca igual o menos que el modelo (${medio}).`;
}

/* Por qué repetir es difícil de superar. La proporción solo aparece si el modelo la midió. */
export function sobreRepetidas(metricas) {
  const parte = metricas?.cifras_repetidas;
  if (parte == null) return "Muchos municipios reportan el mismo rendimiento varios años seguidos, y ahí repetir acierta por completo.";
  const anios = aniosDePrueba(metricas);
  return `El ${fmtNum(parte * 100, 0)}\u00a0% de los rendimientos${anios.length ? ` de ${enLista(anios)}` : ""} es idéntico al anterior, y ahí repetir acierta por completo.`;
}

const FASES = {
  "El Niño": { clase: "nino", texto: "El Niño suele traer menos lluvia a las regiones Andina y Caribe." },
  "La Niña": { clase: "nina", texto: "La Niña suele traer más lluvia a buena parte del país." },
  Neutro: { nombre: "Fase neutral", texto: "El índice no muestra señal de El Niño ni de La Niña." },
};

/* Fase del último dato del índice ONI, con su mes y si ya es antiguo; null si no hay dato o la fase no se reconoce. */
export function lecturaEnso(enso, hoy = new Date()) {
  const fase = FASES[enso?.fase];
  if (!fase) return null;
  const meses = (hoy.getFullYear() - enso.anio) * 12 + hoy.getMonth() + 1 - enso.mes;
  return { nombre: enso.fase, clase: "", ...fase, oni: enso.oni, periodo: mesDe(enso.anio, enso.mes), antiguo: meses > 4 };
}

/* Desde este valor p la diferencia entre El Niño y La Niña puede ser casualidad. */
export const SIN_CONCLUIR = 0.05;

const frenteANormal = (v) => `${numero(Math.abs(v))}\u00a0% ${v < 0 ? "menos" : "más"}`;

/* Qué dice lluvia_enso.json: el periodo medido, la región donde más cambia la lluvia y las que no son concluyentes. */
export function lecturaLluvia({ desde, hasta, regiones }) {
  const cambio = (r) => Math.abs(r.la_nina_pct - r.el_nino_pct);
  const mayor = regiones.reduce((a, r) => (cambio(r) > cambio(a) ? r : a));
  const dudosas = regiones.filter((r) => r.valor_p >= SIN_CONCLUIR).map((r) => r.region);
  return {
    periodo: `${mesDe(...desde.split("-"))} a ${mesDe(...hasta.split("-"))}`,
    mayor: `Donde más cambia es en la región ${mayor.region}: ${frenteANormal(mayor.el_nino_pct)} lluvia de lo normal con El Niño y ${frenteANormal(mayor.la_nina_pct)} con La Niña.`,
    dudosas: dudosas.length ? `En ${dudosas.length === 1 ? "la región" : "las regiones"} ${enLista(dudosas)} la diferencia no es concluyente.` : "",
  };
}
