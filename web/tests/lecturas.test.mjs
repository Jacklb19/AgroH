/* Textos, años y estados que la web deduce de lo que responde la API. */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  anioPronostico, aniosDePrueba, balance, comparacion, enLista, fechaDe, lecturaEnso, lecturaLluvia, mesDe, numero, plural, sobreRepetidas,
} from "../app/components/lecturas.js";
import { antiguedad, revisionDe } from "../app/components/revision.js";

const HOY = new Date(2026, 11, 30);

test("plurales, listas y fechas se leen en español", () => {
  assert.equal(plural(1, "cultivo", "cultivos"), "1 cultivo");
  assert.equal(plural(1234, "caso", "casos"), "1.234 casos");
  assert.equal(enLista([2022, 2023, 2024]), "2022, 2023 y 2024");
  assert.equal(numero(24.3), "24,3");
  assert.equal(numero(null), "—");
  assert.equal(mesDe(2026, 10), "octubre de 2026");
  assert.equal(fechaDe("2026-08-28"), "28 de agosto de 2026");
  for (const malo of ["2026-02-30", "2026-8-28", "ayer", null, undefined]) assert.equal(fechaDe(malo), null);
});

test("la fase de El Niño sale del dato y lleva su mes; sin dato no se afirma ninguna", () => {
  const nino = lecturaEnso({ anio: 2026, mes: 10, fase: "El Niño", oni: 2.73 }, HOY);
  assert.deepEqual([nino.nombre, nino.clase, nino.oni, nino.periodo, nino.antiguo], ["El Niño", "nino", 2.73, "octubre de 2026", false]);
  assert.equal(lecturaEnso({ anio: 2026, mes: 10, fase: "Neutro", oni: 0.1 }, HOY).nombre, "Fase neutral");
  assert.equal(lecturaEnso({ anio: 2025, mes: 12, fase: "La Niña", oni: -0.6 }, HOY).antiguo, true);
  for (const sinDato of [null, undefined, {}, { anio: 2026, mes: 10, fase: null }]) assert.equal(lecturaEnso(sinDato, HOY), null);
});

test("la lluvia por región dice dónde cambia más y qué no es concluyente", () => {
  const region = (nombre, nino, nina, p) => ({ region: nombre, el_nino_pct: nino, la_nina_pct: nina, neutro_pct: 2, valor_p: p });
  const datos = { desde: "2007-01", hasta: "2026-11", regiones: [region("Caribe", -18.8, 22.9, 0.013), region("Amazonía", -3.1, 1.8, 0.155)] };
  assert.deepEqual(lecturaLluvia(datos), {
    periodo: "enero de 2007 a noviembre de 2026",
    mayor: "Donde más cambia es en la región Caribe: 18,8\u00a0% menos lluvia de lo normal con El Niño y 22,9\u00a0% más con La Niña.",
    dudosas: "En la región Amazonía la diferencia no es concluyente.",
  });
  assert.equal(lecturaLluvia({ ...datos, regiones: datos.regiones.slice(0, 1) }).dudosas, "");
  const publicado = JSON.parse(readFileSync(new URL("../public/lluvia_enso.json", import.meta.url), "utf8"));
  assert.equal(publicado.regiones.length, 5);
  assert.doesNotMatch(Object.values(lecturaLluvia(publicado)).join(" "), /NaN|undefined|Invalid/);
});

test("el año del pronóstico es el primero vigente o el último cargado", () => {
  const anios = (...lista) => lista.map((anio) => ({ anio }));
  assert.equal(anioPronostico(anios(2027, 2025, 2026), HOY), 2026);
  assert.equal(anioPronostico(anios(2024, 2025), HOY), 2025);
  assert.equal(anioPronostico([], HOY), null);
  assert.equal(anioPronostico(undefined, HOY), null);
});

test("los años de prueba salen de las métricas, con el texto anterior y con el nuevo", () => {
  assert.deepEqual(aniosDePrueba({ validacion: "backtest de origen móvil, años [2023, 2022, 2023]" }), ["2022", "2023"]);
  assert.deepEqual(aniosDePrueba({ validacion: "Año 2025, pronosticado sin conocerlo" }), ["2025"]);
  assert.deepEqual(aniosDePrueba(undefined), []);
});

test("la comparación solo trae los grupos que midió el modelo", () => {
  const error = (mae) => ({ n: 20, mae, rmse: 2 * mae });
  const referencias = { modelo_mismas_filas: error(0.5), anio_anterior: error(0.6), promedio_historico: error(0.8) };
  const resumen = (metricas) => comparacion(metricas).map((g) => [g.titulo, g.n, g.filas.map((f) => f.metodo)]);
  assert.deepEqual(resumen({}), []);
  assert.deepEqual(resumen({ referencias: {} }), []);
  assert.deepEqual(resumen({ referencias }), [["Todas las cifras", 20, ["Modelo Alpa", "Repetir la última cifra", "Promedio histórico"]]]);

  const otra = { modelo: error(1.6), anio_anterior: error(1.7), mediana_historica: error(2.1) };
  assert.deepEqual(resumen({ referencias: { ...referencias, mediana_historica: error(0.7) }, actualizadas: otra, a_dos_anios: otra }),
    ["Todas las cifras", "Solo las cifras que cambiaron", "Todas, a dos años"]
      .map((titulo) => [titulo, 20, ["Modelo Alpa", "Repetir la última cifra", "Mediana histórica"]]));
});

test("el balance no dice que el modelo gana cuando no gana", () => {
  const con = (mae, rmse) => balance({ filas: [{ mae, rmse }, { mae: 1, rmse: 2 }] });
  assert.match(con(0.9, 1.9), /^El modelo se equivoca menos .* y en los errores grandes/);
  assert.match(con(0.9, 2.1), /pero no en los errores grandes/);
  assert.match(con(1.1, 1.9), /no le gana a repetir la última cifra .* pero reduce los errores grandes/);
  assert.match(con(1.1, 2.1), /se equivoca igual o menos que el modelo/);
  assert.match(sobreRepetidas({ cifras_repetidas: 0.56, validacion: "Año 2025" }), /^El 56\s% de los rendimientos de 2025 es idéntico/);
  assert.match(sobreRepetidas({}), /^Muchos municipios/);
});

/* ── Tarjeta de revisión, con el ejemplo real del contrato ── */
const { evidencia, prioridad_revision: prioridad } =
  JSON.parse(readFileSync(new URL("../../docs/alpa/ejemplos/prediccion-disponible.json", import.meta.url), "utf8")).respuesta;

test("revisar y monitorear se muestran solo con toda la evidencia", () => {
  for (const nivel of ["revisar", "monitorear"]) {
    assert.deepEqual(revisionDe(evidencia, { ...prioridad, nivel }), { nivel, motivo: prioridad.motivo });
  }
});

test("si falta evidencia no hay prioridad y se dice qué falta", () => {
  const motivo = (e, p) => {
    const r = revisionDe(e, p);
    assert.equal(r.nivel, "sin_evidencia");
    return r.motivo;
  };
  assert.equal(motivo({ ...evidencia, fecha_corte: "2026-02-30" }, prioridad), "Falta la fecha de corte de los datos.");
  assert.equal(motivo({ ...evidencia, version_modelo: null, fuentes: [] }, prioridad), "Falta la versión del modelo y la procedencia de los datos.");
  assert.equal(motivo(evidencia, { ...prioridad, referencia_anio: null }), "Falta el rendimiento observado de referencia y su año.");
  assert.equal(motivo({ ...evidencia, unidad: "kg/ha" }, prioridad), "Falta la unidad de medida.");
  assert.match(motivo(undefined, undefined), /^Falta el rendimiento observado .* y el motivo de la prioridad\.$/);
  assert.equal(motivo(evidencia, { ...prioridad, nivel: "urgente" }), "La consulta no trajo una prioridad de revisión.");
});

test("el motivo que da la API para no tener evidencia se respeta", () => {
  const api = { nivel: "sin_evidencia", motivo: "Falta la fecha de corte.", referencia_t_ha: null, referencia_anio: null };
  assert.deepEqual(revisionDe({}, api), { nivel: "sin_evidencia", motivo: "Falta la fecha de corte." });
});

test("la antigüedad de la referencia se mide contra la fecha de corte", () => {
  assert.equal(antiguedad({ fecha_corte: "2026-08-28" }, { referencia_anio: 2021 }), 5);
});
