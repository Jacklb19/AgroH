/* Herramientas del asistente contra la base sembrada (python -m load.semilla_prueba) y proveedores simulados. */
import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { ejecutar } from "../lib/asistente/herramientas.js";
import { ErrorModelo, responder } from "../lib/asistente/modelos.js";
import { consultar } from "../lib/db.js";
import { proveedorFalso } from "./apoyo.mjs";

const PREGUNTA = [{ role: "user", content: "¿Qué rendimiento se espera para maíz en El Espinal?" }];
const ANIO = Math.min(Math.max(new Date().getFullYear(), 2026), 2028);   // la semilla pronostica de 2026 a 2028
const herramienta = async (nombre, args) => JSON.parse(await ejecutar(nombre, args));

before(async () => {
  const [{ nombre }] = await consultar("SELECT nombre_modelo || ':' || ejecucion AS nombre FROM model_version");
  assert.equal(nombre, "xgboost_pronostico:semilla_prueba", "La base de prueba debe tener la semilla sintética.");
});
after(() => globalThis._alpaPool?.end());

test("buscar_prediccion entiende artículos, tildes y departamentos", async () => {
  const { pronosticos: [espinal] } = await herramienta("buscar_prediccion", { municipio: "El Espinal", cultivo: "MAIZ" });
  assert.deepEqual(espinal, {
    municipio: "ESPINAL", departamento: "TOLIMA", cultivo: "Maíz", anio: ANIO,
    rendimiento_esperado_t_ha: 5.2, rango_bajo: 4.2, rango_alto: 6.2,
  });
  const armenias = await herramienta("buscar_prediccion", { municipio: "Armenia", cultivo: "maíz" });
  assert.equal(armenias.pronosticos.length, 2);
  const quindio = await herramienta("buscar_prediccion", { municipio: "Armenia, Quindio", cultivo: "maíz" });
  assert.deepEqual(quindio.pronosticos.map((p) => p.departamento), ["QUINDÍO"]);
});

test("papa no se confunde con papaya", async () => {
  const { ranking } = await herramienta("top_rendimiento", { cultivo: "papa" });
  assert.deepEqual([...new Set(ranking.map((r) => r.cultivo))], ["Papa"]);
});

test("top_rendimiento ordena, limita y exige un cultivo", async () => {
  const { ranking } = await herramienta("top_rendimiento", { cultivo: "maíz", orden: "ASC", limite: 2 });
  assert.deepEqual(ranking.map((r) => r.rendimiento_esperado_t_ha), [2.2, 2.5]);
  assert.equal((await herramienta("top_rendimiento", {})).sin_datos, true);
});

test("proyectar_escenario devuelve los tres escenarios e ignora un año pasado", async () => {
  const { escenarios } = await herramienta("proyectar_escenario", { municipio: "Espinal", cultivo: "maíz", anio: 2020 });
  assert.deepEqual(escenarios.map((e) => [e.escenario, e.anio]).sort(), [["El Niño", ANIO], ["La Niña", ANIO], ["Neutral", ANIO]]);
});

test("comparar_municipios solo compara cultivos en común", async () => {
  const { comparacion } = await herramienta("comparar_municipios", { municipios: ["Espinal", "Saldaña"] });
  assert.deepEqual([...new Set(comparacion.map((c) => c.cultivo))], ["Arroz", "Maíz"]);
  assert.equal((await herramienta("comparar_municipios", { municipios: ["Espinal"] })).sin_datos, true);
});

test("recomendar_cultivo distingue la aptitud ausente", async () => {
  const { cultivos_principales: filas } = await herramienta("recomendar_cultivo", { municipio: "Espinal" });
  const aptitud = Object.fromEntries(filas.map((f) => [f.cultivo, f.aptitud_suelo_upra]));
  assert.equal(aptitud["Maíz"], "alta");
  assert.equal(aptitud["Arroz"], "sin dato");
  assert.equal(filas[0].periodo, "2019-2025");
});

test("fase_enso y resumen_general salen de la base", async () => {
  const enso = await herramienta("fase_enso", {});
  assert.deepEqual(enso.ultimo_dato, { anio: 2026, mes: "octubre", fase: "El Niño", oni: 0.8 });
  const resumen = await herramienta("resumen_general", {});
  assert.equal(resumen.municipios, 5);
  assert.equal(resumen.anios_produccion_real, "2019-2025");
  assert.equal(resumen.precision_modelo.mae, 0.5);
});

test("un texto hostil o un tipo inesperado no rompe la consulta", async () => {
  for (const municipio of ["'; DROP TABLE dim_municipio; --", "%", "_", "\\", 42, { a: 1 }, null]) {
    const r = await herramienta("buscar_prediccion", { municipio, cultivo: "maíz" });
    assert.equal(r.error, undefined, JSON.stringify(municipio));
  }
  assert.match((await herramienta("no_existe", {})).error, /no existe/);
  assert.equal((await consultar("SELECT COUNT(*)::int AS n FROM dim_municipio"))[0].n, 6);
});

/* ── Proveedores ─────────────────────────────────────────────────────── */

let proveedor;
beforeEach((t) => {
  for (const variable of ["ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL", "GROQ_API_KEY", "GROQ_BASE_URL"]) delete process.env[variable];
  t.after?.(() => proveedor?.cerrar());
});

const deClaude = (stop_reason, content) => ({ id: "msg_1", type: "message", role: "assistant", model: "claude-sonnet-5-6", stop_reason, stop_sequence: null, content, usage: { input_tokens: 1, output_tokens: 1 } });
const RAZONAMIENTO = { type: "thinking", thinking: "", signature: "firma" };

async function claude(...guion) {
  proveedor = await proveedorFalso(guion);
  Object.assign(process.env, { ANTHROPIC_API_KEY: "clave-de-prueba", ANTHROPIC_BASE_URL: proveedor.url });
}
async function groq(...guion) {
  proveedor = await proveedorFalso(guion);
  Object.assign(process.env, { GROQ_API_KEY: "clave-de-prueba", GROQ_BASE_URL: proveedor.url });
}

test("Claude: ejecuta las herramientas y devuelve los bloques sin alterarlos", async () => {
  const llamadas = [
    RAZONAMIENTO,
    { type: "tool_use", id: "tu_1", name: "buscar_prediccion", input: { municipio: "Espinal", cultivo: "maíz" } },
    { type: "tool_use", id: "tu_2", name: "fase_enso", input: {} },
  ];
  await claude(deClaude("tool_use", llamadas), deClaude("end_turn", [RAZONAMIENTO, { type: "text", text: "Se esperan 5,2 t/ha." }]));
  assert.equal(await responder(PREGUNTA), "Se esperan 5,2 t/ha.");

  const [primera, segunda] = proveedor.recibidas.map((r) => r.cuerpo);
  assert.equal(primera.model, "claude-sonnet-5-6");
  for (const retirado of ["temperature", "top_p", "top_k", "thinking"]) assert.equal(primera[retirado], undefined);
  assert.deepEqual(segunda.messages[1], { role: "assistant", content: llamadas });
  assert.deepEqual(segunda.messages[2].content.map((b) => [b.type, b.tool_use_id]), [["tool_result", "tu_1"], ["tool_result", "tu_2"]]);
  assert.match(segunda.messages[2].content[0].content, /"rendimiento_esperado_t_ha":5\.2/);
});

test("Claude: si pide herramientas sin parar, se detiene", async () => {
  await claude(deClaude("tool_use", [{ type: "tool_use", id: "tu_1", name: "fase_enso", input: {} }]));
  assert.match(await responder(PREGUNTA), /No pude procesar/);
  assert.equal(proveedor.recibidas.length, 5);
});

test("Claude: un rechazo sin texto no deja la respuesta vacía", async () => {
  await claude(deClaude("refusal", []));
  assert.match(await responder(PREGUNTA), /No pude procesar/);
});

test("un fallo del proveedor es 502, y 429 si está saturado, sin contar el motivo", async (t) => {
  t.mock.method(console, "error", () => {});
  const error = (tipo) => ({ type: "error", error: { type: tipo, message: "cuenta interna 123" } });
  await claude({ estado: 401, cuerpo: error("authentication_error") });
  await assert.rejects(responder(PREGUNTA), (e) => e instanceof ErrorModelo && e.estado === 502);
  await proveedor.cerrar();
  await claude({ estado: 429, cabeceras: { "retry-after": "0" }, cuerpo: error("rate_limit_error") });
  await assert.rejects(responder(PREGUNTA), (e) => e instanceof ErrorModelo && e.estado === 429);
});

const deGroq = (message) => ({ choices: [{ message: { role: "assistant", ...message } }] });
const pide = (argumentos) => deGroq({ content: null, tool_calls: [{ id: "c1", type: "function", function: { name: "buscar_prediccion", arguments: argumentos } }] });

test("Groq: ejecuta herramientas y tolera argumentos mal formados", async () => {
  await groq(pide('{"municipio":"Espinal","cultivo":"maíz"}'), pide("{mal"), deGroq({ content: " Listo. " }));
  assert.equal(await responder(PREGUNTA), "Listo.");
  const ultima = proveedor.recibidas.at(-1).cuerpo.messages.filter((m) => m.role === "tool");
  assert.match(ultima[0].content, /5\.2/);
  assert.match(ultima[1].content, /no son JSON/);
});

test("Groq: espera ante un 429 corto, cambia de modelo ante un 404 y no espera de más", async (t) => {
  t.mock.method(console, "error", () => {});
  t.mock.method(console, "warn", () => {});
  process.env.GROQ_MODEL = "retirado";
  t.after(() => delete process.env.GROQ_MODEL);
  await groq({ estado: 404, cuerpo: {} }, { estado: 429, cabeceras: { "retry-after": "0.01" }, cuerpo: {} }, deGroq({ content: "Listo." }));
  assert.equal(await responder(PREGUNTA), "Listo.");
  assert.deepEqual(proveedor.recibidas.map((r) => r.cuerpo.model), ["retirado", "openai/gpt-oss-20b", "openai/gpt-oss-20b"]);
  await proveedor.cerrar();
  await groq({ estado: 429, cabeceras: { "retry-after": "600" }, cuerpo: {} });
  await assert.rejects(responder(PREGUNTA), (e) => e.estado === 429);
  assert.equal(proveedor.recibidas.length, 1);
});
