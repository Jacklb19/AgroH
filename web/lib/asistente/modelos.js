import Anthropic from "@anthropic-ai/sdk";
import { log } from "../log.js";
import { HERRAMIENTAS, ejecutar } from "./herramientas.js";
import { PROMPT } from "./prompt.js";

/* Modelos de lenguaje del asistente: Claude si hay ANTHROPIC_API_KEY; si no, Groq. Ambos reciben las mismas
   herramientas e instrucciones, y piden consultas hasta tener con qué responder. */

const MAX_VUELTAS = 5;
const SIN_RESPUESTA = "No pude procesar tu consulta. Intenta reformularla.";

/* El proveedor no respondió. `estado` es el código HTTP para el navegador; el detalle queda en el registro. */
export class ErrorModelo extends Error {
  constructor(proveedor, estadoProveedor, detalle) {
    super(`${proveedor}: ${detalle}`);
    this.name = "ErrorModelo";
    this.estado = estadoProveedor === 429 ? 429 : 502;
    log("error", "asistente_modelo", { proveedor, estado: estadoProveedor ?? null, detalle: String(detalle).slice(0, 300) });
  }
}

export const hayModelo = () => Boolean(process.env.ANTHROPIC_API_KEY || process.env.GROQ_API_KEY);

/* mensajes: [{ role: "user" | "assistant", content: texto }], el último del usuario. Devuelve el texto de respuesta. */
export const responder = (mensajes) => (process.env.ANTHROPIC_API_KEY ? conClaude(mensajes) : conGroq(mensajes));

async function conClaude(mensajes) {
  const cliente = new Anthropic({ timeout: 40_000, maxRetries: 1 });
  const conversacion = [...mensajes];
  for (let vuelta = 0; vuelta < MAX_VUELTAS; vuelta++) {
    let r;
    try {
      r = await cliente.beta.messages.create({
        model: process.env.ANTHROPIC_MODEL || "claude-sonnet-5-6",
        max_tokens: 8000,
        output_config: { effort: "low" },
        /* Si el modelo rechaza una pregunta por seguridad, Anthropic la reintenta con el modelo que recomienda. */
        betas: ["server-side-fallback-2026-07-01"],
        fallbacks: "default",
        cache_control: { type: "ephemeral" },
        system: PROMPT,
        tools: HERRAMIENTAS.map(({ name, description, input_schema }) => ({ name, description, input_schema })),
        messages: conversacion,
      });
    } catch (err) {
      throw new ErrorModelo("anthropic", err instanceof Anthropic.APIError ? err.status : undefined, err.message);
    }

    if (r.stop_reason !== "tool_use") {
      return r.content.filter((b) => b.type === "text").map((b) => b.text).join("\n").trim() || SIN_RESPUESTA;
    }
    /* Los bloques vuelven completos y sin cambios: los de razonamiento dejan de valer si se editan. */
    conversacion.push({ role: "assistant", content: r.content });
    conversacion.push({
      role: "user",
      content: await Promise.all(r.content.filter((b) => b.type === "tool_use").map(async (b) => ({
        type: "tool_result", tool_use_id: b.id, content: await ejecutar(b.name, b.input),
      }))),
    });
  }
  return SIN_RESPUESTA;
}

const GROQ_RESPALDO = "openai/gpt-oss-20b";
const MAX_ESPERA_S = 15;

/* El plan gratuito de Groq limita los tokens por minuto: ante un 429 se espera lo que indica la respuesta, hasta
   quince segundos. Si el modelo configurado ya no existe se usa el de respaldo. */
async function pedirGroq(cuerpo, intentos = 2) {
  const base = process.env.GROQ_BASE_URL || "https://api.groq.com";
  let res;
  try {
    res = await fetch(`${base}/openai/v1/chat/completions`, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${process.env.GROQ_API_KEY}` },
      body: JSON.stringify(cuerpo),
      signal: AbortSignal.timeout(30_000),
    });
  } catch (err) {
    throw new ErrorModelo("groq", undefined, err.message);
  }
  if (res.ok) return res.json();

  const detalle = await res.text();
  if (res.status === 404 && cuerpo.model !== GROQ_RESPALDO) {
    log("aviso", "asistente_modelo_no_disponible", { modelo: cuerpo.model, respaldo: GROQ_RESPALDO });
    return pedirGroq({ ...cuerpo, model: GROQ_RESPALDO }, intentos);
  }
  if (res.status === 429 && intentos > 0) {
    const espera = Number.parseFloat(res.headers.get("retry-after")) || Number.parseFloat(/try again in ([\d.]+)s/.exec(detalle)?.[1]) || 5;
    if (espera <= MAX_ESPERA_S) {
      await new Promise((listo) => setTimeout(listo, (espera + 0.5) * 1000));
      return pedirGroq(cuerpo, intentos - 1);
    }
  }
  throw new ErrorModelo("groq", res.status, detalle);
}

async function conGroq(mensajes) {
  const conversacion = [{ role: "system", content: PROMPT }, ...mensajes];
  for (let vuelta = 0; vuelta < MAX_VUELTAS; vuelta++) {
    const { choices } = await pedirGroq({
      model: process.env.GROQ_MODEL || GROQ_RESPALDO,
      messages: conversacion,
      tools: HERRAMIENTAS.map(({ name, description, input_schema }) => ({ type: "function", function: { name, description, parameters: input_schema } })),
      max_tokens: 1500,
      temperature: 0.2,
    });
    const mensaje = choices?.[0]?.message ?? {};
    if (!mensaje.tool_calls?.length) return mensaje.content?.trim() || SIN_RESPUESTA;

    conversacion.push({ role: "assistant", content: mensaje.content || null, tool_calls: mensaje.tool_calls });
    conversacion.push(...await Promise.all(mensaje.tool_calls.map(async ({ id, function: f }) => ({
      role: "tool", tool_call_id: id, content: await conArgumentos(f),
    }))));
  }
  return SIN_RESPUESTA;
}

function conArgumentos({ name, arguments: texto }) {
  let args;
  try {
    args = JSON.parse(texto || "{}");
  } catch {
    return JSON.stringify({ error: "Los argumentos no son JSON válido." });
  }
  return ejecutar(name, args);
}
