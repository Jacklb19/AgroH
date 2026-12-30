import { leerJson, ruta } from "@/lib/api";
import { motivoDeLimite } from "@/lib/asistente/limite";
import { ErrorModelo, hayModelo, responder } from "@/lib/asistente/modelos";
import { MENSAJE_FUERA_DE_TEMA, fueraDeTema } from "@/lib/asistente/prompt";
import { consultar } from "@/lib/db";
import { ErrorEntrada } from "@/lib/errores";
import { log } from "@/lib/log";

export const dynamic = "force-dynamic";
export const maxDuration = 60;

const MAX_CARACTERES = 2000;
const MAX_MENSAJES = 8;          // suficiente contexto con pocos tokens
const DIAS_DE_MEMORIA = 30;
const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

/* Últimos mensajes de la conversación, empezando y terminando en uno del usuario como exige el modelo. */
function conversacionDe(messages) {
  if (!Array.isArray(messages)) throw new ErrorEntrada("messages debe ser una lista de mensajes.");
  const validos = messages
    .filter((m) => (m?.role === "user" || m?.role === "assistant") && typeof m.content === "string" && m.content.trim())
    .map(({ role, content }) => ({ role, content }));
  if (validos.at(-1)?.role !== "user") throw new ErrorEntrada("El último mensaje debe ser del usuario y tener texto.");
  if (validos.at(-1).content.length > MAX_CARACTERES) {
    throw new ErrorEntrada(`Cada mensaje puede tener como máximo ${MAX_CARACTERES} caracteres.`);
  }
  const recientes = validos.slice(-MAX_MENSAJES).map((m) => ({ ...m, content: m.content.slice(0, 2 * MAX_CARACTERES) }));
  return recientes.slice(recientes.findIndex((m) => m.role === "user"));
}

/* Guarda la pregunta y la respuesta si el navegador envió un identificador de sesión. La memoria se borra a los
   treinta días sin uso. Si falla, la persona recibe igual su respuesta. */
async function recordar(sesion, pregunta, respuesta) {
  if (!sesion) return;
  try {
    await consultar(`
      WITH vencidas AS (
        DELETE FROM chat_session WHERE ultima_at < NOW() - INTERVAL '${DIAS_DE_MEMORIA} days'
      ), sesion AS (
        INSERT INTO chat_session (id_session) VALUES ($1)
        ON CONFLICT (id_session) DO UPDATE SET ultima_at = NOW()
        RETURNING id_session
      )
      INSERT INTO chat_message (id_session, role, content)
      SELECT id_session, m.role, m.content FROM sesion, (VALUES (1, 'user', $2), (2, 'assistant', $3)) AS m(orden, role, content)
      ORDER BY m.orden`, [sesion, pregunta, respuesta], { reintentar: false });
  } catch (err) {
    log("aviso", "asistente_memoria", { codigo: err.code, detalle: err.message });
  }
}

const fallo = (estado, error, extra) => Response.json({ error, ...extra }, { status: estado });

/* Asistente en lenguaje natural sobre los datos de la plataforma. Cuerpo: { messages, sessionId? }. */
export const POST = ruta("chat", async (request) => {
  const { messages, sessionId } = await leerJson(request);
  const conversacion = conversacionDe(messages);
  const pregunta = conversacion.at(-1).content;
  const sesion = typeof sessionId === "string" && UUID.test(sessionId) ? sessionId : null;

  if (fueraDeTema(pregunta)) return { reply: MENSAJE_FUERA_DE_TEMA, sessionId: sesion, fuera_de_tema: true };
  if (!hayModelo()) return fallo(503, "El asistente no está configurado en este servidor.");

  const limite = await motivoDeLimite(request);
  if (limite) return fallo(429, limite, { reply: limite });

  let reply;
  try {
    reply = await responder(conversacion);
  } catch (err) {
    if (!(err instanceof ErrorModelo)) throw err;
    return err.estado === 429
      ? fallo(429, "El asistente está recibiendo muchas consultas en este momento.", { ocupado: true })
      : fallo(502, "El asistente no está disponible en este momento.");
  }
  await recordar(sesion, pregunta, reply);
  return { reply, sessionId: sesion };
});
