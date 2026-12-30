import { createHmac, randomBytes } from "node:crypto";
import { consultar } from "../db.js";

/* Mensajes por día y por visitante, y en total, para que nadie agote el cupo del modelo de lenguaje. El contador está
   en PostgreSQL (tabla chat_rate), así que vale para varias instancias. Si la base no responde, el asistente tampoco:
   es preferible a gastar sin control.
   La dirección IP no se guarda, solo su hash con CHAT_HASH_SALT. Sin esa variable la sal es aleatoria y el límite por
   visitante se reinicia con cada proceso; el total diario sigue valiendo. */

const SAL = process.env.CHAT_HASH_SALT || randomBytes(16).toString("hex");
const HOY = "(NOW() AT TIME ZONE 'America/Bogota')::date";

const maximo = (variable, defecto) => Number(process.env[variable]) || defecto;

/* x-real-ip lo escribe el proxy (Vercel o el de la ECS). x-forwarded-for puede traer valores del cliente. */
function visitante(request) {
  const ip = request.headers.get("x-real-ip") || request.headers.get("x-forwarded-for")?.split(",")[0] || "desconocida";
  return `ip:${createHmac("sha256", SAL).update(ip.trim()).digest("hex").slice(0, 24)}`;
}

/* Cuenta el mensaje y devuelve null si se permite, o el motivo por el que no. */
export async function motivoDeLimite(request) {
  const [{ propio, total }] = await consultar(`
    WITH sumado AS (
      INSERT INTO chat_rate (clave, dia, n) VALUES ($1, ${HOY}, 1), ('global', ${HOY}, 1)
      ON CONFLICT (clave, dia) DO UPDATE SET n = chat_rate.n + 1
      RETURNING clave, n
    ), limpieza AS (
      DELETE FROM chat_rate WHERE dia < ${HOY} - 7
    )
    SELECT MAX(n) FILTER (WHERE clave = $1) AS propio, MAX(n) FILTER (WHERE clave = 'global') AS total FROM sumado
  `, [visitante(request)], { reintentar: false });

  const porVisitante = maximo("CHAT_LIMIT_IP_DIA", 20);
  if (propio > porVisitante) {
    return `Llegaste al límite de ${porVisitante} mensajes por día. Vuelve mañana o consulta los datos en las demás páginas.`;
  }
  return total > maximo("CHAT_LIMIT_GLOBAL_DIA", 500) ? "El asistente alcanzó su cupo diario. Inténtalo de nuevo mañana." : null;
}
