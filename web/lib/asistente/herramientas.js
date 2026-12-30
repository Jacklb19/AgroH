import { consultar } from "../db.js";
import { log } from "../log.js";
import { RENDIMIENTO_REAL, TECHO_CREIBLE, VERSION_ACTIVA } from "../modelo.js";

/* Consultas que el modelo de lenguaje puede pedir. Cada una es de solo lectura, recibe texto escrito por una persona
   (por eso compara nombres sin tildes, mayúsculas ni artículo inicial) y devuelve un objeto pequeño. */

/* "El Espinal" y "ESPINAL" comparten la clave "espinal". */
const clave = (texto) =>
  String(texto ?? "").toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "").trim().replace(/^(el|la|los|las) /, "");
const CLAVE = (columna) =>
  `regexp_replace(lower(translate(${columna}, 'áéíóúüñÁÉÍÓÚÜÑ', 'aeiouunAEIOUUN')), '^(el|la|los|las) ', '')`;

/* "Armenia, Quindío" → ["armenia", "quindio"] */
function lugar(texto) {
  const [nombre, departamento] = String(texto ?? "").split(/[,(]/);
  return [clave(nombre), departamento ? clave(departamento.replace(")", "")) : null];
}

/* Municipios que coinciden con $n (nombre) y $n+1 (departamento o null). Si alguno coincide exactamente, solo esos. */
const MUNICIPIO = (n) => `
  candidatos AS (
    SELECT id_municipio, nombre_municipio, nombre_departamento, latitud_centroide AS lat, longitud_centroide AS lon,
           ${CLAVE("nombre_municipio")} = $${n} AS exacto
    FROM dim_municipio
    WHERE ${CLAVE("nombre_municipio")} LIKE '%' || $${n} || '%'
      AND ($${n + 1}::text IS NULL OR ${CLAVE("nombre_departamento")} LIKE '%' || $${n + 1} || '%')
  ),
  muni AS (SELECT * FROM candidatos WHERE exacto OR NOT EXISTS (SELECT 1 FROM candidatos WHERE exacto))`;

/* Cultivo que coincide con $n; con null, todos. "papa" es Papa y no Papaya: gana el nombre exacto y luego el más corto. */
const CULTIVO = (n) => `
  cult AS (
    SELECT id_cultivo, nombre_cultivo FROM dim_cultivo WHERE $${n}::text IS NULL
    UNION ALL
    (SELECT id_cultivo, nombre_cultivo FROM dim_cultivo WHERE ${CLAVE("nombre_cultivo")} LIKE '%' || $${n} || '%'
     ORDER BY ${CLAVE("nombre_cultivo")} = $${n} DESC, LENGTH(nombre_cultivo), id_cultivo LIMIT 1)
  )`;

/* Año con pronóstico más cercano a $n; uno ya pasado solo se usa si no hay otro. */
const ANIO = (n, escenario = "Neutral") => `
  elegido AS (
    SELECT anio FROM pred_pronostico
    WHERE id_version = ${VERSION_ACTIVA} AND tipo = 'pronostico' AND escenario = '${escenario}'
    GROUP BY anio ORDER BY anio < $${n}, ABS(anio - $${n}) LIMIT 1
  )`;

const PRONOSTICO = `
  c.nombre_cultivo AS cultivo, p.anio,
  ROUND(p.rendimiento_predicho::numeric, 2)::float8 AS rendimiento_esperado_t_ha,
  ROUND(p.limite_inferior::numeric, 2)::float8      AS rango_bajo,
  ROUND(p.limite_superior::numeric, 2)::float8      AS rango_alto`;
const DE_LA_VERSION = `p.id_version = ${VERSION_ACTIVA} AND p.tipo = 'pronostico'`;

const anioActual = () => new Date().getFullYear();
const limite = (valor, defecto) => Math.min(Math.max(Number.parseInt(valor, 10) || defecto, 1), 15);
const opcional = (texto) => (texto ? clave(texto) : null);
const sinDatos = (mensaje) => ({ sin_datos: true, mensaje });

const municipio = { type: "string", description: "Nombre del municipio; si hay varios con ese nombre, añade el departamento: \"Armenia, Quindío\"" };
const cultivo = { type: "string", description: "Nombre del cultivo" };
const esquema = (properties, required = []) => ({ type: "object", properties, required });

async function climaActual({ lat, lon }) {
  if (lat == null || lon == null) return null;
  const consulta = new URLSearchParams({
    latitude: lat, longitude: lon, timezone: "America/Bogota", forecast_days: "3",
    current: "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
    daily: "temperature_2m_max,temperature_2m_min,precipitation_sum",
  });
  try {
    const res = await fetch(`https://api.open-meteo.com/v1/forecast?${consulta}`, { cache: "no-store", signal: AbortSignal.timeout(8000) });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const { current = {}, daily = {} } = await res.json();
    return {
      fuente: "Open-Meteo, en vivo",
      hora: current.time, temperatura_c: current.temperature_2m, humedad_pct: current.relative_humidity_2m,
      lluvia_mm: current.precipitation, viento_kmh: current.wind_speed_10m,
      proximos_dias: (daily.time || []).map((fecha, i) => ({
        fecha, max_c: daily.temperature_2m_max?.[i], min_c: daily.temperature_2m_min?.[i], lluvia_mm: daily.precipitation_sum?.[i],
      })),
    };
  } catch (err) {
    log("aviso", "asistente_clima", { detalle: err.message });
    return null;
  }
}

export const HERRAMIENTAS = [
  {
    name: "buscar_prediccion",
    description: "Rendimiento esperado de un municipio, de un cultivo o de ambos, con su rango probable.",
    input_schema: esquema({ municipio, cultivo }),
    async ejecutar(args) {
      if (!args.municipio && !args.cultivo) return sinDatos("Falta el municipio o el cultivo.");
      const filas = await consultar(`
        WITH ${MUNICIPIO(1)}, ${CULTIVO(3)}, ${ANIO(4)}
        SELECT m.nombre_municipio AS municipio, m.nombre_departamento AS departamento, ${PRONOSTICO}
        FROM pred_pronostico p JOIN muni m USING (id_municipio) JOIN cult c USING (id_cultivo) JOIN elegido USING (anio)
        WHERE ${DE_LA_VERSION} AND p.escenario = 'Neutral'
        ORDER BY p.rendimiento_predicho DESC LIMIT 8`,
        [...lugar(args.municipio), opcional(args.cultivo), anioActual()]);
      return filas.length
        ? { pronosticos: filas, nota: "Rango: donde quedó el valor real 9 de cada 10 veces en los años de prueba." }
        : sinDatos("No hay pronóstico para esa combinación de municipio y cultivo.");
    },
  },
  {
    name: "fase_enso",
    description: "Fase de El Niño / La Niña según el índice ONI de la NOAA, con los últimos doce trimestres móviles.",
    input_schema: esquema({}),
    async ejecutar() {
      const filas = await consultar(`
        SELECT t.anio, LOWER(t.nombre_mes) AS mes, e.fase_enso AS fase, ROUND(AVG(e.indice_oni)::numeric, 2)::float8 AS oni
        FROM fact_alerta_enso e JOIN dim_tiempo t ON t.id_tiempo = e.id_tiempo
        GROUP BY t.fecha, t.anio, t.nombre_mes, e.fase_enso ORDER BY t.fecha DESC LIMIT 12`);
      return filas.length
        ? { ultimo_dato: filas[0], anteriores: filas.slice(1), nota: "Desde +0,5 se considera El Niño y desde -0,5 La Niña. Cada valor es el promedio de tres meses. No es una alerta por municipio." }
        : sinDatos("No hay datos del índice ONI.");
    },
  },
  {
    name: "top_rendimiento",
    description: "Municipios con mayor o menor rendimiento esperado para un cultivo.",
    input_schema: esquema({
      cultivo,
      orden: { type: "string", enum: ["DESC", "ASC"], description: "DESC: mejores primero. ASC: menores primero" },
      limite: { type: "integer", description: "Cuántos municipios (por defecto 5)" },
    }, ["cultivo"]),
    async ejecutar(args) {
      if (!args.cultivo) return sinDatos("Falta el cultivo: los rendimientos solo se comparan dentro de un mismo cultivo.");
      const filas = await consultar(`
        WITH ${CULTIVO(1)}, ${ANIO(2)},
        tope AS (
          SELECT ${TECHO_CREIBLE(RENDIMIENTO_REAL)} AS techo
          FROM fact_produccion_agricola f JOIN cult USING (id_cultivo)
        )
        SELECT m.nombre_municipio AS municipio, m.nombre_departamento AS departamento, ${PRONOSTICO}
        FROM pred_pronostico p JOIN dim_municipio m USING (id_municipio) JOIN cult c USING (id_cultivo) JOIN elegido USING (anio), tope
        WHERE ${DE_LA_VERSION} AND p.escenario = 'Neutral' AND p.rendimiento_predicho <= tope.techo
        ORDER BY p.rendimiento_predicho ${args.orden === "ASC" ? "ASC" : "DESC"} LIMIT $3`,
        [clave(args.cultivo), anioActual(), limite(args.limite, 5)]);
      return filas.length
        ? { ranking: filas, nota: "Se excluyen valores muy por encima de lo registrado para el cultivo: suelen venir de errores de reporte." }
        : sinDatos("No hay pronósticos para ese cultivo.");
    },
  },
  {
    name: "resumen_general",
    description: "Cobertura de la plataforma, años de los datos y precisión medida del modelo.",
    input_schema: esquema({}),
    async ejecutar() {
      const [r] = await consultar(`
        SELECT p.*, f.periodo AS anios_produccion_real, v.metricas_json->'modelo' AS precision_modelo,
               v.metricas_json->'referencias' AS precision_de_metodos_simples, v.metricas_json->'validacion' AS validacion
        FROM (SELECT COUNT(DISTINCT id_municipio)::int AS municipios, COUNT(DISTINCT id_cultivo)::int AS cultivos,
                     COUNT(DISTINCT (id_municipio, id_cultivo))::int AS combinaciones, ARRAY_AGG(DISTINCT anio) AS anios_pronosticados
              FROM pred_pronostico p WHERE ${DE_LA_VERSION}) p
        CROSS JOIN (SELECT MIN(t.anio) || '-' || MAX(t.anio) AS periodo
                    FROM fact_produccion_agricola f JOIN dim_tiempo t USING (id_tiempo)) f
        LEFT JOIN model_version v ON v.id_version = ${VERSION_ACTIVA}`);
      return { ...r, nota: "La precisión se midió en años que el modelo no había visto. mae es el error medio en t/ha." };
    },
  },
  {
    name: "buscar_clima",
    description: "Clima de hoy, próximos tres días y lluvia mensual medida por estaciones del IDEAM en un municipio.",
    input_schema: esquema({ municipio }, ["municipio"]),
    async ejecutar(args) {
      const [m] = await consultar(`
        WITH ${MUNICIPIO(1)}
        SELECT m.nombre_municipio AS municipio, m.nombre_departamento AS departamento, m.lat, m.lon,
               (SELECT json_agg(h) FROM (
                  SELECT t.anio, t.mes, ROUND(fc.precipitacion_mm::numeric, 1)::float8 AS lluvia_mm
                  FROM fact_clima_mensual fc JOIN dim_tiempo t USING (id_tiempo)
                  WHERE fc.id_municipio = m.id_municipio AND fc.precipitacion_mm IS NOT NULL
                  ORDER BY t.fecha DESC LIMIT 6) h) AS historico
        FROM muni m ORDER BY m.exacto DESC, LENGTH(m.nombre_municipio) LIMIT 1`, lugar(args.municipio));
      if (!m) return sinDatos("No encontré ese municipio.");
      return {
        municipio: m.municipio, departamento: m.departamento,
        clima_actual: await climaActual(m),
        lluvia_mensual_ideam: m.historico || [],
        nota: m.historico
          ? "La lluvia mensual es histórica: no la presentes como el clima de hoy."
          : "No hay estaciones del IDEAM con datos para este municipio.",
      };
    },
  },
  {
    name: "comparar_municipios",
    description: "Rendimiento esperado de dos a cinco municipios, cultivo por cultivo.",
    input_schema: esquema({
      municipios: { type: "array", items: { type: "string" }, description: "De dos a cinco nombres de municipio" },
      cultivo: { ...cultivo, description: "Cultivo a comparar (opcional)" },
    }, ["municipios"]),
    async ejecutar(args) {
      const nombres = (Array.isArray(args.municipios) ? args.municipios : []).slice(0, 5);
      if (nombres.length < 2) return sinDatos("Se necesitan al menos dos municipios para comparar.");
      const porMunicipio = await Promise.all(nombres.map((nombre) => consultar(`
        WITH ${MUNICIPIO(1)}, ${CULTIVO(3)}, ${ANIO(4)}
        SELECT m.nombre_municipio AS municipio, m.nombre_departamento AS departamento, ${PRONOSTICO}
        FROM pred_pronostico p JOIN muni m USING (id_municipio) JOIN cult c USING (id_cultivo) JOIN elegido USING (anio)
        WHERE ${DE_LA_VERSION} AND p.escenario = 'Neutral'`,
        [...lugar(nombre), opcional(args.cultivo), anioActual()])));

      /* Solo sirven los cultivos que tienen al menos dos de los municipios pedidos. */
      const veces = new Map();
      porMunicipio.forEach((filas) => new Set(filas.map((f) => f.cultivo)).forEach((c) => veces.set(c, (veces.get(c) || 0) + 1)));
      const filas = porMunicipio.flat()
        .filter((f) => veces.get(f.cultivo) > 1)
        .sort((a, b) => a.cultivo.localeCompare(b.cultivo, "es") || b.rendimiento_esperado_t_ha - a.rendimiento_esperado_t_ha);
      return filas.length
        ? { comparacion: filas.slice(0, 40), nota: "Compara municipios dentro de un mismo cultivo." }
        : sinDatos("Esos municipios no tienen pronósticos de un mismo cultivo para comparar.");
    },
  },
  {
    name: "proyectar_escenario",
    description: "Pronóstico de un municipio y cultivo en un año normal, con El Niño y con La Niña.",
    input_schema: esquema({
      municipio, cultivo,
      anio: { type: "integer", description: "Año de cosecha; solo si el usuario lo menciona" },
    }, ["municipio", "cultivo"]),
    async ejecutar(args) {
      if (!args.municipio || !args.cultivo) return sinDatos("Faltan el municipio y el cultivo.");
      /* El modelo a veces inventa un año pasado: el pedido solo cuenta si es el actual o uno futuro. */
      const anio = Math.max(Number.parseInt(args.anio, 10) || 0, anioActual());
      const filas = await consultar(`
        WITH ${MUNICIPIO(1)}, ${CULTIVO(3)}, ${ANIO(4, "El Niño")}
        SELECT m.nombre_municipio AS municipio, m.nombre_departamento AS departamento, p.escenario, ${PRONOSTICO}
        FROM pred_pronostico p JOIN muni m USING (id_municipio) JOIN cult c USING (id_cultivo) JOIN elegido USING (anio)
        WHERE ${DE_LA_VERSION}
        ORDER BY m.nombre_municipio, m.id_municipio, p.escenario LIMIT 15`,
        [...lugar(args.municipio), clave(args.cultivo), anio]);
      return filas.length
        ? { escenarios: filas, nota: `Pronóstico para la cosecha de ${filas[0].anio}. Menciona ese año en la respuesta.` }
        : sinDatos("No hay pronóstico para esa combinación de municipio y cultivo.");
    },
  },
  {
    name: "recomendar_cultivo",
    description: "Cultivos con más área cosechada en un municipio, con su rendimiento, su variación entre años, el pronóstico y la aptitud del suelo.",
    input_schema: esquema({ municipio, limite: { type: "integer", description: "Cuántos cultivos (por defecto 5)" } }, ["municipio"]),
    async ejecutar(args) {
      const filas = await consultar(`
        WITH ${MUNICIPIO(1)}, ${ANIO(3)},
        elegido_muni AS (SELECT * FROM muni ORDER BY exacto DESC, LENGTH(nombre_municipio) LIMIT 1),
        hist AS (
          SELECT f.id_municipio, f.id_cultivo, SUM(f.area_cosechada_ha) AS area, MIN(t.anio) || '-' || MAX(t.anio) AS periodo,
                 AVG(${RENDIMIENTO_REAL}) AS promedio, STDDEV(${RENDIMIENTO_REAL}) AS desviacion
          FROM fact_produccion_agricola f JOIN elegido_muni USING (id_municipio) JOIN dim_tiempo t USING (id_tiempo)
          GROUP BY f.id_municipio, f.id_cultivo
        )
        SELECT m.nombre_municipio AS municipio, m.nombre_departamento AS departamento, c.nombre_cultivo AS cultivo, c.tipo_ciclo AS ciclo,
               h.periodo, ROUND(h.area::numeric)::float8 AS hectareas_cosechadas,
               ROUND(h.promedio::numeric, 2)::float8 AS rendimiento_promedio_t_ha,
               ROUND((h.desviacion / NULLIF(h.promedio, 0) * 100)::numeric)::float8 AS variacion_entre_anios_pct,
               p.anio AS anio_pronostico, ROUND(p.rendimiento_predicho::numeric, 2)::float8 AS pronostico_t_ha,
               COALESCE(a.clase_aptitud, 'sin dato') AS aptitud_suelo_upra
        FROM hist h
        JOIN elegido_muni m USING (id_municipio)
        JOIN dim_cultivo c USING (id_cultivo)
        LEFT JOIN pred_pronostico p ON ${DE_LA_VERSION} AND p.escenario = 'Neutral' AND p.anio = (SELECT anio FROM elegido)
             AND p.id_municipio = h.id_municipio AND p.id_cultivo = h.id_cultivo
        LEFT JOIN fact_aptitud_suelo a ON a.id_municipio = h.id_municipio AND a.id_cultivo = h.id_cultivo
        ORDER BY h.area DESC NULLS LAST LIMIT $4`,
        [...lugar(args.municipio), anioActual(), limite(args.limite, 5)]);
      return filas.length
        ? { cultivos_principales: filas, nota: "Ordenados por lo que más se cosecha allí. No recomiendes un cultivo por tener más t/ha que otro: cada uno tiene su escala. Guíate por lo que más se siembra, la estabilidad y la aptitud del suelo si hay dato." }
        : sinDatos("No hay registros de producción para ese municipio.");
    },
  },
];

const POR_NOMBRE = new Map(HERRAMIENTAS.map((h) => [h.name, h]));
const MAX_RESULTADO = 3500;

/* Ejecuta una herramienta y devuelve su resultado como texto. Un fallo se cuenta al modelo sin detalles internos. */
export async function ejecutar(nombre, args) {
  const herramienta = POR_NOMBRE.get(nombre);
  let resultado;
  try {
    resultado = herramienta ? await herramienta.ejecutar(args ?? {}) : { error: "Esa herramienta no existe." };
  } catch (err) {
    log("error", "asistente_herramienta", { herramienta: nombre, codigo: err.code, detalle: err.message });
    resultado = { error: "No se pudo consultar la base de datos en este momento." };
  }
  const texto = JSON.stringify(resultado);
  return texto.length <= MAX_RESULTADO ? texto : `${texto.slice(0, MAX_RESULTADO)}… (resultado recortado)`;
}
