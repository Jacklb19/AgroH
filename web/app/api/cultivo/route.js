import { CACHE_5_MIN, anioDe, entero, parametros, redondear, ruta } from "@/lib/api";
import { consultar } from "@/lib/db";
import { CAMBIO_ESTABLE_PCT, RENDIMIENTO_REAL, TECHO_CREIBLE, VERSION_ACTIVA, titulo } from "@/lib/modelo";

const PRINCIPALES = `
  SELECT c.id_cultivo AS id, c.nombre_cultivo AS nombre, COUNT(DISTINCT p.id_municipio)::int AS municipios
  FROM pred_pronostico p JOIN dim_cultivo c ON c.id_cultivo = p.id_cultivo
  WHERE p.id_version = ${VERSION_ACTIVA} AND p.tipo = 'pronostico'
  GROUP BY c.id_cultivo, c.nombre_cultivo
  ORDER BY municipios DESC, c.nombre_cultivo LIMIT 12`;

/* $1 = cultivo, $2 = año del pronóstico. El ranking excluye valores poco creíbles y municipios con menos de tres
   años de historia. */
const DETALLE = `
  WITH real AS (
    SELECT f.id_municipio, t.anio, ${RENDIMIENTO_REAL} AS valor
    FROM fact_produccion_agricola f JOIN dim_tiempo t ON t.id_tiempo = f.id_tiempo
    WHERE f.id_cultivo = $1 AND ${RENDIMIENTO_REAL} IS NOT NULL
  ),
  pred AS (
    SELECT * FROM pred_pronostico
    WHERE id_version = ${VERSION_ACTIVA} AND id_cultivo = $1 AND (tipo = 'backtest' OR escenario = 'Neutral')
  ),
  actual AS (SELECT id_municipio, rendimiento_predicho AS yhat FROM pred WHERE tipo = 'pronostico' AND anio = $2),
  ultimo AS (SELECT DISTINCT ON (id_municipio) id_municipio, valor FROM real WHERE anio < $2 ORDER BY id_municipio, anio DESC)
  SELECT
    (SELECT json_agg(r) FROM (
       SELECT anio, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY valor) AS real, COUNT(*) AS municipios
       FROM real GROUP BY anio) r) AS reales,
    (SELECT json_agg(m) FROM (
       SELECT anio, tipo,
              PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY rendimiento_predicho) AS pred,
              PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY limite_inferior)      AS low,
              PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY limite_superior)      AS high
       FROM pred GROUP BY anio, tipo) m) AS modelo,
    (SELECT json_agg(x ORDER BY x.yhat DESC) FROM (
       SELECT m.nombre_municipio, m.nombre_departamento, a.yhat
       FROM actual a JOIN dim_municipio m ON m.id_municipio = a.id_municipio
       WHERE a.yhat <= (SELECT ${TECHO_CREIBLE("valor")} FROM real)
         AND (SELECT COUNT(*) FROM real r WHERE r.id_municipio = a.id_municipio) >= 3
       ORDER BY a.yhat DESC LIMIT 8) x) AS top,
    (SELECT json_build_object(
              'sube', COUNT(*) FILTER (WHERE a.yhat > u.valor * ${1 + CAMBIO_ESTABLE_PCT / 100}),
              'baja', COUNT(*) FILTER (WHERE a.yhat < u.valor * ${1 - CAMBIO_ESTABLE_PCT / 100}),
              'total', COUNT(*))
     FROM actual a JOIN ultimo u ON u.id_municipio = a.id_municipio) AS cambios`;

/* Sin ?id: cultivos con más municipios pronosticados, para el selector. Con ?id=<id_cultivo>&anio=<año>: serie
   nacional (real, validación y pronóstico), municipios con mayor rendimiento esperado y cuántos suben o bajan. */
export const GET = ruta("cultivo", async (request) => {
  const q = parametros(request);
  if (!q.get("id")) return consultar(PRINCIPALES);

  const id = entero(q.get("id"), "id");
  const anio = q.get("anio") ? anioDe(q.get("anio")) : new Date().getFullYear();
  const [{ reales, modelo, top, cambios }] = await consultar(DETALLE, [id, anio]);

  const porAnio = new Map();
  const agregar = (a, datos) => porAnio.set(a, { ...porAnio.get(a), anio: a, ...datos });
  (reales || []).forEach((r) => agregar(r.anio, { real: redondear(r.real), municipios: r.municipios }));
  (modelo || []).forEach((m) => agregar(m.anio, m.tipo === "backtest"
    ? { backtest: redondear(m.pred) }
    : { pronostico: redondear(m.pred), low: redondear(m.low), high: redondear(m.high) }));

  return {
    fromDB: true,
    anio,
    serie: [...porAnio.values()].sort((a, b) => a.anio - b.anio),
    top: (top || []).map((r) => ({
      municipio: `${titulo(r.nombre_municipio)}, ${titulo(r.nombre_departamento)}`,
      rendimiento: redondear(r.yhat),
    })),
    cambios: { ...cambios, estable: cambios.total - cambios.sube - cambios.baja },
  };
}, { cache: CACHE_5_MIN });
