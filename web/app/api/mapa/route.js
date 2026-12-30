import { CACHE_5_MIN, anioDe, parametros, redondear, ruta } from "@/lib/api";
import { consultar } from "@/lib/db";
import { CAMBIO_ESTABLE_PCT, RENDIMIENTO_REAL, VERSION_ACTIVA, titulo } from "@/lib/modelo";

/* Cambio mediano esperado por municipio en ?anio= (por defecto, el año en curso) frente al último rendimiento real
   anterior a ese año, sobre todos los cultivos del municipio. */
export const GET = ruta("mapa", async (request) => {
  const valor = parametros(request).get("anio");
  const anio = valor ? anioDe(valor) : new Date().getFullYear();
  const filas = await consultar(`
    WITH ultimo AS (
      SELECT DISTINCT ON (f.id_municipio, f.id_cultivo) f.id_municipio, f.id_cultivo, ${RENDIMIENTO_REAL} AS real
      FROM fact_produccion_agricola f JOIN dim_tiempo t ON t.id_tiempo = f.id_tiempo
      WHERE t.anio < $1 AND ${RENDIMIENTO_REAL} IS NOT NULL
      ORDER BY f.id_municipio, f.id_cultivo, t.anio DESC
    )
    SELECT m.nombre_municipio, m.nombre_departamento, m.latitud_centroide AS lat, m.longitud_centroide AS lon,
           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY p.rendimiento_predicho / u.real - 1) AS cambio,
           COUNT(*)::int AS cultivos
    FROM pred_pronostico p
    JOIN ultimo u ON u.id_municipio = p.id_municipio AND u.id_cultivo = p.id_cultivo
    JOIN dim_municipio m ON m.id_municipio = p.id_municipio
    WHERE p.id_version = ${VERSION_ACTIVA} AND p.tipo = 'pronostico' AND p.escenario = 'Neutral'
      AND p.anio = $1 AND m.latitud_centroide IS NOT NULL AND m.longitud_centroide IS NOT NULL
    GROUP BY m.id_municipio, m.nombre_municipio, m.nombre_departamento, m.latitud_centroide, m.longitud_centroide
  `, [anio]);

  const puntos = filas.map((r) => {
    const cambio = redondear(r.cambio * 100, 1);
    return {
      municipio: titulo(r.nombre_municipio),
      departamento: titulo(r.nombre_departamento),
      lat: r.lat,
      lon: r.lon,
      cambio,
      cultivos: r.cultivos,
      tendencia: cambio > CAMBIO_ESTABLE_PCT ? "sube" : cambio < -CAMBIO_ESTABLE_PCT ? "baja" : "estable",
    };
  });
  const cuenta = (t) => puntos.filter((p) => p.tendencia === t).length;
  return {
    fromDB: true, anio, puntos,
    resumen: { sube: cuenta("sube"), estable: cuenta("estable"), baja: cuenta("baja"), total: puntos.length },
  };
}, { cache: CACHE_5_MIN });
