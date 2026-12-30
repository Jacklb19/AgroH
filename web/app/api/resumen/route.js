import { CACHE_5_MIN, ruta } from "@/lib/api";
import { consultar } from "@/lib/db";
import { VERSION_ACTIVA } from "@/lib/modelo";

export const dynamic = "force-dynamic";

/* Cifras de cobertura para el Inicio, calculadas sobre la base. */
export const GET = ruta("resumen", async () => {
  const [cifras] = await consultar(`
    SELECT p.municipios, p.cultivos, p.combinaciones, f.anio_desde, f.anio_hasta, f.registros
    FROM (
      SELECT COUNT(DISTINCT id_municipio)::int AS municipios, COUNT(DISTINCT id_cultivo)::int AS cultivos,
             COUNT(DISTINCT (id_municipio, id_cultivo))::int AS combinaciones
      FROM pred_pronostico WHERE id_version = ${VERSION_ACTIVA} AND tipo = 'pronostico'
    ) p
    CROSS JOIN (
      SELECT MIN(t.anio) AS anio_desde, MAX(t.anio) AS anio_hasta, COUNT(*)::int AS registros
      FROM fact_produccion_agricola f JOIN dim_tiempo t ON t.id_tiempo = f.id_tiempo
    ) f
  `);
  return { fromDB: true, ...cifras };
}, { cache: CACHE_5_MIN });
