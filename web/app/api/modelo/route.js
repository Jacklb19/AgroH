import { redondear, ruta } from "@/lib/api";
import { consultar } from "@/lib/db";
import { MODELO, VERSION_ACTIVA, VERSION_JSON } from "@/lib/modelo";

export const dynamic = "force-dynamic";

const SQL = `
  SELECT
    ${VERSION_JSON} AS version,
    (SELECT json_agg(a ORDER BY a.anio) FROM (
       SELECT anio, COUNT(DISTINCT (id_municipio, id_cultivo)) AS combinaciones,
              COUNT(DISTINCT id_municipio) AS municipios, COUNT(DISTINCT id_cultivo) AS cultivos,
              ARRAY_AGG(DISTINCT escenario) AS escenarios
       FROM pred_pronostico
       WHERE id_version = ${VERSION_ACTIVA} AND tipo = 'pronostico'
       GROUP BY anio) a) AS anios,
    (SELECT to_json(e) FROM (
       SELECT t.anio, t.mes, t.nombre_mes, e.fase_enso AS fase, AVG(e.indice_oni) AS oni,
              (EXTRACT(YEAR FROM age(date_trunc('month', NOW()), t.fecha)) * 12
               + EXTRACT(MONTH FROM age(date_trunc('month', NOW()), t.fecha)))::int AS meses_de_atraso
       FROM fact_alerta_enso e JOIN dim_tiempo t ON t.id_tiempo = e.id_tiempo
       GROUP BY t.anio, t.mes, t.nombre_mes, t.fecha, e.fase_enso
       ORDER BY t.fecha DESC LIMIT 1) e) AS enso,
    (SELECT metricas_json FROM model_version
     WHERE nombre_modelo = 'xgboost_alerta_climatica' AND activo
     ORDER BY id_version DESC LIMIT 1) AS alertas`;

/* Versión activa del modelo: métricas, procedencia, años con pronóstico y fase ENSO más reciente (NOAA). */
export const GET = ruta("modelo", async () => {
  const [{ version, anios, enso, alertas }] = await consultar(SQL);
  if (!version) {
    return { fromDB: true, sin_modelo: true, error: `No hay una versión activa de ${MODELO}.` };
  }
  return {
    fromDB: true,
    version: {
      id: version.id, fecha: version.fecha, fecha_corte: version.fecha_corte, fuentes: version.fuentes || [],
      commit: version.commit, ejecucion: version.ejecucion,
    },
    metricas: version.metricas,
    anios: anios || [],
    enso: enso && { ...enso, oni: redondear(enso.oni) },
    modelo_alertas: alertas && {
      exactitud: alertas.report?.accuracy ?? null, recall_alto: alertas.report?.ALTO?.recall ?? null,
    },
  };
});
