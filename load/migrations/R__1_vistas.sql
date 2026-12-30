-- Vistas de Power BI (repetible: se vuelve a aplicar cuando cambia este archivo o hay una migración nueva).
--
-- Conservan los nombres y columnas que ya usan los tableros conectados a la base desplegada y agregan las
-- que solo existían en schema.sql. DROP sin CASCADE a propósito: si otro objeto dependiera de una vista,
-- la migración falla y no cambia nada, en lugar de borrarlo.

DROP VIEW IF EXISTS v_dashboard_agro;
DROP VIEW IF EXISTS v_monitor_climatico;
DROP VIEW IF EXISTS v_predicciones_modelo;
DROP VIEW IF EXISTS v_alertas_climaticas;

-- 1 · Producción anual por municipio y cultivo, con el clima de ese año
CREATE VIEW v_dashboard_agro AS
WITH produccion_anual AS (
    SELECT DISTINCT ON (fp.id_municipio, fp.id_cultivo, t.anio) fp.*, t.anio
    FROM fact_produccion_agricola fp
    JOIN dim_tiempo t ON t.id_tiempo = fp.id_tiempo
    ORDER BY fp.id_municipio, fp.id_cultivo, t.anio, t.es_cierre_anual DESC, fp.id_tiempo DESC
),
clima_anual AS (
    SELECT fc.id_municipio, t.anio,
           MAX(t.mes)                     AS ultimo_mes,
           AVG(fc.precipitacion_mm)       AS precipitacion_mm_prom,
           SUM(fc.precipitacion_mm)       AS precipitacion_mm_total,
           AVG(fc.temperatura_media_c)    AS temperatura_media_c,
           AVG(GREATEST(fc.temperatura_max_c, fc.temperatura_min_c)) AS temperatura_max_c,
           AVG(LEAST(fc.temperatura_max_c, fc.temperatura_min_c))    AS temperatura_min_c,
           AVG(fc.humedad_relativa_pct)   AS humedad_relativa_pct,
           AVG(fc.brillo_solar_horas_dia) AS brillo_solar_horas_dia
    FROM fact_clima_mensual fc
    JOIN dim_tiempo t ON t.id_tiempo = fc.id_tiempo
    GROUP BY fc.id_municipio, t.anio
)
SELECT m.id_municipio         AS codigo_divipola,
       m.nombre_municipio,
       m.nombre_departamento,
       rn.nombre_region,
       m.latitud_centroide,
       m.longitud_centroide,
       c.nombre_cultivo,
       c.tipo_ciclo,
       p.anio,
       p.area_sembrada_ha,
       p.area_cosechada_ha,
       p.produccion_total_ton,
       p.rendimiento_t_ha,
       ca.precipitacion_mm_prom,
       ca.precipitacion_mm_total,
       ca.temperatura_media_c,
       ca.temperatura_max_c,
       ca.temperatura_min_c,
       ca.anio                AS clima_fuente_anio,
       ca.ultimo_mes          AS clima_fuente_mes,
       ca.humedad_relativa_pct,
       ca.brillo_solar_horas_dia
FROM produccion_anual p
JOIN dim_municipio m ON m.id_municipio = p.id_municipio
JOIN dim_cultivo c   ON c.id_cultivo = p.id_cultivo
LEFT JOIN dim_region_natural rn ON rn.id_region = m.id_region
LEFT JOIN clima_anual ca ON ca.id_municipio = p.id_municipio AND ca.anio = p.anio;

-- 2 · Clima mensual por estación, con la fase de El Niño / La Niña
CREATE VIEW v_monitor_climatico AS
SELECT m.id_municipio AS codigo_divipola,
       m.nombre_municipio,
       m.nombre_departamento,
       rn.nombre_region,
       m.latitud_centroide,
       m.longitud_centroide,
       e.nombre_estacion,
       t.anio,
       t.mes,
       t.nombre_mes,
       t.trimestre,
       fc.precipitacion_mm,
       fc.temperatura_media_c,
       GREATEST(fc.temperatura_max_c, fc.temperatura_min_c) AS temperatura_max_c,
       LEAST(fc.temperatura_max_c, fc.temperatura_min_c)    AS temperatura_min_c,
       COALESCE(fe.fase_enso, 'Sin dato') AS fase_enso,
       fe.indice_oni,
       t.es_anio_nino,
       fc.humedad_relativa_pct,
       fc.brillo_solar_horas_dia
FROM fact_clima_mensual fc
JOIN dim_estacion_ideam e ON e.id_estacion = fc.id_estacion
JOIN dim_municipio m ON m.id_municipio = fc.id_municipio
JOIN dim_tiempo t ON t.id_tiempo = fc.id_tiempo
LEFT JOIN dim_region_natural rn ON rn.id_region = m.id_region
LEFT JOIN fact_alerta_enso fe ON fe.id_tiempo = fc.id_tiempo AND fe.id_region = m.id_region;

-- 3 · Real vs. predicho de la versión activa del pronóstico
--     Backtest: predicción hecha sin conocer ese año, con su valor real. Años siguientes: escenario neutral.
CREATE VIEW v_predicciones_modelo AS
SELECT m.id_municipio AS codigo_divipola,
       m.nombre_municipio,
       m.nombre_departamento,
       rn.nombre_region,
       m.latitud_centroide,
       m.longitud_centroide,
       c.nombre_cultivo,
       p.anio,
       p.rendimiento_real,
       GREATEST(p.rendimiento_predicho, 0::double precision) AS rendimiento_predicho,
       ABS(p.rendimiento_real - GREATEST(p.rendimiento_predicho, 0::double precision)) AS error_absoluto,
       GREATEST(p.limite_inferior, 0::double precision) AS intervalo_confianza_inferior,
       GREATEST(p.limite_superior, 0::double precision) AS intervalo_confianza_superior,
       mv.nombre_modelo,
       mv.metricas_json,
       mv.fecha_entrenamiento,
       p.tipo,
       mv.id_version,
       mv.fecha_corte
FROM pred_pronostico p
JOIN model_version mv ON mv.id_version = p.id_version AND mv.activo AND mv.nombre_modelo = 'xgboost_pronostico'
JOIN dim_municipio m  ON m.id_municipio = p.id_municipio
JOIN dim_cultivo c    ON c.id_cultivo = p.id_cultivo
LEFT JOIN dim_region_natural rn ON rn.id_region = m.id_region
WHERE p.tipo = 'backtest' OR p.escenario = 'Neutral';

-- 4 · Clasificación histórica de riesgo climático (modelo experimental)
CREATE VIEW v_alertas_climaticas AS
SELECT m.id_municipio AS codigo_divipola,
       m.nombre_municipio,
       m.nombre_departamento,
       rn.nombre_region,
       m.latitud_centroide,
       m.longitud_centroide,
       t.anio,
       t.mes,
       t.nombre_mes,
       pa.nivel_riesgo,
       pa.tipo_evento,
       pa.score_probabilidad,
       pa.descripcion_generada,
       mv.nombre_modelo
FROM pred_alerta_climatica pa
JOIN dim_municipio m ON m.id_municipio = pa.id_municipio
JOIN dim_tiempo t ON t.id_tiempo = pa.id_tiempo
LEFT JOIN model_version mv ON mv.id_version = pa.id_version
LEFT JOIN dim_region_natural rn ON rn.id_region = m.id_region
WHERE pa.activa;
