-- Datos SINTÉTICOS para desarrollo y pruebas. Los códigos y nombres de municipios son reales; todas las cifras
-- (rendimientos, clima, precios, métricas) están inventadas y no sirven como evidencia.
--
-- Se carga con:  python -m load.semilla_prueba   (solo en una base local y vacía)
--
-- Casos del piloto, para maíz en 2026, 2027 y 2028:
--   Espinal   73268   monitorear      el límite superior supera el último rendimiento observado
--   Saldaña   73671   revisar         ni el límite superior lo alcanza
--   Flandes   73275   sin_datos       tiene historia pero no pronóstico
--   Ibagué    73001   sin_evidencia   tiene pronóstico pero no historia
--
-- es_sintetico se usa como en producción: TRUE marca las filas de relleno que la API nunca debe publicar, y las pruebas
-- comprueban que no aparecen. Las demás son igual de inventadas, y lo dicen en su nombre o en fuente_origen.

INSERT INTO dim_region_natural (nombre_region)
VALUES ('Andina'), ('Caribe'), ('Pacífico'), ('Orinoquía'), ('Amazonía') ON CONFLICT DO NOTHING;

INSERT INTO dim_municipio (id_municipio, nombre_municipio, id_departamento, nombre_departamento, id_region, latitud_centroide, longitud_centroide)
SELECT v.id, v.nombre, LEFT(v.id, 2), v.depto, r.id_region, v.lat, v.lon
FROM (VALUES
    ('73268', 'ESPINAL', 'TOLIMA',    4.15, -74.88),
    ('73671', 'SALDAÑA', 'TOLIMA',    3.93, -75.02),
    ('73275', 'FLANDES', 'TOLIMA',    4.28, -74.82),
    ('73001', 'IBAGUÉ',  'TOLIMA',    4.43, -75.20),
    ('63001', 'ARMENIA', 'QUINDÍO',   4.53, -75.69),
    ('05059', 'ARMENIA', 'ANTIOQUIA', 6.16, -75.79),      -- mismo nombre y código con cero inicial
    ('76001', 'SANTIAGO DE CALI',    'VALLE DEL CAUCA', 3.45, -76.53),   -- nombres que se confunden: Cali y Calima,
    ('76126', 'CALIMA',              'VALLE DEL CAUCA', 3.93, -76.48),   -- Buga y Bugalagrande
    ('76111', 'GUADALAJARA DE BUGA', 'VALLE DEL CAUCA', 3.90, -76.30),
    ('76113', 'BUGALAGRANDE',        'VALLE DEL CAUCA', 4.21, -76.16)
) AS v(id, nombre, depto, lat, lon)
JOIN dim_region_natural r ON r.nombre_region = 'Andina';

INSERT INTO dim_cultivo (nombre_cultivo, nombre_normalizado, tipo_ciclo) VALUES
    ('Maíz', 'maiz', 'transitorio'), ('Arroz', 'arroz', 'transitorio'), ('Papa', 'papa', 'transitorio'),
    ('Papaya', 'papaya', 'permanente'), ('Café', 'cafe', 'permanente');

INSERT INTO dim_tiempo (fecha, anio, mes, trimestre, semestre, nombre_mes, es_cierre_anual)
SELECT f, EXTRACT(YEAR FROM f), EXTRACT(MONTH FROM f), EXTRACT(QUARTER FROM f), CASE WHEN EXTRACT(MONTH FROM f) <= 6 THEN 'A' ELSE 'B' END,
       (ARRAY['Enero','Febrero','Marzo','Abril','Mayo','Junio','Julio','Agosto','Septiembre','Octubre','Noviembre','Diciembre'])[EXTRACT(MONTH FROM f)::int],
       EXTRACT(MONTH FROM f) = 12
FROM generate_series(DATE '2019-01-01', DATE '2026-12-01', INTERVAL '1 month') AS f;

-- Producción de 2019 a 2025: rendimiento = base + desvío del año. En 2023 el arroz de Saldaña no tuvo cosecha.
INSERT INTO fact_produccion_agricola (id_municipio, id_cultivo, id_tiempo, area_sembrada_ha, area_cosechada_ha, produccion_total_ton, rendimiento_t_ha, fuente_origen)
SELECT s.muni, c.id_cultivo, t.id_tiempo, 1100, h.ha, h.ha * (s.base + d.desvio), CASE WHEN h.ha > 0 THEN s.base + d.desvio END, 'SINTÉTICO'
FROM (VALUES ('73268', 'maiz', 5.0), ('73671', 'maiz', 4.0), ('73275', 'maiz', 5.0), ('63001', 'maiz', 3.0), ('05059', 'maiz', 2.0),
             ('73268', 'arroz', 7.0), ('73671', 'arroz', 7.5), ('63001', 'cafe', 1.0), ('05059', 'cafe', 1.2),
             ('63001', 'papa', 20.0), ('73268', 'papaya', 30.0)) AS s(muni, cultivo, base)
JOIN dim_cultivo c ON c.nombre_normalizado = s.cultivo
CROSS JOIN (VALUES (2019, 0.0), (2020, 0.1), (2021, 0.2), (2022, 0.1), (2023, 0.0), (2024, 0.3), (2025, 0.5)) AS d(anio, desvio)
JOIN dim_tiempo t ON t.anio = d.anio AND t.es_cierre_anual
CROSS JOIN LATERAL (SELECT CASE WHEN s.muni = '73671' AND s.cultivo = 'arroz' AND d.anio = 2023 THEN 0 ELSE 1000 END AS ha) h;

INSERT INTO model_version (nombre_modelo, fecha_entrenamiento, activo, fecha_corte, fuentes, commit_codigo, ejecucion, metricas_json)
VALUES ('xgboost_pronostico', '2026-12-01T00:00:00Z', TRUE, '2026-08-28',
    '[{"nombre": "Datos sintéticos de prueba", "fecha_disponible": "2026-08-28", "referencia": "load/semilla_prueba.sql"}]',
    NULL, 'semilla_prueba',
    '{"tipo": "SINTÉTICO", "validacion": "sintética, años [2022, 2023, 2024, 2025]", "anios_datos": [2019, 2025], "anios_pronostico": [2026, 2027, 2028],
      "alpha": 0.5, "cobertura_rango_90": 0.9,
      "modelo": {"n": 20, "mae": 0.5, "rmse": 0.7, "r2": 0.9, "error_relativo_mediano": 0.05},
      "referencias": {"anio_anterior": {"n": 20, "mae": 0.6, "rmse": 0.9, "r2": 0.85, "error_relativo_mediano": 0.06},
                      "modelo_mismas_filas": {"n": 20, "mae": 0.5, "rmse": 0.7, "r2": 0.9, "error_relativo_mediano": 0.05},
                      "promedio_historico": {"n": 20, "mae": 0.8, "rmse": 1.1, "r2": 0.8, "error_relativo_mediano": 0.09}},
      "importancia": [{"feature": "y_lag1", "peso": 0.5}, {"feature": "y_hist_mean", "peso": 0.3}, {"feature": "oni", "peso": 0.1}]}');

-- La referencia es el último rendimiento observado; Ibagué no tiene historia y queda sin ella.
INSERT INTO pred_pronostico (id_version, id_municipio, id_cultivo, anio, tipo, escenario, rendimiento_predicho, limite_inferior, limite_superior, shap_top, referencia_t_ha, referencia_anio)
SELECT v.id_version, s.muni, c.id_cultivo, a.anio, 'pronostico', e.escenario, s.yhat + e.ajuste, s.low + e.ajuste, s.high + e.ajuste,
       '[{"feature": "y_lag1", "shap": 0.2}, {"feature": "y_hist_mean", "shap": -0.1}]', ref.valor, ref.anio
FROM model_version v
CROSS JOIN (VALUES ('73268', 'maiz', 5.2, 4.2, 6.2), ('73671', 'maiz', 3.1, 2.1, 4.1), ('73001', 'maiz', 2.5, 1.5, 3.5),
                   ('63001', 'maiz', 3.2, 2.2, 4.2), ('05059', 'maiz', 2.2, 1.2, 3.2),
                   ('73268', 'arroz', 7.2, 6.2, 8.2), ('73671', 'arroz', 7.6, 6.6, 8.6), ('63001', 'cafe', 1.1, 0.8, 1.4),
                   ('63001', 'papa', 21.0, 18.0, 24.0), ('73268', 'papaya', 31.0, 25.0, 37.0)) AS s(muni, cultivo, yhat, low, high)
JOIN dim_cultivo c ON c.nombre_normalizado = s.cultivo
LEFT JOIN LATERAL (
    SELECT f.rendimiento_t_ha AS valor, t.anio FROM fact_produccion_agricola f JOIN dim_tiempo t USING (id_tiempo)
    WHERE f.id_municipio = s.muni AND f.id_cultivo = c.id_cultivo AND f.rendimiento_t_ha IS NOT NULL
    ORDER BY t.anio DESC LIMIT 1) ref ON TRUE
CROSS JOIN generate_series(2026, 2028) AS a(anio)
CROSS JOIN (VALUES ('Neutral', 0.0), ('El Niño', -0.1), ('La Niña', 0.1)) AS e(escenario, ajuste);

-- Validación: el valor real cae dentro del rango salvo en 2025.
INSERT INTO pred_pronostico (id_version, id_municipio, id_cultivo, anio, tipo, escenario, rendimiento_predicho, limite_inferior, limite_superior, rendimiento_real)
SELECT v.id_version, f.id_municipio, f.id_cultivo, t.anio, 'backtest', 'Real', f.rendimiento_t_ha - 0.2,
       f.rendimiento_t_ha - 1, f.rendimiento_t_ha + CASE WHEN t.anio = 2025 THEN -0.1 ELSE 1 END, f.rendimiento_t_ha
FROM model_version v CROSS JOIN fact_produccion_agricola f JOIN dim_tiempo t USING (id_tiempo)
WHERE t.anio >= 2022 AND f.rendimiento_t_ha IS NOT NULL;

-- Noviembre, La Niña, es de relleno.
INSERT INTO fact_alerta_enso (id_tiempo, id_region, fase_enso, indice_oni, fuente_origen, es_sintetico)
SELECT t.id_tiempo, r.id_region, CASE WHEN t.mes = 11 THEN 'La Niña' WHEN t.mes >= 7 THEN 'El Niño' ELSE 'Neutro' END, t.mes * 0.1 - 0.2,
       'SINTÉTICO', t.mes = 11
FROM dim_tiempo t CROSS JOIN dim_region_natural r WHERE t.anio = 2026 AND t.mes <= 11;

INSERT INTO fact_aptitud_suelo (id_municipio, id_cultivo, clase_aptitud)
SELECT s.muni, c.id_cultivo, s.clase
FROM (VALUES ('73268', 'maiz', 'alta'), ('73671', 'arroz', 'alta'), ('73268', 'papa', 'no_apta')) AS s(muni, cultivo, clase)
JOIN dim_cultivo c ON c.nombre_normalizado = s.cultivo;

INSERT INTO dim_estacion_ideam (id_estacion, nombre_estacion, id_municipio, latitud, longitud) VALUES
    ('SINT-01', 'Estación sintética 1', '73268', 4.15, -74.88), ('SINT-02', 'Estación sintética 2', '73268', 4.16, -74.89);
INSERT INTO fact_clima_mensual (id_estacion, id_municipio, id_tiempo, precipitacion_mm)
SELECT e.id, '73268', t.id_tiempo, t.mes * 10 + e.mas
FROM dim_tiempo t CROSS JOIN (VALUES ('SINT-01', 0), ('SINT-02', 20)) AS e(id, mas) WHERE t.anio = 2026 AND t.mes <= 11;

INSERT INTO fact_precios_insumos (id_tiempo, tipo_insumo, nombre_insumo, precio_cop_unidad, unidad_medida, fuente_origen, es_sintetico)
SELECT t.id_tiempo, i.tipo, i.nombre, i.base + (t.anio - 2025) * 12 + t.mes, 'índice', 'SINTÉTICO', i.nombre = 'relleno'
FROM dim_tiempo t CROSS JOIN (VALUES ('fertilizante', 'urea_46', 100), ('fertilizante', 'dap_18_46', 120), ('agroquimico', 'glifosato', 80), ('agroquimico', 'relleno', 999)) AS i(tipo, nombre, base)
WHERE t.anio IN (2025, 2026) AND t.fecha <= DATE '2026-10-01';

INSERT INTO dim_central_abastos (nombre_central, ciudad, id_municipio) VALUES ('Central sintética', 'IBAGUÉ', '73001');
INSERT INTO fact_precios_mayoristas (id_central, id_cultivo, id_tiempo, precio_min_cop_kg, precio_max_cop_kg, precio_promedio_cop_kg)
SELECT a.id_central, c.id_cultivo, t.id_tiempo, 900, 1100, 1000 + c.id_cultivo
FROM dim_central_abastos a CROSS JOIN dim_cultivo c JOIN dim_tiempo t ON t.fecha = DATE '2026-11-01'
WHERE c.nombre_normalizado IN ('maiz', 'papa');

INSERT INTO fuente_dato (id_fuente, nombre, entidad, referencia, tabla, nivel, periodo, unidad, fecha_disponible, fecha_descarga, filas_origen, es_sintetico, calidad)
VALUES ('uejq-wxrr', 'Datos sintéticos de prueba', 'Equipo del proyecto', 'load/semilla_prueba.sql', 'fact_produccion_agricola', 'municipio', '2019-2025', 't/ha',
        '2026-08-28', '2026-12-01', 77, FALSE, '{"completitud_pct": {"produccion_total_ton": 100, "rendimiento_t_ha": 98.7}, "duplicados": 0}'),
       ('relleno', 'Clima de relleno', 'Equipo del proyecto', 'load/semilla_prueba.sql', 'fact_clima_mensual', 'estación', '2026', 'mm',
        NULL, '2026-12-01', 22, TRUE, '{"completitud_pct": {"precipitacion_mm": 100}, "duplicados": 0}');
