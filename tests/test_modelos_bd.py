"""Las consultas de los modelos y del reporte de calidad funcionan contra el esquema versionado."""
import pandas as pd
import pytest
from sqlalchemy import text

from tests.test_migraciones import DATOS, crudo, sql

pytestmark = pytest.mark.db


@pytest.fixture
def con_datos(bd):
    crudo(bd, DATOS)
    crudo(bd, "UPDATE dim_tiempo SET es_cierre_anual = TRUE; UPDATE fact_produccion_agricola SET area_sembrada_ha = 120")
    return bd


def test_consultas_de_los_modelos(con_datos):
    from models import build_features, train_alerta_climatica, train_pronostico
    from validate.quality_report import CHECKS

    for consulta in [build_features._QUERY, train_alerta_climatica.CLIMA_MENSUAL_SQL, train_alerta_climatica.RENDIMIENTO_SQL]:
        assert not pd.read_sql(consulta, con_datos).empty
    assert len(train_pronostico.cargar_datos(con_datos)["prod"]) == 3
    with con_datos.connect() as conn:
        for check in CHECKS:
            conn.execute(text(check["sql"])).scalar()


def test_el_oni_se_carga_con_su_nombre(con_datos):
    from load.load_facts import load_fact_alerta_enso

    load_fact_alerta_enso(con_datos, pd.DataFrame({
        "anio": [2024], "mes": [12], "fase_enso": ["La Niña"], "indice_oni": [-0.6],
        "fuente_origen": ["NOAA ONI"], "es_sintetico": [False]}))
    assert sql(con_datos, "SELECT fase_enso, indice_oni, es_sintetico FROM fact_alerta_enso") == [("La Niña", -0.6, False)]


def test_el_pronostico_se_guarda_y_reemplaza_la_version_activa(con_datos):
    from models.train_pronostico import guardar

    base = {"id_municipio": ["73268"], "id_cultivo": [1], "yhat": [4.8], "lim_inf": [3.0], "lim_sup": [7.0]}
    backtest = pd.DataFrame({**base, "anio": [2024], "rendimiento": [4.68]})
    pronostico = pd.DataFrame({**base, "anio": [2025], "escenario": ["Neutral"], "shap_top": [[{"factor": "y_lag1"}]]})
    primera = guardar(con_datos, {"mae": 1.0}, backtest, pronostico)
    segunda = guardar(con_datos, {"mae": 0.9}, backtest, pronostico)
    assert sql(con_datos, "SELECT id_version FROM model_version WHERE activo") == [(segunda,)]
    assert segunda != primera
    assert sql(con_datos, "SELECT anio, tipo, rendimiento_real FROM v_predicciones_modelo ORDER BY anio") \
        == [(2024, "backtest", 4.68), (2025, "pronostico", None)]


def test_las_alertas_usan_etiquetas_reales_y_no_el_indice(con_datos):
    """La versión anterior leía el ONI como si fuera SPI y llamaba "exceso de lluvias" a El Niño."""
    from models import train_alerta_climatica as alerta

    assert not hasattr(alerta, "_clasificar_tipo_evento")
    areas = pd.DataFrame({"area_cosechada_ha": [40, 70, 100], "area_sembrada_ha": [100, 100, 100]})
    assert list(alerta._etiquetar_por_ratio_perdida(areas)) == ["ALTO", "MEDIO", "BAJO"]
