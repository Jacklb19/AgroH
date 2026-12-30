"""
Lluvia mensual medida por las estaciones automáticas del IDEAM (https://www.datos.gov.co/d/s54a-sgyg).

La fuente trae una fila por lectura: cada minuto, cada diez o cada hora según la estación. En algunos meses repite
todas las filas (noviembre de 2024 a enero de 2025, por ejemplo) y sumarlas tal cual duplica la lluvia. El servidor deja
una lectura por instante y suma por estación, en bloques de diez días para que responda a tiempo. Cada mes completo se
guarda en disco y no se vuelve a pedir.
"""
import logging
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

from config.settings import DATA_RAW, SOCRATA_TOKEN, SOURCES
from utils.descarga import ErrorDescarga, bajar_json

logger = logging.getLogger(__name__)

CARPETA = DATA_RAW / "lluvia_ideam"
DESCARGAS = 4
CONSULTA = (
    "SELECT codigoestacion, fechaobservacion, avg(valorobservado) AS v "
    "WHERE fechaobservacion >= '{desde}' AND fechaobservacion < '{hasta}' GROUP BY codigoestacion, fechaobservacion "
    "|> SELECT codigoestacion AS id_estacion, sum(v) AS precipitacion_mm, count(*) AS lecturas, "
    "count(distinct date_trunc_ymd(fechaobservacion)) AS dias, max(v) AS lectura_maxima "
    "GROUP BY codigoestacion LIMIT 50000"
)


def _bloque(desde: pd.Timestamp, hasta: pd.Timestamp) -> pd.DataFrame:
    cabeceras = {"X-App-Token": SOCRATA_TOKEN} if SOCRATA_TOKEN else {}
    filas = bajar_json(SOURCES["precipitacion_ideam"], headers=cabeceras, espera=(20, 300), params={
        "$query": CONSULTA.format(desde=f"{desde:%Y-%m-%d}T00:00:00", hasta=f"{hasta:%Y-%m-%d}T00:00:00")})
    return pd.DataFrame(filas, columns=["id_estacion", "precipitacion_mm", "lecturas", "dias", "lectura_maxima"])


def _mes(periodo: pd.Period) -> pd.DataFrame | None:
    ruta = CARPETA / f"{periodo}.parquet"
    if ruta.exists():
        return pd.read_parquet(ruta)
    inicio, fin = periodo.start_time, (periodo + 1).start_time
    cortes = [inicio, inicio + pd.Timedelta(days=10), inicio + pd.Timedelta(days=20), fin]
    try:
        partes = [_bloque(a, b) for a, b in zip(cortes, cortes[1:])]
    except ErrorDescarga as exc:      # un mes a medias no se guarda: daría una lluvia menor que la real
        logger.warning("Lluvia IDEAM %s: no se pudo descargar completa (%s)", periodo, exc)
        return None
    df = pd.concat(partes, ignore_index=True)
    numericas = df.columns.drop("id_estacion")
    df[numericas] = df[numericas].apply(pd.to_numeric)
    df = df.groupby("id_estacion", as_index=False).agg({
        "precipitacion_mm": "sum", "lecturas": "sum", "dias": "sum", "lectura_maxima": "max"})
    df = df.assign(anio=periodo.year, mes=periodo.month)
    df.to_parquet(ruta)
    logger.info("Lluvia IDEAM %s: %s estaciones", periodo, len(df))
    return df


def extract_lluvia_estaciones(desde: str, hasta: str) -> pd.DataFrame:
    """
    De `desde` a `hasta` ("AAAA-MM", ambos incluidos): id_estacion, anio, mes, precipitacion_mm, lecturas, dias (con
    alguna lectura) y lectura_maxima. Los meses que no se pudieron bajar completos no aparecen.
    """
    CARPETA.mkdir(parents=True, exist_ok=True)
    periodos = pd.period_range(desde, hasta, freq="M")[::-1]      # primero lo más reciente
    with ThreadPoolExecutor(DESCARGAS) as grupo:
        meses = list(grupo.map(_mes, periodos))
    faltan = [str(p) for p, m in zip(periodos, meses) if m is None]
    if len(faltan) == len(periodos):
        raise ErrorDescarga("No se pudo descargar ningún mes de lluvia del IDEAM.")
    if faltan:
        logger.warning("Lluvia IDEAM: faltan %s meses: %s", len(faltan), ", ".join(faltan))
    return pd.concat([m for m in meses if m is not None], ignore_index=True)
