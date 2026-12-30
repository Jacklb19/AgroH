"""
Busca huecos en la base: cuenta los nulos de cada columna de cada tabla y vista.

  python -m validate.auditar_nulos

Un nulo solo se acepta si está en ESPERADOS, con su razón y la condición que debe cumplir la fila. Cualquier otro hace
que el comando termine con código 1.
"""
import sys

import pandas as pd
from sqlalchemy import text

from load.db import get_engine

SIN_COSECHA = "ese año no hubo cosecha: no hay rendimiento que calcular"
POR_VENIR = "el año todavía no tiene dato oficial"

ESPERADOS = {       # (tabla o vista, columna): (razón, condición de la fila)
    ("fact_produccion_agricola", "rendimiento_t_ha"): (SIN_COSECHA, "area_cosechada_ha = 0"),
    ("pred_pronostico", "rendimiento_real"): (POR_VENIR, "tipo = 'pronostico'"),
    ("pred_pronostico", "shap_top"): ("los factores solo se guardan para los años por venir", "tipo = 'backtest'"),
    ("pred_pronostico", "referencia_t_ha"): ("la referencia solo se usa en los años por venir", "tipo = 'backtest'"),
    ("pred_pronostico", "referencia_anio"): ("la referencia solo se usa en los años por venir", "tipo = 'backtest'"),
    ("v_predicciones_modelo", "rendimiento_real"): (POR_VENIR, "tipo = 'pronostico'"),
    ("v_predicciones_modelo", "error_absoluto"): (POR_VENIR, "tipo = 'pronostico'"),
    **{(v, c): ("más de tres meses sin índice publicado", "fase_enso = 'Sin dato'")
       for v, c in [("v_enso_mensual", "indice_oni"), ("v_enso_mensual", "mes_indice"), ("v_monitor_climatico", "indice_oni"),
                    ("v_clima_municipal", "indice_oni"), ("v_clima_municipal", "mes_indice")]},
    ("model_version", "commit_codigo"): ("entrenado fuera de un repositorio de git", "TRUE"),
    ("model_version", "ejecucion"): ("entrenado en un equipo, no en una plataforma", "TRUE"),
}
# Conversaciones y control de migraciones: no son datos del proyecto.
FUERA = ("chat_", "schema_")


def _relaciones(conn) -> pd.DataFrame:
    return pd.read_sql(text("""
        SELECT c.table_name AS relacion, t.table_type = 'VIEW' AS es_vista, c.column_name AS columna
        FROM information_schema.columns c JOIN information_schema.tables t USING (table_schema, table_name)
        WHERE c.table_schema = 'public' ORDER BY es_vista, relacion, c.ordinal_position"""), conn)


def auditar(engine) -> pd.DataFrame:
    """Una fila por columna: relacion, columna, filas, nulos, inesperados y razon."""
    salida = []
    with engine.connect() as conn:
        for relacion, grupo in _relaciones(conn).groupby("relacion", sort=False):
            if relacion.startswith(FUERA):
                continue
            cuentas = ["COUNT(*)"]
            for columna in grupo["columna"]:
                _, condicion = ESPERADOS.get((relacion, columna), ("", "FALSE"))
                cuentas += [f'COUNT(*) FILTER (WHERE "{columna}" IS NULL)',
                            f'COUNT(*) FILTER (WHERE "{columna}" IS NULL AND ({condicion}) IS NOT TRUE)']
            filas, *resto = conn.execute(text(f"SELECT {', '.join(cuentas)} FROM {relacion}")).one()
            for i, columna in enumerate(grupo["columna"]):
                salida.append((relacion, columna, filas, resto[2 * i], resto[2 * i + 1],
                               ESPERADOS.get((relacion, columna), ("",))[0]))
    return pd.DataFrame(salida, columns=["relacion", "columna", "filas", "nulos", "inesperados", "razon"])


def main() -> int:
    df = auditar(get_engine())
    por_relacion = df.groupby("relacion", sort=False).agg(filas=("filas", "first"), nulos=("nulos", "sum"))
    for relacion, r in por_relacion.iterrows():
        estado = "vacía" if not r["filas"] else "completa" if not r["nulos"] else f"{r['nulos']:,} nulos"
        print(f"{relacion:32}{r['filas']:>10,} filas   {estado}".replace(",", "."))
    con_nulos = df[df["nulos"] > 0]
    if len(con_nulos):
        print("\nNulos aceptados:")
        for f in con_nulos[con_nulos["inesperados"] == 0].itertuples():
            print(f"  {f.relacion}.{f.columna}: {f.nulos:,} · {f.razon}".replace(",", "."))
    malos = df[df["inesperados"] > 0]
    if len(malos):
        print("\nNulos que no deberían estar:")
        for f in malos.itertuples():
            print(f"  {f.relacion}.{f.columna}: {f.inesperados:,} de {f.filas:,}".replace(",", "."))
        return 1
    print("\nNo hay nulos inesperados.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
