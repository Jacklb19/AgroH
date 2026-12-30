"""Precios mayoristas del SIPSA por mes, producto y mercado, y su relación con los cultivos de la EVA."""
import re
from datetime import date

import pandas as pd

from clean.clean_municipios import Municipios
from utils.texto import clave

LLAVE = ["producto", "mercado", "anio", "mes"]
PRECIOS = ["precio_min", "precio_max", "precio_promedio"]

# Primera palabra (o palabras) del producto del SIPSA → cultivo de la EVA. Gana el prefijo más largo.
CULTIVO_POR_PREFIJO = {
    "ACELGA": "Acelga", "AGUACATE": "Aguacate", "AGUACATES": "Aguacate", "AHUYAMA": "Ahuyama", "AHUYAMIN": "Ahuyama",
    "AJI": "Ají", "AJO": "Ajo", "APIO": "Apio", "ARANDANO": "Arándano", "ARRACACHA": "Arracacha", "ARROZ": "Arroz",
    "ARVEJA": "Arveja", "BADEA": "Badea", "BANANO": "Banano", "BERENJENA": "Berenjena", "BOROJO": "Borojó",
    "BREVA": "Brevo", "BROCOLI": "Brócoli", "CALABACIN": "Calabacín, calabaza", "CALABAZA": "Calabacín, calabaza",
    "CEBOLLA CABEZONA": "Cebolla de bulbo", "CEBOLLA JUNCA": "Cebolla de rama", "CHOCOLO": "Maíz",
    "CILANTRO": "Cilantro", "CIRUELA": "Ciruela", "COCO": "Coco", "COLES": "Col", "COLIFLOR": "Coliflor",
    "CURUBA": "Curuba", "DURAZNO": "Durazno o albaricoque", "ESPINACA": "Espinaca", "FEIJOA": "Feijoa",
    "FRESA": "Fresa", "FRIJOL": "Frijol", "GARBANZO": "Garbanzo", "GRANADILLA": "Granadilla",
    "GUANABANA": "Guanábana", "GUAYABA": "Guayaba", "GUAYABAS": "Guayaba", "GULUPA": "Gulupa o cholupa",
    "HABA": "Haba", "HABICHUELA": "Habichuela", "HIGO": "Higo", "JENGIBRE": "Jengibre", "LECHUGA": "Lechuga",
    "LECHUGAS": "Lechuga", "LIMON": "Limón", "LULO": "Lulo", "MAIZ": "Maíz", "MANDARINA": "Mandarina",
    "MANDARINAS": "Mandarina", "MANGO": "Mango", "MANGOS": "Mango", "MANZANA NACIONAL": "Manzana",
    "MARACUYA": "Maracuyá", "MELON": "Melón", "MORA": "Mora", "NARANJA": "Naranja", "NARANJAS": "Naranja",
    "PAPA": "Papa", "PAPAS": "Papa", "PAPAYA": "Papaya", "PAPAYAS": "Papaya", "PATILLA": "Patilla",
    "PEPINO COHOMBRO": "Pepino Cohombro", "PEPINO DE RELLENAR": "Pepino Guiso", "PERA NACIONAL": "Pera",
    "PEREJIL": "Perejil", "PIMENTON": "Pimentón", "PINA": "Piña", "PINAS": "Piña", "PITAHAYA": "Pitahaya",
    "PLATANO": "Plátano", "PLATANOS": "Plátano", "RABANO": "Rábano", "REMOLACHA": "Remolacha",
    "REPOLLO": "Repollo", "TANGELO": "Tangelo", "TOMATE": "Tomate", "TOMATES": "Tomate",
    "TOMATE DE ARBOL": "Tomate de árbol", "UCHUVA": "Uchuva", "ULLUCO": "Ulluco", "UVA": "Uva", "YUCA": "Yuca",
    "ZANAHORIA": "Zanahoria", "ZAPOTE": "Zapote", "NAME": "Ñame",
}
# Ni lo importado ni lo procesado refleja el precio de una cosecha del país.
AJENO = re.compile(r"\b(IMPORTAD[AO]|ENLATAD[AO]|ECUATORIAN[AO]|PERUAN[AO])\b")

# Mercados cuya ciudad tiene homónimos y no traen el departamento, o usan un nombre corto.
MERCADO_AMBIGUO = {"GRANADA": "50313", "SAN MARTIN": "50689", "SAN VICENTE": "05674", "VILLANUEVA": "85440"}
CIUDAD = re.compile(r"^(?P<ciudad>Bogotá, D\.C\.|[^,(]+?)\s*(?:\((?P<depto>[^)]+)\))?(?:,.*)?$")


def nombre_producto(original: str) -> str:
    """Sin el asterisco con que el DANE marca los productos agrupados."""
    return " ".join(original.replace("*", " ").split())


def cultivo_de(producto: str) -> str | None:
    """Cultivo de la EVA al que corresponde un producto del SIPSA, o None si no es una cosecha del país."""
    palabras = clave(nombre_producto(producto)).replace(",", " ").split()
    if AJENO.search(" ".join(palabras)):
        return None
    return next((CULTIVO_POR_PREFIJO[p] for n in range(3, 0, -1) if (p := " ".join(palabras[:n])) in CULTIVO_POR_PREFIJO), None)


def municipio_de(mercado: str, municipios: Municipios) -> str:
    ciudad, departamento = CIUDAD.match(mercado).group("ciudad", "depto")
    codigo = municipios.buscar(ciudad, departamento) or MERCADO_AMBIGUO.get(clave(ciudad))
    if codigo is None:
        raise ValueError(f"No se reconoce el municipio del mercado «{mercado}». Agrégalo a MERCADO_AMBIGUO.")
    return codigo


def normalizar_sipsa(*tablas: pd.DataFrame, antes_de: date) -> list[pd.DataFrame]:
    """
    Deja las consultas del SIPSA con año, mes y un solo nombre por producto ("Limón Común" y "Limón común" son el
    mismo). Solo meses completos: los anteriores a `antes_de`.
    """
    tablas = [t[t["fecha"] < pd.Timestamp(antes_de)] for t in tablas]
    originales = pd.unique(pd.concat([t["producto"] for t in tablas]))
    por_clave = {clave(nombre_producto(p)): nombre_producto(p) for p in originales}
    nombres = {p: por_clave[clave(nombre_producto(p))] for p in originales}
    return [t.assign(producto=t["producto"].map(nombres), anio=t["fecha"].dt.year, mes=t["fecha"].dt.month) for t in tablas]


def _con_cultivo(df: pd.DataFrame) -> pd.DataFrame:
    """Solo lo que corresponde a un cultivo de la EVA."""
    df = df.assign(cultivo=df["producto"].map({p: cultivo_de(p) for p in df["producto"].unique()}))
    return df.dropna(subset=["cultivo"])


def unir_precios(diarios: pd.DataFrame, mensuales: pd.DataFrame) -> pd.DataFrame:
    """
    Una fila por producto, mercado y mes: mínimo, máximo y promedio.

    Los productos de la consulta diaria se promedian aquí, con el mismo resultado que publica la mensual. El resto sale
    de la mensual; donde esta trae varias cifras distintas para el mismo mes (diciembre de 2024) no hay cómo saber
    cuál es la buena y se omite.
    """
    d = diarios.groupby(LLAVE, as_index=False).agg(
        precio_min=("precio_min", "min"), precio_max=("precio_max", "max"), precio_promedio=("precio_promedio", "mean"))
    m = mensuales.drop_duplicates([*LLAVE, *PRECIOS]).drop_duplicates(LLAVE, keep=False)
    df = pd.concat([d, m], ignore_index=True).drop_duplicates(LLAVE, keep="first")
    return _con_cultivo(df)[[*LLAVE, "cultivo", *PRECIOS]].reset_index(drop=True)


def resumir_abastecimiento(df: pd.DataFrame) -> pd.DataFrame:
    """Toneladas por producto, mercado y mes."""
    return _con_cultivo(df).groupby([*LLAVE, "cultivo"], as_index=False)["toneladas"].sum()


def catalogo_mercados(nombres, municipios: Municipios) -> pd.DataFrame:
    """Nombre, ciudad y municipio de cada mercado."""
    unicos = sorted(set(nombres))
    return pd.DataFrame({
        "nombre_central": unicos,
        "ciudad": [CIUDAD.match(n)["ciudad"] for n in unicos],
        "id_municipio": [municipio_de(n, municipios) for n in unicos],
    })
