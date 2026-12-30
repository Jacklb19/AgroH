import { CACHE_5_MIN, ruta } from "@/lib/api";
import { consultar } from "@/lib/db";
import { fuentesCargadas } from "@/lib/fuentes";

export const dynamic = "force-dynamic";

/* Fuentes que usa la plataforma y la tabla donde queda cada una. */
const FUENTES = [
  { id: "uejq-wxrr", titulo: "Evaluaciones Agropecuarias Municipales (EVA)", entidad: "MinAgricultura · UPRA", uri: "https://www.datos.gov.co/d/uejq-wxrr", tabla: "fact_produccion_agricola", estrategico: true },
  { id: "gwbi-fnzs", titulo: "Índice de precios de insumos agrícolas (IPIA)", entidad: "UPRA", uri: "https://www.datos.gov.co/d/gwbi-fnzs", tabla: "fact_precios_insumos", estrategico: true },
  { id: "s54a-sgyg", titulo: "Precipitación de estaciones", entidad: "IDEAM", uri: "https://www.datos.gov.co/d/s54a-sgyg", tabla: "fact_clima_mensual", estrategico: true },
  { id: "hp9r-jxuu", titulo: "Catálogo nacional de estaciones", entidad: "IDEAM", uri: "https://www.datos.gov.co/d/hp9r-jxuu", tabla: "dim_estacion_ideam", estrategico: true },
  { id: "SIPRA", titulo: "Aptitud del suelo agrícola", entidad: "UPRA", uri: "https://sipra.upra.gov.co", tabla: "fact_aptitud_suelo", estrategico: true },
  { id: "SIPSA", titulo: "Precios mayoristas (SIPSA)", entidad: "DANE", uri: "https://www.dane.gov.co/index.php/estadisticas-por-tema/agropecuario/sistema-de-informacion-de-precios-sipsa", tabla: "fact_precios_mayoristas", estrategico: true },
  { id: "ONI", titulo: "Índice ONI (El Niño / La Niña)", entidad: "NOAA", uri: "https://www.cpc.ncep.noaa.gov/data/indices/oni.ascii.txt", tabla: "fact_alerta_enso", estrategico: false },
  { id: "gdxc-w37w", titulo: "DIVIPOLA: códigos de municipios", entidad: "DANE", uri: "https://www.datos.gov.co/d/gdxc-w37w", tabla: "dim_municipio", estrategico: false },
];

const TABLAS = [...new Set(FUENTES.map((f) => f.tabla))];
const CONTEOS = `SELECT ${TABLAS.map((t) => `(SELECT COUNT(*) FROM ${t})::int AS ${t}`).join(", ")}`;

/* Catálogo de fuentes con los registros cargados y, cuando el ETL la guardó, la fecha de la última carga. */
export const GET = ruta("catalogo", async () => {
  const [[filas], cargadas] = await Promise.all([consultar(CONTEOS), fuentesCargadas()]);
  const carga = new Map(cargadas.map((f) => [f.id_fuente, f]));
  return FUENTES.map((f) => {
    const c = carga.get(f.id);
    return {
      ...f,
      filas: filas[f.tabla],
      periodo: c?.periodo ?? null,
      licencia: c?.licencia ?? null,
      fecha_disponible: c?.fecha_disponible ?? null,
      fecha_descarga: c?.fecha_descarga ?? null,
    };
  });
}, { cache: CACHE_5_MIN });
