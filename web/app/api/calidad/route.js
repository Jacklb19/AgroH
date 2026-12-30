import { CACHE_5_MIN, redondear, ruta } from "@/lib/api";
import { fuentesCargadas } from "@/lib/fuentes";

export const dynamic = "force-dynamic";

/* Calidad de la última extracción de cada fuente, tal como la guardó el ETL. */
export const GET = ruta("calidad", async () => {
  const fuentes = (await fuentesCargadas()).filter((f) => f.calidad);
  return {
    ...(fuentes.length === 0 && { mensaje: "Aún no hay reportes de calidad. Ejecuta el pipeline de extracción." }),
    reportes: fuentes.map((f) => {
      const completitud = Object.entries(f.calidad.completitud_pct || {}).map(([col, v]) => ({ col, completitud: Number(v) }));
      return {
        fuente:            f.id_fuente,
        uri:               f.referencia,
        filas:             f.filas_origen,
        columnas:          completitud.length,
        completitud_media: redondear(completitud.reduce((suma, c) => suma + c.completitud, 0) / completitud.length, 1),
        duplicados:        f.calidad.duplicados ?? null,
        extraido_at:       f.fecha_descarga,
        columnas_bajas:    completitud.filter((c) => c.completitud < 80),
      };
    }),
  };
}, { cache: CACHE_5_MIN });
