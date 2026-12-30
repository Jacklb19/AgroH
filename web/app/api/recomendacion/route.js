import { consultar } from "@/lib/db";
import { divipola, entero, leerJson, ruta } from "@/lib/api";
import { ErrorEntrada } from "@/lib/errores";

/* Orientaciones para el municipio y el cultivo: aptitud del suelo (UPRA), fase de El Niño / La Niña (NOAA) y un
   calendario de siembra de referencia para los transitorios más comunes. */

const CALENDARIO = {
  "Arroz":    { A: ["marzo", "abril"],     B: ["agosto", "septiembre"] },
  "Maíz":     { A: ["marzo", "abril"],     B: ["septiembre", "octubre"] },
  "Frijol":   { A: ["marzo", "abril"],     B: ["septiembre", "octubre"] },
  "Papa":     { A: ["marzo", "abril"],     B: ["septiembre", "octubre"] },
  "Arveja":   { A: ["marzo", "abril"],     B: ["septiembre", "octubre"] },
  "Sorgo":    { A: ["abril", "mayo"],      B: ["agosto", "septiembre"] },
  "Soya":     { A: ["abril", "mayo"],      B: ["agosto", "septiembre"] },
  "Algodón":  { A: ["febrero", "marzo"],   B: ["julio", "agosto"] },
  "Tomate":   { A: ["febrero", "marzo"],   B: ["agosto", "septiembre"] },
  "Yuca":     { A: ["marzo", "abril"],     B: ["septiembre", "octubre"] },
};

const APTITUD_TXT = {
  alta:     "El suelo tiene aptitud alta para este cultivo según la UPRA.",
  moderada: "El suelo tiene aptitud moderada: es viable con buen manejo de suelo y agua.",
  marginal: "El suelo tiene aptitud marginal: espera rendimientos menores o mayores costos de manejo.",
  no_apta:  "La UPRA clasifica el suelo como no apto para este cultivo en este municipio.",
};

const ENSO_TXT = {
  "El Niño": "Fase El Niño: suele traer menos lluvia en las regiones Andina y Caribe. Planea riego de apoyo y conserva la humedad del suelo.",
  "La Niña": "Fase La Niña: suele traer más lluvia. Revisa el drenaje y vigila enfermedades por exceso de humedad.",
  "Neutro":  "Fase neutral: sin señal fuerte de El Niño o La Niña. Sigue el pronóstico mensual del IDEAM.",
};

const SQL = `
  SELECT
    (SELECT json_build_object('nombre', nombre_cultivo, 'ciclo', tipo_ciclo) FROM dim_cultivo WHERE id_cultivo = $2) AS cultivo,
    (SELECT json_build_object('clase', clase_aptitud, 'alcance', alcance)
     FROM fact_aptitud_suelo WHERE id_municipio = $1 AND id_cultivo = $2 LIMIT 1) AS suelo,
    (SELECT json_build_object('fase', e.fase_enso, 'anio', t.anio, 'mes', LOWER(t.nombre_mes))
     FROM fact_alerta_enso e JOIN dim_tiempo t ON t.id_tiempo = e.id_tiempo
     WHERE NOT e.es_sintetico ORDER BY t.fecha DESC LIMIT 1) AS enso`;

function calendario(cultivo, semestre) {
  const nombre = cultivo.nombre.toLowerCase();
  if (cultivo.ciclo === "permanente") {
    return {
      titulo: "Cultivo permanente",
      detalle: `${cultivo.nombre} es un cultivo permanente: no se siembra cada semestre. Las decisiones clave son renovación, fertilización y cosecha.`,
    };
  }
  /* "Papa criolla" usa el calendario de la papa; "Papaya" no. */
  const meses = CALENDARIO[cultivo.nombre.split(/[^\p{L}]/u)[0]]?.[semestre];
  return {
    titulo: "Ventana típica de siembra",
    detalle: meses
      ? `En el semestre ${semestre}, la siembra de ${nombre} suele hacerse en ${meses.join(" y ")}.`
      : `No tenemos un calendario específico para ${nombre}. Consulta con un asistente técnico local.`,
  };
}

/* La UPRA a veces evalúa solo una variedad o un sistema: "Aguacate Hass", "Arroz secano mecanizado". */
const parcial = (alcance, nombre) => Boolean(alcance) && alcance.toLowerCase() !== nombre.toLowerCase();

export const POST = ruta("recomendacion", async (request) => {
  const cuerpo = await leerJson(request);
  const muni = divipola(cuerpo.id_municipio);
  const idCultivo = entero(cuerpo.id_cultivo, "id_cultivo");
  const semestre = cuerpo.semestre ?? "A";
  if (semestre !== "A" && semestre !== "B") throw new ErrorEntrada('semestre debe ser "A" o "B".');

  const [{ cultivo, suelo, enso }] = await consultar(SQL, [muni, idCultivo]);
  if (!cultivo) return { fromDB: true, sin_datos: true, recomendaciones: [] };
  const aptitud = suelo?.clase ?? null;

  return {
    fromDB: true,
    cultivo: cultivo.nombre,
    aptitud,
    enso: enso?.fase ?? null,
    recomendaciones: [
      { tipo: "calendario", ...calendario(cultivo, semestre), fuente: "Calendario agrícola típico (referencia general)" },
      {
        tipo: "suelo",
        alerta: aptitud === "no_apta" || aptitud === "marginal",
        titulo: "Aptitud del suelo",
        detalle: APTITUD_TXT[aptitud]
          ? `${APTITUD_TXT[aptitud]}${parcial(suelo.alcance, cultivo.nombre) ? ` El mapa evalúa: ${suelo.alcance}.` : ""}`
          : "No tenemos la clasificación de aptitud de la UPRA para este cultivo en este municipio.",
        fuente: "UPRA · SIPRA",
      },
      {
        tipo: "clima",
        alerta: Boolean(enso) && enso.fase !== "Neutro",
        titulo: enso ? `El Niño / La Niña en ${enso.mes} de ${enso.anio}` : "El Niño / La Niña",
        detalle: enso ? ENSO_TXT[enso.fase] || `Fase: ${enso.fase}.` : "Sin dato reciente de la fase.",
        fuente: "NOAA · índice ONI",
      },
    ],
  };
});
