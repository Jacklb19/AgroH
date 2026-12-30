import { divipola, parametros, ruta } from "@/lib/api";
import { consultar } from "@/lib/db";
import { ErrorEntrada } from "@/lib/errores";
import { titulo } from "@/lib/modelo";

export const dynamic = "force-dynamic";

const OPENMETEO_URL = "https://api.open-meteo.com/v1/forecast";

/* Clima de hoy y pronóstico a tres días en el centro del municipio (?id=<DIVIPOLA>). Open-Meteo se consulta como
   mucho cada 15 minutos por municipio. */
export const GET = ruta("clima", async (request) => {
  const id = divipola(parametros(request).get("id"), "id");
  const [m] = await consultar(`
    SELECT nombre_municipio, nombre_departamento, latitud_centroide AS lat, longitud_centroide AS lon
    FROM dim_municipio
    WHERE id_municipio = $1 AND latitud_centroide IS NOT NULL AND longitud_centroide IS NOT NULL
  `, [id]);
  if (!m) throw new ErrorEntrada("No hay coordenadas para ese municipio.", 404);

  const consulta = new URLSearchParams({
    latitude: m.lat, longitude: m.lon, timezone: "America/Bogota", forecast_days: "3",
    current: "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,is_day",
    daily: "temperature_2m_max,temperature_2m_min,precipitation_sum,sunshine_duration",
  });
  let clima;
  try {
    const res = await fetch(`${OPENMETEO_URL}?${consulta}`, { next: { revalidate: 900 }, signal: AbortSignal.timeout(8000) });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    clima = await res.json();
  } catch {
    throw new ErrorEntrada("El servicio del clima no respondió. Intenta de nuevo en unos minutos.", 502);
  }

  const dia = (campo, i) => clima.daily?.[campo]?.[i] ?? null;
  return {
    municipio: titulo(m.nombre_municipio),
    departamento: titulo(m.nombre_departamento),
    coords: { lat: m.lat, lon: m.lon },
    actual: clima.current && {
      temperatura_c:    clima.current.temperature_2m,
      humedad_pct:      clima.current.relative_humidity_2m,
      precipitacion_mm: clima.current.precipitation,
      viento_kmh:       clima.current.wind_speed_10m,
      es_de_dia:        clima.current.is_day === 1,
      timestamp:        clima.current.time,
    },
    pronostico_3d: (clima.daily?.time || []).map((fecha, i) => ({
      fecha,
      temp_max_c: dia("temperature_2m_max", i),
      temp_min_c: dia("temperature_2m_min", i),
      lluvia_mm:  dia("precipitation_sum", i),
      sol_horas:  dia("sunshine_duration", i) === null ? null : +(dia("sunshine_duration", i) / 3600).toFixed(1),
    })),
    fuente: "Open-Meteo Forecast API",
  };
});
