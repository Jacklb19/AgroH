import { decimal, leerJson, redondear, ruta } from "@/lib/api";
import { ErrorEntrada } from "@/lib/errores";

/* Ajuste orientativo sobre un pronóstico que ya tiene quien consulta (baseline). Usa reglas fijas de manejo, no el
   modelo ni datos del municipio: sirve para explorar, no como resultado. Sin un pronóstico de partida no responde
   nada, porque no hay de dónde partir. */
const POR_PUNTO_LLUVIA = 0.012;          // proporción de la base por cada 1 % de lluvia
const POR_GRADO        = -0.18;          // t/ha por cada °C
const POR_FASE = { "El Niño": -0.5, "La Niña": 0.3, Neutral: 0 };   // t/ha
const TOPE_FERTILIZANTE = 0.8;           // t/ha, con rendimientos decrecientes

const signo = (v) => Math.abs(v).toLocaleString("es-CO", { minimumFractionDigits: 2, maximumFractionDigits: 2 });

export const POST = ruta("simular", async (request) => {
  const cuerpo = await leerJson(request);
  const base = decimal(cuerpo.baseline, "baseline", 0, 1000);
  if (!base) throw new ErrorEntrada("baseline debe ser el pronóstico de partida en t/ha, mayor que cero.");
  const enso = cuerpo.enso ?? "Neutral";
  if (!Object.hasOwn(POR_FASE, enso)) throw new ErrorEntrada("enso debe ser Neutral, El Niño o La Niña.");

  const contribuciones = [
    { factor: "Lluvia (Δ%)",        valor: POR_PUNTO_LLUVIA * decimal(cuerpo.lluvia_pct, "lluvia_pct", -100, 100) * base },
    { factor: "Temperatura (Δ°C)",  valor: POR_GRADO * decimal(cuerpo.temp_delta_c, "temp_delta_c", -10, 10) },
    { factor: "ENSO",               valor: POR_FASE[enso] },
    { factor: "Fertilización (Δ%)", valor: Math.tanh(decimal(cuerpo.fertilizante_pct, "fertilizante_pct", 0, 100) / 100) * TOPE_FERTILIZANTE },
  ];
  const proyectado = redondear(Math.max(0, contribuciones.reduce((suma, c) => suma + c.valor, base)));
  const delta = redondear(proyectado - base);

  return {
    metodo: "Reglas fijas orientativas; no es un resultado del modelo.",
    municipio: cuerpo.muni ?? null,
    cultivo: cuerpo.cultivo ?? null,
    baseline: base,
    proyectado,
    delta_t_ha: delta,
    delta_pct: redondear((delta / base) * 100, 1),
    contribuciones: contribuciones.map((c) => ({ ...c, valor: redondear(c.valor, 3) })),
    interpretacion: delta > 0 ? `El escenario suma ${signo(delta)} t/ha a la predicción.`
      : delta < 0 ? `El escenario resta ${signo(delta)} t/ha a la predicción.`
      : "El escenario no cambia la predicción.",
  };
});
