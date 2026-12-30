/* Textos editoriales de la web. No llevan años, conteos ni métricas: esos salen de la API (ver lecturas.js) o de
   anova_data.json. */
import anova from "@/public/anova_data.json";

export const REPO_URL = "https://github.com/Jacklb19/AgroH";
export const DOCS_URL = `${REPO_URL}/tree/main/docs`;

/* Video explicativo de Inicio. Mientras sea null la sección no aparece. Para publicarlo, copia los archivos a
   web/public/video/ e indica aquí sus direcciones:
     { src: "/video/alpa.mp4", portada: "/video/alpa.jpg", subtitulos: "/video/alpa.vtt" } */
export const VIDEO = null;

export const PROBLEMA = [
  {
    icon: "cloudRain", tono: "amber", cifra: "El Niño",
    titulo: "El clima golpea sin aviso útil",
    texto: "El Niño y La Niña cambian cuánto llueve en el país y, con ello, el riesgo de perder cosechas. La señal se conoce con meses de antelación, pero casi nunca se traduce en cifras por municipio y cultivo.",
  },
  {
    icon: "puzzle", tono: "blue", cifra: "Datos sueltos",
    titulo: "La información está dispersa",
    texto: "Clima, producción, precios y suelos viven en portales distintos (IDEAM, DANE, UPRA, NOAA, NASA…) que no se hablan entre sí. Cruzarlos a mano es inviable para un productor o un funcionario.",
  },
  {
    icon: "compass", tono: "green", cifra: "Sin acceso",
    titulo: "Las decisiones se toman a ojo",
    texto: "Los modelos predictivos existen en artículos académicos, pero no en herramientas que un productor, un asesor técnico o una alcaldía puedan usar para decidir qué y cuándo sembrar.",
  },
];

/* Pruebas ANOVA que tienen resultado en anova_data.json; `clave` busca la fila en su columna "Prueba". Solo entran las
   calculadas con datos observados. */
export const PRUEBAS = [
  {
    clave: "ENSO", tono: "blue", imagen: "anova_precipitacion_enso.png", fuente: "IDEAM", unidad: "registros",
    titulo: "El Niño y La Niña cambian cuánto llueve",
    hallazgo: "Durante La Niña llueve bastante más que durante El Niño.",
    pregunta: "¿Llueve diferente según el estado del clima global?",
    explicacion: "Comparamos la lluvia mensual en tres fases: El Niño (Pacífico más caliente), La Niña (más frío) y años neutros. Que cambie la lluvia no dice todavía cuánto cambia la cosecha: eso aún no se puede medir bien.",
  },
  {
    clave: "Trimestre", tono: "green", imagen: "anova_precipitacion_trimestre.png", fuente: "IDEAM", unidad: "registros",
    titulo: "Colombia tiene dos temporadas de lluvia",
    hallazgo: "Abril–junio y octubre–diciembre son los trimestres más lluviosos.",
    pregunta: "¿Hay meses con más lluvia que otros?",
    explicacion: "El país tiene un régimen bimodal: dos épocas húmedas al año. Conocer este patrón ayuda a programar siembra y cosecha.",
  },
  {
    clave: "NASA", tono: "violet", imagen: "anova_precipitacion_nasa_municipios.png", fuente: "NASA POWER", unidad: "registros diarios",
    titulo: "Cada región vive un clima distinto",
    hallazgo: "En Villavicencio llueve más que en Ibagué y Pasto, y los datos de la NASA lo confirman.",
    pregunta: "¿Llueve igual en Ibagué, Pasto y Villavicencio?",
    explicacion: "Con estimaciones de la NASA (MERRA-2), independientes de las estaciones del IDEAM, comparamos la lluvia diaria de 2024 en tres ciudades. Villavicencio, en los Llanos, supera a Ibagué y Pasto.",
  },
]
  .map((p) => ({ ...p, resultado: anova.pruebas.find((r) => r.Prueba.includes(p.clave)) }))
  .filter((p) => p.resultado)
  .map((p) => ({
    ...p,
    datos: `${p.fuente} · ${Number(p.resultado["N total"]).toLocaleString("es-CO")} ${p.unidad}`,
    p: Number(p.resultado["p-valor"]) < 0.001 ? "< 0,001" : `= ${p.resultado["p-valor"].replace(".", ",")}`,
  }));

export const PARA_QUIEN = [
  {
    icon: "sprout", titulo: "Productores y asistentes técnicos",
    texto: "Saber qué rendimiento esperar y qué tanto ha variado antes de invertir en la siembra.",
  },
  {
    icon: "bank", titulo: "Gremios y crédito agropecuario",
    texto: "Mirar con datos qué tan estable es cada cultivo en cada municipio y acompañar mejor a sus afiliados.",
  },
  {
    icon: "building", titulo: "Gobernaciones y alcaldías",
    texto: "Decidir a qué municipios llevar primero la asistencia técnica, con la evidencia a la vista.",
  },
  {
    icon: "book", titulo: "Investigación y política pública",
    texto: "Una base de datos abierta y reproducible para estudios agronómicos y decisiones basadas en evidencia.",
  },
];

export const ENTIDADES = ["MinAgricultura", "UPRA", "DANE", "IDEAM", "NOAA", "NASA"];

export const LIMITACIONES = [
  {
    titulo: "El efecto de El Niño aún no se puede medir",
    texto: "Los escenarios con El Niño y La Niña dan valores casi iguales. No significa que no afecten los cultivos: con tan pocos años de cosechas, los datos no permiten medir un efecto mayor.",
  },
  {
    titulo: "Cifras repetidas en la fuente",
    texto: "Muchos municipios reportan el mismo rendimiento varios años seguidos. No se puede distinguir un año estable de un dato copiado, y ahí repetir la última cifra acierta más que el modelo.",
  },
  {
    titulo: "Clima habitual, no el de la temporada",
    texto: "El modelo usa la lluvia y la temperatura normales de cada municipio. No sabe cómo será el clima de los próximos meses.",
  },
  {
    titulo: "Eventos extremos puntuales",
    texto: "Un granizo, una helada o una inundación pueden arruinar una cosecha sin que el modelo lo anticipe.",
  },
  {
    titulo: "Sin factores de cada finca",
    texto: "El modelo no conoce el acceso a crédito, las prácticas de cada productor ni choques repentinos del mercado.",
  },
];

export const TRABAJO_FUTURO = [
  "Validar con técnicos del campo la regla que decide qué pronósticos revisar primero.",
  "Cargar cosechas de años anteriores para medir mejor el efecto de El Niño y La Niña.",
  "Pronosticar por semestre para los cultivos transitorios.",
  "Actualizar los tableros de Power BI con la misma base que usa esta página.",
  "Avisar por WhatsApp o SMS a los productores antes de cada temporada.",
];
