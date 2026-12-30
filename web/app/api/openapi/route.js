/* Descripción OpenAPI de la API pública. El acuerdo del piloto se explica en docs/alpa/contrato-api.md. */

const texto  = { type: "string" };
const entero = { type: "integer" };
const numero = { type: "number" };
const nulo   = (tipo) => ({ ...tipo, type: [tipo.type, "null"] });
const lista  = (items) => ({ type: "array", items });
const objeto = (properties, required) => ({ type: "object", properties, ...(required && { required }) });
const ref    = (nombre) => ({ $ref: `#/components/schemas/${nombre}` });
const json   = (schema) => ({ "application/json": { schema } });

const DIVIPOLA = { ...texto, pattern: "^\\d{5}$", example: "73268", description: "Código DIVIPOLA de cinco dígitos, como texto" };
const ANIO     = { ...entero, minimum: 2000, maximum: 2100, example: 2027 };

const q = (name, description, schema = texto, required = false) => ({ name, in: "query", required, description, schema });
const cuerpo = (schema) => ({ required: true, content: json(schema) });

/* Respuestas comunes. `entrada` marca las rutas que validan parámetros. */
const respuestas = (descripcion, { schema, entrada = false } = {}) => ({
  "200": { description: descripcion, ...(schema && { content: json(schema) }) },
  ...(entrada && { "400": { description: "Entrada inválida: el mensaje dice qué corregir", content: json(ref("Error")) } }),
  "503": { description: "PostgreSQL no disponible", content: json(ref("Error")) },
});

const SPEC = {
  openapi: "3.1.0",
  info: {
    title:       "API de Alpa",
    description: "Pronósticos de rendimiento por municipio y cultivo a partir de datos abiertos de Colombia, con su rango, la evidencia que los respalda y la prioridad de revisión. Toda cifra sale de la base de datos; si no hay dato, la respuesta lo dice.",
    version:     "3.0.0",
  },
  servers: [{ url: "/api", description: "Servidor actual" }],
  tags: [
    { name: "Pronóstico", description: "Rendimiento esperado, comparaciones y escenarios" },
    { name: "Datos",      description: "Fuentes, cobertura, precios y clima" },
    { name: "Asistente",  description: "Preguntas en lenguaje natural sobre los mismos datos" },
    { name: "Sistema",    description: "Estado del servicio y versión del modelo" },
  ],
  paths: {
    "/health": { get: { tags: ["Sistema"], summary: "Estado de la web y de PostgreSQL", responses: {
      "200": { description: "Todo responde", content: json(objeto({ ok: { type: "boolean" }, version: { ...texto, description: "Commit desplegado" } })) },
      "503": { description: "PostgreSQL no disponible: { ok: false, version }" },
    } } },
    "/modelo": { get: { tags: ["Sistema"], summary: "Versión activa del modelo: métricas, procedencia, años con pronóstico y fase de El Niño / La Niña", responses: respuestas("Versión activa, o sin_modelo: true si no hay ninguna") } },
    "/resumen": { get: { tags: ["Datos"], summary: "Cobertura: municipios, cultivos, combinaciones y años de producción", responses: respuestas("Cifras de cobertura") } },
    "/municipios": { get: { tags: ["Datos"], summary: "Municipios con pronóstico", responses: respuestas("Lista ordenada por nombre", {
      schema: lista(objeto({ id: DIVIPOLA, nombre: texto, departamento: texto })),
    }) } },
    "/cultivos": { get: {
      tags: ["Datos"], summary: "Cultivos con pronóstico; con muni, solo los de ese municipio",
      parameters: [q("muni", "Municipio", DIVIPOLA)],
      responses: respuestas("Lista ordenada por nombre", {
        entrada: true, schema: lista(objeto({ id: entero, nombre: texto, ciclo: nulo(texto) })),
      }),
    } },
    "/prediccion": { post: {
      tags: ["Pronóstico"], summary: "Pronóstico de un municipio, cultivo y año, con rango, escenarios, historia, evidencia y prioridad de revisión",
      requestBody: cuerpo(objeto({ id_municipio: DIVIPOLA, id_cultivo: entero, anio: ANIO }, ["id_municipio", "id_cultivo", "anio"])),
      responses: respuestas("Pronóstico, o sin_datos: true si la combinación es válida y no tiene cobertura", {
        entrada: true, schema: { oneOf: [ref("Prediccion"), ref("SinDatos")] },
      }),
    } },
    "/comparativo": { get: {
      tags: ["Pronóstico"], summary: "El mismo cultivo en los municipios del departamento",
      parameters: [q("muni", "Municipio", DIVIPOLA, true), q("cultivo", "id_cultivo", entero, true), q("anio", "Año", ANIO, true)],
      responses: respuestas("{ departamento, total, posicion, filas[] }", { entrada: true }),
    } },
    "/cultivo": { get: {
      tags: ["Pronóstico"], summary: "Sin id, los cultivos principales; con id, la serie nacional, los mejores municipios y los cambios",
      parameters: [q("id", "id_cultivo", entero), q("anio", "Año del pronóstico", ANIO)],
      responses: respuestas("{ serie[], top[], cambios }", { entrada: true }),
    } },
    "/mapa": { get: {
      tags: ["Pronóstico"], summary: "Cambio esperado por municipio frente a su último año registrado",
      parameters: [q("anio", "Año del pronóstico", ANIO)],
      responses: respuestas("{ puntos[], resumen }", { entrada: true }),
    } },
    "/recomendacion": { post: {
      tags: ["Pronóstico"], summary: "Orientaciones: ventana de siembra, aptitud del suelo (UPRA) y fase de El Niño / La Niña (NOAA)",
      requestBody: cuerpo(objeto({ id_municipio: DIVIPOLA, id_cultivo: entero, semestre: { ...texto, enum: ["A", "B"] } }, ["id_municipio", "id_cultivo"])),
      responses: respuestas("{ recomendaciones[] }", { entrada: true }),
    } },
    "/simular": { post: {
      tags: ["Pronóstico"], summary: "Ajuste orientativo con reglas fijas sobre un pronóstico de partida; no es un resultado del modelo",
      requestBody: cuerpo(objeto({
        baseline: { ...numero, exclusiveMinimum: 0, description: "Pronóstico de partida en t/ha" },
        lluvia_pct: numero, temp_delta_c: numero, fertilizante_pct: numero,
        enso: { ...texto, enum: ["Neutral", "El Niño", "La Niña"] },
      }, ["baseline"])),
      responses: {
        "200": { description: "{ baseline, proyectado, delta_t_ha, contribuciones[] }" },
        "400": { description: "Entrada inválida", content: json(ref("Error")) },
      },
    } },
    "/economia": { get: { tags: ["Datos"], summary: "Índice de precios de insumos (IPIA) y precios mayoristas (SIPSA)", responses: respuestas("{ indice[], insumos[], mayoristas }") } },
    "/catalogo": { get: { tags: ["Datos"], summary: "Fuentes abiertas, registros cargados y fecha de la última carga", responses: respuestas("[{ id, titulo, entidad, uri, tabla, filas, periodo, licencia, fecha_disponible, fecha_descarga }]") } },
    "/calidad": { get: { tags: ["Datos"], summary: "Completitud y duplicados de la última extracción de cada fuente", responses: respuestas("{ reportes[] }") } },
    "/clima/actual": { get: {
      tags: ["Datos"], summary: "Clima de hoy y pronóstico a tres días en el municipio (Open-Meteo)",
      parameters: [q("id", "Municipio", DIVIPOLA, true)],
      responses: {
        ...respuestas("{ actual, pronostico_3d[] }", { entrada: true }),
        "404": { description: "Municipio sin coordenadas", content: json(ref("Error")) },
        "502": { description: "Open-Meteo no respondió", content: json(ref("Error")) },
      },
    } },
    "/chat": { post: {
      tags: ["Asistente"], summary: "Pregunta al asistente; responde con los datos de la base",
      requestBody: cuerpo(objeto({
        messages: { ...lista(objeto({ role: { ...texto, enum: ["user", "assistant"] }, content: { ...texto, maxLength: 2000 } }, ["role", "content"])), description: "Conversación; el último mensaje es del usuario" },
        sessionId: { ...texto, format: "uuid", description: "Opcional: guarda la conversación" },
      }, ["messages"])),
      responses: {
        "200": { description: "Respuesta", content: json(objeto({ reply: texto, sessionId: nulo(texto) })) },
        "400": { description: "Conversación inválida", content: json(ref("Error")) },
        "429": { description: "Límite diario alcanzado o servicio ocupado", content: json(ref("Error")) },
        "502": { description: "El modelo de lenguaje no respondió", content: json(ref("Error")) },
        "503": { description: "Base de datos o asistente no disponible", content: json(ref("Error")) },
      },
    } },
  },
  components: { schemas: {
    Error: objeto({ error: texto, request_id: { ...texto, description: "Para buscar el fallo en los registros del servidor" } }, ["error"]),
    Escenario: objeto({ escenario: { ...texto, enum: ["Neutral", "El Niño", "La Niña"] }, yhat: numero, low: numero, high: numero }),
    Evidencia: objeto({
      version_modelo: nulo(entero),
      fecha_corte: { ...nulo(texto), format: "date", description: "Fecha de la información más reciente usada; no es el año pronosticado" },
      unidad: { ...texto, const: "t/ha" },
      fuentes: lista(objeto({ nombre: nulo(texto), fecha_disponible: { ...nulo(texto), format: "date" }, referencia: nulo(texto) })),
    }),
    PrioridadRevision: objeto({
      nivel: { ...texto, enum: ["revisar", "monitorear", "sin_evidencia"] },
      motivo: texto,
      referencia_t_ha: { ...nulo(numero), description: "Último rendimiento observado disponible en la fecha de corte" },
      referencia_anio: nulo(entero),
    }),
    Prediccion: objeto({
      municipio: objeto({ id: DIVIPOLA, nombre: texto, departamento: texto }),
      cultivo: objeto({ id: entero, nombre: texto, ciclo: nulo(texto) }),
      anio: ANIO,
      yhat: { ...numero, description: "Rendimiento esperado en t/ha (escenario neutral)" },
      low: { ...numero, description: "Límite inferior del rango del 90 %" },
      high: { ...numero, description: "Límite superior del rango del 90 %" },
      escenarios: lista(ref("Escenario")),
      historia: lista(objeto({ anio: entero, real: nulo(numero), backtest: nulo(numero) })),
      ultimo_real: { oneOf: [objeto({ anio: entero, valor: numero }), { type: "null" }] },
      evidencia: ref("Evidencia"),
      prioridad_revision: ref("PrioridadRevision"),
    }),
    SinDatos: objeto({ sin_datos: { type: "boolean", const: true }, motivo: texto }),
  } },
};

export const GET = () => Response.json(SPEC);
