import { fmtNum } from "@/lib/format";

const REVIEW_LABELS = new Map([
  ["revisar", "Priorizar revisión"],
  ["monitorear", "Monitorear"],
]);

const dateFormatter = new Intl.DateTimeFormat("es-CO", {
  dateStyle: "medium",
  timeZone: "UTC",
});

function hasText(value) {
  return typeof value === "string" && value.trim().length > 0;
}

function formatEvidenceDate(value) {
  if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return null;

  const date = new Date(value);
  if (!Number.isFinite(date.getTime()) || date.toISOString().slice(0, 10) !== value) return null;

  return dateFormatter.format(date);
}

export default function ForecastReview({ evidence, priority }) {
  const label = REVIEW_LABELS.get(priority?.nivel);
  const cutoff = formatEvidenceDate(evidence?.fecha_corte);
  const modelVersion = evidence?.version_modelo;
  const sources = Array.isArray(evidence?.fuentes) ? evidence.fuentes : [];
  const hasSources = sources.length > 0 && sources.every((source) => (
    hasText(source?.nombre) && hasText(source.referencia) && formatEvidenceDate(source.fecha_disponible)
  ));
  const hasEvidence = Boolean(label && cutoff && hasSources && evidence.unidad === "t/ha"
    && (Number.isFinite(modelVersion) || hasText(modelVersion))
    && Number.isFinite(priority.referencia_t_ha) && hasText(priority.motivo));
  const insufficientReason = priority?.nivel === "sin_evidencia" && hasText(priority.motivo)
    ? priority.motivo
    : "Esta consulta no incluye todos los datos necesarios para asignar una prioridad de revisión.";

  return (
    <section className="result-chart forecast-review" aria-labelledby="forecast-review-title">
      <h5 id="forecast-review-title" className="mini-title">Revisión municipal</h5>
      <p className="forecast-review-status"><strong>{hasEvidence ? label : "Sin evidencia suficiente"}</strong></p>
      <p>{hasEvidence ? priority.motivo : insufficientReason}</p>

      {hasEvidence && (
        <>
          <dl className="forecast-review-details">
            <div>
              <dt>Rendimiento de referencia</dt>
              <dd>{fmtNum(priority.referencia_t_ha, 2)} {evidence.unidad}</dd>
            </div>
            <div>
              <dt>Fecha de corte</dt>
              <dd><time dateTime={evidence.fecha_corte}>{cutoff}</time></dd>
            </div>
            <div>
              <dt>Versión del modelo</dt>
              <dd>{modelVersion}</dd>
            </div>
          </dl>

          <h6>Fuentes de evidencia</h6>
          <ul className="forecast-review-sources">
            {sources.map((source, index) => (
              <li key={`${source.referencia}-${index}`}>
                <strong>{source.nombre}</strong>
                {" · "}
                <time dateTime={source.fecha_disponible}>{formatEvidenceDate(source.fecha_disponible)}</time>
                {" · "}
                {source.referencia}
              </li>
            ))}
          </ul>
        </>
      )}
    </section>
  );
}
