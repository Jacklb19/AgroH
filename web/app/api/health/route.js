import { SIN_CACHE, ruta } from "@/lib/api";
import { consultar } from "@/lib/db";
import { ErrorBD } from "@/lib/errores";

export const dynamic = "force-dynamic";

/* Commit de la versión en ejecución: lo fija la imagen (APP_VERSION) o Vercel. */
const version = (process.env.APP_VERSION || process.env.VERCEL_GIT_COMMIT_SHA || "local").slice(0, 12);

/* 200 si la web y PostgreSQL responden, 503 si la base no está. No informa nada de la infraestructura. */
export const GET = ruta("health", async () => {
  try {
    await consultar("SELECT 1");
    return { ok: true, version };
  } catch (err) {
    if (!(err instanceof ErrorBD)) throw err;
    return Response.json({ ok: false, version }, { status: 503, headers: { "Cache-Control": SIN_CACHE } });
  }
});
