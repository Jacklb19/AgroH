import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawnSync } from "node:child_process";
import { after, test } from "node:test";

const carpeta = mkdtempSync(join(tmpdir(), "alpa-prueba-"));
const archivo = join(carpeta, "alpa.gz");
after(async () => {
  await (await globalThis._alpaPool)?.close();
  rmSync(carpeta, { recursive: true, force: true });
});
const crear = (sql) => spawnSync(process.execPath, ["scripts/crear-copia.mjs", archivo], { input: sql, encoding: "utf8" });

const VOLCADO = `
\\restrict clave
CREATE TABLE public.model_version (id_version bigint, activo boolean);
INSERT INTO public.model_version VALUES (1, true);
CREATE TABLE public.dato (total bigint, precio numeric, fecha date, nombre text);
ALTER TABLE ONLY public.dato ALTER COLUMN total SET (pg_attver=2);
INSERT INTO public.dato VALUES (3, 4.50, '2026-11-01', 'Ñame');
GRANT SELECT ON public.dato TO alpa_web;
`;

test("la web lee la copia con los mismos tipos que en PostgreSQL y no la puede modificar", async () => {
  const { status, stderr } = crear(VOLCADO);
  assert.equal(status, 0, stderr);
  process.env.DB_COPIA = archivo;
  const { consultar } = await import("../lib/db.js");
  /* pg entrega bigint y numeric como texto, y las fechas a medianoche local. */
  assert.deepEqual(await consultar("SELECT * FROM dato WHERE nombre = ANY($1)", [["Ñame"]]),
    [{ total: "3", precio: "4.50", fecha: new Date(2026, 10, 1), nombre: "Ñame" }]);
  await assert.rejects(consultar("DELETE FROM dato", [], { reintentar: false }), /permission denied/);
});

test("no se crea una copia sin modelo activo ni se deja el archivo a medias", () => {
  rmSync(archivo, { force: true });
  const { status, stderr } = crear(VOLCADO.replace("(1, true)", "(1, false)"));
  assert.equal(status, 1);
  assert.match(stderr, /no tiene un modelo activo/);
  assert.deepEqual(readdirSync(carpeta), []);
});

test("un archivo dañado se informa como base no disponible", async () => {
  await (await globalThis._alpaPool)?.close();
  globalThis._alpaPool = undefined;
  writeFileSync(archivo, "no es una copia");
  const { consultar } = await import("../lib/db.js");
  await assert.rejects(consultar("SELECT 1"), { name: "ErrorBD" });
  globalThis._alpaPool = undefined;
});
