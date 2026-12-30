/* Crea la copia de solo lectura que publica la demo sin servidor de base de datos. Lee de la entrada estándar el SQL de
   pg_dump con INSERT. Uso y contexto: docs/alpa/vercel.md
     pg_dump --no-owner --rows-per-insert=1000 <conexión> | node scripts/crear-copia.mjs copia/alpa.gz */
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import { createInterface } from "node:readline";
import { PGlite } from "@electric-sql/pglite";
import { empacar } from "../lib/copia.js";

const destino = process.argv[2];
if (!destino || process.stdin.isTTY) {
  console.error("Uso: pg_dump --no-owner --rows-per-insert=1000 <conexión> | node scripts/crear-copia.mjs ARCHIVO");
  process.exit(2);
}

const carpeta = mkdtempSync(join(tmpdir(), "alpa-copia-"));
try {
  const base = new PGlite(carpeta);
  await base.exec("CREATE ROLE alpa_web NOLOGIN; CREATE ROLE alpa_carga NOLOGIN; CREATE ROLE alpa_tableros NOLOGIN");
  /* Por partes, para no tener todo el SQL en memoria. Se omiten las órdenes propias de psql y pg_attver, un dato interno
     que otra versión de PostgreSQL rechaza. */
  let sql = "";
  for await (const linea of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    if (linea.startsWith("\\") || linea.includes(" SET (pg_attver=")) continue;
    sql += linea + "\n";
    if (sql.length > 4e6 && linea.endsWith(");")) { await base.exec(sql); sql = ""; }
  }
  await base.exec(sql);
  await base.exec("RESET ALL");
  const { rows: [{ activas }] } = await base.query("SELECT count(*)::int AS activas FROM model_version WHERE activo");
  if (!activas) throw new Error("La base no tiene un modelo activo: la web no mostraría pronósticos.");
  for (const orden of ["VACUUM ANALYZE", "CHECKPOINT", "SELECT pg_switch_wal()", "CHECKPOINT"]) await base.exec(orden);
  const { rows: [{ registro }] } = await base.query("SELECT pg_walfile_name(pg_current_wal_lsn()) AS registro");
  await base.close();

  /* Tras un cierre limpio solo hace falta el registro de transacciones en uso; los anteriores pesan más que los datos. */
  const archivos = readdirSync(carpeta, { recursive: true, withFileTypes: true }).flatMap((e) => {
    const completa = join(e.parentPath, e.name), ruta = relative(carpeta, completa).replaceAll("\\", "/");
    if (e.isDirectory()) return [[ruta, null]];
    return /^pg_wal\/[0-9A-F]{24}$/.test(ruta) && e.name !== registro ? [] : [[ruta, readFileSync(completa)]];
  });
  mkdirSync(dirname(destino), { recursive: true });
  const copia = empacar(archivos);
  writeFileSync(destino, copia);
  console.log(`Copia lista en ${destino}: ${(copia.length / 1e6).toFixed(0)} MB.`);
} catch (err) {
  console.error(`No se creó la copia: ${err.message}`);   // el error completo de PGlite incluye todo el SQL
  process.exitCode = 1;
} finally {
  rmSync(carpeta, { recursive: true, force: true });
}
