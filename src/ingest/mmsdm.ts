import { spawn } from 'node:child_process';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdir, rename, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import type { DuckDBConnection } from '@duckdb/node-api';
import { splitCsvLine } from '../aemo-csv/parse.js';
import { listZips, NEMWEB_BASE } from './nemweb.js';
import { exists } from './write.js';

const sqlLit = (s: string) => `'${s.replace(/'/g, "''")}'`;

/** MMS table name → our data folder. */
export const TABLE_DIRS: Record<string, string> = {
  DISPATCHPRICE: 'dispatch_price',
  DISPATCHREGIONSUM: 'dispatch_regionsum',
  DISPATCHINTERCONNECTORRES: 'dispatch_interconnectorres',
  DISPATCHCONSTRAINT: 'dispatch_constraint',
  DISPATCH_UNIT_SCADA: 'dispatch_unit_scada',
  DUDETAILSUMMARY: 'dudetailsummary',
  STATION: 'station',
  GENCONDATA: 'gencondata',
  SPDCONNECTIONPOINTCONSTRAINT: 'spdconnectionpointconstraint',
  SPDINTERCONNECTORCONSTRAINT: 'spdinterconnectorconstraint',
  SPDREGIONCONSTRAINT: 'spdregionconstraint',
  BIDDAYOFFER: 'biddayoffer',
  BIDPEROFFER_D: 'bidperoffer_d',
};

/**
 * Rows to keep, applied while streaming (before anything is written to disk).
 * Bid tables are mostly FCAS rows we don't use yet; BIDPEROFFER_D unzips to several GB a month.
 */
export interface RowFilter { column: string; value: string }
const ROW_FILTER: Record<string, RowFilter> = {
  BIDDAYOFFER: { column: 'BIDTYPE', value: 'ENERGY' },
  BIDPEROFFER_D: { column: 'BIDTYPE', value: 'ENERGY' },
};

/** Scratch space for downloads: on the data volume by default, not the (often small) system temp dir. */
export const tmpDirFor = (dataDir: string) => process.env.NEM_TMP_DIR ?? join(dataDir, '_tmp');

/**
 * Column that INTERVAL_END_UTC is derived from (period-ending NEM time). Default SETTLEMENTDATE.
 * In bid tables SETTLEMENTDATE is the trading day, not an interval: use INTERVAL_DATETIME, or nothing.
 */
const TIME_COL: Record<string, string | null> = {
  BIDDAYOFFER: null,
  BIDPEROFFER_D: 'INTERVAL_DATETIME',
};

export function mmsdmDataDir(year: number, month: number) {
  const mm = String(month).padStart(2, '0');
  return `/Data_Archive/Wholesale_Electricity/MMSDM/${year}/MMSDM_${year}_${mm}/MMSDM_Historical_Data_SQLLoader/DATA/`;
}

/** Matches both naming schemes: PUBLIC_ARCHIVE#T#FILEnn#… (Aug 2024+) and PUBLIC_DVD_T_… (older). */
function tablePattern(table: string) {
  return new RegExp(
    `(PUBLIC_ARCHIVE(%23|#)${table}(%23|#)FILE\\d+(%23|#)|PUBLIC_DVD_${table}_)\\d{12}\\.zip$`,
    'i',
  );
}

async function readLine(path: string, lineNo: number): Promise<string> {
  const rl = createInterface({ input: createReadStream(path), crlfDelay: Infinity });
  let n = 0;
  for await (const line of rl) {
    if (++n === lineNo) { rl.close(); return line; }
  }
  throw new Error(`${path} has fewer than ${lineNo} lines`);
}

/** Stream an archive zip to disk and hash it. The CSV is never extracted to disk: see unzipStream. */
export async function downloadZip(url: string, tmpDir: string) {
  const res = await fetch(url, { headers: { 'User-Agent': 'nem-mcp (public-utility prototype)' } });
  if (!res.ok || !res.body) throw new Error(`HTTP ${res.status} fetching ${url}`);

  await mkdir(tmpDir, { recursive: true });
  const base = join(tmpDir, `nem-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`);
  const zipPath = `${base}.zip`;
  const hash = createHash('sha256');
  const body = Readable.fromWeb(res.body as import('node:stream/web').ReadableStream<Uint8Array>);
  body.on('data', (chunk: Buffer) => hash.update(chunk));
  try {
    await pipeline(body, createWriteStream(zipPath));
  } catch (err) {
    await rm(zipPath, { force: true });
    throw err;
  }
  return { base, zipPath, sha256: hash.digest('hex') };
}

/** `unzip -p` as a stream, plus a promise that rejects if unzip fails. */
export function unzipStream(zipPath: string) {
  const p = spawn('unzip', ['-p', zipPath], { stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = new Promise<void>((resolve, reject) => {
    p.on('error', reject);
    p.on('close', (code) => (code === 0 ? resolve() : reject(new Error(`unzip exited ${code} for ${zipPath}`))));
  });
  return { stdout: p.stdout, exited, kill: () => p.kill() };
}

/** Load one monthly MMSDM table into data/<table>/archive/YYYY-MM_FILEnn.parquet. */
export async function backfillMonth(conn: DuckDBConnection, dataDir: string, table: string, year: number, month: number) {
  const dir = mmsdmDataDir(year, month);
  let urls: string[];
  try {
    urls = await listZips(dir, tablePattern(table));
  } catch (err) {
    console.error(`skip ${table} ${year}-${month}: ${(err as Error).message} (not published yet?)`);
    return 0;
  }
  if (urls.length === 0) {
    console.error(`skip ${table} ${year}-${month}: no matching files in ${dir}`);
    return 0;
  }

  const outDir = join(dataDir, TABLE_DIRS[table] ?? table.toLowerCase(), 'archive');
  await mkdir(outDir, { recursive: true });
  let written = 0;

  for (const [i, url] of urls.entries()) {
    const ym = `${year}-${String(month).padStart(2, '0')}`;
    const out = join(outDir, `${ym}_FILE${String(i + 1).padStart(2, '0')}.parquet`);
    if (await exists(out)) continue;

    const { base, zipPath, sha256 } = await downloadZip(url, tmpDirFor(dataDir));
    const cleanPath = `${base}.clean.csv`;
    try {
      const unz = unzipStream(zipPath);
      let cleaned: { columns: string[]; rows: number };
      try {
        [cleaned] = await Promise.all([cleanAemoCsv(unz.stdout, cleanPath, ROW_FILTER[table]), unz.exited]);
      } catch (err) {
        unz.kill();
        throw err;
      }
      await rm(zipPath, { force: true });
      const { columns, rows } = cleaned;

      const timeCol = table in TIME_COL ? TIME_COL[table] : 'SETTLEMENTDATE';
      await writeCleanParquet(conn, cleanPath, out, { url, sha256, timeCol, columns });
      written++;
      console.error(`wrote ${out} (${rows} rows)`);
    } finally {
      await rm(zipPath, { force: true });
      await rm(cleanPath, { force: true });
    }
  }
  return written;
}

/** Clean CSV → Parquet (all VARCHAR) with provenance, written to a temp name then renamed. */
export async function writeCleanParquet(
  conn: DuckDBConnection, cleanPath: string, out: string,
  o: { url: string; sha256: string; timeCol: string | null; columns: string[] },
) {
  const derived = o.timeCol && o.columns.includes(o.timeCol)
    ? `, try_strptime(${o.timeCol}, '%Y/%m/%d %H:%M:%S') - INTERVAL 10 HOUR AS INTERVAL_END_UTC`
    : '';
  const tmpOut = `${out}.tmp`;
  await conn.run(`
    COPY (
      SELECT *,
             ${sqlLit(o.url)}    AS SOURCE_URL,
             ${sqlLit(o.sha256)} AS SOURCE_SHA256
             ${derived}
      FROM read_csv(${sqlLit(cleanPath)},
                    header = true, all_varchar = true,
                    delim = ',', quote = '"', escape = '"')
    ) TO ${sqlLit(tmpOut)} (FORMAT parquet, COMPRESSION zstd)
  `);
  await rename(tmpOut, out);
}

const csvField = (s: string) => `"${s.replace(/"/g, '""')}"`;

/**
 * Stream an AEMO single-table CSV into a clean CSV: header from the I row,
 * only D rows, prefix columns dropped, SOURCE_ROW = exact source line number.
 * `input` is a file path or a stream (e.g. straight from `unzip -p`); `keep` drops non-matching rows.
 */
export async function cleanAemoCsv(input: string | NodeJS.ReadableStream, cleanPath: string, keep?: RowFilter) {
  const rawPath = typeof input === 'string' ? input : 'stream';
  const rl = createInterface({ input: typeof input === 'string' ? createReadStream(input) : input, crlfDelay: Infinity });
  const out = createWriteStream(cleanPath);
  const write = (s: string) =>
    out.write(s) ? Promise.resolve() : new Promise<void>((r) => out.once('drain', () => r()));

  let columns: string[] | undefined;
  let keepIdx = -1;
  let lineNo = 0;
  let rows = 0;

  for await (const line of rl) {
    lineNo++;
    if (!line) continue;
    const f = splitCsvLine(line);
    if (f[0] === 'I') {
      if (columns) throw new Error(`Second I row at line ${lineNo} of ${rawPath}; needs the multi-table parser`);
      columns = f.slice(4).map((c) => c.trim().toUpperCase());
      if (keep) {
        keepIdx = columns.indexOf(keep.column.toUpperCase());
        if (keepIdx < 0) throw new Error(`Filter column ${keep.column} not in ${rawPath}`);
      }
      await write([...columns, 'SOURCE_ROW'].map(csvField).join(',') + '\n');
    } else if (f[0] === 'D') {
      if (!columns) throw new Error(`D row before I row at line ${lineNo} of ${rawPath}`);
      const values = f.slice(4);
      if (values.length !== columns.length) {
        throw new Error(`Line ${lineNo}: ${values.length} values vs ${columns.length} columns`);
      }
      if (keep && values[keepIdx] !== keep.value) continue;
      await write([...values, String(lineNo)].map(csvField).join(',') + '\n');
      rows++;
    }
  }
  await new Promise<void>((resolve, reject) => out.end((err?: Error | null) => (err ? reject(err) : resolve())));
  if (!columns) throw new Error(`No I row in ${rawPath}`);
  return { columns, rows };
}

export interface SplitTarget { cleanPath: string; keep?: RowFilter }

/**
 * Stream a multi-table AEMO CSV (e.g. a daily report) and write only the requested tables, each to its own
 * clean CSV, with the same format as cleanAemoCsv. Tables are matched on the I/D row's table field (column 3).
 * Returns per-table columns and row counts, plus every table name seen (to diagnose naming surprises).
 */
export async function splitAemoCsv(input: string | NodeJS.ReadableStream, targets: Record<string, SplitTarget>) {
  const rl = createInterface({ input: typeof input === 'string' ? createReadStream(input) : input, crlfDelay: Infinity });
  const want = new Map(Object.entries(targets).map(([k, v]) => [k.toUpperCase(), v]));
  const state = new Map<string, { out: NodeJS.WritableStream; columns: string[]; keepIdx: number; keepValue?: string; rows: number }>();
  const seen = new Set<string>();
  let lineNo = 0;

  const write = (out: NodeJS.WritableStream, s: string) =>
    out.write(s) ? Promise.resolve() : new Promise<void>((r) => out.once('drain', () => r()));

  for await (const line of rl) {
    lineNo++;
    if (!line) continue;
    const f = splitCsvLine(line);
    if (f[0] !== 'I' && f[0] !== 'D') continue;
    const table = (f[2] ?? '').trim().toUpperCase();
    seen.add(table);
    const target = want.get(table);
    if (!target) continue;

    if (f[0] === 'I') {
      const columns = f.slice(4).map((c) => c.trim().toUpperCase());
      const prev = state.get(table);
      if (prev) {
        if (prev.columns.join() !== columns.join()) throw new Error(`Table ${table} changes columns at line ${lineNo}`);
        continue;
      }
      let keepIdx = -1;
      if (target.keep) {
        keepIdx = columns.indexOf(target.keep.column.toUpperCase());
        if (keepIdx < 0) throw new Error(`Filter column ${target.keep.column} not in ${table}`);
      }
      const out = createWriteStream(target.cleanPath);
      await write(out, [...columns, 'SOURCE_ROW'].map(csvField).join(',') + '\n');
      state.set(table, { out, columns, keepIdx, keepValue: target.keep?.value, rows: 0 });
    } else {
      const st = state.get(table);
      if (!st) throw new Error(`D row before I row for ${table} at line ${lineNo}`);
      const values = f.slice(4);
      if (values.length !== st.columns.length) throw new Error(`${table} line ${lineNo}: ${values.length} values vs ${st.columns.length} columns`);
      if (st.keepIdx >= 0 && values[st.keepIdx] !== st.keepValue) continue;
      await write(st.out, [...values, String(lineNo)].map(csvField).join(',') + '\n');
      st.rows++;
    }
  }
  for (const st of state.values()) {
    await new Promise<void>((resolve, reject) => st.out.end((err?: Error | null) => (err ? reject(err) : resolve())));
  }
  const result: Record<string, { columns: string[]; rows: number } | null> = {};
  for (const k of want.keys()) {
    const st = state.get(k);
    result[k] = st ? { columns: st.columns, rows: st.rows } : null;
  }
  return { tables: result, seen: [...seen] };
}
