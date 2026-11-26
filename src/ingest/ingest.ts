import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { DuckDBConnection } from '@duckdb/node-api';
import { parseAemoCsv } from '../aemo-csv/parse.js';
import { fetchZipCsv, listZips } from './nemweb.js';
import { exists, writeTableParquet } from './write.js';

export const DATA_DIR = process.env.NEM_DATA_DIR ?? 'data';
export const FEEDS = {
  dispatchis: { dir: '/Reports/Current/DispatchIS_Reports/', re: /PUBLIC_DISPATCHIS_\d{12}_\d+\.zip$/i },
  scada:      { dir: '/Reports/Current/Dispatch_SCADA/',     re: /PUBLIC_DISPATCHSCADA_\d{12}_\d+\.zip$/i },
} as const;
export type Feed = keyof typeof FEEDS;

/** Ingest the latest `limit` files of a feed. Idempotent via data/_ingested markers. */
export async function ingestFeed(conn: DuckDBConnection, feed: Feed, limit = 12) {
  const urls = (await listZips(FEEDS[feed].dir, FEEDS[feed].re)).slice(-limit);
  let newFiles = 0;

  for (const url of urls) {
    const name = url.split('/').pop()!;
    if (await isIngested(name)) continue;
    const f = await fetchZipCsv(url);
    await ingestCsv(conn, { name: f.name, url, sha256: f.sha256, csv: f.csv });
    newFiles++;
  }
  return newFiles;
}

const markerPath = (name: string) => join(DATA_DIR, '_ingested', `${name}.json`);

/** Whether a source zip (by filename) has already been ingested, from the live feed or an archive bundle. */
export const isIngested = (name: string) => exists(markerPath(name));

/** Parse one AEMO multi-table CSV and write every table to Parquet, then mark the file as ingested. */
export async function ingestCsv(conn: DuckDBConnection, f: { name: string; url: string; sha256: string; csv: string }) {
  await mkdir(join(DATA_DIR, '_ingested'), { recursive: true });
  const tables = parseAemoCsv(f.csv);
  const written: Record<string, number> = {};
  for (const t of tables.values()) {
    await writeTableParquet(conn, t, { dataDir: DATA_DIR, sourceName: f.name, sourceUrl: f.url, sha256: f.sha256 });
    written[t.key] = t.rows.length;
  }
  await writeFile(markerPath(f.name), JSON.stringify({ url: f.url, sha256: f.sha256, ingestedAt: new Date().toISOString(), tables: written }, null, 2));
  console.error(`ingested ${f.name}: ${Object.entries(written).map(([k, n]) => `${k}=${n}`).join(' ')}`);
  return written;
}

/** Back-compat. */
export const ingestDispatchIs = (conn: DuckDBConnection, limit = 12) => ingestFeed(conn, 'dispatchis', limit);
