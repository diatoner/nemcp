/**
 * pnpm bids-daily --from=2026-11-01 --to=2026-11-25
 *
 * Loads energy offers from AEMO's daily BIDMOVE_COMPLETE reports (public from ~4am the next day), for days the
 * monthly MMSDM archive doesn't cover yet. Each file holds the previous trading day's:
 *   - BIDDAYOFFER_D: the final bid per unit (price bands, fixed for the day)  → data/biddayoffer_d/daily/
 *   - BIDPEROFFER_D: MW per band applied to each 5-minute interval           → data/bidperoffer_d/daily/
 * It has no rebid history (that is BIDDAYOFFER, in the monthly archive or the NEXT_DAY_OFFER reports).
 * Re-running skips days already loaded. Once the monthly archive is loaded, the daily files can be deleted.
 */
import { mkdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';
import { DATA_DIR } from './ingest.js';
import { downloadZip, splitAemoCsv, tmpDirFor, unzipStream, writeCleanParquet } from './mmsdm.js';
import { listZips } from './nemweb.js';
import { exists } from './write.js';

const DIR = '/Reports/Current/Bidmove_Complete/';
const RE = /PUBLIC_BIDMOVE_COMPLETE_(\d{8})_\d+\.zip$/i;
const TABLES = {
  BIDDAYOFFER_D: { folder: 'biddayoffer_d', timeCol: null },
  BIDPEROFFER_D: { folder: 'bidperoffer_d', timeCol: 'INTERVAL_DATETIME' },
} as const;

const arg = (k: string) => process.argv.find((a) => a.startsWith(`--${k}=`))?.split('=')[1];
const ymd = (s: string) => s.replace(/-/g, '');
const from = ymd(arg('from') ?? '');
const to = ymd(arg('to') ?? new Date().toISOString().slice(0, 10));
if (!/^\d{8}$/.test(from)) throw new Error('Usage: pnpm bids-daily --from=YYYY-MM-DD [--to=YYYY-MM-DD]');

const urls = (await listZips(DIR, RE)).filter((u) => {
  const d = u.match(RE)![1];
  return d >= from && d <= to;
});
// One file per trading day; if AEMO republished a day, the later file (higher sequence number) wins.
const byDay = new Map<string, string>();
for (const u of urls) byDay.set(u.match(RE)![1], u);
console.error(`${byDay.size} day(s) available in ${DIR} between ${from} and ${to}`);

const conn = await (await DuckDBInstance.create(':memory:')).connect();
await conn.run(`SET memory_limit = '2GB'`);
const tmpDir = tmpDirFor(DATA_DIR);
await mkdir(tmpDir, { recursive: true });

for (const [day, url] of byDay) {
  const outs = Object.fromEntries(Object.entries(TABLES).map(([t, c]) => [t, join(DATA_DIR, c.folder, 'daily', `${day}.parquet`)]));
  if ((await Promise.all(Object.values(outs).map(exists))).every(Boolean)) continue;

  const { base, zipPath, sha256 } = await downloadZip(url, tmpDir);
  const clean = Object.fromEntries(Object.keys(TABLES).map((t) => [t, `${base}.${t}.csv`]));
  try {
    const unz = unzipStream(zipPath);
    let split: Awaited<ReturnType<typeof splitAemoCsv>>;
    try {
      [split] = await Promise.all([
        splitAemoCsv(unz.stdout, Object.fromEntries(Object.keys(TABLES).map((t) => [
          t, { cleanPath: clean[t], keep: { column: 'BIDTYPE', value: 'ENERGY' } },
        ]))),
        unz.exited,
      ]);
    } catch (err) {
      unz.kill();
      throw err;
    }
    await rm(zipPath, { force: true });

    for (const [t, cfg] of Object.entries(TABLES)) {
      const res = split.tables[t];
      if (!res) throw new Error(`${t} not found in ${url}; tables in file: ${split.seen.join(', ')}`);
      await mkdir(join(DATA_DIR, cfg.folder, 'daily'), { recursive: true });
      await writeCleanParquet(conn, clean[t], outs[t], { url, sha256, timeCol: cfg.timeCol, columns: res.columns });
      console.error(`wrote ${outs[t]} (${res.rows} energy rows)`);
    }
  } catch (err) {
    console.error(`FAILED ${day}:`, err);
  } finally {
    await rm(zipPath, { force: true });
    for (const p of Object.values(clean)) await rm(p, { force: true });
  }
}
console.error('bids-daily done');
