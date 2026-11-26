/**
 * pnpm ingest-archive --from=2026-11-22 --to=2026-11-25 [--feed=dispatchis|scada]
 *
 * Fills gaps in live data from NEMWeb's daily archive bundles. The live "Current" folders keep only ~2 days;
 * after that, each day's 5-minute files are bundled into one daily zip of zips under Reports/Archive/.
 * Each inner file is the same report the live ingest reads, so it is parsed and written the same way, and the
 * shared data/_ingested markers (keyed by inner filename) stop the live and archive paths duplicating each other.
 */
import { createHash } from 'node:crypto';
import { DuckDBInstance, type DuckDBConnection } from '@duckdb/node-api';
import { strFromU8, unzipSync } from 'fflate';
import { ingestCsv, isIngested } from './ingest.js';
import { listZips } from './nemweb.js';

export const ARCHIVE_FEEDS = {
  dispatchis: { dir: '/Reports/Archive/DispatchIS_Reports/', re: /PUBLIC_DISPATCHIS_(\d{8})(?:_\d+)?\.zip$/i },
  scada: { dir: '/Reports/Archive/Dispatch_SCADA/', re: /PUBLIC_DISPATCHSCADA_(\d{8})(?:_\d+)?\.zip$/i },
} as const;

/** Ingest every 5-minute report inside one daily archive zip. Returns counts of new and already-loaded files. */
export async function ingestArchiveZip(conn: DuckDBConnection, bytes: Uint8Array, url: string) {
  const inner = unzipSync(bytes, { filter: (f) => /\.zip$/i.test(f.name) });
  let added = 0, skipped = 0;
  for (const [path, zipBytes] of Object.entries(inner).sort(([a], [b]) => a.localeCompare(b))) {
    const name = path.split('/').pop()!;
    if (await isIngested(name)) { skipped++; continue; }
    const files = unzipSync(zipBytes);
    const csvName = Object.keys(files).find((n) => n.toUpperCase().endsWith('.CSV'));
    if (!csvName) throw new Error(`No CSV inside ${name} in ${url}`);
    await ingestCsv(conn, {
      name,
      url: `${url}#${name}`, // archive URL + inner file, as with other archive provenance
      sha256: createHash('sha256').update(zipBytes).digest('hex'),
      csv: strFromU8(files[csvName]),
    });
    added++;
  }
  return { added, skipped };
}

async function main() {
  const arg = (k: string) => process.argv.find((a) => a.startsWith(`--${k}=`))?.split('=')[1];
  const ymd = (s: string) => s.replace(/-/g, '');
  const feedName = (arg('feed') ?? 'dispatchis') as keyof typeof ARCHIVE_FEEDS;
  const feed = ARCHIVE_FEEDS[feedName];
  if (!feed) throw new Error(`Unknown feed ${feedName}; use ${Object.keys(ARCHIVE_FEEDS).join(' or ')}`);
  const from = ymd(arg('from') ?? '');
  const to = ymd(arg('to') ?? from);
  if (!/^\d{8}$/.test(from)) throw new Error('Usage: pnpm ingest-archive --from=YYYY-MM-DD [--to=YYYY-MM-DD] [--feed=dispatchis|scada]');

  const all = await listZips(feed.dir, feed.re);
  if (!all.length) throw new Error(`No archive files found in ${feed.dir}`);
  const days = all.map((u) => u.match(feed.re)![1]);
  console.error(`${feed.dir} holds ${days[0]} → ${days[days.length - 1]}`);
  const urls = all.filter((u) => { const d = u.match(feed.re)![1]; return d >= from && d <= to; });
  if (!urls.length) console.error(`Nothing in ${from}–${to}: those days may not be archived yet (still in Current) or have aged out.`);

  const conn = await (await DuckDBInstance.create(':memory:')).connect();
  for (const url of urls) {
    const res = await fetch(url, { headers: { 'User-Agent': 'nem-mcp (public-utility prototype)' } });
    if (!res.ok) { console.error(`FAILED ${url}: HTTP ${res.status}`); continue; }
    try {
      const { added, skipped } = await ingestArchiveZip(conn, new Uint8Array(await res.arrayBuffer()), url);
      console.error(`${url.split('/').pop()}: ${added} new, ${skipped} already loaded`);
    } catch (err) {
      console.error(`FAILED ${url}:`, err);
    }
  }
  console.error('ingest-archive done');
}

if (process.argv[1]?.endsWith('archive.ts')) await main();
