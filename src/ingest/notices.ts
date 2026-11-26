import { mkdir, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { DuckDBConnection } from '@duckdb/node-api';
import { DATA_DIR } from './ingest.js';
import { NEMWEB_BASE } from './nemweb.js';

const DIR = '/Reports/Current/Market_Notice/';
const UA = { 'User-Agent': 'nem-mcp (public-utility prototype)' };
const REGION_CODES: Record<string, string> = { NSW: 'NSW1', QLD: 'QLD1', SA: 'SA1', TAS: 'TAS1', VIC: 'VIC1' };
const sqlLit = (s: string) => `'${s.replace(/'/g, "''")}'`;

export interface Notice {
  NOTICEID: string; TYPEID: string; NOTICETYPE: string; EXTERNALREFERENCE: string; REASON: string;
  ISSUEDATE: string; EFFECTIVEDATE: string; LASTCHANGED: string;
  REGIONS: string; RELATED_NOTICE_IDS: string; CONSTRAINT_SETS: string; SOURCE_URL: string;
}
const COLS = ['NOTICEID', 'TYPEID', 'NOTICETYPE', 'EXTERNALREFERENCE', 'REASON', 'ISSUEDATE', 'EFFECTIVEDATE',
  'LASTCHANGED', 'REGIONS', 'RELATED_NOTICE_IDS', 'CONSTRAINT_SETS', 'SOURCE_URL'];

/** "19/11/2026" + "20:31:55" → "2026/11/19 20:31:55" (MMS style, NEM time). */
const toMms = (d: string, t = '00:00:00') => {
  const [dd, mm, yyyy] = d.split('/');
  return `${yyyy}/${mm}/${dd} ${t}`;
};

/** Parse one NEMITWEB1_MKTNOTICE text report. */
export function parseNotice(text: string, url: string): Notice {
  const lines = text.split(/\r?\n/);
  const field = (label: string) => {
    const re = new RegExp(`^${label}\\s*:\\s*(.*)$`, 'i');
    for (const l of lines) {
      const m = re.exec(l.trim());
      if (m) return m[1].trim();
    }
    return '';
  };

  const id = field('Notice ID');
  if (!/^\d+$/.test(id)) throw new Error(`No Notice ID in ${url}`);

  const reasonAt = lines.findIndex((l) => /^Reason\s*:/i.test(l.trim()));
  const body = reasonAt >= 0 ? lines.slice(reasonAt + 1) : [];
  while (body.length && /^(-{5,}|END OF REPORT|)$/i.test(body[body.length - 1].trim())) body.pop();
  const reason = body.join('\n').trim();

  const ext = field('External Reference');
  const hay = `${ext}\n${reason}`;
  const regions = [...new Set([...hay.matchAll(/\b(NSW|QLD|VIC|SA|TAS)\b/g)].map((m) => REGION_CODES[m[1]]))];
  const related = [...new Set([...reason.matchAll(/Market Notice\s+(\d{4,})/gi)].map((m) => m[1]))];
  const sets = [...reason.matchAll(/Constraint set\(s\)\s+(?:invoked|revoked)\s*:\s*(.+)/gi)]
    .flatMap((m) => m[1].split(/[,\s]+/))
    .filter(Boolean);

  const created = field('Creation Date').split(/\s+/);
  const eff = created.length >= 2 ? toMms(created[0], created[1]) : toMms(field('Issue Date'));

  return {
    NOTICEID: id,
    TYPEID: field('Notice Type ID'),
    NOTICETYPE: field('Notice Type Description'),
    EXTERNALREFERENCE: ext,
    REASON: reason,
    ISSUEDATE: field('Issue Date'),
    EFFECTIVEDATE: eff,
    LASTCHANGED: eff,
    REGIONS: regions.join(','),
    RELATED_NOTICE_IDS: related.join(','),
    CONSTRAINT_SETS: [...new Set(sets)].join(','),
    SOURCE_URL: url,
  };
}

async function listNotices() {
  const res = await fetch(new URL(DIR, NEMWEB_BASE), { headers: UA });
  if (!res.ok) throw new Error(`HTTP ${res.status} listing ${DIR}`);
  const html = await res.text();
  const byId = new Map<string, string>();
  for (const m of html.matchAll(/href="([^"]*MKTNOTICE_\d{8}\.R(\d+))"/gi)) {
    byId.set(m[2], new URL(m[1], NEMWEB_BASE).toString());
  }
  return [...byId].map(([id, url]) => ({ id, url })).sort((a, b) => Number(a.id) - Number(b.id));
}

/** Fetch notices not yet stored (newest `limit`), write them as one Parquet file. Returns count. */
export async function ingestNotices(conn: DuckDBConnection, limit = Infinity) {
  const outDir = join(DATA_DIR, 'marketnoticedata');
  await mkdir(outDir, { recursive: true });

  const have = new Set<string>();
  if ((await readdir(outDir)).some((f) => f.endsWith('.parquet'))) {
    const r = await conn.runAndReadAll(
      `SELECT DISTINCT NOTICEID FROM read_parquet(${sqlLit(`${outDir}/*.parquet`)}, union_by_name = true)`);
    for (const row of r.getRowObjectsJson()) have.add(String(row.NOTICEID));
  }

  const todo = (await listNotices()).filter((n) => !have.has(n.id)).slice(-limit);
  if (!todo.length) return 0;

    const DELAY_MS = Number(process.env.NEM_NOTICE_DELAY_MS ?? 750);
  const BATCH = 100;
  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
  const columns = `{${COLS.map((c) => `'${c}': 'VARCHAR'`).join(', ')}}`;

  const flush = async (rows: Notice[]) => {
    if (!rows.length) return;
    const name = `notices_${rows[0].NOTICEID}_${rows[rows.length - 1].NOTICEID}`;
    const jsonl = join(tmpdir(), `${name}.jsonl`);
    await writeFile(jsonl, rows.map((r) => JSON.stringify(r)).join('\n'));
    const out = join(outDir, `${name}.parquet`);
    await conn.run(`
      COPY (SELECT * FROM read_json(${sqlLit(jsonl)}, format = 'newline_delimited', columns = ${columns}))
      TO ${sqlLit(out + '.tmp')} (FORMAT parquet)`);
    await rename(out + '.tmp', out);
    await rm(jsonl);
  };

  let batch: Notice[] = [];
  let total = 0;
  let refusals = 0;

  for (const n of todo) {
    let text: string | null = null;
    for (let attempt = 0; attempt < 4 && text === null; attempt++) {
      const res = await fetch(n.url, { headers: UA });
      if (res.ok) { text = await res.text(); refusals = 0; break; }
      if (res.status === 403 || res.status === 429 || res.status >= 500) {
        const wait = 2_000 * 2 ** attempt; // 2s, 4s, 8s, 16s
        console.error(`HTTP ${res.status} ${n.url}; retrying in ${wait / 1000}s`);
        await sleep(wait);
      } else {
        console.error(`HTTP ${res.status} ${n.url}; skipping`);
        break;
      }
    }
    if (text === null) {
      if (++refusals >= 5) {
        console.error('Server keeps refusing; stopping. Progress so far is saved; rerun later to resume.');
        break;
      }
      continue;
    }
    try { batch.push(parseNotice(text, n.url)); }
    catch (err) { console.error(String(err)); }

    if (batch.length >= BATCH) { await flush(batch); total += batch.length; batch = []; }
    await sleep(DELAY_MS);
  }
  await flush(batch);
  total += batch.length;
  return total;
}
