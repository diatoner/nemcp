import { existsSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
import { strToU8, zipSync } from 'fflate';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const DIR = 'test/.data-archive';
process.env.NEM_DATA_DIR = DIR;

const { db, query } = await import('../src/core/db.js');
const { ingestArchiveZip } = await import('../src/ingest/archive.js');

const csv = readFileSync('test/fixtures/mini_dispatchis.csv', 'utf8');
const inner = (name: string) => zipSync({ [`${name}.CSV`]: strToU8(csv) });
// A daily archive bundle: a zip containing the day's 5-minute zips.
const bundle = zipSync({
  'PUBLIC_DISPATCHIS_202611071405_0000000412345678.zip': inner('PUBLIC_DISPATCHIS_202611071405_0000000412345678'),
});
const URL = 'https://nemweb.com.au/Reports/Archive/DispatchIS_Reports/PUBLIC_DISPATCHIS_20261107.zip';

beforeAll(() => { rmSync(DIR, { recursive: true, force: true }); mkdirSync(DIR, { recursive: true }); });
afterAll(() => rmSync(DIR, { recursive: true, force: true }));

describe('ingestArchiveZip', () => {
  it('loads each inner 5-minute file like the live ingest, with archive provenance', async () => {
    expect(await ingestArchiveZip(await db(), bundle, URL)).toEqual({ added: 1, skipped: 0 });
    const out = `${DIR}/dispatch_price/PUBLIC_DISPATCHIS_202611071405_0000000412345678.parquet`;
    expect(existsSync(out)).toBe(true);
    const rows = await query(`SELECT REGIONID, RRP, SOURCE_URL FROM read_parquet('${out}') ORDER BY 1`);
    expect(rows.map((r) => [r.REGIONID, r.RRP])).toEqual([['SA1', '123.45'], ['VIC1', '-12.5']]);
    expect(rows[0].SOURCE_URL).toBe(`${URL}#PUBLIC_DISPATCHIS_202611071405_0000000412345678.zip`);
  });

  it('skips files already ingested (live or archive) on a second run', async () => {
    expect(await ingestArchiveZip(await db(), bundle, URL)).toEqual({ added: 0, skipped: 1 });
  });
});
