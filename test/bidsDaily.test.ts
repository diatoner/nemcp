import { mkdirSync, rmSync } from 'node:fs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

// Only the daily-report tables (BIDDAYOFFER_D + BIDPEROFFER_D): offers must work, rebids must say "not loaded".
const DIR = 'test/.data-bids-daily';
process.env.NEM_DATA_DIR = DIR;

const { db } = await import('../src/core/db.js');
const { bidsLoaded, loadOffers, toStack } = await import('../src/core/bids.js');
const { bidEvidence } = await import('../src/core/explain.js');

const END = Date.parse('2026-11-09T12:10:00+10:00');
const PRICES = [-1000, 0, 50, 100, 300, 1000, 5000, 10000, 15000, 20300];

beforeAll(async () => {
  rmSync(DIR, { recursive: true, force: true });
  for (const t of ['biddayoffer_d/daily', 'bidperoffer_d/daily', 'dudetailsummary/archive']) mkdirSync(`${DIR}/${t}`, { recursive: true });
  const c = await db();
  await c.run(`
    COPY (SELECT 'GAS1' AS DUID, 'SA1' AS REGIONID, 'GENERATOR' AS DISPATCHTYPE, 'P1' AS PARTICIPANTID, 'ST1' AS STATIONID,
                 '2020/01/01 00:00:00' AS START_DATE, '2999/12/31 00:00:00' AS END_DATE, '2026/01/01 00:00:00' AS LASTCHANGED)
    TO '${DIR}/dudetailsummary/archive/a.parquet' (FORMAT parquet)`);
  await c.run(`
    COPY (SELECT 'ENERGY' AS BIDTYPE, '2026/11/09 00:00:00' AS SETTLEMENTDATE, 'GAS1' AS DUID, 'GEN' AS DIRECTION,
                 '2026/11/09 11:58:00' AS OFFERDATE, '1' AS VERSIONNO, 'REBID' AS ENTRYTYPE,
                 ${PRICES.map((p, i) => `'${p}' AS PRICEBAND${i + 1}`).join(', ')},
                 '2026/11/09 11:58:00' AS LASTCHANGED, 'test://bidmove' AS SOURCE_URL)
    TO '${DIR}/biddayoffer_d/daily/20261109.parquet' (FORMAT parquet)`);
  await c.run(`
    COPY (SELECT 'ENERGY' AS BIDTYPE, '2026/11/09 00:00:00' AS SETTLEMENTDATE, 'GAS1' AS DUID, 'GEN' AS DIRECTION,
                 '2026/11/09 12:10:00' AS INTERVAL_DATETIME, '2026/11/09 11:58:00' AS OFFERDATE, '200' AS MAXAVAIL,
                 ${PRICES.map((_, i) => `'${i === 7 ? 200 : 0}' AS BANDAVAIL${i + 1}`).join(', ')},
                 '2026/11/09 12:00:00' AS LASTCHANGED, 'test://bidmove' AS SOURCE_URL)
    TO '${DIR}/bidperoffer_d/daily/20261109.parquet' (FORMAT parquet)`);
});

afterAll(() => rmSync(DIR, { recursive: true, force: true }));

describe('daily bid reports only', () => {
  it('detects prices from BIDDAYOFFER_D', async () => {
    expect(await bidsLoaded()).toMatchObject({ dayoffer: false, dayofferD: true, prices: true, peroffer: true });
  });

  it('builds offers from the daily tables', async () => {
    const o = await loadOffers({ region: 'SA1' }, END, { rrp: 3290 });
    expect(o.now[0].bands).toEqual([{ band: 8, price: 10_000, mw: 200 }]);
    expect(toStack(o.now).high_mw).toBe(200);
  });

  it('explain_interval reports offers and says rebids are not loaded', async () => {
    const ev = await bidEvidence('SA1', END, 3290);
    expect(ev.findings[0].fact).toMatch(/200 MW available from 1 units/);
    expect(ev.findings.some((f) => /rebid energy offers/.test(f.fact))).toBe(false);
    expect(ev.missing.join(' ')).toMatch(/Rebids: BIDDAYOFFER is not loaded/);
  });
});
