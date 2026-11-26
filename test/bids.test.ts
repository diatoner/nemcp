import { mkdirSync, rmSync } from 'node:fs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const DIR = 'test/.data-bids';
process.env.NEM_DATA_DIR = DIR;

const { db } = await import('../src/core/db.js');
const { loadOffers, loadRebids, offerChanges, toStack, nearPrice, tradingDay, nemStr, bidDayLoaded } = await import('../src/core/bids.js');

// Interval 2026-01-26 19:30 NEM = 09:30 UTC. Trading day 2026/01/26.
const END = Date.parse('2026-01-26T19:30:00+10:00');
const bands = (prices: number[]) => prices.map((p, i) => `'${p}' AS PRICEBAND${i + 1}`).join(', ');
const avail = (mw: number[]) => mw.map((m, i) => `'${m}' AS BANDAVAIL${i + 1}`).join(', ');
const PRICES = [-1000, 0, 50, 100, 300, 1000, 5000, 10000, 15000, 20300];

beforeAll(async () => {
  rmSync(DIR, { recursive: true, force: true });
  for (const t of ['biddayoffer', 'bidperoffer_d', 'dudetailsummary']) mkdirSync(`${DIR}/${t}/archive`, { recursive: true });
  const c = await db();
  await c.run(`
    COPY (
      SELECT * FROM (VALUES
        ('GAS1', 'SA1', 'GENERATOR', 'P1', 'ST1', '2020/01/01 00:00:00', '2999/12/31 00:00:00', '2026/01/01 00:00:00'),
        ('BAT1', 'SA1', 'BIDIRECTIONAL', 'P2', 'ST2', '2020/01/01 00:00:00', '2999/12/31 00:00:00', '2026/01/01 00:00:00'),
        ('VIC1G', 'VIC1', 'GENERATOR', 'P3', 'ST3', '2020/01/01 00:00:00', '2999/12/31 00:00:00', '2026/01/01 00:00:00')
      ) t(DUID, REGIONID, DISPATCHTYPE, PARTICIPANTID, STATIONID, START_DATE, END_DATE, LASTCHANGED)
    ) TO '${DIR}/dudetailsummary/archive/a.parquet' (FORMAT parquet)`);

  // Day offers: GAS1 daily + one rebid (same prices); BAT1 GEN + LOAD; VIC1G; a FCAS row that must be ignored.
  const day = (duid: string, dir: string, offer: string, ver: number, entry: string, expl: string, cat: string) => `
    SELECT 'ENERGY' AS BIDTYPE, '2026/01/26 00:00:00' AS SETTLEMENTDATE, '${duid}' AS DUID, '${dir}' AS DIRECTION,
           '${offer}' AS OFFERDATE, '${ver}' AS VERSIONNO, 'P' AS PARTICIPANTID, ${bands(PRICES)},
           '${entry}' AS ENTRYTYPE, '${expl}' AS REBIDEXPLANATION, '${cat}' AS REBID_CATEGORY,
           '${offer}' AS LASTCHANGED, 'test://day' AS SOURCE_URL`;
  await c.run(`
    COPY (
      ${day('GAS1', 'GEN', '2026/01/25 12:00:00', 1, 'DAILY', '', '')}
      UNION ALL ${day('GAS1', 'GEN', '2026/01/26 18:42:13', 2, 'REBID', '1842A PLANT LIMIT - HIGH AMBIENT TEMP', 'P')}
      UNION ALL ${day('BAT1', 'GEN', '2026/01/25 12:00:00', 1, 'DAILY', '', '')}
      UNION ALL ${day('BAT1', 'LOAD', '2026/01/25 12:00:00', 1, 'DAILY', '', '')}
      UNION ALL ${day('VIC1G', 'GEN', '2026/01/26 19:00:00', 2, 'REBID', 'vic rebid', 'E')}
      UNION ALL SELECT 'RAISE6SEC' AS BIDTYPE, * EXCLUDE (BIDTYPE) FROM (${day('GAS1', 'GEN', '2026/01/26 19:10:00', 3, 'REBID', 'fcas', 'F')})
    ) TO '${DIR}/biddayoffer/archive/a.parquet' (FORMAT parquet)`);

  // Per-interval offers at 18:30 and 19:30. GAS1 moves 200 MW from $100 to $10,000; MAXAVAIL caps BAT1.
  const per = (duid: string, dir: string, at: string, max: number, mw: number[]) => `
    SELECT 'ENERGY' AS BIDTYPE, '2026/01/26 00:00:00' AS SETTLEMENTDATE, '${duid}' AS DUID, '${dir}' AS DIRECTION,
           '${at}' AS INTERVAL_DATETIME, '2026/01/26 18:42:13' AS OFFERDATE, '${max}' AS MAXAVAIL, ${avail(mw)},
           '${at}' AS LASTCHANGED, 'test://per#1' AS SOURCE_URL`;
  const z = (i: number, v: number) => PRICES.map((_, j) => (j === i ? v : 0));
  await c.run(`
    COPY (
      ${per('GAS1', 'GEN', '2026/01/26 18:30:00', 300, [0, 0, 0, 200, 0, 0, 0, 100, 0, 0])}
      UNION ALL ${per('GAS1', 'GEN', '2026/01/26 19:30:00', 300, [0, 0, 0, 0, 0, 0, 0, 300, 0, 0])}
      UNION ALL ${per('BAT1', 'GEN', '2026/01/26 19:30:00', 50, [0, 0, 0, 0, 0, 100, 0, 0, 0, 100])}
      UNION ALL ${per('BAT1', 'LOAD', '2026/01/26 19:30:00', 50, z(0, 50))}
      UNION ALL ${per('BAT1', 'GEN', '2026/01/26 18:30:00', 150, [0, 0, 0, 0, 0, 100, 0, 0, 0, 100])}
      UNION ALL ${per('VIC1G', 'GEN', '2026/01/26 19:30:00', 500, z(2, 500))}
    ) TO '${DIR}/bidperoffer_d/archive/a.parquet' (FORMAT parquet)`);
});

afterAll(() => rmSync(DIR, { recursive: true, force: true }));

describe('time helpers', () => {
  it('maps intervals to trading days (04:05 → 04:00 next day)', () => {
    expect(tradingDay(Date.parse('2026-01-27T04:00:00+10:00'))).toBe('2026/01/26 00:00:00');
    expect(tradingDay(Date.parse('2026-01-27T04:05:00+10:00'))).toBe('2026/01/27 00:00:00');
    expect(nemStr(END)).toBe('2026/01/26 19:30:00');
  });
});

describe('offers', () => {
  it('builds per-unit offers with MAXAVAIL capping and region filter', async () => {
    const o = await loadOffers({ region: 'SA1' }, END, { rrp: 19_441, compareMs: END - 3_600_000 });
    const gas = o.now.find((u) => u.duid === 'GAS1')!;
    expect(gas.bands).toEqual([{ band: 8, price: 10_000, mw: 300 }]);
    const bat = o.now.find((u) => u.duid === 'BAT1' && u.side === 'GEN')!;
    expect(bat.maxavail_mw).toBe(50);
    expect(bat.bands).toEqual([{ band: 6, price: 1000, mw: 50 }]);        // capped: 100 offered, 50 available
    expect(o.now.some((u) => u.duid === 'VIC1G')).toBe(false);            // other region
    expect(o.now.some((u) => u.side === 'LOAD')).toBe(true);              // kept, filtered later

    const s = toStack(o.now);
    expect(s.available_mw).toBe(350);
    expect(s.high_mw).toBe(300);
    expect(s.below_price_mw).toBe(350);
  });

  it('reports offer changes over the hour', async () => {
    const o = await loadOffers({ region: 'SA1' }, END, { compareMs: END - 3_600_000 });
    const ch = offerChanges(o.now, o.then!);
    const gas = ch.find((c) => c.duid === 'GAS1')!;
    expect(gas.cheap_change_mw).toBe(-200);
    expect(gas.high_change_mw).toBe(200);
    expect(ch.find((c) => c.duid === 'BAT1')!.maxavail_change_mw).toBe(-100);
  });

  it('flags units offered near the price', async () => {
    const o = await loadOffers({ region: 'SA1' }, END, { rrp: 10_500 });
    expect(nearPrice(o.now, 10_500).map((x) => x.duid)).toEqual(['GAS1']);
  });

  it('loads a single unit by DUID', async () => {
    const o = await loadOffers({ duid: 'VIC1G' }, END);
    expect(o.now).toHaveLength(1);
    expect(o.now[0].cheap_mw).toBe(500);
  });
});

describe('rebids', () => {
  it('lists energy rebids in the window, excluding daily bids and FCAS', async () => {
    const rows = await loadRebids({ region: 'SA1', n: 50 }, END - 2 * 3_600_000, END);
    expect(rows.map((r) => r.duid)).toEqual(['GAS1']);
    expect(rows[0].offered_nem).toBe('2026-01-26 18:42:13');
    expect(rows[0].explanation).toMatch(/PLANT LIMIT/);
    expect(rows[0].rebid_category).toBe('P');
  });

  it('keeps the newest rebids when capped', async () => {
    const rows = await loadRebids({ duid: 'GAS1', includeDaily: true, n: 1, latest: true }, END - 48 * 3_600_000, END);
    expect(rows.map((r) => r.entry_type)).toEqual(['REBID']);
    const oldest = await loadRebids({ duid: 'GAS1', includeDaily: true, n: 1 }, END - 48 * 3_600_000, END);
    expect(oldest.map((r) => r.entry_type)).toEqual(['DAILY']);
  });

  it('includes daily bids when asked', async () => {
    const rows = await loadRebids({ duid: 'GAS1', includeDaily: true, n: 50 }, END - 48 * 3_600_000, END);
    expect(rows.map((r) => r.entry_type)).toEqual(['DAILY', 'REBID']);
  });

  it('knows whether a trading day is loaded', async () => {
    expect(await bidDayLoaded(END)).toBe(true);
    expect(await bidDayLoaded(END + 30 * 86_400_000)).toBe(false);
  });
});

describe('explain_interval bid findings', () => {
  it('summarises offers, changes and rebids', async () => {
    const { bidEvidence } = await import('../src/core/explain.js');
    const ev = await bidEvidence('SA1', END, 19_441);
    const facts = ev.findings.map((f) => f.fact);
    for (const f of facts) console.log('  •', f);
    expect(facts[0]).toMatch(/excluding wind and solar: 350 MW available from 2 units; 350 MW priced below the \$19,441\/MWh price and 300 MW at \$5,000\/MWh or more/);
    expect(facts.join('\n')).toMatch(/GAS1: 200 MW fewer at ≤\$300\/MWh, 200 MW more at ≥\$5,000\/MWh; rebid in effect 18:42 "1842A PLANT LIMIT/);
    expect(JSON.stringify(ev.rebids)).not.toMatch(/source_url"/);
    expect(facts.join('\n')).toMatch(/BAT1: availability down 100 MW/);
    expect(facts.join('\n')).toMatch(/1 unit\(s\) in SA1 rebid energy offers in the 2 hours before dispatch/);
    expect(ev.missing).toEqual([]);
  });

  it('says the day is not loaded instead of "no rebids"', async () => {
    const { bidEvidence } = await import('../src/core/explain.js');
    const ev = await bidEvidence('SA1', END + 30 * 86_400_000, 100);
    expect(ev.findings).toEqual([]);
    expect(ev.missing.join(' ')).toMatch(/not loaded/);
  });
});
