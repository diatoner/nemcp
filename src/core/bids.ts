import { join } from 'node:path';
import { exists } from '../ingest/write.js';
import { query } from './db.js';
import { DATA, pq } from './queries.js';

/**
 * Energy bids (offers) from MMSDM:
 *  - BIDDAYOFFER: every accepted bid version per unit per trading day: 10 price bands, rebid explanation.
 *    Price bands are fixed for a trading day once bids close the day before; rebids only move MW between bands.
 *  - BIDPEROFFER_D: the MW per band and MAXAVAIL actually applied to each 5-minute dispatch interval.
 * Both are loaded with BIDTYPE = 'ENERGY' only (see LOAD_WHERE in ingest/mmsdm.ts).
 * All bid timestamps are NEM time (UTC+10), stored as 'YYYY/MM/DD HH:MM:SS' strings.
 */

type Row = Record<string, unknown>;
const HOUR = 3_600_000;
const OFFER_TS = (col: string) => `try_strptime(${col}, ['%Y/%m/%d %H:%M:%S', '%Y/%m/%d %H:%M:%S.%f'])`;

export const CHEAP = 300;    // $/MWh: "cheap" bands
export const HIGH = 5_000;   // $/MWh: "high-priced" bands
export const NEAR_PRICE = 0.15; // relative tolerance for "offered near the price" (loss factors make it approximate)

/** NEM-time string for an instant, in AEMO's format. */
export const nemStr = (ms: number) => new Date(ms + 10 * HOUR).toISOString().slice(0, 19).replace('T', ' ').replace(/-/g, '/');
/** NEM-time naive timestamp for DuckDB (compare with offer times). */
export const nemSql = (ms: number) => new Date(ms + 10 * HOUR).toISOString().slice(0, 19).replace('T', ' ');
/** Trading day (SETTLEMENTDATE in bid tables) of the interval ending at `endMs`: 04:05 → 04:00 next day. */
export const tradingDay = (endMs: number) =>
  `${new Date(endMs + 10 * HOUR - (4 * HOUR + 5 * 60_000)).toISOString().slice(0, 10).replace(/-/g, '/')} 00:00:00`;

const has = (t: string) => exists(join(DATA, t));

const colCache = new Map<string, Set<string>>();
/** Column names of a loaded table (cached); AEMO adds columns over time, so optional ones are detected. */
export async function columnsOf(table: string, sql = pq(table)): Promise<Set<string>> {
  if (!colCache.has(table)) {
    const rows = await query(`DESCRIBE SELECT * FROM ${sql}`);
    colCache.set(table, new Set(rows.map((r) => String(r.column_name).toUpperCase())));
  }
  return colCache.get(table)!;
}

export async function bidsLoaded() {
  const dayoffer = await has('biddayoffer');     // every bid version (monthly archive): prices and rebids
  const dayofferD = await has('biddayoffer_d');  // final bid per day (daily reports): prices only
  return {
    dayoffer, dayofferD, prices: dayoffer || dayofferD,
    peroffer: await has('bidperoffer_d'), units: await has('dudetailsummary'),
  };
}

/** Price-band sources: BIDDAYOFFER (monthly) and/or BIDDAYOFFER_D (daily reports), whichever are loaded. */
async function priceSource() {
  const tables = [];
  if (await has('biddayoffer')) tables.push('biddayoffer');
  if (await has('biddayoffer_d')) tables.push('biddayoffer_d');
  if (!tables.length) throw new Error('No bid price data loaded (BIDDAYOFFER or BIDDAYOFFER_D).');
  const key = tables.join('+');
  const sql = tables.length === 1
    ? pq(tables[0])
    : `read_parquet([${tables.map((t) => `'${DATA}/${t}/**/*.parquet'`).join(', ')}], union_by_name = true)`;
  return { key, sql };
}

/** Latest registration per DUID with region, participant, station name and fuel group where loaded. */
async function unitsCte() {
  const station = await has('station');
  const fuel = await has('unit_fuel');
  return `
    u0 AS (
      SELECT DISTINCT ON (DUID) DUID, REGIONID, DISPATCHTYPE, PARTICIPANTID, STATIONID
      FROM ${pq('dudetailsummary')}
      ORDER BY DUID, START_DATE DESC, LASTCHANGED DESC
    )${station ? `,
    st AS (SELECT DISTINCT ON (STATIONID) STATIONID, STATIONNAME FROM ${pq('station')} ORDER BY STATIONID, LASTCHANGED DESC)` : ''}${fuel ? `,
    fu AS (SELECT DUID, any_value(FUEL_GROUP) AS fuel_group, any_value(STATION_NAME) AS station_name FROM ${pq('unit_fuel')} GROUP BY 1)` : ''},
    u AS (
      SELECT u0.DUID, u0.REGIONID AS region, u0.DISPATCHTYPE AS dispatch_type, u0.PARTICIPANTID AS participant_id,
             ${fuel ? 'fu.station_name' : station ? 'st.STATIONNAME' : 'NULL'} AS station_name,
             ${fuel ? `coalesce(fu.fuel_group, CASE WHEN u0.DISPATCHTYPE = 'BIDIRECTIONAL' THEN 'battery' END)`
                    : `CASE WHEN u0.DISPATCHTYPE = 'BIDIRECTIONAL' THEN 'battery' END`} AS fuel_group
      FROM u0
      ${station ? 'LEFT JOIN st USING (STATIONID)' : ''}
      ${fuel ? 'LEFT JOIN fu USING (DUID)' : ''}
    )`;
}

// ---------- Bid stack at one or two intervals ----------

export interface BandsFilter { region?: string; duid?: string }

/**
 * One row per unit × side × band × interval, with the band's price and its *effective* MW:
 * bands fill from cheapest up and are capped by MAXAVAIL, so effective MW = min(BANDAVAILk, MAXAVAIL − lower bands).
 */
export async function bandsSql(f: BandsFilter) {
  const src = await priceSource();
  const dayCols = await columnsOf(src.key, src.sql);
  const perCols = await columnsOf('bidperoffer_d');
  const dirDay = dayCols.has('DIRECTION') ? 'DIRECTION' : `'GEN'`;
  const dirPer = perCols.has('DIRECTION') ? 'DIRECTION' : `'GEN'`;
  // Without DIRECTION (pre-2024 data), separate LOAD DUIDs are the demand side.
  const side = perCols.has('DIRECTION')
    ? 'pe.dir'
    : `CASE WHEN u.dispatch_type = 'LOAD' THEN 'LOAD' ELSE 'GEN' END`;
  const offerDay = dayCols.has('OFFERDATE') ? 'OFFERDATE' : 'OFFERDATETIME';
  const offerPer = perCols.has('OFFERDATE') ? 'OFFERDATE' : perCols.has('OFFERDATETIME') ? 'OFFERDATETIME' : null;
  const bands = Array.from({ length: 10 }, (_, i) => i + 1);
  const where = [f.region ? 'u.region = $region' : '', f.duid ? 'pe.DUID = $duid' : ''].filter(Boolean).join(' AND ') || 'TRUE';

  return `
    WITH ${await unitsCte()},
    bd AS (
      SELECT DISTINCT ON (SETTLEMENTDATE, DUID, ${dirDay})
             SETTLEMENTDATE, DUID, ${dirDay} AS dir,
             list_value(${bands.map((b) => `TRY_CAST(PRICEBAND${b} AS DOUBLE)`).join(', ')}) AS prices,
             ${offerDay} AS day_offer
      FROM ${src.sql}
      WHERE BIDTYPE = 'ENERGY' AND SETTLEMENTDATE IN ($tday_a, $tday_b)
      ORDER BY SETTLEMENTDATE, DUID, ${dirDay}, ${OFFER_TS(offerDay)} DESC, TRY_CAST(VERSIONNO AS INTEGER) DESC
    ),
    pe AS (
      SELECT DISTINCT ON (INTERVAL_DATETIME, DUID, ${dirPer})
             INTERVAL_DATETIME, SETTLEMENTDATE, DUID, ${dirPer} AS dir,
             TRY_CAST(MAXAVAIL AS DOUBLE) AS maxavail,
             list_value(${bands.map((b) => `TRY_CAST(BANDAVAIL${b} AS DOUBLE)`).join(', ')}) AS avails,
             ${offerPer ?? 'NULL'} AS offer_in_effect,
             SOURCE_URL
      FROM ${pq('bidperoffer_d')}
      WHERE BIDTYPE = 'ENERGY' AND INTERVAL_DATETIME IN ($at_s, $prev_s)
      ORDER BY INTERVAL_DATETIME, DUID, ${dirPer}, LASTCHANGED DESC
    ),
    j AS (
      SELECT pe.INTERVAL_DATETIME AS interval_nem, pe.DUID AS duid, ${side} AS side,
             u.region, u.station_name, u.fuel_group, u.participant_id, u.dispatch_type,
             pe.maxavail, pe.offer_in_effect, replace(pe.SOURCE_URL, '#', '%23') AS source_url,
             b.band::INTEGER AS band, bd.prices[b.band] AS price, coalesce(pe.avails[b.band], 0) AS band_mw
      FROM pe
      JOIN bd ON bd.SETTLEMENTDATE = pe.SETTLEMENTDATE AND bd.DUID = pe.DUID AND bd.dir = pe.dir
      LEFT JOIN u ON u.DUID = pe.DUID
      CROSS JOIN range(1, 11) b(band)
      WHERE ${where}
    )
    SELECT * EXCLUDE (band_mw),
           band_mw,
           greatest(0, least(band_mw, coalesce(maxavail, 1e9) - coalesce(sum(band_mw) OVER (
             PARTITION BY interval_nem, duid, side ORDER BY band ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0))) AS mw
    FROM j
    ORDER BY interval_nem, duid, side, band`;
}

export interface UnitOffer {
  duid: string; side: string; station_name: string | null; fuel_group: string | null; participant_id: string | null;
  maxavail_mw: number; offer_in_effect: string | null;
  bands: { band: number; price: number; mw: number }[];
  cheap_mw: number; high_mw: number; below_price_mw: number | null; source_url: string;
}

const r1 = (v: number) => Math.round(v * 10) / 10;

/** Group band rows into per-unit offers for one interval. */
function toUnits(rows: Row[], intervalNem: string, rrp: number | null): UnitOffer[] {
  const by = new Map<string, UnitOffer>();
  for (const r of rows) {
    if (r.interval_nem !== intervalNem) continue;
    const k = `${r.duid}|${r.side}`;
    let o = by.get(k);
    if (!o) {
      o = {
        duid: String(r.duid), side: String(r.side),
        station_name: (r.station_name as string) ?? null, fuel_group: (r.fuel_group as string) ?? null,
        participant_id: (r.participant_id as string) ?? null,
        maxavail_mw: r1(Number(r.maxavail ?? 0)), offer_in_effect: (r.offer_in_effect as string) ?? null,
        bands: [], cheap_mw: 0, high_mw: 0, below_price_mw: rrp === null ? null : 0, source_url: String(r.source_url),
      };
      by.set(k, o);
    }
    const price = Number(r.price), mw = Number(r.mw);
    if (mw > 0) o.bands.push({ band: Number(r.band), price, mw: r1(mw) });
    if (price <= CHEAP) o.cheap_mw += mw;
    if (price >= HIGH) o.high_mw += mw;
    if (rrp !== null && price < rrp) o.below_price_mw! += mw;
  }
  for (const o of by.values()) {
    o.cheap_mw = r1(o.cheap_mw); o.high_mw = r1(o.high_mw);
    if (o.below_price_mw !== null) o.below_price_mw = r1(o.below_price_mw);
  }
  return [...by.values()].sort((a, b) => b.maxavail_mw - a.maxavail_mw);
}

export const PRICE_BUCKETS = [
  { label: 'below $0', lo: -Infinity, hi: 0 },
  { label: '$0–$100', lo: 0, hi: 100 },
  { label: '$100–$300', lo: 100, hi: 300 },
  { label: '$300–$1,000', lo: 300, hi: 1_000 },
  { label: '$1,000–$5,000', lo: 1_000, hi: 5_000 },
  { label: '$5,000–$15,000', lo: 5_000, hi: 15_000 },
  { label: '$15,000 and above', lo: 15_000, hi: Infinity },
];

/** Supply curve: MW offered per price bucket, with cumulative MW. GEN side only. */
function toStack(units: UnitOffer[], keep: (u: UnitOffer) => boolean = () => true) {
  const gen = units.filter((u) => u.side === 'GEN' && keep(u));
  let cum = 0;
  const curve = PRICE_BUCKETS.map((b) => {
    const mw = gen.reduce((s, u) => s + u.bands.filter((x) => x.price >= b.lo && x.price < b.hi).reduce((t, x) => t + x.mw, 0), 0);
    cum += mw;
    return { price_range: b.label, mw: r1(mw), cumulative_mw: r1(cum) };
  });
  return {
    units: gen.length,
    available_mw: r1(gen.reduce((s, u) => s + u.maxavail_mw, 0)),
    cheap_mw: r1(gen.reduce((s, u) => s + u.cheap_mw, 0)),
    high_mw: r1(gen.reduce((s, u) => s + u.high_mw, 0)),
    below_price_mw: gen.some((u) => u.below_price_mw !== null) ? r1(gen.reduce((s, u) => s + (u.below_price_mw ?? 0), 0)) : null,
    curve,
  };
}

/** Units with capacity in a band priced within NEAR_PRICE of the regional price (approximate: loss factors). */
function nearPrice(units: UnitOffer[], rrp: number) {
  const tol = Math.max(Math.abs(rrp) * NEAR_PRICE, 5);
  return units
    .filter((u) => u.side === 'GEN')
    .flatMap((u) => u.bands
      .filter((b) => Math.abs(b.price - rrp) <= tol)
      .map((b) => ({ duid: u.duid, station_name: u.station_name, fuel_group: u.fuel_group, band: b.band, band_price: b.price, mw: b.mw })))
    .sort((a, b) => Math.abs(a.band_price - rrp) - Math.abs(b.band_price - rrp));
}

/** Offers at one interval (and optionally an hour earlier) for a region or one unit. */
export async function loadOffers(f: BandsFilter, endMs: number, opts: { rrp?: number | null; compareMs?: number } = {}) {
  const prevMs = opts.compareMs ?? endMs;
  const params: Record<string, string> = {
    at_s: nemStr(endMs), prev_s: nemStr(prevMs),
    tday_a: tradingDay(endMs), tday_b: tradingDay(prevMs),
  };
  if (f.region) params.region = f.region;
  if (f.duid) params.duid = f.duid;
  const rows = await query(await bandsSql(f), params);
  const rrp = opts.rrp ?? null;
  const now = toUnits(rows, params.at_s, rrp);
  const then = opts.compareMs !== undefined ? toUnits(rows, params.prev_s, null) : null;
  return { interval_nem: params.at_s, trading_day: params.tday_a.slice(0, 10), now, then };
}

/** Per-unit change between two snapshots (GEN side). */
export function offerChanges(now: UnitOffer[], then: UnitOffer[], minMw = 20) {
  const prev = new Map(then.filter((u) => u.side === 'GEN').map((u) => [u.duid, u]));
  const cur = new Map(now.filter((u) => u.side === 'GEN').map((u) => [u.duid, u]));
  return [...new Set([...prev.keys(), ...cur.keys()])]
    .map((duid) => {
      const a = prev.get(duid), b = cur.get(duid);
      const u = (b ?? a)!;
      return {
        duid, station_name: u.station_name, fuel_group: u.fuel_group, participant_id: u.participant_id,
        maxavail_change_mw: r1((b?.maxavail_mw ?? 0) - (a?.maxavail_mw ?? 0)),
        cheap_change_mw: r1((b?.cheap_mw ?? 0) - (a?.cheap_mw ?? 0)),
        high_change_mw: r1((b?.high_mw ?? 0) - (a?.high_mw ?? 0)),
        offer_in_effect: b?.offer_in_effect ?? null,
        offer_in_effect_hour_earlier: a?.offer_in_effect ?? null,
      };
    })
    .filter((c) => Math.max(Math.abs(c.maxavail_change_mw), Math.abs(c.cheap_change_mw), Math.abs(c.high_change_mw)) >= minMw)
    .sort((x, y) => x.cheap_change_mw - y.cheap_change_mw); // biggest withdrawals of cheap MW first
}

export { toStack, nearPrice };

// ---------- Rebids ----------

export interface RebidFilter { region?: string; duid?: string; includeDaily?: boolean; n: number; latest?: boolean }

/** Bid versions submitted in (from, to] NEM time, newest last. Rebids only unless includeDaily. */
export async function rebidsSql(f: RebidFilter) {
  const cols = await columnsOf('biddayoffer');
  const opt = (c: string, alias = c.toLowerCase()) => `${cols.has(c) ? `r.${c}` : 'NULL'} AS ${alias}`;
  const offer = cols.has('OFFERDATE') ? 'OFFERDATE' : 'OFFERDATETIME';
  const dir = cols.has('DIRECTION') ? 'DIRECTION' : `'GEN'`;
  const where = [
    'r.offer_ts > $from::TIMESTAMP', 'r.offer_ts <= $to::TIMESTAMP',
    f.region ? 'u.region = $region' : '', f.duid ? 'r.DUID = $duid' : '',
    !f.includeDaily && cols.has('ENTRYTYPE') ? `upper(r.ENTRYTYPE) = 'REBID'` : '',
  ].filter(Boolean).join(' AND ');
  return `
    WITH ${await unitsCte()},
    r AS (
      SELECT DISTINCT ON (SETTLEMENTDATE, DUID, ${dir}, ${offer}, VERSIONNO)
             *, ${dir} AS dir, ${OFFER_TS(offer)} AS offer_ts
      FROM ${pq('biddayoffer')}
      WHERE BIDTYPE = 'ENERGY' AND SETTLEMENTDATE BETWEEN $tday_from AND $tday_to
      ORDER BY SETTLEMENTDATE, DUID, ${dir}, ${offer}, VERSIONNO, LASTCHANGED DESC
    )
    SELECT strftime(r.offer_ts, '%Y-%m-%d %H:%M:%S') AS offered_nem,
           r.DUID AS duid, r.dir AS direction, u.region, u.station_name, u.fuel_group,
           coalesce(r.PARTICIPANTID, u.participant_id) AS participant_id,
           strftime(try_strptime(r.SETTLEMENTDATE, '%Y/%m/%d %H:%M:%S'), '%Y-%m-%d') AS trading_day,
           TRY_CAST(r.VERSIONNO AS INTEGER) AS version,
           ${opt('ENTRYTYPE', 'entry_type')},
           ${opt('REBID_CATEGORY', 'rebid_category')},
           ${opt('REBIDEXPLANATION', 'explanation')},
           ${opt('REBID_EVENT_TIME', 'event_time')},
           ${opt('REBID_AWARE_TIME', 'aware_time')},
           ${opt('REBID_DECISION_TIME', 'decision_time')},
           replace(r.SOURCE_URL, '#', '%23') AS source_url
    FROM r LEFT JOIN u ON u.DUID = r.DUID
    WHERE ${where}
    ORDER BY r.offer_ts ${f.latest ? 'DESC' : 'ASC'}, r.DUID
    LIMIT ${Math.trunc(f.n)}`;
}

export async function loadRebids(f: RebidFilter, fromMs: number, toMs: number) {
  const day = (ms: number) => `${new Date(ms + 10 * HOUR).toISOString().slice(0, 10).replace(/-/g, '/')} 00:00:00`;
  const params: Record<string, string> = {
    from: nemSql(fromMs), to: nemSql(toMs),
    // A bid submitted on day D can be for trading day D-1 (before 04:00) through D+1 (next day's bid).
    tday_from: day(fromMs - 24 * HOUR), tday_to: day(toMs + 24 * HOUR),
  };
  if (f.region) params.region = f.region;
  if (f.duid) params.duid = f.duid;
  const rows = await query(await rebidsSql(f), params);
  return f.latest ? rows.reverse() : rows; // always oldest first
}

/** Wind and solar: bid availability is capped at their forecast (UIGF) in dispatch, so count them separately. */
export const VARIABLE_FUELS = new Set(['wind', 'solar']);
export const isVariable = (u: { fuel_group: string | null }) => VARIABLE_FUELS.has(String(u.fuel_group));

/** Compact rebid summary for evidence packs: counts per unit, plus the latest rows without per-row URLs. */
export function summariseRebids(rows: Row[], keepLatest = 20) {
  const byUnit = new Map<string, { duid: string; fuel_group: unknown; rebids: number; last_nem: string }>();
  for (const r of rows) {
    const k = String(r.duid);
    const e = byUnit.get(k) ?? { duid: k, fuel_group: r.fuel_group, rebids: 0, last_nem: '' };
    e.rebids++; e.last_nem = String(r.offered_nem);
    byUnit.set(k, e);
  }
  const strip = ({ source_url: _s, region: _r, ...rest }: Row) => rest;
  return {
    total: rows.length,
    units: byUnit.size,
    by_unit: [...byUnit.values()].sort((a, b) => b.rebids - a.rebids).slice(0, 15),
    latest: rows.slice(-keepLatest).map(strip),
    source_urls: [...new Set(rows.map((r) => String(r.source_url)))],
  };
}

/** Whether any energy bid for this trading day is loaded (so "no rebids" means none, not "not loaded"). */
export async function bidDayLoaded(endMs: number) {
  const [r] = await query(
    `SELECT count(*)::INTEGER AS n FROM ${pq('biddayoffer')} WHERE BIDTYPE = 'ENERGY' AND SETTLEMENTDATE = $tday`,
    { tday: tradingDay(endMs) },
  );
  return Number(r?.n ?? 0) > 0;
}

export const hasEntryType = async () => (await columnsOf('biddayoffer')).has('ENTRYTYPE');
