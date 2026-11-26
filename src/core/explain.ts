import { loadConstraints } from './constraints.js';
import { query } from './db.js';
import { describeInterconnector } from './interconnectors.js';
import { interconnectorsSql, pricesSql, regionsAtSql } from './queries.js';
import { toUtcSql } from './time.js';
import { join } from 'node:path';
import { exists } from '../ingest/write.js';
import { DATA, genByFuelSql, pq } from './queries.js';
import {
  bidDayLoaded, bidsLoaded, CHEAP, HIGH, isVariable, loadOffers, loadRebids, NEAR_PRICE, nearPrice, offerChanges,
  summariseRebids, toStack, type UnitOffer,
} from './bids.js';

type Row = Record<string, unknown>;
const num = (v: unknown) => (v === null || v === undefined ? null : Number(v));
const fmt$ = (v: number) => `$${v.toLocaleString('en-AU', { maximumFractionDigits: 0 })}/MWh`;

interface Finding { fact: string; evidence: string[] }

/** Evidence pack + deterministic findings for one region at one interval. */
export async function explainInterval(region: string, interval: string) {
  const end = Date.parse(interval);
  if (Number.isNaN(end)) throw new Error(`Invalid interval: ${interval}`);
  const iso = (ms: number) => new Date(ms).toISOString();
  const at = toUtcSql(iso(end));
  const prev5 = toUtcSql(iso(end - 300_000));

  // Sequential: one DuckDB connection.
  const regions = await query(regionsAtSql, { at });
  const trajectory = await query(pricesSql('5min'), { region, from: toUtcSql(iso(end - 3_600_000)), to: at });
  const ics = await query(interconnectorsSql(true), { from: prev5, to: at });
  const cons = await loadConstraints({
    fromSql: prev5, toSql: at, bindingOnly: true, n: 8, includeUnitLimits: false, scopes: ['interconnector', 'network'],
  });

  // Constraint data present for this interval? (Empty results otherwise read as "nothing bound".)
  const constraintDataLoaded = ics.length > 0 || cons.rows.length > 0 || (await query(
    `SELECT count(*)::INTEGER AS n FROM ${pq('dispatch_constraint')} WHERE INTERVAL_END_UTC = $at::TIMESTAMP`, { at },
  ).then((r) => Number(r[0]?.n) > 0).catch(() => false));

  const self = regions.find((r) => r.region === region);
  if (!self) return { found: false as const, region, interval };

  const rrp = Number(self.rrp);
  const priceOf = (reg: string | null) => (reg ? num(regions.find((r) => r.region === reg)?.rrp) : null);

  // Express every link touching the region as "flow INTO region" with its max/min into region.
  const links = ics
    .map((r) => ({ ...describeInterconnector(String(r.interconnector_id)), ...r }))
    .filter((l) => l.from_region === region || l.to_region === region)
    .map((l) => {
      const inbound = l.to_region === region;
      const flowIn = (inbound ? 1 : -1) * Number(l.flow_mw);
      const maxIn = inbound ? Number(l.export_limit_mw) : -Number(l.import_limit_mw);
      const minIn = inbound ? Number(l.import_limit_mw) : -Number(l.export_limit_mw);
      const neighbour = inbound ? l.from_region : l.to_region;
      return {
        interconnector_id: String(l.interconnector_id),
        name: l.name,
        neighbour,
        neighbour_rrp: priceOf(neighbour),
        flow_into_region_mw: Math.round(flowIn * 10) / 10,
        max_into_region_mw: maxIn,
        min_into_region_mw: minIn,
        import_capped: Math.abs(flowIn - maxIn) <= 1,
        limiting_constraint: String(inbound ? l.export_limit_constraint : l.import_limit_constraint ?? '') || null,
      };
    });

  const findings: Finding[] = [];
  const consById = new Map(cons.rows.map((c) => [String(c.constraint_id), c as Row]));

  // 1. Price and trajectory
  const first = trajectory[0];
  if (first) {
    findings.push({
      fact: `${region} price was ${fmt$(rrp)}, from ${fmt$(Number(first.mean_rrp))} an hour earlier (${first.bucket_end_nem} NEM).`,
      evidence: ['regions', 'trajectory'],
    });
  }

    // 2. Separation from neighbours (dedupe: several links can share a neighbour)
  const nbr = new Map<string, number>();
  for (const l of links) if (l.neighbour && l.neighbour_rrp !== null) nbr.set(l.neighbour, Number(l.neighbour_rrp));
  const maxN = nbr.size ? Math.max(...nbr.values()) : null;
  if (maxN !== null) {
    const gap = rrp - maxN;
    if (Math.abs(gap) > 100 && Math.abs(gap) > 0.2 * Math.abs(maxN)) {
      findings.push({
        fact: `${region} was ${gap > 0 ? 'above' : 'below'} every connected neighbour by at least ${fmt$(Math.abs(gap))} ` +
          `(${[...nbr].map(([r, p]) => `${r} ${fmt$(p)}`).join(', ')}). Prices this far apart mean the regions were not acting as one market.`,
        evidence: ['regions', 'links'],
      });
    }
  }

  // 3. Each link, described by what actually happened
  const netIn = links.reduce((s, l) => s + l.flow_into_region_mw, 0);
  if (ics.length) {
    findings.push({
      fact: `Net flow into ${region}: ${Math.round(netIn)} MW${netIn < -1 ? ` (${region} was exporting)` : ''}.`,
      evidence: ['links', 'regions'],
    });
  }
  for (const l of links) {
    const label = l.name ?? l.interconnector_id;
    const c = l.limiting_constraint ? consById.get(l.limiting_constraint) : undefined;
    const mv = c ? Number(c.max_abs_marginal_value) : null;
    const by = l.limiting_constraint
      ? ` by ${l.limiting_constraint}` +
        (c ? ` (marginal value ${fmt$(mv!)}${mv! > 20_300 ? ', above the price cap, so penalty-weighted' : ''}` +
             `${c.description ? `: "${c.description}"` : ''})` : '')
      : '';
    const ev = ['links', 'binding_constraints'];

    if (l.min_into_region_mw > l.max_into_region_mw + 1) {
      findings.push({
        fact: `${label}: limits were inconsistent (at least ${l.min_into_region_mw} MW and at most ${l.max_into_region_mw} MW into ${region}, ` +
          `a gap of ${Math.round((l.min_into_region_mw - l.max_into_region_mw) * 10) / 10} MW), so dispatch could not satisfy every constraint.`,
        evidence: ['links'],
      });
    }
    if (l.import_capped && l.max_into_region_mw < -1) {
      const counter = l.neighbour_rrp !== null && rrp > l.neighbour_rrp;
      findings.push({
        fact: `${label} was forced to export ${Math.abs(l.flow_into_region_mw)} MW out of ${region}${by}.` +
          (counter ? ` This is a counter-price flow: power left ${region} for lower-priced ${l.neighbour} (${fmt$(l.neighbour_rrp!)}).` : ''),
        evidence: ev,
      });
    } else if (l.import_capped && Math.abs(l.max_into_region_mw) <= 1) {
      findings.push({ fact: `${label} could not import into ${region} (limit 0 MW)${by}.`, evidence: ev });
    } else if (l.import_capped) {
      findings.push({ fact: `${label} was at its import limit, ${l.flow_into_region_mw} MW into ${region}, set${by}.`, evidence: ev });
    } else if (l.flow_into_region_mw < -1) {
      // Exporting without being at a limit. Against the price gradient, say so, and name any binding constraint
      // that has this link on its left-hand side together with other links (it couples their flows).
      const counter = l.neighbour_rrp !== null && rrp - l.neighbour_rrp > 100;
      const coupled = cons.rows
        .map((c) => ({ c: c as Row, terms: ((c as Row).terms as Row[] | undefined) ?? [] }))
        .filter(({ terms }) => terms.some((t) => t.kind === 'interconnector' && t.term_id === l.interconnector_id)
          && terms.some((t) => t.kind === 'interconnector' && t.term_id !== l.interconnector_id))
        .slice(0, 2);
      const coupling = coupled.map(({ c, terms }) =>
        `${c.constraint_id} (${terms.filter((t) => t.kind === 'interconnector').map((t) => `${t.term_id} ×${t.factor}`).join(', ')})`);
      findings.push({
        fact: `${label} carried ${Math.abs(l.flow_into_region_mw)} MW out of ${region} to ${l.neighbour}` +
          (l.neighbour_rrp !== null ? ` (${fmt$(l.neighbour_rrp)})` : '') +
          ` without being at a limit (it could have imported up to ${l.max_into_region_mw} MW).` +
          (counter ? ` This is a counter-price flow: power left ${region} for a lower-priced region.` : '') +
          (coupling.length
            ? ` It is on the left-hand side of binding constraint${coupling.length > 1 ? 's' : ''} ${coupling.join('; ')}, which tie${coupling.length > 1 ? '' : 's'} its flow to other links.`
            : ''),
        evidence: coupling.length ? ['links', 'binding_constraints'] : ['links'],
      });
    } else {
      findings.push({
        fact: `${label} had spare import capacity: ${l.flow_into_region_mw} MW of up to ${l.max_into_region_mw} MW into ${region}.`,
        evidence: ['links'],
      });
    }
  }

  // 4. Violations, with meaning
  const violated = cons.rows.filter((c) => Number(c.intervals_violated) > 0);
  if (violated.length) {
    for (const c of violated) {
      findings.push({
        fact: `${c.constraint_id} was violated by ${c.max_violation_mw} MW${c.description ? ` ("${c.description}")` : ''}; the price may include penalty effects.` +
          (c.limit_type === 'Negative Residue'
            ? ' Negative residue management limits flows from high- to low-price regions; violation means dispatch could not fully stop such a flow.'
            : ''),
        evidence: ['binding_constraints'],
      });
    }
  } else if (constraintDataLoaded) {
    findings.push({
      fact: 'No interconnector or network constraints were violated, so the price reflects binding limits and offers, not penalty pricing.',
      evidence: ['binding_constraints'],
    });
  }

  // 6. Supply headroom
  const avail = num(self.available_generation_mw);
  const dem = num(self.total_demand_mw);
  if (avail !== null && dem !== null) {
    findings.push({
      fact: `Generation offered as available in ${region}: ${Math.round(avail)} MW against ${Math.round(dem)} MW demand ` +
        `(headroom ${Math.round(avail - dem)} MW before imports). Availability is offered at any price, so headroom does not mean cheap supply.`,
      evidence: ['regions'],
    });
  }
  
    // 7. Generation mix: now vs an hour earlier (needs unit SCADA)
  let generation_mix: Row[] | null = null;
  if ((await exists(join(DATA, 'dispatch_unit_scada'))) && (await exists(join(DATA, 'dudetailsummary')))) {
    const withFuel = await exists(join(DATA, 'unit_fuel'));
    const gen = await query(genByFuelSql('5min', withFuel), { region, from: toUtcSql(iso(end - 3_600_000)), to: at });
    const buckets = [...new Set(gen.map((g) => String(g.bucket_end_nem)))].sort();
    if (buckets.length >= 2) {
      const snap = (b: string) => new Map(gen.filter((g) => g.bucket_end_nem === b).map((g) => [String(g.fuel_group), Number(g.mean_mw)]));
      const then = snap(buckets[0]);
      const now = snap(buckets[buckets.length - 1]);
      generation_mix = [...new Set([...then.keys(), ...now.keys()])]
        .map((f) => {
          const a = then.get(f) ?? 0, b = now.get(f) ?? 0;
          return { fuel_group: f, mw_hour_earlier: a, mw_now: b, change_mw: Math.round((b - a) * 10) / 10 };
        })
        .sort((x, y) => Math.abs(y.change_mw) - Math.abs(x.change_mw));

      const bat = generation_mix.find((g) => g.fuel_group === 'battery');
      if (bat) {
        const fell = bat.mw_hour_earlier > 50 && bat.mw_now < 0.25 * bat.mw_hour_earlier;
        findings.push({
          fact: `Batteries in ${region}: ${Math.round(bat.mw_now)} MW now, from ${Math.round(bat.mw_hour_earlier)} MW an hour earlier` +
            (fell ? ' — battery output had largely stopped.' : '.'),
          evidence: ['generation_mix'],
        });
      }
      const movers = generation_mix.filter((g) => g.fuel_group !== 'battery' && Math.abs(g.change_mw) >= 50).slice(0, 3);
      if (movers.length) {
        findings.push({
          fact: `Largest changes in output over the hour: ${movers.map((g) => `${g.fuel_group} ${Math.round(g.mw_hour_earlier)} → ${Math.round(g.mw_now)} MW`).join('; ')}.`,
          evidence: ['generation_mix'],
        });
      }
    }
  }

  // 8. Offers and rebids (needs BIDDAYOFFER / BIDPEROFFER_D)
  const bids = await bidEvidence(region, end, rrp);
  findings.push(...bids.findings);

  return {
    found: true as const,
    region,
    interval_end_nem: `${new Date(end + 10 * 3_600_000).toISOString().slice(0, 16).replace('T', ' ')} NEM`,
    findings,
    regions,
    trajectory,
    links,
    binding_constraints: cons.rows,
    generation_mix,
    offers: bids.offers,
    offer_changes: bids.offer_changes,
    offers_near_price: bids.offers_near_price,
    rebids: bids.rebids,
    not_yet_available: [
      ...(ics.length ? [] : ['Interconnector flows and limits: none loaded for this interval (backfill DISPATCHINTERCONNECTORRES).']),
      ...(constraintDataLoaded ? [] : ['Binding and violated constraints: none loaded for this interval (backfill DISPATCHCONSTRAINT).']),
      ...(generation_mix ? [] : ['Unit output: backfill DISPATCH_UNIT_SCADA (and run `pnpm fuel` for fuel types).']),
      ...bids.missing,
      'Price setter (whose offer set the price): needs the NEMDE NemPriceSetter files, not loaded yet.',
    ],
  };
}

const VARIABLE = new Set(['solar', 'wind']);
const fmtMw = (v: number) => `${Math.round(Math.abs(v)).toLocaleString('en-AU')} MW`;
const clip = (s: unknown, n = 120) => {
  const t = String(s ?? '').trim();
  return t.length > n ? `${t.slice(0, n - 1)}…` : t;
};

/** Offer stack now vs an hour earlier, the biggest offer changes, rebids in the 2 h before, and units offered near the price. */
export async function bidEvidence(region: string, end: number, rrp: number) {
  const empty = { findings: [] as Finding[], offers: null, offer_changes: null, offers_near_price: null, rebids: null };
  const loaded = await bidsLoaded();
  if (!loaded.units || !loaded.prices) {
    return { ...empty, missing: ['Offers and rebids: backfill BIDDAYOFFER and BIDPEROFFER_D (and DUDETAILSUMMARY), or run pnpm bids-daily.'] };
  }
  const findings: Finding[] = [];
  const missing: string[] = [];

  // Rebids submitted in the 2 hours before dispatch ran for this interval (at its start, end − 5 min);
  // anything later can only affect later intervals. Newest first, so a busy window never drops the closest ones.
  // A bidirectional unit's rebid has a GEN and a LOAD row with the same time: count it once.
  const rebidsLoaded = loaded.dayoffer && (await bidDayLoaded(end));
  const REBID_CAP = 4000;
  const dispatchMs = end - 300_000;
  const rebidRows = (loaded.dayoffer
    ? await loadRebids({ region, n: REBID_CAP, latest: true }, dispatchMs - 2 * 3_600_000, dispatchMs)
    : [])
    .filter((r, i, a) => i === 0 || !(a[i - 1].duid === r.duid && a[i - 1].offered_nem === r.offered_nem));
  const rebidBy = new Map<string, Row[]>();
  for (const r of rebidRows) {
    const k = String(r.duid);
    if (!rebidBy.has(k)) rebidBy.set(k, []);
    rebidBy.get(k)!.push(r);
  }

  let offers = null, offer_changes = null, offers_near_price = null;
  if (!loaded.peroffer) {
    missing.push('Offered MW per band: backfill BIDPEROFFER_D.');
  } else {
    const o = await loadOffers({ region }, end, { rrp, compareMs: end - 3_600_000 });
    if (!o.now.length) {
      missing.push(`Offers for trading day ${o.trading_day} are not loaded (AEMO publishes bids the next day; backfill BIDDAYOFFER and BIDPEROFFER_D for that month, or run pnpm bids-daily for recent days).`);
    } else {
      const firm = (u: UnitOffer) => !isVariable(u);
      const now = toStack(o.now, firm);
      const then = o.then?.length ? toStack(o.then, firm) : null;
      const vre = toStack(o.now, isVariable);
      offers = { interval_nem: o.interval_nem, excluding_wind_solar: now, excluding_wind_solar_hour_earlier: then, wind_solar: vre };
      findings.push({
        fact: `Offers in ${region} for this interval, excluding wind and solar: ${fmtMw(now.available_mw)} available from ${now.units} units; ` +
          `${fmtMw(now.below_price_mw ?? 0)} priced below the ${fmt$(rrp)} price and ${fmtMw(now.high_mw)} at ${fmt$(HIGH)} or more.` +
          (then ? ` An hour earlier: ${fmtMw(then.available_mw)} available, ${fmtMw(then.high_mw)} at ${fmt$(HIGH)} or more.` : '') +
          ` Wind and solar offered ${fmtMw(vre.available_mw)} at their bid availability, which dispatch caps at their forecast.`,
        evidence: ['offers'],
      });

      if (o.then?.length) {
        const all = offerChanges(o.now, o.then).map((c) => ({...c, rebids_in_window: rebidsLoaded ? (rebidBy.get(c.duid)?.length ?? 0) : null}));
        // Wind and solar availability follows the weather (and sunset), so leave them out of the narrative.
        const firmCh = all.filter((c) => !VARIABLE.has(String(c.fuel_group)));
        offer_changes = all.slice(0, 20);
        const describe = (c: (typeof all)[number], parts: string[]) => {
          // The bid version applied to this interval (BIDPEROFFER_D's offer time), else the last rebid before dispatch.
          const applied = c.offer_in_effect ? String(c.offer_in_effect).replace(/\//g, '-').slice(0, 19) : null;
          const rows = rebidBy.get(c.duid) ?? [];
          const rb = rows.find((r) => r.offered_nem === applied) ?? rows.at(-1);
          const label = rb && rb.offered_nem === applied ? 'rebid in effect' : 'last rebid before dispatch';
          return `${c.duid}${c.station_name ? ` (${c.station_name})` : ''}: ${parts.filter(Boolean).join(', ')}` +
            (rb ? `; ${label} ${String(rb.offered_nem).slice(11, 16)}${rb.explanation ? ` "${clip(rb.explanation)}"` : ''}` : '');
        };
        const withdrew = firmCh.filter((c) => c.cheap_change_mw <= -20 || c.high_change_mw >= 20 || c.maxavail_change_mw <= -20);
        if (withdrew.length) {
          findings.push({
            fact: 'Capacity withdrawn or moved to higher prices since an hour earlier (excluding wind and solar): ' +
              withdrew.slice(0, 5).map((c) => describe(c, [
                c.cheap_change_mw <= -20 ? `${fmtMw(c.cheap_change_mw)} fewer at ≤${fmt$(CHEAP)}` : '',
                c.high_change_mw >= 20 ? `${fmtMw(c.high_change_mw)} more at ≥${fmt$(HIGH)}` : '',
                c.maxavail_change_mw <= -20 ? `availability down ${fmtMw(c.maxavail_change_mw)}` : '',
              ])).join('; ') + '. This compares the offers applied to the two intervals; it shows what changed, not why.',
            evidence: ['offer_changes', 'rebids'],
          });
        }
        const added = firmCh.filter((c) => c.cheap_change_mw >= 20).sort((a, b) => b.cheap_change_mw - a.cheap_change_mw);
        if (added.length) {
          findings.push({
            fact: `Capacity moved to ≤${fmt$(CHEAP)} since an hour earlier: ` +
              added.slice(0, 5).map((c) => describe(c, [
                `${fmtMw(c.cheap_change_mw)} more`,
                c.high_change_mw <= -20 ? `${fmtMw(c.high_change_mw)} fewer at ≥${fmt$(HIGH)}` : '',
              ])).join('; ') + '.',
            evidence: ['offer_changes', 'rebids'],
          });
        }
      }

      offers_near_price = nearPrice(o.now, rrp).slice(0, 10);
      if (offers_near_price.length) {
        const names = [...new Set(offers_near_price.map((x) => x.duid))].slice(0, 5);
        findings.push({
          fact: `Units with capacity offered within ${Math.round(NEAR_PRICE * 100)}% of the price: ${names.join(', ')}. ` +
            'These are candidates only: loss factors shift offer prices before dispatch compares them, and the price setter is not identified here.',
          evidence: ['offers_near_price'],
        });
      }
    }
  }

  const rebids = rebidRows.length ? summariseRebids(rebidRows) : null;
  if (rebidRows.length) {
    const capped = rebidRows.length >= REBID_CAP ? ' (capped; there were more)' : '';
    const vreCount = rebidRows.filter((r) => VARIABLE.has(String(r.fuel_group))).length;
    const latest = [...rebidRows].reverse()
      .filter((r) => !VARIABLE.has(String(r.fuel_group)))
      .filter((r, i, a) => a.findIndex((x) => x.duid === r.duid) === i)
      .slice(0, 5);
    findings.push({
      fact: `${rebids!.units} unit(s) in ${region} rebid energy offers in the 2 hours before dispatch for this interval: ${rebidRows.length} rebid(s)${capped}, ` +
        `${vreCount} of them by wind and solar. Latest from other units: ` +
        (latest.length
          ? latest.map((r) => `${r.duid} at ${String(r.offered_nem).slice(11, 16)}` +
              (r.rebid_category ? ` [${r.rebid_category}]` : '') + (r.explanation ? ` "${clip(r.explanation, 80)}"` : '')).join('; ')
          : 'none') +
        '. Rebid explanations are written by participants and not validated by AEMO.',
      evidence: ['rebids'],
    });
  } else if (loaded.dayoffer && (await bidDayLoaded(end))) {
    findings.push({ fact: `No energy rebids by ${region} units in the 2 hours before dispatch for this interval.`, evidence: ['rebids'] });
  } else {
    missing.push('Rebids: BIDDAYOFFER is not loaded for this trading day (daily reports carry offers only; rebids arrive with the monthly archive).');
  }

  return { findings, offers, offer_changes, offers_near_price, rebids, missing };
}
