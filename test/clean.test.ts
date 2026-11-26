import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { cleanAemoCsv } from '../src/ingest/mmsdm.js';

const dir = mkdtempSync(join(tmpdir(), 'nem-clean-'));
let i = 0;
const raw = (lines: string[]) => {
  const p = join(dir, `raw-${i++}.csv`);
  writeFileSync(p, lines.join('\n') + '\n');
  return p;
};

describe('cleanAemoCsv', () => {
  it('keeps D rows, drops prefix columns, records source lines', async () => {
    const p = raw([
      'C,NEMP.WORLD,PUBLIC_ARCHIVE#DISPATCHPRICE,AEMO,PUBLIC',
      'I,DISPATCH,PRICE,5,SETTLEMENTDATE,REGIONID,RRP',
      'D,DISPATCH,PRICE,5,"2026/09/01 00:05:00",SA1,"1,234.5"',
      'D,DISPATCH,PRICE,5,"2026/09/01 00:05:00",VIC1,-3',
      'C,"END OF REPORT",4',
    ]);
    const out = `${p}.clean.csv`;
    expect(await cleanAemoCsv(p, out)).toEqual({ columns: ['SETTLEMENTDATE', 'REGIONID', 'RRP'], rows: 2 });
    expect(readFileSync(out, 'utf8').trim().split('\n')).toEqual([
      '"SETTLEMENTDATE","REGIONID","RRP","SOURCE_ROW"',
      '"2026/09/01 00:05:00","SA1","1,234.5","3"',
      '"2026/09/01 00:05:00","VIC1","-3","4"',
    ]);
  });

  it('rejects a second I row', async () => {
    const p = raw(['I,A,B,1,X', 'D,A,B,1,1', 'I,A,C,1,Y']);
    await expect(cleanAemoCsv(p, `${p}.clean.csv`)).rejects.toThrow(/Second I row/);
  });
});

describe('cleanAemoCsv streaming + filter', () => {
  it('reads a stream and keeps only matching rows, with original line numbers', async () => {
    const { Readable } = await import('node:stream');
    const src = Readable.from([
      'C,NEMP.WORLD,X,AEMO,PUBLIC\n',
      'I,BID,BIDPEROFFER_D,3,DUID,BIDTYPE,MAXAVAIL\n',
      'D,BID,BIDPEROFFER_D,3,GAS1,RAISE6SEC,10\n',
      'D,BID,BIDPEROFFER_D,3,GAS1,ENERGY,300\n',
      'D,BID,BIDPEROFFER_D,3,BAT1,LOWER6SEC,5\n',
      'D,BID,BIDPEROFFER_D,3,BAT1,ENERGY,50\n',
    ]);
    const out = join(dir, 'stream.clean.csv');
    expect(await cleanAemoCsv(src, out, { column: 'BIDTYPE', value: 'ENERGY' })).toEqual({ columns: ['DUID', 'BIDTYPE', 'MAXAVAIL'], rows: 2 });
    expect(readFileSync(out, 'utf8').trim().split('\n')).toEqual([
      '"DUID","BIDTYPE","MAXAVAIL","SOURCE_ROW"',
      '"GAS1","ENERGY","300","4"',
      '"BAT1","ENERGY","50","6"',
    ]);
  });
});

describe('splitAemoCsv', () => {
  it('extracts chosen tables from a multi-table report, filtered, with source lines', async () => {
    const { splitAemoCsv } = await import('../src/ingest/mmsdm.js');
    const p = raw([
      'C,NEMP.WORLD,BIDMOVE_COMPLETE,AEMO,PUBLIC',
      'I,BID,BIDDAYOFFER_D,2,SETTLEMENTDATE,DUID,BIDTYPE,PRICEBAND1',
      'D,BID,BIDDAYOFFER_D,2,"2026/11/09 00:00:00",GAS1,ENERGY,-1000',
      'D,BID,BIDDAYOFFER_D,2,"2026/11/09 00:00:00",GAS1,RAISE6SEC,0',
      'I,BID,BIDPEROFFER_D,3,DUID,BIDTYPE,INTERVAL_DATETIME,MAXAVAIL',
      'D,BID,BIDPEROFFER_D,3,GAS1,ENERGY,"2026/11/09 12:10:00",300',
      'D,BID,BIDPEROFFER_D,3,GAS1,LOWER6SEC,"2026/11/09 12:10:00",10',
      'I,BID,OTHERTABLE,1,X',
      'D,BID,OTHERTABLE,1,1',
      'C,"END OF REPORT",10',
    ]);
    const a = `${p}.a.csv`, b = `${p}.b.csv`;
    const keep = { column: 'BIDTYPE', value: 'ENERGY' };
    const res = await splitAemoCsv(p, { BIDDAYOFFER_D: { cleanPath: a, keep }, BIDPEROFFER_D: { cleanPath: b, keep } });
    expect(res.tables.BIDDAYOFFER_D).toEqual({ columns: ['SETTLEMENTDATE', 'DUID', 'BIDTYPE', 'PRICEBAND1'], rows: 1 });
    expect(res.tables.BIDPEROFFER_D!.rows).toBe(1);
    expect(res.seen).toContain('OTHERTABLE');
    expect(readFileSync(b, 'utf8').trim().split('\n')).toEqual([
      '"DUID","BIDTYPE","INTERVAL_DATETIME","MAXAVAIL","SOURCE_ROW"',
      '"GAS1","ENERGY","2026/11/09 12:10:00","300","6"',
    ]);
  });

  it('reports a missing table as null', async () => {
    const { splitAemoCsv } = await import('../src/ingest/mmsdm.js');
    const p = raw(['I,BID,OTHER,1,X', 'D,BID,OTHER,1,1']);
    const res = await splitAemoCsv(p, { BIDPEROFFER_D: { cleanPath: `${p}.x.csv` } });
    expect(res.tables.BIDPEROFFER_D).toBeNull();
  });
});
