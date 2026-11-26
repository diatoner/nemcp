import { describe, expect, it } from 'vitest';
import { parseNotice } from '../src/ingest/notices.js';

const SAMPLE = `-------------------------------------------------------------------
                           MARKET NOTICE
-------------------------------------------------------------------

From :              AEMO
To   :              NEMITWEB1
Creation Date :     19/11/2026     20:31:55

-------------------------------------------------------------------

Notice ID               :         146504
Notice Type ID          :         RECLASSIFY CONTINGENCY
Notice Type Description :         Reclassify contingency events
Issue Date              :         19/11/2026
External Reference      :         Cancellation of the reclassification of a Non-Credible Contingency Event: Goonyella - North Goonyella Tee - Stoney Creek No. 7122 and Goonyella - Newlands No. 7155 132 kV lines in QLD due to lightning.

-------------------------------------------------------------------

Reason :

AEMO ELECTRICITY MARKET NOTICE

Refer to Market Notice 146448

Region: QLD

Cancellation time: 19/11/2026 2030 hrs
Constraint set(s) revoked: Q-SMCV_CVGYR_N-2

Manager NEM Real Time Operations

-------------------------------------------------------------------
END OF REPORT
-------------------------------------------------------------------
`;

describe('parseNotice', () => {
  const n = parseNotice(SAMPLE, 'test://R146504');
  it('reads header fields', () => {
    expect(n.NOTICEID).toBe('146504');
    expect(n.TYPEID).toBe('RECLASSIFY CONTINGENCY');
    expect(n.NOTICETYPE).toBe('Reclassify contingency events');
    expect(n.EFFECTIVEDATE).toBe('2026/11/19 20:31:55');
    expect(n.EXTERNALREFERENCE).toMatch(/^Cancellation of the reclassification/);
  });
  it('extracts regions, links and constraint sets', () => {
    expect(n.REGIONS).toBe('QLD1');
    expect(n.RELATED_NOTICE_IDS).toBe('146448');
    expect(n.CONSTRAINT_SETS).toBe('Q-SMCV_CVGYR_N-2');
  });
  it('strips the footer from the body', () => {
    expect(n.REASON.endsWith('Manager NEM Real Time Operations')).toBe(true);
  });
});
