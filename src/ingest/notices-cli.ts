import { DuckDBInstance } from '@duckdb/node-api';
import { ingestNotices } from './notices.js';

const conn = await (await DuckDBInstance.create(':memory:')).connect();
const n = await ingestNotices(conn);
console.error(`market notices: ${n} new`);
