// Type-level test of src/index.d.ts: it only has to compile (see the typecheck step in CI).

import { connect, Pool, QueryResult, Connection } from '../src/index';

async function driver(): Promise<void> {
  const conn: Connection = await connect('nusadb://u@127.0.0.1/nusadb');
  const plain: QueryResult = await conn.query('SELECT $1', [new Date()]);
  const id: number | null = plain.fields[0].precision;

  const { rows } = await conn.query<{ id: number }>('SELECT 1 AS id', null, { rowMode: 'object', timeout: 100 });
  const first: number = rows[0].id;

  for await (const row of conn.stream<{ id: number }>('SELECT 1 AS id', [], { rowMode: 'object', batchSize: 10 })) {
    row.id.toFixed();
  }

  const total: number = await conn.transaction(async (tx) => (await tx.query('SELECT 1')).rows.length, {
    isolation: 'serializable',
    readOnly: true,
  });
  // @ts-expect-error: not an isolation level
  await conn.transaction(async () => 1, { isolation: 'loose' });

  const stmt = await conn.prepare('SELECT $1');
  await stmt.execute([[1, 2], { a: 1 }, 1n, null]);
  await stmt.close();

  await conn.copyIn('COPY t FROM STDIN', process.stdin);
  const toStream: null = (await conn.copyOut('COPY t TO STDOUT', process.stdout)).data;
  const toBuffer: Buffer = (await conn.copyOut('COPY t TO STDOUT')).data;

  conn.on('notice', (notice) => notice.severity.toUpperCase());
  conn.on('notification', ({ channel }) => channel.length);
  conn.on('close', (reason) => reason.message);
  await conn.cancel();

  const pool = new Pool({ url: 'nusadb://u@h/d', maxSize: 2, onNotice: (notice) => notice.code });
  await pool.query('SELECT 1', [], { signal: new AbortController().signal });
  console.log(id, first, total, toStream, toBuffer);
}

void driver;
