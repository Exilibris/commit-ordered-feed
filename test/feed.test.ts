import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import pg from "pg";
import { kill, READER, runOnce, startAndHold, WORK_TABLE } from "../src/crash-reader.ts";
import { NaiveReader } from "../src/naive-reader.ts";
import { startPostgres, type Database } from "../src/postgres.ts";
import { FeedReader, type Handler } from "../src/reader.ts";

const server = await startPostgres().catch((error: Error) => {
  console.error(error.message);
  process.exit(1);
});
after(() => server.stop());

/** One test in a new database. Tests run one after another: an open transaction would hold back the others. */
function check(name: string, body: (db: Database) => Promise<void>): void {
  test(name, { timeout: 20_000 }, async () => {
    const db = await server.createDatabase();
    try {
      await body(db);
    } finally {
      await db.close();
    }
  });
}

type Session = Pick<pg.Client, "query">;
const write = (session: Session, rows = 1) =>
  session.query("INSERT INTO feed (payload) SELECT to_jsonb(n) FROM generate_series(1, $1::int) AS n", [rows]);

async function readerOf(db: Database, limit?: number): Promise<FeedReader> {
  const reader = new FeedReader(db.pool, limit);
  await reader.add("r");
  return reader;
}

/** Polls once and returns the result together with the ids and the attempt that the handler saw. */
async function poll(reader: FeedReader) {
  const ids: string[] = [];
  let attempt = 0;
  const round = await reader.poll("r", async (rows, _tx, n) => {
    ids.push(...rows.map((row) => row.id));
    attempt = n;
  });
  return { ...round, ids, attempt };
}

const CAUGHT_UP = { handled: 0, waiting: 0, waitingCapped: false, holder: null, ids: [], attempt: 0 };

const doWork: Handler = async (rows, tx) => {
  await tx.query("INSERT INTO work SELECT unnest($1::bigint[])", [rows.map((row) => row.id)]);
};
const workDone = async (db: Database) =>
  (await db.pool.query<{ id: string }>("SELECT feed_id::text AS id FROM work ORDER BY feed_id")).rows.map((row) => row.id);
const savedReader = async (db: Database) =>
  (await db.pool.query("SELECT xid::text, id::text, attempt FROM feed_reader WHERE name = 'r'")).rows[0];

check("A1: a row that commits late reaches our reader and not the usual one", async (db) => {
  const [a, b] = [await db.session("a"), await db.session("b")];
  const naive = new NaiveReader(db.pool);
  const reader = await readerOf(db);
  await a.query("BEGIN");
  await write(a);
  await write(b);

  assert.deepEqual(await naive.poll(), ["2"]);
  assert.deepEqual((await poll(reader)).ids, []);
  await a.query("COMMIT");
  assert.deepEqual(await naive.poll(), []);
  assert.deepEqual((await poll(reader)).ids, ["1", "2"]);
  assert.deepEqual(await poll(reader), CAUGHT_UP);
});

check("A2: the older transaction takes the higher id and commits first", async (db) => {
  const [a, b] = [await db.session("a"), await db.session("b")];
  const reader = await readerOf(db);
  await a.query("BEGIN");
  await a.query("SELECT pg_current_xact_id()");
  await b.query("BEGIN");
  await write(b);
  await write(a);

  await a.query("COMMIT");
  assert.deepEqual((await poll(reader)).ids, ["2"]);
  await b.query("COMMIT");
  assert.deepEqual((await poll(reader)).ids, ["1"]);
  assert.deepEqual(await poll(reader), CAUGHT_UP);
});

check("A3: a row that is rolled back never appears and holds nothing", async (db) => {
  const a = await db.session("a");
  const reader = await readerOf(db);
  await a.query("BEGIN");
  await write(a);
  await a.query("ROLLBACK");
  await write(a);

  const round = await poll(reader);
  assert.deepEqual([round.ids, round.waiting, round.holder], [["2"], 0, null]);
  assert.deepEqual(await poll(reader), CAUGHT_UP);
});

check("A4: a wait is reported with its size and its holder", async (db) => {
  const [slow, fast] = [await db.session("slow-report"), await db.session("fast")];
  const reader = await readerOf(db);
  await slow.query("BEGIN");
  await write(slow);
  for (let n = 0; n < 3; n++) await write(fast);
  const { rows: [expected] } = await slow.query("SELECT pg_backend_pid() AS pid, now() AS since");

  const held = await poll(reader);
  assert.deepEqual(held, {
    ...CAUGHT_UP, waiting: 3,
    holder: { pid: expected.pid, application: "slow-report", state: "idle in transaction", since: expected.since },
  });
  const capped = await poll(new FeedReader(db.pool, 2));
  assert.deepEqual([capped.waiting, capped.waitingCapped], [2, true]);

  // Another database user sees who holds the feed, but not the state or the time.
  await db.pool.query("CREATE ROLE guest; GRANT SELECT ON feed, feed_reader TO guest");
  const guest = new pg.Pool({ connectionString: db.url, options: "-c role=guest" });
  const asGuest = await poll(new FeedReader(guest)).finally(() => guest.end());
  assert.deepEqual(asGuest.holder, { pid: expected.pid, application: "slow-report", state: null, since: null });

  await slow.query("COMMIT");
  const released = await poll(reader);
  assert.deepEqual([released.ids, released.waiting, released.holder], [["1", "2", "3", "4"], 0, null]);
});

check("A5: a prepared transaction holds the feed and has no session to name", async (db) => {
  const a = await db.session("a");
  const reader = await readerOf(db);
  await a.query("BEGIN");
  await write(a);
  await a.query("PREPARE TRANSACTION 'p'");
  try {
    await write(a);
    assert.deepEqual(await poll(reader), { ...CAUGHT_UP, waiting: 1 });
  } finally {
    await a.query("COMMIT PREPARED 'p'");
  }
  assert.deepEqual((await poll(reader)).ids, ["1", "2"]);
});

check("A6: a made-up xid and an update are refused", async (db) => {
  await write(db.pool);
  const refused = { code: "23514", constraint: "xid_is_the_writer" };
  await assert.rejects(db.pool.query("INSERT INTO feed (xid, payload) VALUES ('1', '{}')"), refused);
  await assert.rejects(db.pool.query("UPDATE feed SET payload = '{}'"), refused);
});

/** Kills a reader process with `crash`, runs a new one and checks what both left behind. */
async function crashAndRestart(db: Database, crash: (log: string) => Promise<void>): Promise<void> {
  const folder = await mkdtemp(join(tmpdir(), "commit-ordered-feed-"));
  try {
    const log = join(folder, "outside.log");
    await new FeedReader(db.pool).add(READER);
    await db.pool.query(WORK_TABLE);
    await write(db.pool, 2);
    await crash(log);
    await runOnce(db.url, log);
    assert.deepEqual(await workDone(db), ["1", "2"]);
    assert.deepEqual((await readFile(log, "utf8")).trim().split("\n"),
      ["row 1, attempt 1", "row 2, attempt 1", "row 1, attempt 2", "row 2, attempt 2"]);
  } finally {
    await rm(folder, { recursive: true });
  }
}

check("A7: SIGKILL inside the handler, then a new process", (db) =>
  crashAndRestart(db, async (log) => kill(await startAndHold(db.url, log))));

check("A7: SIGKILL after the handler, before the cursor has moved", (db) =>
  crashAndRestart(db, async (log) => {
    const child = await startAndHold(db.url, log);
    const lock = await db.session("lock");
    await lock.query("BEGIN");
    await lock.query("SELECT FROM feed_reader FOR UPDATE");
    child.stdin!.end();
    const blocked = "FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock'";
    while ((await db.pool.query(`SELECT ${blocked}`, [READER])).rowCount === 0) {
      if (child.exitCode !== null) throw new Error("The reader ended without waiting to move its cursor.");
      await sleep(20);
    }
    await kill(child);
    // Postgres notices a dead client only when it next talks to it, so end its session before the lock opens.
    await db.pool.query(`SELECT pg_terminate_backend(pid, 5000) ${blocked}`, [READER]);
    await lock.query("COMMIT");
  }));

check("A8: a handler that throws changes nothing, and the next poll marks the repeat", async (db) => {
  const reader = await readerOf(db);
  await db.pool.query(WORK_TABLE);
  await write(db.pool, 2);
  const failing: Handler = async (rows, tx, attempt) => {
    await doWork(rows, tx, attempt);
    throw new Error("the handler failed");
  };
  await assert.rejects(reader.poll("r", failing), /the handler failed/);
  assert.deepEqual(await savedReader(db), { xid: "0", id: "0", attempt: 1 });
  assert.deepEqual(await workDone(db), []);

  let seen = 0;
  await reader.poll("r", async (rows, tx, attempt) => {
    seen = attempt;
    await doWork(rows, tx, attempt);
  });
  assert.equal(seen, 2);
  assert.deepEqual(await workDone(db), ["1", "2"]);
  assert.deepEqual(await poll(reader), CAUGHT_UP);
  await write(db.pool);
  assert.equal((await poll(reader)).attempt, 1);
});

check("A9: of two readers with one name, one wins and the other is undone", async (db) => {
  const reader = await readerOf(db);
  await db.pool.query(WORK_TABLE);
  await write(db.pool, 2);
  let inside = 0;
  let open = () => {};
  const bothInside = new Promise<void>((resolve) => (open = resolve));
  const handler: Handler = async (rows, tx, attempt) => {
    if (++inside === 2) open();
    await bothInside;
    await doWork(rows, tx, attempt);
  };
  const results = await Promise.allSettled([reader.poll("r", handler), reader.poll("r", handler)]);
  assert.deepEqual(results.map((result) => result.status).sort(), ["fulfilled", "rejected"]);
  assert.match(String(results.find((result) => result.status === "rejected")?.reason), /another process/);
  assert.deepEqual(await workDone(db), ["1", "2"]);
});

check("A10: no answer is an error, never an empty round", async (db) => {
  const reader = await readerOf(db);
  await assert.rejects(reader.poll("nobody", doWork), /Unknown reader "nobody"/);

  await write(db.pool);
  const lost = reader.poll("r", async (_rows, tx) => {
    const { rows: [own] } = await tx.query("SELECT pg_backend_pid() AS pid");
    await db.pool.query("SELECT pg_terminate_backend($1, 5000)", [own.pid]);
  });
  await assert.rejects(lost);
  const next = await poll(reader);
  assert.deepEqual([next.ids, next.attempt], [["1"], 2]);

  await db.pool.end();
  await assert.rejects(reader.poll("r", doWork));
});

check("A11: more rows than the limit, several from one transaction", async (db) => {
  const a = await db.session("a");
  const reader = await readerOf(db, 2);
  await a.query("BEGIN");
  await write(a, 4);
  await a.query("SAVEPOINT s");
  await write(a);
  await a.query("COMMIT");
  await write(a, 2);

  const batches: string[][] = [];
  for (let round = await poll(reader); round.handled > 0; round = await poll(reader)) batches.push(round.ids);
  assert.deepEqual(batches, [["1", "2"], ["3", "4"], ["5", "6"], ["7"]]);
});
