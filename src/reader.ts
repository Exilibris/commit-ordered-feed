import type { Pool, PoolClient } from "pg";

/** Ids are strings, because they can be larger than a JavaScript number can hold. */
export type Row = { xid: string; id: string; payload: unknown };

/** The oldest open transaction. State and start are null when this database user may not see them. */
export type Holder = { pid: number; application: string | null; state: string | null; since: Date | null };

export type Round = {
  handled: number;
  /** Committed rows that are not settled yet, counted up to the limit. */
  waiting: number;
  /** True when the count reached the limit: there may be more. */
  waitingCapped: boolean;
  /** Null when nothing waits, or when the holder cannot be named. */
  holder: Holder | null;
};

/** Work done through `tx` commits together with the cursor. An `attempt` above 1 marks a possible repeat. */
export type Handler = (rows: Row[], tx: Pick<PoolClient, "query">, attempt: number) => Promise<void>;

// Rules 1, 2 and 4 in one statement, so the line, the rows and the waiting facts share one snapshot.
// Every transaction below the line has ended, and new ones only start above it.
// The holder comes from the live session list, so it can be gone by then. It must match exactly: no guess.
const READ = `
  WITH line AS MATERIALIZED (SELECT pg_snapshot_xmin(pg_current_snapshot()) AS xid),
  reader AS MATERIALIZED (SELECT xid, id FROM feed_reader WHERE name = $1),
  settled AS (
    SELECT xid, id, payload FROM feed
    WHERE (xid, id) > ((SELECT xid FROM reader), (SELECT id FROM reader))
      AND xid < (SELECT xid FROM line)
    ORDER BY xid, id LIMIT $2::int
  ),
  unsettled AS (
    SELECT count(*)::int AS waiting FROM (
      SELECT FROM feed WHERE xid >= (SELECT xid FROM line) ORDER BY xid, id LIMIT $2::int
    ) AS capped
  ),
  holder AS (
    SELECT pid, application_name, state, xact_start FROM pg_stat_activity
    WHERE backend_xid = (SELECT xid::xid FROM line) LIMIT 1
  )
  SELECT reader.xid::text AS cursor_xid, reader.id::text AS cursor_id, unsettled.waiting,
    holder.pid, holder.application_name, holder.state, holder.xact_start,
    settled.xid::text AS xid, settled.id::text AS id, settled.payload
  FROM reader CROSS JOIN unsettled
  LEFT JOIN holder ON unsettled.waiting > 0
  LEFT JOIN settled ON true
  ORDER BY settled.xid, settled.id`;

// One line per settled row, or a single line with empty row columns.
type Line = {
  cursor_xid: string; cursor_id: string; waiting: number;
  pid: number | null; application_name: string | null; state: string | null; xact_start: Date | null;
  xid: string | null; id: string | null; payload: unknown;
};

const STILL_THERE = "name = $1 AND (xid, id) = ($2::xid8, $3::bigint)";
const START = `UPDATE feed_reader SET attempt = attempt + 1 WHERE ${STILL_THERE} RETURNING attempt`;
const MOVE = `UPDATE feed_reader SET xid = $4::xid8, id = $5::bigint, attempt = 0 WHERE ${STILL_THERE}`;

export class FeedReader {
  readonly #pool: Pool;
  readonly #limit: number;

  constructor(pool: Pool, limit = 100) {
    if (!Number.isInteger(limit) || limit < 1) throw new RangeError("limit must be a whole number above 0");
    this.#pool = pool;
    this.#limit = limit;
  }

  /** Adds a reader that starts before the first row. An existing reader stays where it is. */
  async add(name: string): Promise<void> {
    await this.#pool.query("INSERT INTO feed_reader (name) VALUES ($1) ON CONFLICT (name) DO NOTHING", [name]);
  }

  /** Does one round. It throws when the database does not answer or the handler fails. */
  async poll(name: string, handler: Handler): Promise<Round> {
    const { rows: lines } = await this.#pool.query<Line>(READ, [name, this.#limit]);
    const facts = lines[0];
    if (!facts) throw new Error(`Unknown reader "${name}". Add it first.`);

    const rows = lines.flatMap(({ xid, id, payload }) => (xid === null || id === null ? [] : [{ xid, id, payload }]));
    const round: Round = {
      handled: rows.length,
      waiting: facts.waiting,
      waitingCapped: facts.waiting === this.#limit,
      holder: facts.pid === null ? null
        : { pid: facts.pid, application: facts.application_name, state: facts.state, since: facts.xact_start },
    };
    const last = rows.at(-1);
    if (!last) return round;

    // Committed before the handler runs, so a crash inside the handler leaves its mark.
    const cursor = [name, facts.cursor_xid, facts.cursor_id];
    const { rows: [started] } = await this.#pool.query<{ attempt: number }>(START, cursor);
    if (!started) throw movedByAnother(name);

    // Rule 3: the handler's work and the cursor commit together or not at all.
    await this.#transaction(async (tx) => {
      await handler(rows, tx, started.attempt);
      const { rowCount } = await tx.query(MOVE, [...cursor, last.xid, last.id]);
      if (rowCount !== 1) throw movedByAnother(name);
    });
    return round;
  }

  async #transaction(work: (tx: PoolClient) => Promise<void>): Promise<void> {
    const client = await this.#pool.connect();
    // A lost connection makes the next query fail. Without a listener it would also end the process.
    const onError = () => {};
    client.on("error", onError);
    let broken = false;
    try {
      await client.query("BEGIN");
      await work(client);
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK").catch(() => { broken = true; });
      throw error;
    } finally {
      client.release(broken);
      client.off("error", onError);
    }
  }
}

function movedByAnother(name: string): Error {
  return new Error(`Reader "${name}" was moved by another process. This round is undone.`);
}
