import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { kill, READER, runOnce, startAndHold, WORK_TABLE } from "./crash-reader.ts";
import { NaiveReader } from "./naive-reader.ts";
import { startPostgres, type Database } from "./postgres.ts";
import { FeedReader, type Round } from "./reader.ts";

const WRITE = "INSERT INTO feed (payload) VALUES ('{}')";

async function lateRow(db: Database): Promise<void> {
  console.log("1. The late row: A writes row 1, B writes row 2 and commits, all poll, A commits, all poll");
  const [a, b] = [await db.session("A"), await db.session("B")];
  const naive = new NaiveReader(db.pool);
  const ours = new FeedReader(db.pool);
  await ours.add("demo");
  const seen = { naive: [] as string[], ours: [] as string[] };
  const pollBoth = async () => {
    seen.naive.push(...await naive.poll());
    await ours.poll("demo", async (rows) => { seen.ours.push(...rows.map((row) => row.id)); });
  };
  await a.query("BEGIN");
  await a.query(WRITE);
  await b.query(WRITE);
  await pollBoth();
  await a.query("COMMIT");
  await pollBoth();
  console.log(`   usual reader: ${seen.naive.join(", ")}`);
  console.log(`   our reader:   ${seen.ours.join(", ")}`);
}

async function longTransaction(db: Database): Promise<void> {
  console.log("\n2. The long transaction: slow-report writes and stays open, three other rows commit");
  const [slow, fast] = [await db.session("slow-report"), await db.session("fast")];
  const reader = new FeedReader(db.pool);
  await reader.add("demo");
  await slow.query("BEGIN");
  await slow.query(WRITE);
  for (let n = 0; n < 3; n++) await fast.query(WRITE);
  console.log(`   while it is open: ${describe(await reader.poll("demo", async () => {}))}`);
  await slow.query("COMMIT");
  console.log(`   after its commit: ${describe(await reader.poll("demo", async () => {}))}`);
}

function describe({ handled, waiting, waitingCapped, holder }: Round): string {
  const counts = `${handled} handled, ${waiting}${waitingCapped ? " or more" : ""} waiting`;
  if (waiting === 0) return counts;
  if (!holder) return `${counts}, holder unknown`;
  return `${counts}, held by ${holder.application || "a session without a name"} `
    + `(process ${holder.pid}), ${holder.state ?? "state unknown"}`;
}

async function crash(db: Database): Promise<void> {
  console.log("\n3. The crash: a reader is killed with SIGKILL inside the handler, a new one takes over");
  const folder = await mkdtemp(join(tmpdir(), "commit-ordered-feed-"));
  try {
    const log = join(folder, "outside.log");
    await new FeedReader(db.pool).add(READER);
    await db.pool.query(WORK_TABLE);
    for (let n = 0; n < 2; n++) await db.pool.query(WRITE);
    await kill(await startAndHold(db.url, log));
    await runOnce(db.url, log);
    const { rows } = await db.pool.query<{ feed_id: string }>("SELECT feed_id FROM work ORDER BY feed_id");
    console.log(`   table, same transaction: ${rows.map((row) => `row ${row.feed_id}`).join("; ")}`);
    console.log(`   log, outside of it:      ${(await readFile(log, "utf8")).trim().replaceAll("\n", "; ")}`);
  } finally {
    await rm(folder, { recursive: true });
  }
}

try {
  const server = await startPostgres();
  for (const scene of [lateRow, longTransaction, crash]) {
    const db = await server.createDatabase();
    await scene(db);
    await db.close();
  }
  server.stop();
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exit(1);
}
