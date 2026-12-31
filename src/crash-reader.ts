// A reader process to kill. It writes its rows through the transaction, adds them to an outside log,
// and then stays inside the handler until its input closes.
//   DATABASE_URL=... node src/crash-reader.ts <log file>
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { realpathSync } from "node:fs";
import { appendFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { FeedReader } from "./reader.ts";

const FILE = fileURLToPath(import.meta.url);

export const READER = "crash-reader";
/** No unique key, because a key would hide repeated rows. */
export const WORK_TABLE = "CREATE TABLE work (feed_id bigint NOT NULL)";

function start(url: string, log: string, input: "pipe" | "ignore"): ChildProcess {
  return spawn(process.execPath, [FILE, log],
    { env: { ...process.env, DATABASE_URL: url }, stdio: [input, "pipe", "inherit"] });
}

/** Starts a reader and returns it when it is inside the handler, with its work written and not committed. */
export async function startAndHold(url: string, log: string): Promise<ChildProcess> {
  const child = start(url, log, "pipe");
  const first = await Promise.race([once(child.stdout!, "data"), once(child, "exit").then(() => null)]);
  if (!first) throw new Error("The reader ended before it reached the handler.");
  return child;
}

export async function kill(child: ChildProcess): Promise<void> {
  const exit = once(child, "exit");
  child.kill("SIGKILL");
  await exit;
}

/** Runs a reader for one round, to its end. */
export async function runOnce(url: string, log: string): Promise<void> {
  const [code] = await once(start(url, log, "ignore"), "exit");
  if (code !== 0) throw new Error(`The reader ended with code ${code}.`);
}

if (process.argv[1] && realpathSync(process.argv[1]) === FILE) {
  const log = process.argv[2];
  if (!log || !process.env.DATABASE_URL) throw new Error("Usage: DATABASE_URL=... node src/crash-reader.ts <log file>");
  const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, application_name: READER });
  await new FeedReader(pool).poll(READER, async (rows, tx, attempt) => {
    await tx.query("INSERT INTO work SELECT unnest($1::bigint[])", [rows.map((row) => row.id)]);
    await appendFile(log, rows.map((row) => `row ${row.id}, attempt ${attempt}\n`).join(""));
    console.log("inside the handler");
    for await (const _ of process.stdin);
  });
  await pool.end();
}
