// A throwaway Postgres in Docker, for the tests and the demo.
import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import pg from "pg";

const IMAGE = "postgres:18.7-alpine";
const READY_WITHIN_MS = 30_000;
const SETTINGS = [
  "-c", "max_prepared_transactions=5",
  // A background ANALYZE takes a transaction id and would hold the feed for a moment.
  "-c", "autovacuum=off",
];

export type Database = {
  url: string;
  pool: pg.Pool;
  /** Opens one named connection of its own, for a writer. */
  session(name: string): Promise<pg.Client>;
  /** Closes every connection, also those with an open transaction. */
  close(): Promise<void>;
};

export type Server = { createDatabase(): Promise<Database>; stop(): void };

/** Starts the container. It is removed by stop(), at exit, after an error and on Ctrl-C. */
export async function startPostgres(): Promise<Server> {
  try {
    execFileSync("docker", ["version"], { stdio: "ignore" });
  } catch {
    throw new Error("Docker is required, but no running Docker was found.");
  }
  const name = `commit-ordered-feed-${randomBytes(4).toString("hex")}`;
  const password = randomBytes(16).toString("hex");

  let stopped = false;
  const stop = () => {
    if (stopped) return;
    stopped = true;
    try {
      execFileSync("docker", ["rm", "--force", "--volumes", name], { stdio: "pipe" });
    } catch (error) {
      console.error(`Could not remove the container ${name}: ${(error as Error).message}`);
    }
  };
  try {
    execFileSync("docker", ["image", "inspect", IMAGE], { stdio: "ignore" });
  } catch {
    execFileSync("docker", ["pull", IMAGE], { stdio: ["ignore", "ignore", "inherit"] });
  }

  // Docker can finish a start whose command was killed, and leave a container behind. So the command gets
  // its own process group, out of reach of Ctrl-C, and a signal waits for its end before it removes the container.
  const run = spawn("docker", ["run", "--detach", "--pull", "never", "--name", name, "--env", "POSTGRES_PASSWORD",
    "--publish", "127.0.0.1::5432", IMAGE, ...SETTINGS],
    { detached: true, env: { ...process.env, POSTGRES_PASSWORD: password }, stdio: ["ignore", "ignore", "inherit"] });
  const started = new Promise<number | null>((resolve) => run.once("close", resolve));
  process.once("exit", stop);
  for (const [signal, code] of [["SIGHUP", 129], ["SIGINT", 130], ["SIGTERM", 143]] as const) {
    process.on(signal, () => void started.then(() => process.exit(code)));
  }
  if (await started !== 0) throw new Error("Docker could not start the Postgres container.");
  const address = execFileSync("docker", ["port", name, "5432/tcp"], { encoding: "utf8" }).trim();
  const url = (database: string) => `postgres://postgres:${password}@${address}/${database}`;
  await waitUntilReady(url("postgres"));

  let databases = 0;
  return {
    stop,
    async createDatabase() {
      const database = `example_${++databases}`;
      const admin = await connect(url("postgres"), "admin");
      await admin.query(`CREATE DATABASE ${database}`);
      await admin.end();

      const pool = new pg.Pool({ connectionString: url(database), application_name: "reader" });
      await pool.query(readFileSync(new URL("../schema.sql", import.meta.url), "utf8"));
      const sessions: pg.Client[] = [];
      return {
        url: url(database),
        pool,
        async session(sessionName) {
          const client = await connect(url(database), sessionName);
          sessions.push(client);
          return client;
        },
        async close() {
          await Promise.all(sessions.map((client) => client.end()));
          if (!pool.ended) await pool.end();
        },
      };
    },
  };
}

async function connect(connectionString: string, name: string): Promise<pg.Client> {
  const client = new pg.Client({ connectionString, application_name: name, connectionTimeoutMillis: 2_000 });
  await client.connect();
  return client;
}

async function waitUntilReady(url: string): Promise<void> {
  const deadline = Date.now() + READY_WITHIN_MS;
  for (;;) {
    try {
      return await (await connect(url, "ready")).end();
    } catch (cause) {
      if (Date.now() > deadline) {
        throw new Error(`Postgres did not accept connections within ${READY_WITHIN_MS / 1000} s.`, { cause });
      }
      await sleep(200);
    }
  }
}
