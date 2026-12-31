# Commit-ordered feed

Many programs read a Postgres table as a feed: "give me everything newer than the last id". That reader loses rows. An id is given out when a row is written, but the row appears when its transaction commits. If row 1 commits after row 2, a reader that has already passed 2 never sees 1.

**What this example proves: every committed row reaches the reader, in an order that no late commit can break, and the feed says so when it has to wait.**

```mermaid
flowchart LR
  w1["writer A<br/>slow"] --> feed[("feed table<br/>xid, id, payload")]
  w2["writer B<br/>fast"] --> feed
  feed -->|"settled rows after the cursor"| reader["reader"]
  reader -->|"handler's work + cursor,<br/>one transaction"| pg[("same Postgres")]
  reader -->|"rows waiting, and for whom"| you["you"]
```

## Run it

You need Node 22.18 or newer and a running Docker. No API key, no account. The first run downloads the official `postgres:18.7-alpine` image.

```bash
npm ci
npm run demo
```

```
1. The late row: A writes row 1, B writes row 2 and commits, all poll, A commits, all poll
   usual reader: 2
   our reader:   1, 2

2. The long transaction: slow-report writes and stays open, three other rows commit
   while it is open: 0 handled, 3 waiting, held by slow-report (process 75), idle in transaction
   after its commit: 4 handled, 0 waiting

3. The crash: a reader is killed with SIGKILL inside the handler, a new one takes over
   table, same transaction: row 1; row 2
   log, outside of it:      row 1, attempt 1; row 2, attempt 1; row 1, attempt 2; row 2, attempt 2
```

The same claims as tests: `npm test`. Types: `npm run typecheck`. The demo and the tests start their own Postgres on a random local port and remove it at the end, also after an error or Ctrl-C.

## Use it

Load `schema.sql`, then write with a plain `INSERT INTO feed (payload) VALUES (...)` inside your own transaction.

```ts
const reader = new FeedReader(pool, 100); // pool is a pg.Pool, 100 is the limit of rows per round
await reader.add("invoices");             // starts before the first row; does nothing if it exists

const round = await reader.poll("invoices", async (rows, tx, attempt) => {
  for (const row of rows) await tx.query("INSERT INTO invoice (data) VALUES ($1)", [row.payload]);
});
```

`poll` does one round. There is no loop inside: you choose the pace. After an error, wait longer each time before you poll again.

| Result | Meaning |
|---|---|
| `handled` | rows handled in this round |
| `waiting` | committed rows that are not settled yet, counted up to the limit |
| `waitingCapped` | true when the count reached the limit: print "100 or more" |
| `holder` | process id, application name, state and start time of the oldest open transaction, or null |

- `handled: 0, waiting: 0` means "caught up".
- `handled: 0, waiting: 3` means "stuck behind someone", and `holder` says who.
- Rows waiting with `holder: null` means "holder unknown". A prepared transaction has no session, and a holder may finish during the lookup.
- A state or start time that your database user may not see is null, not guessed.
- If the database does not answer, `poll` throws. It never returns an empty round instead.

## The four rules

All four are in `src/reader.ts`, all tests in `test/feed.test.ts`. The check on `xid` is in `schema.sql`.

| Rule | Where | Test |
|---|---|---|
| **Read only settled rows.** A row is settled when its `xid`, the id of the transaction that wrote it, is below the oldest transaction still running. Nothing new can appear below that line. | `settled` in `READ` | A1, A3, A5, A6 |
| **Order and cursor are the pair `(xid, id)`.** A transaction can start first and take its id second, so a cursor with only the id loses rows even with the first rule. | `settled` in `READ` | A2, A11 |
| **The cursor moves in the handler's transaction,** and only if it is still where this reader found it. A crash undoes both. Of two processes with one reader name, the slower one gets an error and its database work is rolled back. | `poll`, `MOVE` | A7, A8, A9 |
| **Waiting is part of the answer.** Every poll says how many committed rows are held back and which session holds them. | `unsettled`, `holder` in `READ` | A4, A5, A10 |

`src/naive-reader.ts` is the usual reader. Test A1 runs both side by side, so you can see that the danger is real.

## What a restart guarantees

| Handler's work | After a crash |
|---|---|
| Written through the given transaction `tx` | each row counts exactly once |
| Anything outside it (mail, HTTP, a file) | may happen again, and `attempt` above 1 says so |

`attempt` is saved before the handler runs. Above 1 it means "these rows may have been handed out before". This can be a false alarm, if the crash came just before the handler. With one process per reader name and a limit that does not shrink, a repeat is always marked. Outside systems can drop repeats by `(xid, id)`, which never changes.

## Decisions and what they cost

- **Real Postgres in Docker.** The problem needs several real connections, and an in-process build allows only one. Cost: Docker is required.
- **Polling, not logical replication.** Replication gives the true order of commits, but it needs a server setting and a slot that can fill the disk. Cost: we wait for the slowest writer.
- **A safe order, not the order of commits.** Transactions come in the order in which they got their ids.
- **The table refuses a wrong `xid`.** A made-up id, a later update of a row, or old rows restored into another server could all lose rows quietly. Cost: a normal dump of this table cannot be restored.
- **Waiting rows are counted only up to the limit,** so a poll stays cheap. Cost: you may see "100 or more" instead of a number.
- **We never end the holder's session.** We name it, and a person decides. Cost: until then the feed stands still.
- **No rate limit.** This is a library without a network interface. One poll is one read by the primary key, which returns at most `limit` rows, and an empty poll writes nothing. One poll per second is 86,400 reads a day. A round with rows adds two small writes.

## Similar projects

The method is not new. What this example adds is small: the failure and the fix side by side, a wait that names its holder, and a test for each rule. I found no example with all three. As of 2026-12-31, from public pages and source; I ran none of this code.

- [Ordering in a Postgres outbox](https://event-driven.io/en/ordering_in_postgres_outbox/) by Oskar Dudycz (2022) is the article that explains this method, with the same pair as cursor.
- [Emmett](https://github.com/event-driven-io/emmett) is a TypeScript event store. Its Postgres reader uses the same condition and order. Use it if you want a full library.
- [postgresql-event-sourcing](https://github.com/eugene-khyst/postgresql-event-sourcing) is a Java example with the same condition. It warns that a long transaction pauses all event handlers.
- [pg-transactional-outbox](https://github.com/Zehelein/pg-transactional-outbox) is a TypeScript outbox with replication or polling. Its README says that polling orders only by creation date, which may not be unique.

## Limits

- **One slow writer anywhere on the server delays every reader,** even a writer in another database. We show it; we do not solve it. A long transaction that only reads does not delay the feed.
- **A slow handler is a slow writer too.** From its first write through `tx` until its commit, newer rows wait for all readers.
- The order is not the order of commits.
- "Exactly once" covers only work in the same Postgres, through the given transaction. The handler must not commit or roll back that transaction itself.
- A handler that always fails stops its reader. There is no skip and no dead-letter list.
- Do not lower the limit after a failed round. The first smaller round resets `attempt`, so the other rows of the failed round come back without a mark.
- The feed shows inserts into this table, not changes to other tables.
- Deleting rows before every reader has passed them loses them.
- Read from the main server. Replicas, and a move to another server by dump or logical replication, are not covered.
- The tests prove a killed reader, not a killed database. They run with autovacuum off. On a real server its work can hold the feed for a short time.

Left out on purpose: `LISTEN/NOTIFY`, sharing one feed between parallel workers and clean-up of old rows.

## License

MIT
