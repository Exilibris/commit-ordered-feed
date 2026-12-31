// The usual reader, as the control: "everything newer than the last id". It loses rows that commit late.
import type { Pool } from "pg";

export class NaiveReader {
  readonly #pool: Pool;
  #lastId = "0";

  constructor(pool: Pool) {
    this.#pool = pool;
  }

  /** Returns the ids of the new rows. */
  async poll(): Promise<string[]> {
    const { rows } = await this.#pool.query<{ id: string }>(
      "SELECT id::text AS id FROM feed WHERE id > $1 ORDER BY feed.id LIMIT 100", [this.#lastId]);
    this.#lastId = rows.at(-1)?.id ?? this.#lastId;
    return rows.map((row) => row.id);
  }
}
