CREATE TABLE feed (
  xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
  id bigint GENERATED ALWAYS AS IDENTITY,
  payload jsonb NOT NULL,
  PRIMARY KEY (xid, id),
  -- Refuses a made-up id, an update of an old row and a restore into another server.
  -- Each of them could put a row behind a reader that has already passed.
  CONSTRAINT xid_is_the_writer CHECK (xid = pg_current_xact_id())
);

CREATE TABLE feed_reader (
  name text PRIMARY KEY,
  -- The cursor: the last row this reader has handled. The default is before the first row.
  xid xid8 NOT NULL DEFAULT '0',
  id bigint NOT NULL DEFAULT 0,
  -- How often the rows after the cursor were given to the handler.
  attempt integer NOT NULL DEFAULT 0
);
