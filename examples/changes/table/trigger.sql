-- A table of changes a trigger keeps: one row per change to `orders`, written in the same
-- transaction. shapeshift reads it to its settled horizon (`source.postgres.horizon: true`,
-- Postgres 13 or later): see orders.yaml.

create table orders_changes (
  seq   bigint generated always as identity primary key,  -- the change's version
  txid  xid8   not null default pg_current_xact_id(),       -- its transaction: the horizon reads by it
  op    text   not null,                                    -- c, u or d
  id    bigint not null,                                    -- the key changed
  row   jsonb  not null,                                    -- the row after it (as it was, for a delete)
  at    timestamptz not null default clock_timestamp()
);
-- `seq`'s sequence caches one number per session (`CACHE 1`, the default). A larger cache hands
-- a session numbers lower than ones other sessions have committed: keep it at 1.

-- A run reads `txid` from its position up to the horizon, in `(txid, seq)` order, and counts
-- what waits past the horizon for its log: both a range of this index, not the whole table.
create index orders_changes_txid on orders_changes (txid, seq);

-- `set search_path from current`: the function finds `orders_changes` where it was created,
-- whatever path the session that changes `orders` runs with. It runs as that session's role:
-- each role that changes `orders` needs INSERT on `orders_changes`. Or declare it `security
-- definer`, owned by the table's owner (its search_path pinned, as here).
create function orders_changed() returns trigger language plpgsql
  set search_path from current as $$
begin
  -- After the change to `orders`, with its row locked: two changes to one key draw their `seq`
  -- in the order their transactions commit, which is what lets `seq` version them.
  if tg_op = 'DELETE' then
    insert into orders_changes (op, id, row) values ('d', old.id, to_jsonb(old));
  else
    insert into orders_changes (op, id, row)
      values (case tg_op when 'INSERT' then 'c' else 'u' end, new.id, to_jsonb(new));
  end if;
  return null;
end $$;

create trigger orders_changes_trg after insert or update or delete on orders
  for each row execute function orders_changed();
-- TRUNCATE fires no row trigger: it writes no change, and the table it is applied to keeps its
-- rows. Delete instead, or read the table again into a new one.

-- Its retention is the owner's. Delete only what every reader has passed: rows whose `txid` is
-- below the one the table's position records (shapeshift never deletes from the source).
--   delete from orders_changes where txid < '<the position''s txid>'::xid8;
