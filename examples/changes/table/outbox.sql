-- An outbox the application writes itself: read exactly as the trigger's table (trigger.sql),
-- with orders.yaml naming `orders_outbox` as its table.

create table orders_outbox (
  seq   bigint generated always as identity primary key,
  txid  xid8   not null default pg_current_xact_id(),
  op    text   not null,
  id    bigint not null,
  row   jsonb  not null,
  at    timestamptz not null default clock_timestamp()
);
create index orders_outbox_txid on orders_outbox (txid, seq);

-- In the application, the change and its outbox row in one transaction, the outbox row after
-- the change (its row then locked, so two changes to one key draw `seq` in commit order):
--
--   begin;
--   update orders set status = 'shipped' where id = 42;
--   insert into orders_outbox (op, id, row)
--     select 'u', id, to_jsonb(o) from orders o where id = 42;
--   commit;
--
-- An outbox row written before its change, or in another transaction, breaks that order: a
-- later change to the key could draw a lower `seq`.
