"""Publish source state changes and immutable CDC events atomically."""

from psycopg import sql
from psycopg.types.json import Jsonb

from commerceflow.contract import parse_event
from commerceflow.pipeline import KINDS, connect

PUBLICATION = "commerceflow_outbox"
REPLICATION_ROLE = "commerceflow_cdc"
OUTBOX_DDL = """
CREATE SCHEMA IF NOT EXISTS store;
CREATE TABLE IF NOT EXISTS store.entity_state (
    kind text NOT NULL,
    entity_id text NOT NULL,
    changed_at timestamptz NOT NULL,
    event_id text COLLATE "C" NOT NULL,
    state jsonb NOT NULL,
    PRIMARY KEY (kind, entity_id)
);
CREATE TABLE IF NOT EXISTS store.outbox (
    event_id text PRIMARY KEY,
    event_body jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
"""


def initialize_source(dsn: str, replication_password: str | None = None) -> None:
    with connect(dsn) as connection:
        connection.execute("SELECT pg_advisory_xact_lock(6034107116)")
        connection.execute(OUTBOX_DDL)
        if not connection.execute(
            "SELECT 1 FROM pg_publication WHERE pubname = %s", (PUBLICATION,)
        ).fetchone():
            connection.execute(
                "CREATE PUBLICATION commerceflow_outbox FOR TABLE store.outbox "
                "WITH (publish = 'insert')"
            )
        if replication_password:
            role = sql.Identifier(REPLICATION_ROLE)
            existing = connection.execute(
                "SELECT rolcanlogin, rolreplication, rolsuper FROM pg_roles WHERE rolname = %s",
                (REPLICATION_ROLE,),
            ).fetchone()
            if existing is None:
                connection.execute(
                    sql.SQL("CREATE ROLE {} LOGIN REPLICATION PASSWORD {}").format(
                        role, sql.Literal(replication_password)
                    )
                )
            elif existing != (True, True, False):
                raise ValueError(
                    "The configured CDC login must be a non-superuser replication role"
                )
            connection.execute(sql.SQL("GRANT USAGE ON SCHEMA store TO {}").format(role))
            connection.execute(sql.SQL("GRANT SELECT ON store.outbox TO {}").format(role))


def publish(dsn: str, raw_events, *, inject_failure: bool = False) -> int:
    count = 0
    with connect(dsn) as connection:
        for raw in raw_events:
            original, normalized = parse_event(raw.decode("utf-8"))
            event_id, kind = original["event_id"], original["kind"]
            inserted = connection.execute(
                "INSERT INTO store.outbox(event_id,event_body) VALUES (%s,%s) "
                "ON CONFLICT DO NOTHING RETURNING 1",
                (event_id, Jsonb(original)),
            ).fetchone()
            if not inserted:
                existing = connection.execute(
                    "SELECT event_body FROM store.outbox WHERE event_id = %s", (event_id,)
                ).fetchone()[0]
                if existing != original:
                    raise ValueError(f"Source event ID already has different contents: {event_id}")
                continue
            state = normalized["payload"]
            connection.execute(
                """
                INSERT INTO store.entity_state (kind, entity_id, changed_at, event_id, state)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (kind, entity_id) DO UPDATE
                SET changed_at = excluded.changed_at, event_id = excluded.event_id,
                    state = excluded.state
                WHERE (excluded.changed_at, excluded.event_id)
                    > (store.entity_state.changed_at, store.entity_state.event_id)
                """,
                (kind, state[KINDS[kind]], normalized["occurred_at"], event_id, Jsonb(state)),
            )
            count += 1
        if inject_failure:
            raise RuntimeError("Injected source failure before commit")
    return count
