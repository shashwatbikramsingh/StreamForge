"""Add B-tree index on public.processed_events(ingested_at) concurrently for analytics queries.

Justified by AnalyticsService.get_metrics_overview(time_basis='ingested_at'),
which filters processed_events with range predicates on ingested_at. Uses
CREATE INDEX CONCURRENTLY / DROP INDEX CONCURRENTLY inside Alembic's
autocommit_block() so live production writes are never blocked by SHARE locks.
Validates the complete index definition (schema, relation kind, target table,
access method, non-unique/non-primary flags, non-partial, non-expression,
ASC/NULLS LAST indoptions, timestamptz_ops opclass, empty collations, and
canonical pg_get_indexdef()) in BOTH online mode AND emitted offline (--sql)
scripts during both upgrade() and downgrade() so unrelated, partial, or
altered objects are never silently kept or dropped.

Revision ID: 0002_ingested_at_idx
Revises: 0001_baseline
Create Date: 2026-12-02 12:35:00
"""

from __future__ import annotations

from typing import Any, Sequence, Union

from alembic import context, op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "0002_ingested_at_idx"
down_revision: Union[str, Sequence[str], None] = "0001_baseline"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_EXPECTED_INDEX_DEF = (
    "CREATE INDEX idx_processed_events_ingested_at "
    "ON public.processed_events USING btree (ingested_at)"
)

_INSPECT_INDEX_SQL = sa.text(
    """
    SELECT
        c.relkind,
        t.relname AS table_name,
        am.amname AS access_method,
        i.indisunique,
        i.indisprimary,
        i.indisvalid,
        i.indnatts,
        (i.indpred IS NOT NULL) AS is_partial,
        (i.indexprs IS NOT NULL) AS is_expression,
        ARRAY(
            SELECT opt::int2
            FROM unnest(i.indoption::int2[]) WITH ORDINALITY AS o(opt, ord)
            ORDER BY o.ord
        ) AS indoptions,
        ARRAY(
            SELECT a.attname
            FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
            JOIN pg_attribute a
              ON a.attrelid = t.oid
             AND a.attnum = k.attnum
            ORDER BY k.ord
        ) AS index_columns,
        ARRAY(
            SELECT oc.opcname
            FROM unnest(i.indclass::oid[]) WITH ORDINALITY AS c_op(opcid, ord)
            JOIN pg_opclass oc ON oc.oid = c_op.opcid
            ORDER BY c_op.ord
        ) AS opclasses,
        ARRAY(
            SELECT COALESCE(co.collname, '')
            FROM unnest(i.indcollation::oid[]) WITH ORDINALITY AS c_col(collid, ord)
            LEFT JOIN pg_collation co ON co.oid = c_col.collid
            ORDER BY c_col.ord
        ) AS collations,
        pg_get_indexdef(c.oid) AS indexdef
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_index i ON i.indexrelid = c.oid
    LEFT JOIN pg_class t ON t.oid = i.indrelid
    LEFT JOIN pg_am am ON am.oid = c.relam
    WHERE n.nspname = 'public'
      AND c.relname = 'idx_processed_events_ingested_at';
    """
)


def _offline_ownership_guard_sql(*, phase: str, reject_invalid: bool) -> str:
    """Build standalone PostgreSQL DO block enforcing index ownership during offline SQL execution."""
    invalid_branch = ""
    if reject_invalid:
        invalid_branch = """
    IF NOT v_rec.indisvalid THEN
        RAISE EXCEPTION 'Existing invalid index public.idx_processed_events_ingested_at detected during offline upgrade; run DROP INDEX CONCURRENTLY IF EXISTS public.idx_processed_events_ingested_at before applying.';
    END IF;"""

    return f"""
DO $sf_guard$
DECLARE
    v_rec RECORD;
    v_owned BOOLEAN;
BEGIN
    SELECT
        c.relkind,
        t.relname AS table_name,
        am.amname AS access_method,
        i.indisunique,
        i.indisprimary,
        i.indisvalid,
        i.indnatts,
        (i.indpred IS NOT NULL) AS is_partial,
        (i.indexprs IS NOT NULL) AS is_expression,
        ARRAY(
            SELECT opt::int2
            FROM unnest(i.indoption::int2[]) WITH ORDINALITY AS o(opt, ord)
            ORDER BY o.ord
        ) AS indoptions,
        ARRAY(
            SELECT a.attname::text
            FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
            JOIN pg_attribute a
              ON a.attrelid = t.oid
             AND a.attnum = k.attnum
            ORDER BY k.ord
        ) AS index_columns,
        ARRAY(
            SELECT oc.opcname::text
            FROM unnest(i.indclass::oid[]) WITH ORDINALITY AS c_op(opcid, ord)
            JOIN pg_opclass oc ON oc.oid = c_op.opcid
            ORDER BY c_op.ord
        ) AS opclasses,
        ARRAY(
            SELECT COALESCE(co.collname::text, '')
            FROM unnest(i.indcollation::oid[]) WITH ORDINALITY AS c_col(collid, ord)
            LEFT JOIN pg_collation co ON co.oid = c_col.collid
            ORDER BY c_col.ord
        ) AS collations,
        pg_get_indexdef(c.oid) AS indexdef
    INTO v_rec
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_index i ON i.indexrelid = c.oid
    LEFT JOIN pg_class t ON t.oid = i.indrelid
    LEFT JOIN pg_am am ON am.oid = c.relam
    WHERE n.nspname = 'public'
      AND c.relname = 'idx_processed_events_ingested_at';

    IF NOT FOUND THEN
        RETURN;
    END IF;

    v_owned := (
        v_rec.relkind = 'i'
        AND v_rec.table_name = 'processed_events'
        AND v_rec.access_method = 'btree'
        AND NOT COALESCE(v_rec.indisunique, FALSE)
        AND NOT COALESCE(v_rec.indisprimary, FALSE)
        AND COALESCE(v_rec.indnatts, 0) = 1
        AND NOT COALESCE(v_rec.is_partial, TRUE)
        AND NOT COALESCE(v_rec.is_expression, TRUE)
        AND v_rec.indoptions = ARRAY[0]::int2[]
        AND v_rec.index_columns = ARRAY['ingested_at']::text[]
        AND v_rec.opclasses = ARRAY['timestamptz_ops']::text[]
        AND v_rec.collations = ARRAY['']::text[]
        AND btrim(COALESCE(v_rec.indexdef, '')) = '{_EXPECTED_INDEX_DEF}'
    );

    IF NOT v_owned THEN
        RAISE EXCEPTION 'Conflicting database object public.idx_processed_events_ingested_at during {phase} (relkind=%, table=%, indexdef=%); refusing to drop or overwrite.',
            v_rec.relkind, v_rec.table_name, v_rec.indexdef;
    END IF;{invalid_branch}
END
$sf_guard$""".strip()


def _fetch_index_row() -> Any:
    return op.get_bind().execute(_INSPECT_INDEX_SQL).fetchone()


def _assert_owned_ingested_at_index(row: Any, *, phase: str) -> bool:
    """Validate complete ownership/definition of public.idx_processed_events_ingested_at.

    Returns ``indisvalid`` when the object matches this migration's exact B-tree
    definition; otherwise raises ``RuntimeError`` so unrelated or partial/altered
    objects are never dropped or overwritten.
    """
    (
        relkind,
        table_name,
        access_method,
        is_unique,
        is_primary,
        is_valid,
        indnatts,
        is_partial,
        is_expression,
        indoptions,
        index_columns,
        opclasses,
        collations,
        indexdef,
    ) = row

    cols = list(index_columns or ())
    ops = list(opclasses or ())
    colls = list(collations or ())
    opts = list(indoptions or ())

    matches_definition = (
        relkind == "i"
        and table_name == "processed_events"
        and access_method == "btree"
        and not bool(is_unique)
        and not bool(is_primary)
        and indnatts == 1
        and not bool(is_partial)
        and not bool(is_expression)
        and opts == [0]
        and cols == ["ingested_at"]
        and ops == ["timestamptz_ops"]
        and colls == [""]
        and str(indexdef or "").strip() == _EXPECTED_INDEX_DEF
    )
    if not matches_definition:
        raise RuntimeError(
            f"Conflicting database object 'public.idx_processed_events_ingested_at' during {phase} "
            f"(relkind={relkind!r}, table={table_name!r}, am={access_method!r}, "
            f"unique={is_unique!r}, primary={is_primary!r}, partial={is_partial!r}, "
            f"expression={is_expression!r}, indoptions={opts!r}, columns={cols!r}, "
            f"opclasses={ops!r}, collations={colls!r}, indexdef={indexdef!r}) "
            "does not match this migration's canonical definition; refusing to drop or overwrite."
        )
    return bool(is_valid)


def upgrade() -> None:
    """Create public.idx_processed_events_ingested_at concurrently with online & offline guards."""
    if context.is_offline_mode():
        op.execute(_offline_ownership_guard_sql(phase="upgrade", reject_invalid=True))
    else:
        row = _fetch_index_row()
        if row is not None:
            is_valid = _assert_owned_ingested_at_index(row, phase="upgrade")
            if is_valid:
                return
            with op.get_context().autocommit_block():
                op.execute("DROP INDEX CONCURRENTLY public.idx_processed_events_ingested_at")

    with op.get_context().autocommit_block():
        op.execute(
            "CREATE INDEX CONCURRENTLY idx_processed_events_ingested_at "
            "ON public.processed_events (ingested_at)"
        )


def downgrade() -> None:
    """Drop public.idx_processed_events_ingested_at concurrently with online & offline guards."""
    if context.is_offline_mode():
        op.execute(_offline_ownership_guard_sql(phase="downgrade", reject_invalid=False))
    else:
        row = _fetch_index_row()
        if row is None:
            return
        _assert_owned_ingested_at_index(row, phase="downgrade")

    with op.get_context().autocommit_block():
        op.execute(
            "DROP INDEX CONCURRENTLY IF EXISTS public.idx_processed_events_ingested_at"
        )
