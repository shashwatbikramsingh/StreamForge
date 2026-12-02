"""StreamForge — Controlled Alembic Migration & Baseline Adoption Tooling.

Provides explicit CLI and programmatic operations for inspecting, verifying,
adopting, upgrading, and safely reverting non-baseline PostgreSQL revisions.

Safety guarantees:
- Migrations never execute implicitly on FastAPI API or Kafka consumer startup.
- Existing unstamped databases cannot accidentally run baseline DDL; operators must
  explicitly run ``verify-baseline`` and ``adopt-baseline`` first.
- ``verify-baseline`` proves complete canonical schema equivalence across
  ``public`` tables (columns, lengths, numeric precision/scale, nullability,
  defaults, identity definitions, PK/UNIQUE/CHECK/FK constraints, full index
  definitions, extra indexes, identity sequences, and ``streamforge_reader`` /
  ``streamforge_writer`` roles and grants).
- ``adopt-baseline`` stamps ``0001_baseline`` ONLY when complete baseline
  equivalence passes (including zero unexpected/extra indexes or tables).
- ``0001_baseline`` is strictly irreversible: both the wrapper CLI and Alembic
  revision itself forbid downgrading to ``base`` or reverting ``0001_baseline``.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import sys
from typing import Any, Mapping, Optional, Sequence

from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, inspect, pool, text
from sqlalchemy.engine import make_url

from streamforge.config.settings import get_settings

BASELINE_REVISION = "0001_baseline"
FORWARD_INGESTED_AT_REVISION = "0002_ingested_at_idx"


@dataclass(frozen=True)
class ColumnSpec:
    """Complete PostgreSQL canonical column contract."""

    data_type: str
    char_max_len: Optional[int]
    numeric_precision: Optional[int]
    numeric_scale: Optional[int]
    is_nullable: bool
    is_identity: bool
    identity_generation: Optional[str]
    column_default: Optional[str]


BASELINE_COLUMNS: dict[str, dict[str, ColumnSpec]] = {
    "processed_events": {
        "id": ColumnSpec("bigint", None, 64, 0, False, True, "ALWAYS", None),
        "event_id": ColumnSpec("character varying", 128, None, None, False, False, None, None),
        "ride_id": ColumnSpec("character varying", 64, None, None, False, False, None, None),
        "event_type": ColumnSpec("text", None, None, None, False, False, None, None),
        "schema_version": ColumnSpec("integer", None, 32, 0, False, False, None, "1"),
        "occurred_at": ColumnSpec("timestamp with time zone", None, None, None, False, False, None, None),
        "produced_at": ColumnSpec("timestamp with time zone", None, None, None, False, False, None, None),
        "ingested_at": ColumnSpec("timestamp with time zone", None, None, None, False, False, None, "now()"),
        "producer": ColumnSpec("text", None, None, None, False, False, None, None),
        "payload": ColumnSpec("jsonb", None, None, None, False, False, None, None),
        "source_topic": ColumnSpec("text", None, None, None, True, False, None, None),
        "source_partition": ColumnSpec("integer", None, 32, 0, True, False, None, None),
        "source_offset": ColumnSpec("bigint", None, 64, 0, True, False, None, None),
    },
    "rides": {
        "ride_id": ColumnSpec("character varying", 64, None, None, False, False, None, None),
        "rider_id": ColumnSpec("character varying", 64, None, None, True, False, None, None),
        "driver_id": ColumnSpec("character varying", 64, None, None, True, False, None, None),
        "pickup_city": ColumnSpec("text", None, None, None, True, False, None, None),
        "dropoff_city": ColumnSpec("text", None, None, None, True, False, None, None),
        "status": ColumnSpec("text", None, None, None, False, False, None, None),
        "status_rank": ColumnSpec("smallint", None, 16, 0, False, False, None, None),
        "estimated_fare": ColumnSpec("numeric", None, 12, 2, True, False, None, None),
        "final_fare": ColumnSpec("numeric", None, 12, 2, True, False, None, None),
        "currency": ColumnSpec("character", 3, None, None, False, False, None, "'INR'::bpchar"),
        "requested_at": ColumnSpec("timestamp with time zone", None, None, None, True, False, None, None),
        "accepted_at": ColumnSpec("timestamp with time zone", None, None, None, True, False, None, None),
        "started_at": ColumnSpec("timestamp with time zone", None, None, None, True, False, None, None),
        "completed_at": ColumnSpec("timestamp with time zone", None, None, None, True, False, None, None),
        "cancelled_at": ColumnSpec("timestamp with time zone", None, None, None, True, False, None, None),
        "updated_at": ColumnSpec("timestamp with time zone", None, None, None, False, False, None, "now()"),
    },
    "dead_letter_events": {
        "id": ColumnSpec("bigint", None, 64, 0, False, True, "ALWAYS", None),
        "event_id": ColumnSpec("character varying", 128, None, None, True, False, None, None),
        "ride_id": ColumnSpec("character varying", 64, None, None, True, False, None, None),
        "source_topic": ColumnSpec("text", None, None, None, False, False, None, None),
        "source_partition": ColumnSpec("integer", None, 32, 0, False, False, None, None),
        "source_offset": ColumnSpec("bigint", None, 64, 0, False, False, None, None),
        "failure_category": ColumnSpec("text", None, None, None, False, False, None, None),
        "failure_reason": ColumnSpec("text", None, None, None, False, False, None, None),
        "payload": ColumnSpec("text", None, None, None, False, False, None, None),
        "failed_at": ColumnSpec("timestamp with time zone", None, None, None, False, False, None, "now()"),
        "attempt_count": ColumnSpec("integer", None, 32, 0, False, False, None, "1"),
    },
    "pipeline_counters": {
        "metric_key": ColumnSpec("text", None, None, None, False, False, None, None),
        "metric_value": ColumnSpec("bigint", None, 64, 0, False, False, None, "0"),
        "updated_at": ColumnSpec("timestamp with time zone", None, None, None, False, False, None, "now()"),
    },
}

# Canonical constraints per table as (contype, pg_get_constraintdef(oid, true))
ConstraintSpec = tuple[str, str]

BASELINE_CONSTRAINTS: dict[str, frozenset[ConstraintSpec]] = {
    "processed_events": frozenset(
        {
            ("p", "PRIMARY KEY (id)"),
            ("u", "UNIQUE (event_id)"),
            ("c", "CHECK (produced_at >= occurred_at)"),
            (
                "c",
                "CHECK (source_topic IS NULL AND source_partition IS NULL AND source_offset IS NULL "
                "OR source_topic IS NOT NULL AND source_partition IS NOT NULL AND source_offset IS NOT NULL)",
            ),
            ("c", "CHECK (char_length(event_id::text) >= 5 AND char_length(event_id::text) <= 128)"),
            (
                "c",
                "CHECK (event_type = ANY (ARRAY['ride.requested'::text, 'ride.accepted'::text, "
                "'ride.started'::text, 'ride.completed'::text, 'ride.cancelled'::text]))",
            ),
            ("c", "CHECK (char_length(ride_id::text) >= 3 AND char_length(ride_id::text) <= 64)"),
            ("c", "CHECK (schema_version > 0)"),
            ("c", "CHECK (source_offset IS NULL OR source_offset >= 0)"),
            ("c", "CHECK (source_partition IS NULL OR source_partition >= 0)"),
        }
    ),
    "rides": frozenset(
        {
            ("p", "PRIMARY KEY (ride_id)"),
            (
                "c",
                "CHECK (status = 'ride.requested'::text AND status_rank = 1 "
                "OR status = 'ride.accepted'::text AND status_rank = 2 "
                "OR status = 'ride.started'::text AND status_rank = 3 "
                "OR status = 'ride.completed'::text AND status_rank = 4 "
                "OR status = 'ride.cancelled'::text AND status_rank = 4)",
            ),
            ("c", "CHECK (pickup_city IS NULL OR dropoff_city IS NULL OR pickup_city <> dropoff_city)"),
            ("c", "CHECK (currency = 'INR'::bpchar)"),
            ("c", "CHECK (estimated_fare IS NULL OR estimated_fare > 0::numeric)"),
            ("c", "CHECK (final_fare IS NULL OR final_fare > 0::numeric)"),
            ("c", "CHECK (char_length(ride_id::text) >= 3 AND char_length(ride_id::text) <= 64)"),
            (
                "c",
                "CHECK (status = ANY (ARRAY['ride.requested'::text, 'ride.accepted'::text, "
                "'ride.started'::text, 'ride.completed'::text, 'ride.cancelled'::text]))",
            ),
            ("c", "CHECK (status_rank >= 1 AND status_rank <= 4)"),
        }
    ),
    "dead_letter_events": frozenset(
        {
            ("p", "PRIMARY KEY (id)"),
            ("c", "CHECK (attempt_count >= 1)"),
            (
                "c",
                "CHECK (failure_category = ANY (ARRAY['deserialization_error'::text, "
                "'validation_error'::text, 'invalid_state_transition'::text, "
                "'transient_exhausted'::text, 'processing_error'::text]))",
            ),
            ("c", "CHECK (char_length(failure_reason) >= 1 AND char_length(failure_reason) <= 2000)"),
            ("c", "CHECK (octet_length(payload) <= 524288)"),
            (
                "c",
                "CHECK (ride_id IS NULL OR char_length(ride_id::text) >= 3 "
                "AND char_length(ride_id::text) <= 64)",
            ),
            ("c", "CHECK (source_offset >= 0)"),
            ("c", "CHECK (source_partition >= 0)"),
            ("c", "CHECK (length(btrim(source_topic)) > 0)"),
        }
    ),
    "pipeline_counters": frozenset(
        {
            ("p", "PRIMARY KEY (metric_key)"),
            ("c", "CHECK (metric_value >= 0)"),
        }
    ),
}

# Canonical index definitions: index_name -> (is_unique, is_primary, canonical_indexdef)
IndexSpec = tuple[bool, bool, str]

BASELINE_INDEX_DEFS: dict[str, dict[str, IndexSpec]] = {
    "processed_events": {
        "processed_events_pkey": (
            True,
            True,
            "CREATE UNIQUE INDEX processed_events_pkey ON public.processed_events USING btree (id)",
        ),
        "processed_events_event_id_key": (
            True,
            False,
            "CREATE UNIQUE INDEX processed_events_event_id_key ON public.processed_events USING btree (event_id)",
        ),
        "idx_processed_events_ride_id": (
            False,
            False,
            "CREATE INDEX idx_processed_events_ride_id ON public.processed_events USING btree (ride_id)",
        ),
        "idx_processed_events_occurred_at": (
            False,
            False,
            "CREATE INDEX idx_processed_events_occurred_at ON public.processed_events USING btree (occurred_at)",
        ),
        "idx_processed_events_type_time": (
            False,
            False,
            "CREATE INDEX idx_processed_events_type_time ON public.processed_events USING btree (event_type, occurred_at)",
        ),
    },
    "rides": {
        "rides_pkey": (
            True,
            True,
            "CREATE UNIQUE INDEX rides_pkey ON public.rides USING btree (ride_id)",
        ),
        "idx_rides_status": (
            False,
            False,
            "CREATE INDEX idx_rides_status ON public.rides USING btree (status)",
        ),
        "idx_rides_requested_at": (
            False,
            False,
            "CREATE INDEX idx_rides_requested_at ON public.rides USING btree (requested_at)",
        ),
        "idx_rides_pickup_dropoff": (
            False,
            False,
            "CREATE INDEX idx_rides_pickup_dropoff ON public.rides USING btree (pickup_city, dropoff_city)",
        ),
    },
    "dead_letter_events": {
        "dead_letter_events_pkey": (
            True,
            True,
            "CREATE UNIQUE INDEX dead_letter_events_pkey ON public.dead_letter_events USING btree (id)",
        ),
        "idx_dlq_failed_at": (
            False,
            False,
            "CREATE INDEX idx_dlq_failed_at ON public.dead_letter_events USING btree (failed_at)",
        ),
        "idx_dlq_failure_category": (
            False,
            False,
            "CREATE INDEX idx_dlq_failure_category ON public.dead_letter_events USING btree (failure_category)",
        ),
        "idx_dlq_event_id": (
            False,
            False,
            "CREATE INDEX idx_dlq_event_id ON public.dead_letter_events USING btree (event_id)",
        ),
        "idx_dlq_ride_id": (
            False,
            False,
            "CREATE INDEX idx_dlq_ride_id ON public.dead_letter_events USING btree (ride_id)",
        ),
        "idx_dlq_source_coordinates": (
            False,
            False,
            "CREATE INDEX idx_dlq_source_coordinates ON public.dead_letter_events USING btree (source_topic, source_partition, source_offset)",
        ),
    },
    "pipeline_counters": {
        "pipeline_counters_pkey": (
            True,
            True,
            "CREATE UNIQUE INDEX pipeline_counters_pkey ON public.pipeline_counters USING btree (metric_key)",
        ),
    },
}

BASELINE_INDEXES: dict[str, frozenset[str]] = {
    tbl: frozenset(idx_map.keys()) for tbl, idx_map in BASELINE_INDEX_DEFS.items()
}

# Expected identity sequences attached to canonical tables
BASELINE_SEQUENCES: dict[str, dict[str, Any]] = {
    "processed_events_id_seq": {
        "owner_table": "processed_events",
        "owner_column": "id",
        "data_type": "bigint",
        "start_value": 1,
        "increment_by": 1,
        "min_value": 1,
        "max_value": 9223372036854775807,
        "cycle": False,
    },
    "dead_letter_events_id_seq": {
        "owner_table": "dead_letter_events",
        "owner_column": "id",
        "data_type": "bigint",
        "start_value": 1,
        "increment_by": 1,
        "min_value": 1,
        "max_value": 9223372036854775807,
        "cycle": False,
    },
}

_ALL_TABLE_PRIVS: tuple[str, ...] = (
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "REFERENCES",
    "TRIGGER",
)

_ALL_SEQUENCE_PRIVS: tuple[str, ...] = ("USAGE", "SELECT", "UPDATE")

_ALL_COLUMN_PRIVS: tuple[str, ...] = ("SELECT", "INSERT", "UPDATE", "REFERENCES")
_COLUMN_PRIV_SET: frozenset[str] = frozenset(_ALL_COLUMN_PRIVS)

_WRITER_TABLE_PRIVS: dict[str, frozenset[str]] = {
    "processed_events": frozenset({"SELECT", "INSERT", "DELETE"}),
    "rides": frozenset({"SELECT", "INSERT", "UPDATE"}),
    "dead_letter_events": frozenset({"SELECT", "INSERT"}),
    "pipeline_counters": frozenset({"SELECT", "INSERT", "UPDATE"}),
}

_READER_TABLE_PRIVS: dict[str, frozenset[str]] = {
    tbl: frozenset({"SELECT"}) for tbl in BASELINE_COLUMNS
}


class MigrationSafetyError(RuntimeError):
    """Raised when a guarded migration or baseline adoption preconditions fail."""


@dataclass(frozen=True)
class SchemaVerificationResult:
    """Structured result from inspecting complete canonical baseline readiness."""

    matches_baseline: bool
    already_versioned: bool
    current_revisions: list[str] = field(default_factory=list)
    existing_domain_tables: list[str] = field(default_factory=list)
    missing_tables: list[str] = field(default_factory=list)
    unexpected_tables: list[str] = field(default_factory=list)
    column_mismatches: dict[str, list[str]] = field(default_factory=dict)
    constraint_mismatches: dict[str, list[str]] = field(default_factory=dict)
    index_mismatches: dict[str, list[str]] = field(default_factory=dict)
    missing_indexes: dict[str, list[str]] = field(default_factory=dict)
    extra_indexes: dict[str, list[str]] = field(default_factory=dict)
    sequence_mismatches: list[str] = field(default_factory=list)
    role_mismatches: list[str] = field(default_factory=list)
    summary: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "matches_baseline": self.matches_baseline,
            "already_versioned": self.already_versioned,
            "current_revisions": list(self.current_revisions),
            "existing_domain_tables": list(self.existing_domain_tables),
            "missing_tables": list(self.missing_tables),
            "unexpected_tables": list(self.unexpected_tables),
            "column_mismatches": dict(self.column_mismatches),
            "constraint_mismatches": dict(self.constraint_mismatches),
            "index_mismatches": dict(self.index_mismatches),
            "missing_indexes": dict(self.missing_indexes),
            "extra_indexes": dict(self.extra_indexes),
            "sequence_mismatches": list(self.sequence_mismatches),
            "role_mismatches": list(self.role_mismatches),
            "summary": self.summary,
        }


def find_alembic_ini(explicit_path: Path | str | None = None) -> Path:
    """Locate ``alembic.ini`` from explicit override, env var, CWD, or package root."""
    if explicit_path is not None:
        candidate = Path(explicit_path).expanduser().resolve()
        if not candidate.is_file():
            raise FileNotFoundError(f"Alembic config file not found: {candidate}")
        return candidate

    env_path = os.getenv("STREAMFORGE_ALEMBIC_INI")
    if env_path:
        candidate = Path(env_path).expanduser().resolve()
        if not candidate.is_file():
            raise FileNotFoundError(f"STREAMFORGE_ALEMBIC_INI file not found: {candidate}")
        return candidate

    candidates = [
        Path.cwd() / "alembic.ini",
        Path(__file__).resolve().parents[3] / "alembic.ini",
        Path("/app/alembic.ini"),
    ]
    for candidate in candidates:
        if candidate.is_file():
            return candidate

    raise FileNotFoundError(
        "Unable to locate alembic.ini in current working directory or repository root"
    )


def normalize_sqlalchemy_url(raw_url: str | None) -> str:
    """Convert raw PostgreSQL URL or fallback Settings into a SQLAlchemy psycopg3 URL."""
    url_str = raw_url.strip() if isinstance(raw_url, str) and raw_url.strip() else ""
    if not url_str:
        return get_settings().sqlalchemy_postgres_dsn

    if url_str.startswith("postgresql+psycopg://"):
        return url_str
    if url_str.startswith("postgresql://"):
        return "postgresql+psycopg://" + url_str[len("postgresql://") :]
    if url_str.startswith("postgres://"):
        return "postgresql+psycopg://" + url_str[len("postgres://") :]
    return url_str


def redact_database_url(url: str) -> str:
    """Render a database URL with password masked for safe logging/CLI output."""
    return make_url(url).render_as_string(hide_password=True)


def build_alembic_config(
    sqlalchemy_url: str | None = None,
    alembic_ini_path: Path | str | None = None,
) -> Config:
    """Build an Alembic Config object binding URL out-of-band via config.attributes."""
    ini_path = find_alembic_ini(alembic_ini_path)
    cfg = Config(str(ini_path))
    resolved_url = normalize_sqlalchemy_url(sqlalchemy_url)
    cfg.attributes["sqlalchemy_url"] = resolved_url
    return cfg


def _create_disposable_engine(sqlalchemy_url: str | None = None):
    resolved_url = normalize_sqlalchemy_url(sqlalchemy_url)
    return create_engine(resolved_url, poolclass=pool.NullPool, future=True)


def _normalize_default(raw_default: Any) -> Optional[str]:
    if raw_default is None:
        return None
    val = str(raw_default).strip()
    return val if val else None


def _collect_columns_by_table(conn: Any, table_names: Sequence[str]) -> dict[str, dict[str, ColumnSpec]]:
    rows = conn.execute(
        text(
            """
            SELECT
                table_name,
                column_name,
                data_type,
                character_maximum_length,
                numeric_precision,
                numeric_scale,
                is_nullable,
                is_identity,
                identity_generation,
                column_default
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = ANY(:table_names)
            ORDER BY table_name, ordinal_position;
            """
        ),
        {"table_names": list(table_names)},
    ).fetchall()

    observed: dict[str, dict[str, ColumnSpec]] = {}
    for row in rows:
        (
            table_name,
            column_name,
            data_type,
            char_max_len,
            num_precision,
            num_scale,
            is_nullable,
            is_identity,
            identity_gen,
            col_default,
        ) = row
        observed.setdefault(str(table_name), {})[str(column_name)] = ColumnSpec(
            data_type=str(data_type),
            char_max_len=int(char_max_len) if char_max_len is not None else None,
            numeric_precision=int(num_precision) if num_precision is not None else None,
            numeric_scale=int(num_scale) if num_scale is not None else None,
            is_nullable=str(is_nullable).upper() == "YES",
            is_identity=str(is_identity).upper() == "YES",
            identity_generation=str(identity_gen).upper() if identity_gen else None,
            column_default=_normalize_default(col_default),
        )
    return observed


def _collect_constraints_by_table(conn: Any, table_names: Sequence[str]) -> dict[str, set[ConstraintSpec]]:
    rows = conn.execute(
        text(
            """
            SELECT
                t.relname AS table_name,
                c.contype::text AS contype,
                pg_get_constraintdef(c.oid, true) AS definition
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = c.connamespace
            WHERE n.nspname = 'public'
              AND t.relname = ANY(:table_names);
            """
        ),
        {"table_names": list(table_names)},
    ).fetchall()

    observed: dict[str, set[ConstraintSpec]] = {}
    for table_name, contype, definition in rows:
        observed.setdefault(str(table_name), set()).add(
            (str(contype).strip(), " ".join(str(definition).split()))
        )
    return observed


def _collect_indexes_by_table(
    conn: Any, table_names: Sequence[str]
) -> dict[str, dict[str, tuple[bool, bool, bool, bool, bool, str]]]:
    rows = conn.execute(
        text(
            """
            SELECT
                t.relname AS table_name,
                c.relname AS index_name,
                i.indisunique,
                i.indisprimary,
                i.indisvalid,
                i.indisready,
                (i.indpred IS NOT NULL) AS is_partial,
                pg_get_indexdef(c.oid) AS indexdef
            FROM pg_class c
            JOIN pg_index i ON i.indexrelid = c.oid
            JOIN pg_class t ON t.oid = i.indrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND t.relname = ANY(:table_names);
            """
        ),
        {"table_names": list(table_names)},
    ).fetchall()

    observed: dict[str, dict[str, tuple[bool, bool, bool, bool, bool, str]]] = {}
    for table_name, index_name, is_unique, is_primary, is_valid, is_ready, is_partial, indexdef in rows:
        observed.setdefault(str(table_name), {})[str(index_name)] = (
            bool(is_unique),
            bool(is_primary),
            bool(is_valid),
            bool(is_ready),
            bool(is_partial),
            " ".join(str(indexdef).split()),
        )
    return observed


def _read_current_revisions_from_conn(conn: Any) -> tuple[bool, list[str]]:
    has_version_table = inspect(conn).has_table("alembic_version", schema="public")
    if not has_version_table:
        return False, []
    ctx = MigrationContext.configure(conn, opts={"version_table_schema": "public"})
    return True, sorted(ctx.get_current_heads())


def _compare_table_columns(
    expected: Mapping[str, ColumnSpec],
    observed: Mapping[str, ColumnSpec],
) -> list[str]:
    issues: list[str] = []
    for col_name, exp in expected.items():
        if col_name not in observed:
            issues.append(f"missing column '{col_name}'")
            continue
        obs = observed[col_name]
        if obs.data_type != exp.data_type:
            issues.append(f"column '{col_name}' type='{obs.data_type}' expected='{exp.data_type}'")
        if obs.char_max_len != exp.char_max_len:
            issues.append(
                f"column '{col_name}' char_max_len={obs.char_max_len} expected={exp.char_max_len}"
            )
        if exp.data_type == "numeric" and (
            obs.numeric_precision != exp.numeric_precision
            or obs.numeric_scale != exp.numeric_scale
        ):
            issues.append(
                f"column '{col_name}' numeric=({obs.numeric_precision},{obs.numeric_scale}) "
                f"expected=({exp.numeric_precision},{exp.numeric_scale})"
            )
        if obs.is_nullable != exp.is_nullable:
            issues.append(
                f"column '{col_name}' nullable={obs.is_nullable} expected={exp.is_nullable}"
            )
        if obs.is_identity != exp.is_identity or obs.identity_generation != exp.identity_generation:
            issues.append(
                f"column '{col_name}' identity=({obs.is_identity},{obs.identity_generation}) "
                f"expected=({exp.is_identity},{exp.identity_generation})"
            )
        if obs.column_default != exp.column_default:
            issues.append(
                f"column '{col_name}' default={obs.column_default!r} expected={exp.column_default!r}"
            )

    for col_name in sorted(set(observed) - set(expected)):
        issues.append(f"unexpected column '{col_name}'")
    return issues


def _compare_table_constraints(
    expected: frozenset[ConstraintSpec],
    observed: set[ConstraintSpec],
) -> list[str]:
    normalized_expected = {(ct, " ".join(df.split())) for ct, df in expected}
    issues: list[str] = []
    for contype, definition in sorted(normalized_expected - observed):
        issues.append(f"missing constraint ({contype}): {definition}")
    for contype, definition in sorted(observed - normalized_expected):
        issues.append(f"unexpected constraint ({contype}): {definition}")
    return issues


def _compare_table_indexes(
    expected_defs: Mapping[str, IndexSpec],
    observed_defs: Mapping[str, tuple[bool, bool, bool, bool, bool, str]],
) -> tuple[list[str], list[str], list[str]]:
    missing_idx = sorted(set(expected_defs) - set(observed_defs))
    extra_idx = sorted(set(observed_defs) - set(expected_defs))
    mismatches: list[str] = []

    for idx_name, (exp_unique, exp_primary, exp_def) in expected_defs.items():
        if idx_name not in observed_defs:
            continue
        obs_unique, obs_primary, obs_valid, obs_ready, obs_partial, obs_def = observed_defs[idx_name]
        if not obs_valid or not obs_ready:
            mismatches.append(f"index '{idx_name}' invalid/unready (valid={obs_valid}, ready={obs_ready})")
        if obs_partial:
            mismatches.append(f"index '{idx_name}' unexpectedly partial")
        if obs_unique != exp_unique or obs_primary != exp_primary:
            mismatches.append(
                f"index '{idx_name}' flags=(unique={obs_unique}, primary={obs_primary}) "
                f"expected=(unique={exp_unique}, primary={exp_primary})"
            )
        if obs_def != " ".join(exp_def.split()):
            mismatches.append(f"index '{idx_name}' def='{obs_def}' expected='{exp_def}'")

    return missing_idx, extra_idx, mismatches


def _verify_sequences(conn: Any) -> list[str]:
    issues: list[str] = []
    rows = conn.execute(
        text(
            """
            SELECT sequencename, data_type::text, start_value, increment_by, min_value, max_value, cycle
            FROM pg_sequences
            WHERE schemaname = 'public'
            ORDER BY sequencename;
            """
        )
    ).fetchall()

    observed: dict[str, tuple[str, int, int, int, int, bool]] = {
        str(r[0]): (str(r[1]), int(r[2]), int(r[3]), int(r[4]), int(r[5]), bool(r[6]))
        for r in rows
    }

    for seq_name, spec in BASELINE_SEQUENCES.items():
        expected_qualified = f"public.{seq_name}"
        attached = conn.execute(
            text("SELECT pg_get_serial_sequence(:tbl, :col);"),
            {"tbl": f"public.{spec['owner_table']}", "col": spec["owner_column"]},
        ).scalar()
        if attached != expected_qualified:
            issues.append(
                f"sequence owner mismatch for {spec['owner_table']}.{spec['owner_column']}: "
                f"got={attached!r} expected={expected_qualified!r}"
            )
        if seq_name not in observed:
            issues.append(f"missing identity sequence 'public.{seq_name}'")
            continue

        dtype, start_val, inc_by, min_val, max_val, cycle = observed[seq_name]
        if (
            dtype != spec["data_type"]
            or start_val != spec["start_value"]
            or inc_by != spec["increment_by"]
            or min_val != spec["min_value"]
            or max_val != spec["max_value"]
            or cycle != spec["cycle"]
        ):
            issues.append(
                f"sequence 'public.{seq_name}' config=({dtype},{start_val},{inc_by},{min_val},{max_val},{cycle}) "
                f"expected=({spec['data_type']},{spec['start_value']},{spec['increment_by']},"
                f"{spec['min_value']},{spec['max_value']},{spec['cycle']})"
            )

    for extra_seq in sorted(set(observed) - set(BASELINE_SEQUENCES)):
        issues.append(f"unexpected sequence 'public.{extra_seq}'")
    return issues


def _verify_roles_and_grants(conn: Any) -> list[str]:
    issues: list[str] = []

    role_rows = conn.execute(
        text(
            """
            SELECT
                rolname,
                rolsuper,
                rolinherit,
                rolcreaterole,
                rolcreatedb,
                rolcanlogin,
                rolreplication,
                rolbypassrls
            FROM pg_roles
            WHERE rolname IN ('streamforge_reader', 'streamforge_writer')
            ORDER BY rolname;
            """
        )
    ).fetchall()
    roles = {
        str(r[0]): tuple(bool(x) for x in r[1:])
        for r in role_rows
    }

    for role_name in ("streamforge_reader", "streamforge_writer"):
        if role_name not in roles:
            issues.append(f"missing PostgreSQL role '{role_name}'")
            continue
        (
            rolsuper,
            rolinherit,
            rolcreaterole,
            rolcreatedb,
            rolcanlogin,
            rolreplication,
            rolbypassrls,
        ) = roles[role_name]
        if (
            rolsuper
            or rolinherit
            or rolcreaterole
            or rolcreatedb
            or not rolcanlogin
            or rolreplication
            or rolbypassrls
        ):
            issues.append(
                f"role '{role_name}' unsafe attributes: "
                f"super={rolsuper}, inherit={rolinherit}, createrole={rolcreaterole}, "
                f"createdb={rolcreatedb}, login={rolcanlogin}, replication={rolreplication}, "
                f"bypassrls={rolbypassrls}"
            )

    membership_rows = conn.execute(
        text(
            """
            SELECT m.rolname AS member_role, g.rolname AS granted_role
            FROM pg_auth_members am
            JOIN pg_roles m ON m.oid = am.member
            JOIN pg_roles g ON g.oid = am.roleid
            WHERE m.rolname IN ('streamforge_reader', 'streamforge_writer')
               OR g.rolname IN ('streamforge_reader', 'streamforge_writer')
            ORDER BY member_role, granted_role;
            """
        )
    ).fetchall()
    for member_role, granted_role in membership_rows:
        issues.append(
            f"unexpected PostgreSQL role membership: '{member_role}' in '{granted_role}'"
        )

    if issues:
        return issues

    pub_create = conn.execute(
        text("SELECT has_schema_privilege('public', 'public', 'CREATE');")
    ).scalar()
    if pub_create:
        issues.append("PUBLIC unexpectedly holds CREATE privilege on schema public")

    for schema_role in ("public", "streamforge_reader", "streamforge_writer"):
        for schema_priv in ("USAGE", "CREATE"):
            has_schema_grant_opt = bool(
                conn.execute(
                    text("SELECT has_schema_privilege(:role, 'public', :priv);"),
                    {"role": schema_role, "priv": f"{schema_priv} WITH GRANT OPTION"},
                ).scalar()
            )
            if has_schema_grant_opt:
                issues.append(
                    f"{schema_role} unexpectedly holds {schema_priv} WITH GRANT OPTION on schema public"
                )

    for role_name in ("streamforge_reader", "streamforge_writer"):
        has_usage = conn.execute(
            text("SELECT has_schema_privilege(:role, 'public', 'USAGE');"),
            {"role": role_name},
        ).scalar()
        has_create = conn.execute(
            text("SELECT has_schema_privilege(:role, 'public', 'CREATE');"),
            {"role": role_name},
        ).scalar()
        if not has_usage:
            issues.append(f"role '{role_name}' missing USAGE privilege on schema public")
        if has_create:
            issues.append(f"role '{role_name}' unexpectedly holds CREATE on schema public")

    # Verify all 7 table privileges (and zero WITH GRANT OPTION) across PUBLIC, reader, and writer
    table_expectations: tuple[tuple[str, Mapping[str, frozenset[str]]], ...] = (
        ("public", {tbl: frozenset() for tbl in BASELINE_COLUMNS}),
        ("streamforge_reader", _READER_TABLE_PRIVS),
        ("streamforge_writer", _WRITER_TABLE_PRIVS),
    )
    for role_name, expected_map in table_expectations:
        for tbl in BASELINE_COLUMNS:
            allowed = expected_map[tbl]
            for priv in _ALL_TABLE_PRIVS:
                expected_has = priv in allowed
                has_p = bool(
                    conn.execute(
                        text("SELECT has_table_privilege(:role, :tbl, :priv);"),
                        {"role": role_name, "tbl": f"public.{tbl}", "priv": priv},
                    ).scalar()
                )
                if has_p != expected_has:
                    issues.append(
                        f"{role_name} {priv} on public.{tbl} is {has_p} (expected {expected_has})"
                    )
                has_grant_opt = bool(
                    conn.execute(
                        text("SELECT has_table_privilege(:role, :tbl, :priv);"),
                        {
                            "role": role_name,
                            "tbl": f"public.{tbl}",
                            "priv": f"{priv} WITH GRANT OPTION",
                        },
                    ).scalar()
                )
                if has_grant_opt:
                    issues.append(
                        f"{role_name} unexpectedly holds {priv} WITH GRANT OPTION on public.{tbl}"
                    )

    # Verify column-level ACLs are absent and effective column privileges/grant options match baseline
    attacl_rows = conn.execute(
        text(
            """
            SELECT c.relname, a.attname, a.attacl::text
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relname IN ('processed_events', 'rides', 'dead_letter_events', 'pipeline_counters')
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attacl IS NOT NULL
            ORDER BY c.relname, a.attnum;
            """
        )
    ).fetchall()
    for relname, attname, attacl_val in attacl_rows:
        issues.append(
            f"unexpected column-level ACL on public.{relname}.{attname}: {attacl_val}"
        )

    for role_name, expected_map in table_expectations:
        for tbl in BASELINE_COLUMNS:
            allowed_col_privs = expected_map[tbl] & _COLUMN_PRIV_SET
            col_rows = conn.execute(
                text(
                    """
                    SELECT
                        a.attname::text,
                        p.priv::text,
                        has_column_privilege(:role, :tbl_fq, a.attname::text, p.priv::text) AS has_priv,
                        has_column_privilege(:role, :tbl_fq, a.attname::text, p.priv::text || ' WITH GRANT OPTION') AS has_grant_opt
                    FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    CROSS JOIN (
                        VALUES ('SELECT'), ('INSERT'), ('UPDATE'), ('REFERENCES')
                    ) AS p(priv)
                    WHERE n.nspname = 'public'
                      AND c.relname = :relname
                      AND a.attnum > 0
                      AND NOT a.attisdropped
                    ORDER BY a.attnum, p.priv;
                    """
                ),
                {"role": role_name, "tbl_fq": f"public.{tbl}", "relname": tbl},
            ).fetchall()
            for attname, priv, has_col_priv, has_col_grant_opt in col_rows:
                expected_col_has = priv in allowed_col_privs
                if bool(has_col_priv) != expected_col_has:
                    issues.append(
                        f"{role_name} column {priv} on public.{tbl}.{attname} is {bool(has_col_priv)} (expected {expected_col_has})"
                    )
                if bool(has_col_grant_opt):
                    issues.append(
                        f"{role_name} unexpectedly holds column {priv} WITH GRANT OPTION on public.{tbl}.{attname}"
                    )

    # Verify every sequence privilege (USAGE, SELECT, UPDATE) and grant option individually
    sequence_expectations: tuple[tuple[str, frozenset[str]], ...] = (
        ("public", frozenset()),
        ("streamforge_reader", frozenset()),
        ("streamforge_writer", frozenset({"USAGE", "SELECT"})),
    )
    for role_name, allowed_seq_privs in sequence_expectations:
        for seq_name in BASELINE_SEQUENCES:
            for priv in _ALL_SEQUENCE_PRIVS:
                expected_has = priv in allowed_seq_privs
                has_s = bool(
                    conn.execute(
                        text("SELECT has_sequence_privilege(:role, :seq, :priv);"),
                        {"role": role_name, "seq": f"public.{seq_name}", "priv": priv},
                    ).scalar()
                )
                if has_s != expected_has:
                    issues.append(
                        f"{role_name} {priv} on sequence public.{seq_name} is {has_s} (expected {expected_has})"
                    )
                has_seq_grant_opt = bool(
                    conn.execute(
                        text("SELECT has_sequence_privilege(:role, :seq, :priv);"),
                        {
                            "role": role_name,
                            "seq": f"public.{seq_name}",
                            "priv": f"{priv} WITH GRANT OPTION",
                        },
                    ).scalar()
                )
                if has_seq_grant_opt:
                    issues.append(
                        f"{role_name} unexpectedly holds {priv} WITH GRANT OPTION on sequence public.{seq_name}"
                    )

    return issues


def verify_baseline_schema(sqlalchemy_url: str | None = None) -> SchemaVerificationResult:
    """Verify complete canonical baseline equivalence in schema ``public``."""
    expected_tables = list(BASELINE_COLUMNS.keys())
    expected_set = set(expected_tables)
    engine = _create_disposable_engine(sqlalchemy_url)
    try:
        with engine.connect() as conn:
            inspector = inspect(conn)
            public_tables = set(inspector.get_table_names(schema="public"))
            existing_domain_tables = sorted(t for t in expected_tables if t in public_tables)
            missing_tables = sorted(t for t in expected_tables if t not in public_tables)
            unexpected_tables = sorted(
                t for t in public_tables if t not in expected_set and t != "alembic_version"
            )

            has_version_table, current_revisions = _read_current_revisions_from_conn(conn)
            already_versioned = has_version_table and len(current_revisions) > 0

            observed_cols = _collect_columns_by_table(conn, expected_tables)
            observed_constraints = _collect_constraints_by_table(conn, expected_tables)
            observed_indexes = _collect_indexes_by_table(conn, expected_tables)

            column_mismatches: dict[str, list[str]] = {}
            constraint_mismatches: dict[str, list[str]] = {}
            index_mismatches: dict[str, list[str]] = {}
            missing_indexes: dict[str, list[str]] = {}
            extra_indexes: dict[str, list[str]] = {}

            for table_name in existing_domain_tables:
                col_issues = _compare_table_columns(
                    BASELINE_COLUMNS[table_name],
                    observed_cols.get(table_name, {}),
                )
                if col_issues:
                    column_mismatches[table_name] = col_issues

                con_issues = _compare_table_constraints(
                    BASELINE_CONSTRAINTS[table_name],
                    observed_constraints.get(table_name, set()),
                )
                if con_issues:
                    constraint_mismatches[table_name] = con_issues

                miss_idx, ext_idx, def_issues = _compare_table_indexes(
                    BASELINE_INDEX_DEFS[table_name],
                    observed_indexes.get(table_name, {}),
                )
                if miss_idx:
                    missing_indexes[table_name] = miss_idx
                if ext_idx:
                    extra_indexes[table_name] = ext_idx
                if def_issues:
                    index_mismatches[table_name] = def_issues

            sequence_mismatches = _verify_sequences(conn) if not missing_tables else []
            role_mismatches = _verify_roles_and_grants(conn) if not missing_tables else []

            matches_baseline = (
                not missing_tables
                and not unexpected_tables
                and not column_mismatches
                and not constraint_mismatches
                and not index_mismatches
                and not missing_indexes
                and not extra_indexes
                and not sequence_mismatches
                and not role_mismatches
            )

            if matches_baseline:
                summary = (
                    f"Complete canonical baseline equivalence verified across {len(expected_tables)} tables"
                    + (f" (at revision {current_revisions})" if already_versioned else " (unstamped)")
                )
            elif not existing_domain_tables and not unexpected_tables:
                summary = "Database is empty (no canonical StreamForge tables present; run upgrade head)"
            else:
                summary = (
                    f"Schema mismatch detected: missing_tables={missing_tables}, "
                    f"unexpected_tables={unexpected_tables}, "
                    f"column_mismatches={list(column_mismatches)}, "
                    f"constraint_mismatches={list(constraint_mismatches)}, "
                    f"index_mismatches={list(index_mismatches)}, "
                    f"missing_indexes={list(missing_indexes)}, "
                    f"extra_indexes={list(extra_indexes)}, "
                    f"sequence_mismatches={len(sequence_mismatches)}, "
                    f"role_mismatches={len(role_mismatches)}"
                )

            return SchemaVerificationResult(
                matches_baseline=matches_baseline,
                already_versioned=already_versioned,
                current_revisions=current_revisions,
                existing_domain_tables=existing_domain_tables,
                missing_tables=missing_tables,
                unexpected_tables=unexpected_tables,
                column_mismatches=column_mismatches,
                constraint_mismatches=constraint_mismatches,
                index_mismatches=index_mismatches,
                missing_indexes=missing_indexes,
                extra_indexes=extra_indexes,
                sequence_mismatches=sequence_mismatches,
                role_mismatches=role_mismatches,
                summary=summary,
            )
    finally:
        engine.dispose()


def get_current_revisions(sqlalchemy_url: str | None = None) -> list[str]:
    """Return currently applied Alembic revision IDs (empty list if unstamped)."""
    engine = _create_disposable_engine(sqlalchemy_url)
    try:
        with engine.connect() as conn:
            _, revisions = _read_current_revisions_from_conn(conn)
            return revisions
    finally:
        engine.dispose()


def get_migration_history(alembic_ini_path: Path | str | None = None) -> list[dict[str, Any]]:
    """Return ordered revision metadata from the Alembic script directory (oldest first)."""
    cfg = build_alembic_config(alembic_ini_path=alembic_ini_path)
    script = ScriptDirectory.from_config(cfg)
    revs = list(reversed(list(script.walk_revisions("base", "heads"))))
    return [
        {
            "revision": rev.revision,
            "down_revision": rev.down_revision,
            "doc": rev.doc,
            "is_head": rev.is_head,
        }
        for rev in revs
    ]


def adopt_baseline(
    sqlalchemy_url: str | None = None,
    alembic_ini_path: Path | str | None = None,
) -> list[str]:
    """Safely stamp an existing canonical docker/init-db.sql database at ``0001_baseline``."""
    verification = verify_baseline_schema(sqlalchemy_url=sqlalchemy_url)
    if verification.already_versioned:
        raise MigrationSafetyError(
            f"Database already tracks Alembic revision(s): {verification.current_revisions}. "
            "Refusing to re-stamp baseline."
        )
    if not verification.matches_baseline:
        raise MigrationSafetyError(
            f"Refusing to stamp baseline: {verification.summary}"
        )

    cfg = build_alembic_config(sqlalchemy_url=sqlalchemy_url, alembic_ini_path=alembic_ini_path)
    command.stamp(cfg, BASELINE_REVISION)
    return get_current_revisions(sqlalchemy_url=sqlalchemy_url)


def upgrade_database(
    target: str = "head",
    sqlalchemy_url: str | None = None,
    alembic_ini_path: Path | str | None = None,
) -> list[str]:
    """Upgrade database to ``target`` after checking unstamped-existing-schema safety."""
    verification = verify_baseline_schema(sqlalchemy_url=sqlalchemy_url)
    if not verification.already_versioned and (
        verification.existing_domain_tables or verification.unexpected_tables
    ):
        raise MigrationSafetyError(
            "Existing tables found without alembic_version tracking "
            f"({verification.existing_domain_tables or verification.unexpected_tables}). "
            "Run 'verify-baseline' and 'adopt-baseline' before upgrading."
        )

    cfg = build_alembic_config(sqlalchemy_url=sqlalchemy_url, alembic_ini_path=alembic_ini_path)
    command.upgrade(cfg, target)
    return get_current_revisions(sqlalchemy_url=sqlalchemy_url)


def _would_revert_baseline(
    cfg: Config,
    current_revisions: Sequence[str],
    target: str,
) -> bool:
    """Return True if downgrading to ``target`` would execute ``0001_baseline.downgrade()``."""
    cleaned = target.strip()
    if cleaned == "base" or cleaned.endswith(":base"):
        return True

    script = ScriptDirectory.from_config(cfg)
    head_rev = current_revisions[0]
    if cleaned.startswith("-") and cleaned[1:].isdigit():
        steps = int(cleaned[1:])
        chain = list(script.walk_revisions("base", head_rev))
        reverted = chain[:steps]
        return any(rev.revision == BASELINE_REVISION for rev in reverted)

    target_rev = cleaned.split(":", 1)[1] if ":" in cleaned else cleaned
    if target_rev == BASELINE_REVISION:
        return False

    try:
        reverted = [
            rev
            for rev in script.walk_revisions(target_rev, head_rev)
            if rev.revision != target_rev
        ]
    except Exception:
        return False
    return any(rev.revision == BASELINE_REVISION for rev in reverted)


def downgrade_database(
    target: str,
    sqlalchemy_url: str | None = None,
    alembic_ini_path: Path | str | None = None,
) -> list[str]:
    """Downgrade non-baseline revisions cleanly while permanently forbidding baseline drops."""
    cleaned_target = target.strip()
    if not cleaned_target:
        raise MigrationSafetyError("Downgrade target revision must not be empty.")

    resolved_url = normalize_sqlalchemy_url(sqlalchemy_url)
    cfg = build_alembic_config(sqlalchemy_url=resolved_url, alembic_ini_path=alembic_ini_path)

    if cleaned_target == "base" or cleaned_target.endswith(":base"):
        raise MigrationSafetyError(
            f"Baseline migration '{BASELINE_REVISION}' is irreversible; downgrade to 'base' is disabled."
        )

    revisions = get_current_revisions(sqlalchemy_url=resolved_url)
    if not revisions:
        raise MigrationSafetyError(
            "Database has no active Alembic revision; refusing to run downgrade."
        )

    if _would_revert_baseline(cfg, revisions, cleaned_target):
        raise MigrationSafetyError(
            f"Target '{cleaned_target}' reverts irreversible baseline '{BASELINE_REVISION}'; "
            "downgrade aborted."
        )

    command.downgrade(cfg, cleaned_target)
    return get_current_revisions(sqlalchemy_url=resolved_url)


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m streamforge.storage.migrations",
        description="Controlled Alembic schema migration CLI for StreamForge.",
    )
    parser.add_argument(
        "--url",
        dest="db_url",
        default=None,
        help="Optional explicit PostgreSQL/SQLAlchemy URL override (defaults to Settings.from_env()).",
    )
    parser.add_argument(
        "--alembic-ini",
        dest="alembic_ini",
        default=None,
        help="Optional explicit path to alembic.ini.",
    )

    subparsers = parser.add_subparsers(dest="subcommand", required=True)
    subparsers.add_parser("current", help="Show active Alembic revision(s).")
    subparsers.add_parser("history", help="List available Alembic migrations.")
    subparsers.add_parser(
        "verify-baseline",
        help="Verify complete canonical baseline equivalence against docker/init-db.sql.",
    )
    subparsers.add_parser(
        "adopt-baseline",
        help="Safely stamp an unstamped canonical database at 0001_baseline after full verification.",
    )

    upgrade_parser = subparsers.add_parser("upgrade", help="Upgrade database to target revision.")
    upgrade_parser.add_argument(
        "--target",
        default="head",
        help="Target Alembic revision (default: head).",
    )

    downgrade_parser = subparsers.add_parser(
        "downgrade",
        help="Downgrade non-baseline revisions cleanly (baseline 0001_baseline is irreversible).",
    )
    downgrade_parser.add_argument(
        "--target",
        required=True,
        help="Target non-baseline Alembic revision (e.g. 0001_baseline or -1 from a later revision).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``python -m streamforge.storage.migrations``."""
    parser = _build_cli_parser()
    args = parser.parse_args(argv)
    resolved_url = normalize_sqlalchemy_url(args.db_url)
    redacted_url = redact_database_url(resolved_url)

    try:
        if args.subcommand == "current":
            revs = get_current_revisions(sqlalchemy_url=resolved_url)
            print(json.dumps({"target": redacted_url, "current_revisions": revs}, indent=2))
            return 0

        if args.subcommand == "history":
            history = get_migration_history(alembic_ini_path=args.alembic_ini)
            print(json.dumps({"history": history}, indent=2))
            return 0

        if args.subcommand == "verify-baseline":
            res = verify_baseline_schema(sqlalchemy_url=resolved_url)
            print(json.dumps({"target": redacted_url, **res.to_dict()}, indent=2))
            return 0 if res.matches_baseline else 1

        if args.subcommand == "adopt-baseline":
            revs = adopt_baseline(sqlalchemy_url=resolved_url, alembic_ini_path=args.alembic_ini)
            print(json.dumps({"target": redacted_url, "adopted": revs}, indent=2))
            return 0

        if args.subcommand == "upgrade":
            revs = upgrade_database(
                target=args.target,
                sqlalchemy_url=resolved_url,
                alembic_ini_path=args.alembic_ini,
            )
            print(json.dumps({"target": redacted_url, "current_revisions": revs}, indent=2))
            return 0

        if args.subcommand == "downgrade":
            revs = downgrade_database(
                target=args.target,
                sqlalchemy_url=resolved_url,
                alembic_ini_path=args.alembic_ini,
            )
            print(json.dumps({"target": redacted_url, "current_revisions": revs}, indent=2))
            return 0
    except MigrationSafetyError as exc:
        print(json.dumps({"target": redacted_url, "error": str(exc)}, indent=2), file=sys.stderr)
        return 2

    parser.error(f"Unsupported subcommand: {args.subcommand}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
