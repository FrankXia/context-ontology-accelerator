# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Column profiling for Glue Data Catalog tables via Athena.

Glue-catalog sources have no live JDBC connection — their data is queried
through Athena (AwsDataCatalog). This module provides the same profiling the
JDBC dialects do, issued as Athena SQL. A column takes one of two paths by
type, or neither:

String columns — :meth:`AthenaSampler.sample_all`, mirroring
:meth:`dialects.InformationSchemaDialect.fetch_distinct_values`:

  1. ``SELECT COUNT(*), COUNT(DISTINCT col)`` over non-null/non-empty values —
     gates on bounded distinct count AND average per-value repetition
     (``total >= MIN_REPETITION_FACTOR * distinct``) so unique-identifier
     columns are excluded even in small tables.
  2. ``SELECT DISTINCT col ... LIMIT max_distinct`` for columns that pass.

Numeric and date/time columns — :meth:`AthenaSampler.stat_all`, mirroring
:meth:`dialects.InformationSchemaDialect.fetch_value_stats`: one aggregate
query per column for MIN/MAX, plus AVG and an approximate median for numerics.

Best-effort throughout: any Athena error (missing workgroup, LF denial,
timeout) leaves the column unprofiled and never aborts discovery.
"""

from __future__ import annotations

import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import boto3

from .dialects import MAX_ENUM_DISTINCT, MIN_REPETITION_FACTOR, derived_stat_literal, values_look_categorical

logger = logging.getLogger(__name__)


def _int_env(name: str, default: int) -> int:
    """Read a positive int from the environment, falling back on bad input.

    A misconfigured value must never break module import or hand
    ``ThreadPoolExecutor`` a non-positive ``max_workers``: non-numeric falls back
    to ``default``, and the result is floored at 1.
    """
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return max(1, int(raw))
    except ValueError:
        logger.warning("invalid_int_env_ignored", extra={"var": name, "value": raw, "fallback": default})
        return default


AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

# Max Athena queries in flight at once across the whole discovery. Sampling is
# I/O-bound (blocking boto3 submit + 1s poll-waits per query); boto3 has no
# native async, so we fan out with a ThreadPoolExecutor — the GIL releases
# during the socket wait, so threads overlap the poll-waits (the entire win).
# Athena enforces a per-account concurrent-DML limit (default ~20-25), and each
# thread holds one column across BOTH of its queries, so this cap bounds total
# concurrent queries.
# ponytail: fixed cap tuned under the default Athena DML limit; raise the env
# var if the account has a higher concurrent-query quota.
ATHENA_SAMPLING_CONCURRENCY = _int_env("ATHENA_SAMPLING_CONCURRENCY", 16)

# String/categorical types worth sampling (Glue/Trino type names). Numeric,
# temporal, and binary columns are excluded — their values are not useful enum
# hints and are more likely high-cardinality/PII. Mirrors
# JdbcConnector._SAMPLEABLE_TYPE_PREFIXES.
_SAMPLEABLE_TYPE_PREFIXES = ("char", "varchar", "text", "string")

# Types worth a RANGE instead of an enumeration. Glue/Trino spellings of
# JdbcConnector._NUMERIC_TYPE_PREFIXES / _TEMPORAL_TYPE_PREFIXES: Glue reports
# "bigint"/"double"/"decimal(10,2)"/"timestamp", and Trino adds "real".
_NUMERIC_TYPE_PREFIXES = ("tinyint", "smallint", "int", "bigint", "float", "double", "real", "decimal", "numeric")
_TEMPORAL_TYPE_PREFIXES = ("date", "timestamp")
# "interval day to second" starts with "int" but is a duration, not a number.
_STATS_TYPE_EXCLUSIONS = ("interval",)

# Athena query settling — discovery runs in a 15-min Lambda; keep the per-query
# wait short so a slow/blocked column can't dominate the scan.
_POLL_INTERVAL_S = 1.0
_QUERY_TIMEOUT_S = 30
_TERMINAL_STATES = {"SUCCEEDED", "FAILED", "CANCELLED"}
# get_query_results page size — covers the COUNT row and the DISTINCT LIMIT
# (<= MAX_ENUM_DISTINCT) plus Athena's header row.
_RESULTS_PAGE_SIZE = 200


def _quote_ident(ident: str) -> str:
    """Double-quote an Athena identifier, escaping embedded quotes."""
    return '"' + ident.replace('"', '""') + '"'


class AthenaSampler:
    """Profiles Glue table columns via Athena: enum values, and value ranges.

    One instance per discovery; reuses a boto3 Athena client. ``workgroup`` and
    ``output_location`` come from env (set by the sources stack); when neither is
    available sampling is skipped (returns ``{}``) rather than failing.
    """

    def __init__(
        self,
        region: str = AWS_REGION,
        workgroup: str | None = None,
        output_location: str | None = None,
        catalog: str = "AwsDataCatalog",
    ):
        """Configure the sampler's Athena target and query settings.

        Args:
            region: AWS region for the Athena client.
            workgroup: Athena workgroup to run queries in; falls back to the
                ``ATHENA_WORKGROUP`` env var.
            output_location: S3 URI for query results; falls back to a path
                derived from the ``ATHENA_SPILL_BUCKET`` env var.
            catalog: Glue data catalog name to query against.
        """
        self._region = region
        self._workgroup = workgroup or os.getenv("ATHENA_WORKGROUP", "")
        self._output_location = output_location or (
            f"s3://{os.getenv('ATHENA_SPILL_BUCKET')}/enum-sampling/" if os.getenv("ATHENA_SPILL_BUCKET") else ""
        )
        self._catalog = catalog
        self._client = None

    def _athena(self):
        if self._client is None:
            self._client = boto3.client("athena", region_name=self._region)
        return self._client

    @property
    def enabled(self) -> bool:
        """Sampling requires a workgroup or an explicit output location."""
        return bool(self._workgroup or self._output_location)

    def sample_columns(
        self,
        database: str,
        table: str,
        columns: list[tuple[str, str]],
        *,
        max_distinct: int = MAX_ENUM_DISTINCT,
    ) -> dict[str, list[str]]:
        """Sample enum-like values for one table's ``(name, data_type)`` columns.

        Sync entry point (unchanged signature). Delegates to :meth:`sample_all`
        so the per-column sampling fans out on the shared thread pool. Returns
        ``{column_name: [values]}`` only for columns that pass the cardinality +
        repetition gate. Non-string columns are skipped up front.
        """
        if not self.enabled:
            logger.info("athena_sampling_skipped_no_workgroup", extra={"database": database, "table": table})
            return {}
        by_table = self.sample_all(database, [(table, columns)], max_distinct=max_distinct)
        return by_table.get(table, {})

    def sample_all(
        self,
        database: str,
        tables: list[tuple[str, list[tuple[str, str]]]],
        *,
        max_distinct: int = MAX_ENUM_DISTINCT,
        max_workers: int | None = None,
    ) -> dict[str, dict[str, list[str]]]:
        """Sample enum-like values for many tables in parallel.

        ``tables`` is ``[(table_name, [(col_name, data_type), ...]), ...]``.
        Fans out at the COLUMN level across every table (one thread task per
        sampleable ``(table, col)`` pair) so the most Athena query-poll waits
        overlap, bounded by ``max_workers`` (defaults to the module cap; each
        thread holds one column across BOTH of its queries → total concurrent
        Athena queries stay within the account DML limit). Returns
        ``{table_name: {col_name: [values]}}`` for columns that pass the gate;
        best-effort — a per-column failure leaves that column unsampled and
        never aborts the others (see :meth:`_sample_one_guarded`).
        """
        if not self.enabled:
            return {}
        tasks = [(tname, col) for tname, columns in tables for col, dtype in columns if _is_sampleable(dtype)]
        if not tasks:
            return {}

        out: dict[str, dict[str, list[str]]] = {}
        workers = max_workers or ATHENA_SAMPLING_CONCURRENCY
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(self._sample_one_guarded, database, tname, col, max_distinct): (tname, col)
                for tname, col in tasks
            }
            for future in as_completed(futures):
                tname, col, values = future.result()
                if values:
                    out.setdefault(tname, {})[col] = values
        return out

    def _sample_one_guarded(self, database: str, table: str, col: str, max_distinct: int) -> tuple[str, str, list[str]]:
        """Never-raising wrapper around :meth:`_sample_one` for the thread pool.

        Returns ``(table, col, values)`` so results reassemble correctly no
        matter the completion order. Any Athena/LF/permission error leaves the
        column unsampled (empty list) — one failure never fails the others.
        """
        try:
            return table, col, self._sample_one(database, table, col, max_distinct)
        except Exception:
            logger.warning(
                "athena_sample_column_failed",
                extra={"database": database, "table": table, "column": col},
                exc_info=True,
            )
            return table, col, []

    def _sample_one(self, database: str, table: str, col: str, max_distinct: int) -> list[str]:
        q_table = f"{_quote_ident(database)}.{_quote_ident(table)}"
        q_col = _quote_ident(col)
        where = f"WHERE {q_col} IS NOT NULL AND CAST({q_col} AS VARCHAR) <> ''"

        # Gate query: total non-null rows + distinct count.
        rows = self._run(f"SELECT COUNT(*), COUNT(DISTINCT {q_col}) FROM {q_table} {where}")
        if not rows or not rows[0]:
            return []
        total = _to_int(rows[0][0])
        distinct = _to_int(rows[0][1])
        # Enum-like: bounded distinct set with meaningful repetition. Excludes
        # unique-identifier columns (distinct ≈ total) regardless of table size.
        if not (1 <= distinct <= max_distinct and total >= MIN_REPETITION_FACTOR * distinct):
            return []

        value_rows = self._run(f"SELECT DISTINCT {q_col} FROM {q_table} {where} LIMIT {max_distinct}")
        values = [str(r[0])[:100] for r in value_rows if r and r[0] is not None]
        # Value-shape backstop: drop low-cardinality free-text (long/multi-word).
        return values if values_look_categorical(values) else []

    def stat_all(
        self,
        database: str,
        tables: list[tuple[str, list[tuple[str, str]]]],
        *,
        max_workers: int | None = None,
    ) -> dict[str, dict[str, dict[str, str]]]:
        """Compute value statistics for many tables' numeric/date columns.

        The numeric and temporal counterpart to :meth:`sample_all`, with the
        same shape: ``tables`` is ``[(table_name, [(col_name, data_type), …])]``
        and the fan-out is per ``(table, column)`` so Athena's query-poll waits
        overlap. Returns ``{table: {column: {"kind": …, "minimum": …, …}}}`` —
        the field names of ``coa_common.domain_models.ColumnStatistics``, which
        the connector maps onto the model.

        One query per column, not one per table: Athena bills by bytes scanned,
        and a single column's aggregate scans only that column's stripes in a
        columnar format, so per-column costs no more than a batched query while
        keeping one unaggregatable column from voiding the whole table.
        """
        if not self.enabled:
            return {}
        tasks = [
            (tname, col, kind) for tname, columns in tables for col, dtype in columns if (kind := _stat_kind(dtype))
        ]
        if not tasks:
            return {}

        out: dict[str, dict[str, dict[str, str]]] = {}
        workers = max_workers or ATHENA_SAMPLING_CONCURRENCY
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(self._stats_one_guarded, database, tname, col, kind) for tname, col, kind in tasks]
            for future in as_completed(futures):
                tname, col, stats = future.result()
                if stats:
                    out.setdefault(tname, {})[col] = stats
        return out

    def _stats_one_guarded(self, database: str, table: str, col: str, kind: str) -> tuple[str, str, dict[str, str]]:
        """Never-raising wrapper around :meth:`_stats_one` for the thread pool."""
        try:
            return table, col, self._stats_one(database, table, col, kind)
        except Exception:
            logger.warning(
                "athena_stats_column_failed",
                extra={"database": database, "table": table, "column": col},
                exc_info=True,
            )
            return table, col, {}

    def _stats_one(self, database: str, table: str, col: str, kind: str) -> dict[str, str]:
        """Aggregate one column: min/max, plus average and median for numerics.

        The median is ``approx_percentile`` rather than an exact one: Trino has
        no ``PERCENTILE_CONT``, and on the table sizes Athena is pointed at an
        exact median would mean a full sort for a number nobody needs to more
        than a few significant digits anyway.
        """
        q_table = f"{_quote_ident(database)}.{_quote_ident(table)}"
        q_col = _quote_ident(col)
        where = f"WHERE {q_col} IS NOT NULL"
        keys = ["minimum", "maximum"]
        exprs = [f"MIN({q_col})", f"MAX({q_col})"]
        if kind == "numeric":
            keys += ["average", "median"]
            exprs += [f"AVG({q_col})", f"approx_percentile({q_col}, 0.5)"]
        rows = self._run(f"SELECT {', '.join(exprs)} FROM {q_table} {where}")
        if not rows or not rows[0] or rows[0][0] is None:
            return {}
        # Athena returns every cell as a string already, so the JDBC path's
        # type rendering has nothing to do here — but the derived statistics
        # still get rounded to the same width, so both connectors put the same
        # shape of number in front of the same consumer.
        stats = {"kind": kind}
        for key, value in zip(keys, rows[0], strict=False):
            if value is None:
                continue
            stats[key] = derived_stat_literal(value) if key in ("average", "median") else str(value)
        return stats

    def _run(self, sql: str) -> list[list]:
        """Execute an Athena query and return rows (excluding the header)."""
        athena = self._athena()
        kwargs: dict = {
            "QueryString": sql,
            "QueryExecutionContext": {"Catalog": self._catalog},
        }
        if self._workgroup:
            kwargs["WorkGroup"] = self._workgroup
        if self._output_location:
            kwargs["ResultConfiguration"] = {"OutputLocation": self._output_location}
        qid = athena.start_query_execution(**kwargs)["QueryExecutionId"]

        deadline = time.monotonic() + _QUERY_TIMEOUT_S
        while time.monotonic() < deadline:
            state = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
            if state in _TERMINAL_STATES:
                if state != "SUCCEEDED":
                    return []
                break
            time.sleep(_POLL_INTERVAL_S)
        else:
            return []

        resp = athena.get_query_results(QueryExecutionId=qid, MaxResults=_RESULTS_PAGE_SIZE)
        rows = resp.get("ResultSet", {}).get("Rows", [])
        # Row 0 is the column header; each row is {"Data": [{"VarCharValue": ...}]}.
        out: list[list] = []
        for row in rows[1:]:
            out.append([cell.get("VarCharValue") for cell in row.get("Data", [])])
        return out


def _is_sampleable(data_type: str) -> bool:
    dt = (data_type or "").lower()
    return any(dt.startswith(p) for p in _SAMPLEABLE_TYPE_PREFIXES)


def _stat_kind(data_type: str) -> str:
    """Classify a column for value statistics: "numeric", "temporal", or "".

    The empty string means "do not profile" — a string, boolean, binary or
    complex column, for which a range is meaningless (strings are covered by
    the enum sampler instead).
    """
    dt = (data_type or "").lower()
    if any(dt.startswith(p) for p in _STATS_TYPE_EXCLUSIONS):
        return ""
    if any(dt.startswith(p) for p in _NUMERIC_TYPE_PREFIXES):
        return "numeric"
    if any(dt.startswith(p) for p in _TEMPORAL_TYPE_PREFIXES):
        return "temporal"
    return ""


def _to_int(v) -> int:
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0
