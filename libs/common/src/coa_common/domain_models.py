# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Domain models for structured data metadata.

Typed dataclasses representing the full lifecycle of table/column metadata
from discovery through enrichment to steward approval. Designed to serialize
cleanly to JSON for DataZone form storage and API responses.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum, StrEnum
from typing import Any

# ── Enums ─────────────────────────────────────────────────────────────


class EnrichmentSource(StrEnum):
    """Origin of a metadata annotation."""

    AI_GENERATED = "AI_GENERATED"
    AI_INFERRED = "AI_INFERRED"
    CATALOG_EXISTING = "CATALOG_EXISTING"
    DETERMINISTIC = "DETERMINISTIC"
    STEWARD_EDITED = "STEWARD_EDITED"
    STEWARD_SPECIFIED = "STEWARD_SPECIFIED"


class ReviewStatus(StrEnum):
    """Steward review state for enriched metadata."""

    PENDING_REVIEW = "PENDING_REVIEW"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


# ── Business Metadata ─────────────────────────────────────────────────


@dataclass
class BusinessMetadata:
    """AI-generated or curated business context for a table or column.

    The ``enrichment_source`` field reflects the provenance of the
    ``description`` (the primary, protected field). ``synonyms``,
    ``glossary_terms`` and ``tags`` may have been added by a separate process
    (e.g. AI enrichment) regardless of this value, since sources rarely
    expose those fields. Use git history or asset revisions for fine-grained
    field-level auditing.

    Provenance values (see ``EnrichmentSource``):
      * ``DETERMINISTIC`` — fetched directly from the source system (Glue
        ``Description``/``Comment``, PostgreSQL ``pg_description``, MySQL
        ``COLUMN_COMMENT``, etc.). Authoritative, do not overwrite.
      * ``CATALOG_EXISTING`` — pulled from a 3rd-party catalog tool
        (Collibra, Atlan, etc.). Authoritative, do not overwrite.
      * ``STEWARD_EDITED`` / ``STEWARD_SPECIFIED`` — set by a human reviewer.
        Authoritative, do not overwrite.
      * ``AI_GENERATED`` — generated via LLM. May be re-generated.
    """

    description: str = ""
    synonyms: list[str] = field(default_factory=list)
    glossary_terms: list[str] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    enrichment_source: str = ""  # EnrichmentSource value
    review_status: str = "PENDING_REVIEW"  # ReviewStatus value
    confidence: float = 0.0  # AI-inference confidence (0.0-1.0); 0 when not AI-generated


# ── Constraints ───────────────────────────────────────────────────────


@dataclass
class PrimaryKey:
    """Primary key definition for a table."""

    columns: list[str] = field(default_factory=list)
    source: str = ""  # EnrichmentSource value
    confidence: float = 0.0


@dataclass
class ForeignKey:
    """Foreign key relationship between tables."""

    column: str = ""
    target_table: str = ""
    target_column: str = ""
    source: str = ""  # EnrichmentSource value
    confidence: float = 0.0


# ── Column ────────────────────────────────────────────────────────────


@dataclass
class ColumnStatistics:
    """Sampled value-distribution statistics for a numeric or date/time column.

    Two shapes share one container, discriminated by ``kind``:

    - ``"numeric"`` — ``minimum``/``maximum``/``average``/``median``. ``median``
      is empty on engines whose SQL has no aggregate percentile function
      (see ``Dialect._median_expr``); the other three are still populated.
    - ``"temporal"`` — ``minimum``/``maximum`` are the earliest and latest
      values in a date/time column. ``average``/``median`` stay empty: a mean
      timestamp is not portable SQL and is not what anyone asks of a date
      column, where the useful fact is the window the table covers.

    Every field is a STRING, deliberately. A column's true type may be an
    arbitrary-precision ``DECIMAL``, a 64-bit integer, or a timestamp with time
    zone — ``float`` would silently round the first two and cannot hold the
    third. The values are rendered verbatim into RDF literals at induction, so
    the string is the lossless form for the whole trip. An empty string means
    "not computed", never "zero".
    """

    kind: str = ""  # "numeric" | "temporal"
    minimum: str = ""
    maximum: str = ""
    average: str = ""
    median: str = ""


@dataclass
class Column:
    """A column within a discovered table.

    The column's description lives on ``business_metadata.description``
    (with provenance via ``business_metadata.enrichment_source``). Source-system
    comments populated by connectors are tagged ``DETERMINISTIC``; AI-generated
    descriptions are tagged ``AI_GENERATED``. There is intentionally no
    separate technical ``description`` field — keep one canonical home so the
    enricher's preservation rules and the catalog UI agree on a single source.
    """

    name: str
    data_type: str
    nullable: bool = True
    is_partition_key: bool = False
    business_metadata: BusinessMetadata = field(default_factory=BusinessMetadata)
    distinct_values: list[str] = field(default_factory=list)
    """Sampled distinct values for low-cardinality categorical columns (capped,
    best-effort). Empty when the column is high-cardinality, non-string, or
    sampling was skipped/unavailable. Used by the serve NL→SQL layer to hint
    the LLM with correct enum literals for WHERE clauses."""
    statistics: ColumnStatistics | None = None
    """Sampled min/max/average/median for a numeric column, or earliest/latest
    for a date/time column (best-effort). ``None`` when the column is neither,
    when the table holds no non-NULL values for it, or when sampling was
    skipped/unavailable. The numeric/temporal counterpart to
    ``distinct_values``: between them, a column that carries either tells the
    serve NL→SQL layer what its values actually look like instead of only what
    type they are."""


# ── Technical Metadata ────────────────────────────────────────────────


@dataclass
class TechnicalMetadata:
    """Source-level technical metadata for a table."""

    column_count: int = 0
    partition_keys: list[str] = field(default_factory=list)
    format: str = ""  # e.g. "parquet", "iceberg", "redshift"
    location: str = ""  # S3 path or connection URI


# ── Table ─────────────────────────────────────────────────────────────


@dataclass
class Table:
    """A discovered table with technical and business metadata.

    The table's own description lives on ``business_metadata.description``.
    ``database_description`` is reserved for the **database/schema**-level
    description (e.g. Glue ``get_database().Description``, PostgreSQL
    ``obj_description((schema)::regnamespace)``, Snowflake
    ``information_schema.schemata.comment``) — not the table itself. The
    enricher passes ``database_description`` to the LLM as "External
    evidence" extra context, alongside any externally-loaded domain
    knowledge (e.g. BIRD evidence) that is also written to this field.
    """

    name: str
    database: str
    data_source_id: str = ""
    namespace_id: str = ""
    database_description: str = ""
    technical_metadata: TechnicalMetadata = field(default_factory=TechnicalMetadata)
    business_metadata: BusinessMetadata = field(default_factory=BusinessMetadata)
    primary_key: PrimaryKey = field(default_factory=PrimaryKey)
    foreign_keys: list[ForeignKey] = field(default_factory=list)
    columns: list[Column] = field(default_factory=list)
    technical_metadata_hash: str = ""

    @property
    def table_id(self) -> str:
        """Canonical identifier: database.table."""
        return f"{self.database}.{self.name}"


# ── Discovery Result ──────────────────────────────────────────────────


@dataclass
class DiscoveredMetadata:
    """Output of a connector's discover_metadata call."""

    tables: list[Table] = field(default_factory=list)

    @property
    def total_columns(self) -> int:
        """Total column count across all discovered tables."""
        return sum(len(t.columns) for t in self.tables)


# ── Serialization ─────────────────────────────────────────────────────


def to_dict(obj: Any) -> Any:
    """Recursively serialize dataclasses to plain dicts for JSON storage."""
    if hasattr(obj, "__dataclass_fields__"):
        return {k: to_dict(v) for k, v in obj.__dict__.items()}
    if isinstance(obj, list):
        return [to_dict(i) for i in obj]
    if isinstance(obj, Enum):
        return obj.value
    return obj
