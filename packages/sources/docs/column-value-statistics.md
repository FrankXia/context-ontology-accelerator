# Column Value Statistics

Discovery profiles a column in one of two ways, decided by its type, and never
both:

| Column type | Profiler | Emitted as |
|-------------|----------|------------|
| String / categorical | Enum sampling — bounded distinct set with per-value repetition | `coa:distinctValues` |
| Numeric | Value statistics — minimum, maximum, average, median | `coa:minValue` / `maxValue` / `avgValue` / `medianValue` |
| Date / time | Value statistics — earliest and latest | `coa:earliestValue` / `latestValue` |

This document covers the second and third rows. The categorical path is older and
documented in the docstrings on `Dialect.fetch_distinct_values`.

Both halves answer the same question — *what values does this column actually
hold?* — for a consumer that would otherwise know only the column's type. The
statistics are carried from discovery through to the induced ontology, where
they annotate the datatype property:

```turtle
# numeric column — bounds, plus the two derived measures of centre
ind:orderAmount  coa:minValue 0.99 ;
                 coa:maxValue 4317.00 ;
                 coa:avgValue 84.2136 ;
                 coa:medianValue 42.5 .

# date/time column — the window the table actually covers
ind:orderedAt    coa:earliestValue "2019-01-05T08:30:00"^^xsd:dateTime ;
                 coa:latestValue   "2026-08-01T12:00:00"^^xsd:dateTime .
```

Date/time columns get their own predicate pair rather than reusing
`minValue`/`maxValue`, because the two answer different questions — a numeric
range bounds a filter, a temporal range states coverage — and because reading
the ontology should not require chasing `rdfs:range` to learn which one is in
front of you.

## Pipeline

A statistic has to survive every stage between the database and the graph; a
break at any one of them silently loses the ones after it. Hops 1 and 2 have two
implementations because discovery has two connectors.

| Hop | Location | What happens |
|-----|----------|--------------|
| 1 | `connectors/dialects.py` | `InformationSchemaDialect.fetch_value_stats` — one query per column computing every statistic for it in a single pass. `_median_expr` is the per-engine hook. `_observed_literal` renders MIN/MAX, `derived_stat_literal` renders AVG/median |
| 1′ | `connectors/athena_sampler.py` | `AthenaSampler.stat_all` → `_stats_one`, on the module's existing bounded thread pool so Athena's query-poll waits overlap |
| 2 | `connectors/jdbc.py` | `_NUMERIC_TYPE_PREFIXES` / `_TEMPORAL_TYPE_PREFIXES` gate eligibility; `_safe_value_stats` calls the dialect and maps onto the domain model. Runs *after* the constraint fetch — it needs the primary key to recognise surrogate ids |
| 2′ | `connectors/glue_catalog.py` | `_sample_value_stats`, mirroring the `_sample_enum_values` beside it. Partition keys excluded, as for enum sampling |
| 3 | `coa_common/domain_models.py` | `ColumnStatistics` dataclass, `Column.statistics` field |
| 4 | `coa_common/datazone_forms.py`, `metadata_store/catalog_reader.py` | DataZone round-trip, then the induction-shaped catalog JSON |
| 5 | `inducer/services/data_catalog.py`, `induce_catalog.py` | `CatalogColumnStatistics` model and pass-through |
| 6 | `inducer/strategies/table_to_ontology.py` | `_add_value_stats` emits triples, `_stat_datatype` types each literal, `_normalize_temporal` repairs Athena's separator |

> **Hop 4 is the one that bites.** DataZone is the persistence layer *between*
> discovery and induction. Serialization is automatic — `to_dict` recurses into
> nested dataclasses — but rehydration in `deserialize_form` is explicit. Add a
> field to `Column` without adding it to `_column_statistics`/`deserialize_form`
> and it will be written to DataZone and silently dropped on the read back,
> passing every test that does not round-trip.

## Design Decisions

**Every value is a string, end to end.** A column may be an arbitrary-precision
`DECIMAL`, a 64-bit integer, or a timestamp with time zone. Float would silently
round the first two and cannot hold the third. The string is the lossless form
for the whole trip, and RDF literals are lexical anyway. An empty string means
"not computed", never "zero".

**Observed values are exact; derived values are rounded.** `MIN`/`MAX` are never
rounded — they are real data a caller may paste straight into a filter. `AVG` and
median are cut to six significant digits (`_DERIVED_STAT_SIG_DIGITS`), because
PostgreSQL returns `AVG` over an integer column as a ~30-digit `NUMERIC` whose
tail costs prompt tokens and helps nobody. The same rounding runs on the Athena
path, so both connectors put the same shape of number in front of the same
consumer.

**Single-column numeric primary keys are skipped.** The min, max and average of a
surrogate id describe a sequence generator, not the business data, and mislead a
reader who takes them for a value range. This is the numeric analogue of the enum
sampler's `MIN_REPETITION_FACTOR` gate, which exists to drop the same columns.
Composite-key members and date/time keys are *not* skipped — a partition date's
range is exactly the fact a caller wants. Glue exposes no primary keys, so the
Glue path has none to exclude.

**Literal datatypes come from the value, not from `rdfs:range`.** `_SQL_TO_XSD`
keys on the whole base type, so PostgreSQL's `integer`, `numeric` and
`timestamp without time zone` all fall through it to `xsd:string` — and
`coa:minValue "0.99"^^xsd:string` is worse than useless to a consumer trying to
compare it. `_stat_datatype` reads the value's own lexical form, which is always
available and always right. Two consequences worth knowing:

- A derived statistic is never typed `xsd:integer` even when it lands on a whole
  number. The mean of an integer column is a rational that happened to come out
  even, and `xsd:integer` would license a reasoner to conclude otherwise.
- Exponent-form values (what `%g` produces for very large or very small averages)
  are typed `xsd:double`, not `xsd:decimal` — `1.23e+20` is a valid lexical form
  for the former and malformed for the latter.

Repairing `_SQL_TO_XSD` itself was deliberately left alone: it would change every
emitted property's `rdfs:range` product-wide.

**Athena timestamps are normalized before they become literals.** Athena renders
a timestamp with a *space* between date and time. That is a fine SQL rendering
and a malformed `xsd:dateTime` — a literal typed with it parses to nothing.
`_normalize_temporal` fixes the separator at the RDF boundary, so any future
producer with the same habit is covered. The JDBC path already emits `isoformat`;
this is what makes the two connectors agree.

## Engine Support

Min, max and average are available everywhere the connector reaches. The median
is not — and it degrades per *statistic* rather than per column, so an engine
without a percentile aggregate still gets the other three rather than failing the
column outright. That is the whole reason `_median_expr` returns `str | None`
instead of raising.

| Engine | Min / Max | Average | Median | Notes |
|--------|-----------|---------|--------|-------|
| PostgreSQL | Yes | Yes | Exact | SQL:2003 `PERCENTILE_CONT … WITHIN GROUP` |
| Redshift | Yes | Yes | Exact | Inherits `PostgresDialect` |
| Snowflake | Yes | Yes | Exact | Accepts the same ordered-set aggregate |
| Glue / Athena | Yes | Yes | Approximate | Trino has no `PERCENTILE_CONT`; uses `approx_percentile` |
| MySQL | Yes | Yes | **None** | MySQL 8 has neither `PERCENTILE_CONT` nor `MEDIAN`. MariaDB 10.3+ does, but one dialect serves both and cannot tell them apart without a version probe |
| SQL Server | Yes | Yes | **None** | T-SQL's `PERCENTILE_CONT` is window-only — it needs `OVER()` and returns a row per input row, so it cannot share the aggregate SELECT with MIN/MAX/AVG |
| Oracle | **None** | **None** | **None** | `OracleDialect` extends `Dialect` directly rather than `InformationSchemaDialect`, so it inherits the base no-op — exactly as it already does for `fetch_distinct_values` |

## Cost

One query per column, not one batched query per table. This is deliberate on both
connectors:

- It keeps one odd column — an unaggregatable domain type, a column-level grant —
  from costing the whole table its statistics.
- It matches the cost profile `fetch_distinct_values` already establishes, which
  issues up to two queries per *string* column.
- On Athena, a single column's aggregate scans only that column's stripes in a
  columnar format, so per-column costs little more than a batched query.

On a wide fact table this is still a scan per numeric column against a row-store.
Batching per table is the fix if it proves to matter — worth measuring before
assuming it does.

The Glue/Athena fan-out is bounded by `ATHENA_SAMPLING_CONCURRENCY` (default
`16`), the same cap that governs enum sampling; the account's Athena
concurrent-DML quota is the real ceiling. See the scan-timeout row in
`external-docs/content/sources.md`.

## Known Gaps

**The statistics do not reach the LLM yet.** They stop at the induced ontology
graph. Two further hops put them in front of a model: the ingest text builder
(`catalog/ingest.py`, where they belong in `context_text` and pointedly *not* in
`embed_text` — sampled values are noise for retrieval recall) and the serve T-Box
context (`tier2/ontop/tbox_context.py`, an `OPTIONAL` per predicate plus one
clause on the rendered property line). Note that unlike `coa:distinctValues`,
these are scalars — one row per property, no result fan-out to re-accumulate in
`_parse_results`.

**Oracle is unprofiled.** Consistent with its existing lack of enum sampling, but
a gap rather than a decision that Oracle sources should go without.

**Staleness is not modelled.** A min/max is a point-in-time claim that drifts with
every insert, and unlike a categorical domain it does not degrade gracefully — a
stale upper bound tells a reader a filter range is empty when it is not. Nothing
here stamps an as-of date. If this becomes a problem, the options are to carry a
timestamp and surface it wherever the values are rendered, or to restrict the
emitted set to statistics that are stable under append (units, magnitude, sign,
null fraction) rather than exact extrema.

## Tests

| File | Covers |
|------|--------|
| `packages/ontology-engine/tests/unit/test_value_stats_emission.py` | Predicate choice per kind, XSD typing from lexical form, timestamp normalization, nothing-to-emit cases |
| `packages/sources/tests/unit/database/test_jdbc_connector.py` (`TestSafeValueStats`) | Type routing, `interval` exclusion, surrogate-PK skip, composite and temporal keys kept, failure isolation |
| `packages/sources/tests/unit/database/test_dialects.py` (`TestFetchValueStats`) | Aggregate SQL per engine, all-NULL columns omitted, per-column error containment, median hooks |
| `packages/sources/tests/unit/database/test_athena_sampler.py` (`TestAthenaValueStats`) | Glue type gating, `approx_percentile`, disabled sampler, one column's failure not costing the rest |
| `libs/common/tests/unit/test_datazone_forms.py` | Round-trip survival, and legacy columns written before the field existed |
| `packages/ontology-engine/tests/unit/test_catalog_to_tables.py` | Catalog pass-through into the inducer's column dict |

When changing any hop, the round-trip test in `test_datazone_forms.py` is the one
that catches a dropped field — per-hop unit tests all pass while the value never
arrives.
