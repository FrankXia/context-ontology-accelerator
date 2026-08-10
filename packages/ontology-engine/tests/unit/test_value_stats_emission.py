# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for value-statistics emission into the induced ontology.

Covers the last two hops of the numeric/temporal profiling pipeline: the
catalog dict parsing into ``CatalogColumnStatistics``, and ``_add_value_stats``
turning that into ``coa:minValue`` / ``maxValue`` / ``avgValue`` /
``medianValue`` (numeric) or ``coa:earliestValue`` / ``latestValue``
(date/time) triples with well-formed XSD datatypes.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest
from coa_ontology.inducer.services.data_catalog import CatalogColumn
from coa_ontology.inducer.strategies.base import SCL
from coa_ontology.inducer.strategies.table_to_ontology import _add_value_stats, _stat_datatype
from rdflib import XSD, Graph, URIRef

pytestmark = pytest.mark.unit

PROP = URIRef("http://example.org/ont#amount")


def _emit(stats) -> Graph:
    g = Graph()
    _add_value_stats(g, PROP, stats)
    return g


def _column(statistics: dict | None) -> CatalogColumn:
    return CatalogColumn(name="amount", dataType="numeric", statistics=statistics)


class TestNumericEmission:
    def test_all_four_predicates_emitted(self):
        g = _emit(
            _column(
                {
                    "kind": "numeric",
                    "minimum": "0.99",
                    "maximum": "4317.00",
                    "average": "84.2136",
                    "median": "42.5",
                }
            ).statistics
        )
        # observed values keep their exact lexical form — no float round-trip
        assert str(g.value(PROP, SCL.minValue)) == "0.99"
        assert g.value(PROP, SCL.minValue).toPython() == Decimal("0.99")
        assert str(g.value(PROP, SCL.maxValue)) == "4317.00"
        assert str(g.value(PROP, SCL.avgValue)) == "84.2136"
        assert str(g.value(PROP, SCL.medianValue)) == "42.5"
        # numeric columns must not claim a temporal range
        assert g.value(PROP, SCL.earliestValue) is None

    def test_missing_median_emits_no_predicate(self):
        # MySQL / SQL Server have no aggregate percentile — the other three
        # statistics still land.
        g = _emit(_column({"kind": "numeric", "minimum": "1", "maximum": "9", "average": "5"}).statistics)
        assert g.value(PROP, SCL.medianValue) is None
        assert g.value(PROP, SCL.avgValue) is not None

    def test_observed_integers_typed_as_integer(self):
        g = _emit(_column({"kind": "numeric", "minimum": "1", "maximum": "9"}).statistics)
        assert g.value(PROP, SCL.minValue).datatype == XSD.integer

    def test_derived_whole_number_is_decimal_not_integer(self):
        # An average that lands on a whole number is still a rational: typing it
        # xsd:integer would license a reasoner to conclude the column is
        # integral when it is not.
        g = _emit(_column({"kind": "numeric", "minimum": "1", "average": "5"}).statistics)
        assert g.value(PROP, SCL.avgValue).datatype == XSD.decimal

    def test_exponent_form_typed_as_double_not_decimal(self):
        # "%g" renders very large/small averages in exponent form, which is a
        # valid xsd:double lexical form but NOT a valid xsd:decimal one.
        g = _emit(_column({"kind": "numeric", "minimum": "0", "average": "1.23457e+20"}).statistics)
        avg = g.value(PROP, SCL.avgValue)
        assert avg.datatype == XSD.double
        assert avg.toPython() == pytest.approx(1.23457e20)

    def test_negative_values_keep_their_sign_and_type(self):
        g = _emit(_column({"kind": "numeric", "minimum": "-40", "maximum": "-1.5"}).statistics)
        assert g.value(PROP, SCL.minValue).datatype == XSD.integer
        assert g.value(PROP, SCL.maxValue).toPython() == -1.5


class TestTemporalEmission:
    def test_datetime_range_uses_earliest_latest(self):
        g = _emit(
            _column({"kind": "temporal", "minimum": "2019-01-05T08:30:00", "maximum": "2026-08-01T12:00:00"}).statistics
        )
        earliest = g.value(PROP, SCL.earliestValue)
        assert earliest.datatype == XSD.dateTime
        assert str(earliest) == "2019-01-05T08:30:00"
        assert g.value(PROP, SCL.latestValue).datatype == XSD.dateTime
        # a temporal column must not claim a numeric range
        assert g.value(PROP, SCL.minValue) is None
        assert g.value(PROP, SCL.avgValue) is None

    def test_space_separated_timestamp_normalized_to_iso(self):
        # Athena renders a timestamp with a SPACE separator. Typed xsd:dateTime
        # as-is it is a malformed literal that parses to nothing, so the
        # separator is normalized before the literal is built.
        g = _emit(
            _column({"kind": "temporal", "minimum": "2019-01-05 08:30:00", "maximum": "2026-08-01 12:00:00"}).statistics
        )
        earliest = g.value(PROP, SCL.earliestValue)
        assert str(earliest) == "2019-01-05T08:30:00"
        assert earliest.datatype == XSD.dateTime
        # the round-trip actually parses now, which is the point
        assert earliest.toPython() == datetime(2019, 1, 5, 8, 30)

    def test_date_only_range_typed_as_date(self):
        g = _emit(_column({"kind": "temporal", "minimum": "2020-03-01", "maximum": "2026-07-31"}).statistics)
        assert g.value(PROP, SCL.earliestValue).datatype == XSD.date

    def test_time_only_range_typed_as_time(self):
        g = _emit(_column({"kind": "temporal", "minimum": "08:30:00", "maximum": "17:45:00"}).statistics)
        assert g.value(PROP, SCL.earliestValue).datatype == XSD.time


class TestNothingToEmit:
    def test_column_without_statistics_emits_nothing(self):
        assert len(_emit(_column(None).statistics)) == 0

    def test_unknown_kind_emits_nothing(self):
        # Guards against a future/garbled kind silently emitting numeric
        # predicates over values that are not numbers.
        assert len(_emit(_column({"kind": "categorical", "minimum": "x"}).statistics)) == 0

    def test_blank_fields_emit_no_predicate(self):
        g = _emit(_column({"kind": "numeric", "minimum": "", "maximum": "9", "average": ""}).statistics)
        assert g.value(PROP, SCL.minValue) is None
        assert g.value(PROP, SCL.avgValue) is None
        assert len(g) == 1


class TestStatDatatype:
    @pytest.mark.parametrize(
        ("value", "temporal", "derived", "expected"),
        [
            ("42", False, False, XSD.integer),
            ("42", False, True, XSD.decimal),
            ("42.5", False, False, XSD.decimal),
            (".5", False, False, XSD.decimal),
            ("1e-9", False, True, XSD.double),
            ("2020-01-01", True, False, XSD.date),
            ("2020-01-01T00:00:00", True, False, XSD.dateTime),
            ("2020-01-01 00:00:00", True, False, XSD.dateTime),
            ("13:00:00", True, False, XSD.time),
        ],
    )
    def test_datatype_from_lexical_form(self, value, temporal, derived, expected):
        assert _stat_datatype(value, temporal=temporal, derived=derived) == expected
