from dataclasses import replace
from unittest.mock import patch

import pytest
import sqlglot

from splink.internals.comparison_level import ComparisonLevel, _validate_sql_condition
from splink.internals.dialects import SplinkDialect
from splink.internals.input_column import InputColumn, SqlglotColumnTreeBuilder

parse = SqlglotColumnTreeBuilder.from_raw_column_name_or_column_reference
render = SqlglotColumnTreeBuilder._sql_with


@pytest.fixture(autouse=True)
def clear_caches():
    for cache in (parse, render, _validate_sql_condition):
        cache.cache_clear()
    yield
    for cache in (parse, render, _validate_sql_condition):
        cache.cache_clear()


def test_column_reuse_keeps_trees_independent():
    column = parse("person['key']", "duckdb")
    tree = column.as_sqlglot_tree
    tree.set("this", sqlglot.column("other"))
    again = parse("person['key']", "duckdb")
    assert parse.cache_info().hits == 1
    assert again.as_sqlglot_tree is not tree
    assert again.sql == "\"person\"['key']"
    assert parse("person['key']", "spark").sql == "`person`['key']"


def test_rendered_sql_is_keyed_by_value():
    column = SqlglotColumnTreeBuilder("city", sqlglot_dialect="duckdb")
    assert column.sql == '"city"'
    assert replace(column).sql == '"city"'
    assert render.cache_info().hits == 1
    assert replace(column, quoted=False).sql == "city"
    assert replace(column, table="l", alias="city_l").sql == '"l"."city" AS "city_l"'
    assert replace(column, sqlglot_dialect="spark").sql == "`city`"


def test_validation_is_shared_across_levels_but_separates_dialects():
    for dialect in ("duckdb", "duckdb", "spark"):
        ComparisonLevel(
            sql_condition="city_l = city_r",
            sql_dialect=SplinkDialect.from_string(dialect),
        )
    info = _validate_sql_condition.cache_info()
    assert (info.hits, info.misses) == (1, 2)


def test_invalid_sql_is_retried():
    for _ in range(2):
        with pytest.raises(ValueError, match="Error parsing sql_statement") as exc:
            _validate_sql_condition("city_l =", "duckdb")
        assert isinstance(exc.value.__cause__, sqlglot.ParseError)
    assert _validate_sql_condition.cache_info().currsize == 0


def test_cache_limits_and_eviction():
    for i in range(513):
        column = parse(f"city_{i}", "duckdb")
        assert column.sql == f'"city_{i}"'
        _validate_sql_condition(f"city_l = {i}", "duckdb")
    assert parse.cache_info().currsize == 128
    assert render.cache_info().currsize == 512
    assert _validate_sql_condition.cache_info().currsize == 256
    assert parse("city_0", "duckdb").sql == '"city_0"'
    assert parse.cache_info().misses == 514


def test_repeated_alias_skips_builder_replacement():
    column = InputColumn("person['key']", sqlglot_dialect_str="duckdb")
    expected = column.l_name_as_l
    assert render.cache_info().misses == 2
    with patch("splink.internals.input_column.replace", wraps=replace) as spy:
        again = InputColumn("person['key']", sqlglot_dialect_str="duckdb")
        assert again.l_name_as_l == expected
        spy.assert_not_called()
    assert render.cache_info().hits == 2
    assert column.r_name_as_r != expected
    assert column.unquote().l_name_as_l != expected
    assert column.l_name_as_l == expected
