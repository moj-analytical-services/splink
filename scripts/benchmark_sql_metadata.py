"""Run python -m scripts.benchmark_sql_metadata from the repository root.

The default job creates a fresh DuckDB linker and predicts on fake_1000.
Pass --settings model.json to time just the settings and SQL projections
of a larger model without needing its data. Run in a dedicated process.
"""

import argparse
import gc
import json
import logging
import tracemalloc
from contextlib import contextmanager, nullcontext
from pathlib import Path
from statistics import median
from time import perf_counter
from unittest.mock import patch

import duckdb
import sqlglot

from splink import DuckDBAPI, Linker, SettingsCreator
from splink.internals import comparison_level as levels
from splink.internals.input_column import SqlglotColumnTreeBuilder as Builder
from tests.basic_settings import get_settings_dict

parse = Builder.from_raw_column_name_or_column_reference.__func__
render = Builder.sql.fget
validate = levels._validate_sql_condition
caches = (parse, render, validate)


@contextmanager
def uncached():
    with (
        patch.object(
            Builder,
            "from_raw_column_name_or_column_reference",
            classmethod(parse.__wrapped__),
        ),
        patch.object(Builder, "sql", property(render.__wrapped__)),
        patch.object(levels, "_validate_sql_condition", validate.__wrapped__),
    ):
        yield


def run(settings):
    if settings is not None:
        gc.collect()
        start = perf_counter()
        model = SettingsCreator.from_path_or_dict(settings).get_settings("duckdb")
        output = (
            model._columns_to_select_for_blocking,
            model._columns_to_select_for_comparison_vector_values,
        )
        return perf_counter() - start, output

    with duckdb.connect(config={"threads": 1}) as con:
        con.execute(
            "CREATE TABLE people AS FROM read_csv_auto(?)",
            ["tests/datasets/fake_1000_from_splink_demos.csv"],
        )
        source = DuckDBAPI(connection=con).register("people")
        gc.collect()
        start = perf_counter()
        linker = Linker(source, settings=get_settings_dict())
        result = linker.inference.predict().as_duckdbpyrelation()
        result.count("*").fetchall()
        elapsed = perf_counter() - start
        return elapsed, result.order("ALL").fetchall()


def clear():
    for cache in caches:
        cache.cache_clear()


def benchmark(settings, pairs):
    with uncached():
        _, expected = run(settings)
    for warm in (False, True):
        samples = {False: [], True: []}
        for i in range(pairs):
            for enabled in (bool(i % 2), not bool(i % 2)):
                if not warm:
                    clear()
                    levels._input_columns_used_by_sql_condition_cached.cache_clear()
                with nullcontext() if enabled else uncached():
                    elapsed, output = run(settings)
                assert output == expected
                samples[enabled].append(elapsed * 1000)

        changes = [
            100 * (on / off - 1) for off, on in zip(samples[False], samples[True])
        ]
        calls = []
        for enabled in (False, True):
            if not warm:
                clear()
                levels._input_columns_used_by_sql_condition_cached.cache_clear()
            with nullcontext() if enabled else uncached():
                with patch.object(sqlglot, "parse_one", wraps=sqlglot.parse_one) as spy:
                    run(settings)
                    calls.append(spy.call_count)
        print(  # noqa: T201
            f"{'warm' if warm else 'cold'} ({pairs} pairs), median ms off/on "
            f"{median(samples[False]):.2f}/{median(samples[True]):.2f}, "
            f"paired change {median(changes):+.1f}%, "
            f"faster in {sum(d < 0 for d in changes)}/{pairs}, parse_one calls {calls}"
        )

    # Measure retained Python allocations separately from timings and native RSS.
    clear()
    tracemalloc.start()
    run(settings)
    sizes = [cache.cache_info().currsize for cache in caches]
    gc.collect()
    before = tracemalloc.get_traced_memory()[0]
    clear()
    gc.collect()
    released = before - tracemalloc.get_traced_memory()[0]
    tracemalloc.stop()
    print(f"Entries {sizes}, released {released / 1024:.1f} KiB")  # noqa: T201


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--settings", type=Path)
    parser.add_argument("--pairs", type=int, default=24)
    args = parser.parse_args()
    if args.pairs < 1:
        parser.error("--pairs must be positive")
    benchmark(
        json.loads(args.settings.read_text()) if args.settings else None, args.pairs
    )
