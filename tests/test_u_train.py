import random

import duckdb
import pyarrow as pa
import pytest

import splink.internals.comparison_library as cl
from splink.internals.duckdb.database_api import DuckDBAPI
from splink.internals.estimate_u import (
    _proportion_sample_size_link_only,
    _rebatch_sample_for_duckdb_parallelism,
)
from splink.internals.linker import Linker
from splink.internals.pipeline import CTEPipeline
from tests.decorator import mark_with_dialects_excluding

random.seed(1)


@mark_with_dialects_excluding()
def test_u_train(test_helpers, dialect):
    helper = test_helpers[dialect]
    data = [
        {"unique_id": 1, "name": "Amanda"},
        {"unique_id": 2, "name": "Robin"},
        {"unique_id": 3, "name": "Robyn"},
        {"unique_id": 4, "name": "David"},
        {"unique_id": 5, "name": "Eve"},
        {"unique_id": 6, "name": "Amanda"},
    ]

    settings = {
        "link_type": "dedupe_only",
        "comparisons": [cl.LevenshteinAtThresholds("name", 2)],
        "blocking_rules_to_generate_predictions": ["l.name = r.name"],
    }
    linker = helper.linker_with_registration([data], settings)
    linker._debug_mode = True
    linker.training.estimate_u_using_random_sampling(max_pairs=1e6)
    cc_name = linker._settings_obj.comparisons[0]

    denom = (6 * 5) / 2  # n(n-1) / 2
    cl_exact = cc_name._get_comparison_level_by_comparison_vector_value(2)
    assert cl_exact.u_probability == 1 / denom
    cl_lev = cc_name._get_comparison_level_by_comparison_vector_value(1)
    assert cl_lev.u_probability == 1 / denom
    cl_no = cc_name._get_comparison_level_by_comparison_vector_value(0)
    assert cl_no.u_probability == (denom - 2) / denom

    br = linker._settings_obj._blocking_rules_to_generate_predictions[0]
    assert br.blocking_rule_sql == "l.name = r.name"


@mark_with_dialects_excluding("postgres")
def test_u_train_link_only(test_helpers, dialect):
    helper = test_helpers[dialect]
    data_l = [
        {"unique_id": 1, "name": "Amanda"},
        {"unique_id": 2, "name": "Robin"},
        {"unique_id": 3, "name": "Robyn"},
        {"unique_id": 4, "name": "David"},
        {"unique_id": 5, "name": "Eve"},
        {"unique_id": 6, "name": "Amanda"},
        {"unique_id": 7, "name": "Stuart"},
    ]
    data_r = [
        {"unique_id": 1, "name": "Eva"},
        {"unique_id": 2, "name": "David"},
        {"unique_id": 3, "name": "Sophie"},
        {"unique_id": 4, "name": "Jimmy"},
        {"unique_id": 5, "name": "Stuart"},
        {"unique_id": 6, "name": "Jimmy"},
    ]
    settings = {
        "link_type": "link_only",
        "comparisons": [cl.LevenshteinAtThresholds("name", 2)],
        "blocking_rules_to_generate_predictions": [],
    }

    linker = helper.linker_with_registration(
        [data_l, data_r],
        settings,
        input_table_aliases=["l", "r"],
    )
    linker._debug_mode = True
    linker._db_api.debug_keep_temp_views = True

    linker.training.estimate_u_using_random_sampling(max_pairs=1e6)
    cc_name = linker._settings_obj.comparisons[0]

    # Check that no records are blocked to records in the same source dataset
    check_blocking_sql = """
    SELECT COUNT(*) AS count FROM __splink__blocked_id_pairs
    WHERE substr(join_key_l,1,1) = substr(join_key_r,1,1)
    """

    pipeline = CTEPipeline()
    pipeline.enqueue_sql(check_blocking_sql, "__splink__df_blocked_same_table_count")
    self_table_count = linker._db_api.sql_pipeline_to_splink_dataframe(pipeline)

    result = self_table_count.as_record_list()

    self_table_count.drop_table_from_database_and_remove_from_cache()
    assert result[0]["count"] == 0

    denom = 6 * 7  # only l <-> r candidate links
    cl_exact = cc_name._get_comparison_level_by_comparison_vector_value(2)
    # David, Stuart
    assert cl_exact.u_probability == 2 / denom
    # Eve/Eva
    cl_lev = cc_name._get_comparison_level_by_comparison_vector_value(1)
    assert cl_lev.u_probability == 1 / denom
    cl_no = cc_name._get_comparison_level_by_comparison_vector_value(0)
    assert cl_no.u_probability == (denom - 3) / denom


# Spark is too slow in conjunction with debug mode.  If we begin to capture sql,
# then we could refactor this test to introspect the sql
@mark_with_dialects_excluding("spark", "postgres")
def test_u_train_link_only_sample(test_helpers, dialect):
    helper = test_helpers[dialect]
    n_l = 3000
    n_r = 3000
    data_l = {
        "unique_id": list(range(n_l)),
        "name": [random.randint(0, 3000) for _ in range(n_l)],
    }
    data_r = {
        "unique_id": list(range(n_r)),
        "name": [random.randint(0, 3000) for _ in range(n_r)],
    }

    # max_pairs is a good deal less than total possible pairs = 9_000_000
    max_pairs = 1_800_000

    settings = {
        "link_type": "link_only",
        "comparisons": [cl.ExactMatch("name")],
        "blocking_rules_to_generate_predictions": [],
    }

    linker = helper.linker_with_registration(
        [data_l, data_r],
        settings,
        input_table_aliases=["_a", "_b"],
    )
    linker._debug_mode = True
    linker._db_api.debug_keep_temp_views = True

    linker.training.estimate_u_using_random_sampling(max_pairs=max_pairs, num_chunks=1)

    # count how many pairs we _actually_ generated in random sampling
    check_blocking_sql = """
    SELECT COUNT(*) AS count FROM __splink__blocked_id_pairs
    """

    pipeline = CTEPipeline()
    pipeline.enqueue_sql(check_blocking_sql, "__splink__df_blocked_same_table_count")
    self_table_count = linker._db_api.sql_pipeline_to_splink_dataframe(pipeline)

    result = self_table_count.as_record_list()
    self_table_count.drop_table_from_database_and_remove_from_cache()
    pairs_actually_sampled = result[0]["count"]

    proportion_of_max_pairs_sampled = pairs_actually_sampled / max_pairs
    # proportion_of_max_pairs_sampled should be 1 - i.e. we sample max_pairs rows
    # as we have many more pairs available than max_pairs
    # equality only holds probabilistically for some backends, due to sampling strategy
    # chance of failure is approximately 1e-06 with this choice of relative error
    assert pytest.approx(proportion_of_max_pairs_sampled, rel=0.15) == 1.0


def test_u_train_link_only_sample_proportion():
    """
    Test that the _proportion_sample_size_link_only function returns
    proportions and sample size that result in max_pairs records being selected
    constraint.

    Test strategy is to perform the join with all the data

    The use the _proportion_sample_size_link_only with max_pairs to get a
    proportion that should result in max_pairs records being selected

    We can then apply the proportion to the original data, and check
    that max_pairs records are selected
    """

    def count_self_join(row_counts):
        datas = []

        for count in row_counts:
            data = pa.Table.from_pydict(
                {
                    "source_dataset_name": [f"dataset_{count}"] * count,
                    "unique_id": range(count),
                }
            )

            datas.append(data)

        combined_table = pa.concat_tables(datas)

        con = duckdb.connect(database=":memory:", read_only=False)
        con.register("combined_df", combined_table)

        query = """
        SELECT count(*)
        FROM combined_df a
        JOIN combined_df b
        ON a.source_dataset_name != b.source_dataset_name
        AND a.source_dataset_name || a.unique_id < b.source_dataset_name || b.unique_id
        """

        result = con.execute(query).fetchall()
        return result[0][0]

    row_counts = [10, 20, 30]
    count = count_self_join(row_counts)
    # Note need to be careful that max_pairs here results in a 'nice' proportion
    # that means the proportioned row counts are integers
    max_pairs = count / 4
    proportion, _sample_size = _proportion_sample_size_link_only(
        row_counts_individual_dfs=row_counts, max_pairs=max_pairs
    )

    proportioned_row_counts = [int(c * proportion) for c in row_counts]

    count_proportioned = count_self_join(proportioned_row_counts)

    assert count_proportioned == max_pairs


@mark_with_dialects_excluding("postgres")
def test_u_train_multilink(test_helpers, dialect):
    helper = test_helpers[dialect]
    datas = [
        [
            {"unique_id": 1, "name": "John"},
            {"unique_id": 2, "name": "Robin"},
        ],
        [
            {"unique_id": 1, "name": "Jon"},
            {"unique_id": 2, "name": "David"},
            {"unique_id": 3, "name": "Sophie"},
        ],
        [
            {"unique_id": 1, "name": "Eva"},
            {"unique_id": 2, "name": "David"},
            {"unique_id": 3, "name": "Alex"},
            {"unique_id": 4, "name": "Chris"},
        ],
        [
            {"unique_id": 1, "name": "Andy"},
            {"unique_id": 2, "name": "David"},
            {"unique_id": 3, "name": "Reece"},
            {"unique_id": 4, "name": "Adil"},
            {"unique_id": 5, "name": "Adil"},
            {"unique_id": 6, "name": "Adil"},
            {"unique_id": 7, "name": "Adil"},
        ],
    ]

    expected_total_links = 2 * 3 + 2 * 4 + 2 * 7 + 3 * 4 + 3 * 7 + 4 * 7
    expected_total_links_with_dedupes = (2 + 3 + 4 + 7) * (2 + 3 + 4 + 7 - 1) / 2

    settings = {
        "link_type": "link_only",
        "comparisons": [cl.LevenshteinAtThresholds("name", 2)],
        "blocking_rules_to_generate_predictions": [],
    }

    linker = helper.linker_with_registration(
        datas,
        settings,
        input_table_aliases=["a", "b", "c", "d"],
    )
    linker._debug_mode = True
    linker._db_api.debug_keep_temp_views = True
    linker.training.estimate_u_using_random_sampling(max_pairs=1e6, num_chunks=1)
    cc_name = linker._settings_obj.comparisons[0]

    check_blocking_sql = """
    SELECT COUNT(*) AS count FROM __splink__blocked_id_pairs
    WHERE substr(join_key_l,1,1) = substr(join_key_r,1,1)
    """

    pipeline = CTEPipeline()
    pipeline.enqueue_sql(check_blocking_sql, "__splink__df_blocked_same_table_count")
    self_table_count = linker._db_api.sql_pipeline_to_splink_dataframe(pipeline)

    result = self_table_count.as_record_list()

    self_table_count.drop_table_from_database_and_remove_from_cache()
    assert result[0]["count"] == 0

    denom = expected_total_links
    cl_exact = cc_name._get_comparison_level_by_comparison_vector_value(2)

    # David - three pairwise comparisons
    assert cl_exact.u_probability == 3 / denom
    # John, Jon
    cl_lev = cc_name._get_comparison_level_by_comparison_vector_value(1)

    assert cl_lev.u_probability == 1 / denom
    cl_no = cc_name._get_comparison_level_by_comparison_vector_value(0)
    assert cl_no.u_probability == (denom - 4) / denom

    # also check the numbers on a link + dedupe with same inputs
    settings["link_type"] = "link_and_dedupe"
    linker = helper.linker_with_registration(
        datas,
        settings,
        input_table_aliases=["e", "f", "g", "h"],
    )
    linker._debug_mode = True
    linker._db_api.debug_keep_temp_views = True
    linker.training.estimate_u_using_random_sampling(max_pairs=1e6, num_chunks=1)
    cc_name = linker._settings_obj.comparisons[0]

    check_blocking_sql = """
    SELECT COUNT(*) AS count FROM __splink__blocked_id_pairs
    WHERE substr(join_key_l,1,1) = substr(join_key_r,1,1)
    """

    pipeline = CTEPipeline()
    pipeline.enqueue_sql(check_blocking_sql, "__splink__df_blocked_same_table_count")
    self_table_count = linker._db_api.sql_pipeline_to_splink_dataframe(pipeline)

    result = self_table_count.as_record_list()

    self_table_count.drop_table_from_database_and_remove_from_cache()
    assert result[0]["count"] == (2 * 1 / 2 + 3 * 2 / 2 + 4 * 3 / 2 + 7 * 6 / 2)

    denom = expected_total_links_with_dedupes
    cl_exact = cc_name._get_comparison_level_by_comparison_vector_value(2)

    # David and Adil
    assert cl_exact.u_probability == (3 + 6) / denom
    # John, Jon
    cl_lev = cc_name._get_comparison_level_by_comparison_vector_value(1)

    assert cl_lev.u_probability == 1 / denom
    cl_no = cc_name._get_comparison_level_by_comparison_vector_value(0)
    assert cl_no.u_probability == (denom - 10) / denom


@mark_with_dialects_excluding()
def test_seed_u_outputs(fake_1000, test_helpers, dialect):
    helper = test_helpers[dialect]
    settings = {
        "link_type": "dedupe_only",
        "comparisons": [cl.LevenshteinAtThresholds("first_name", 2)],
    }

    linker_1 = helper.linker_with_registration(fake_1000, settings)
    linker_2 = helper.linker_with_registration(fake_1000, settings)
    linker_3 = helper.linker_with_registration(fake_1000, settings)

    linker_1.training.estimate_u_using_random_sampling(max_pairs=1e3, seed=1)
    linker_2.training.estimate_u_using_random_sampling(max_pairs=1e3, seed=1)
    linker_3.training.estimate_u_using_random_sampling(max_pairs=1e3, seed=2)

    assert (
        linker_1._settings_obj._parameter_estimates_as_records
        == linker_2._settings_obj._parameter_estimates_as_records
    )
    assert (
        linker_1._settings_obj._parameter_estimates_as_records
        != linker_3._settings_obj._parameter_estimates_as_records
    )


@mark_with_dialects_excluding()
def test_seed_u_outputs_different_order(test_helpers, dialect):
    # Sampling is a pure function of the unique id, so the (unordered) physical
    # order of df_concat does not affect which rows are sampled.  Shuffling the
    # input must therefore always give the same u value for a given seed.

    helper = test_helpers[dialect]

    n_rows = 1_000
    names = {
        0: "Andy",
        1: "Robin",
        2: "Sam",
        3: "Ross",
    }
    input_data = [
        {
            "unique_id": i,
            "first_name": names[i % len(names)],
        }
        for i in range(n_rows)
    ]
    # simple way to get a slightly uneven distribution
    random.sample(input_data, k=347)

    settings = {
        "link_type": "dedupe_only",
        "comparisons": [
            cl.ExactMatch("first_name"),
        ],
    }

    u_vals = set()
    # each time we shuffle the input frame
    # this simulates the non-deterministic ordering of df_concat
    for _ in range(5):
        random.shuffle(input_data)

        linker = helper.linker_with_registration([input_data], settings)
        linker.training.estimate_u_using_random_sampling(67, 5330)
        u_prob = (
            linker._settings_obj.comparisons[0]
            ._get_comparison_level_by_comparison_vector_value(0)
            .u_probability
        )

        u_vals.add(u_prob)

    # should have got the same u-value each time, as we supply a seed
    # input data is same, just shuffled - should get ordered when we sample
    assert len(u_vals) == 1


def _sample_tables_present(con: duckdb.DuckDBPyConnection) -> list[str]:
    rows = con.sql("SHOW ALL TABLES").fetchall()
    return [
        str(row[2])
        for row in rows
        if str(row[2]).startswith("__splink__df_concat_sample")
    ]


@pytest.mark.duckdb
@pytest.mark.parametrize("link_type", ["dedupe_only", "link_only", "link_and_dedupe"])
def test_duckdb_arrow_rebatching_matches_unbatched_and_cleans_up(link_type):
    names = ["Amanda", "Robin", "Robyn", "David", "Eve", "Sam", "Ross", "Alex"]
    df_a = pa.table(
        {
            "unique_id": list(range(120)),
            "first_name": [names[i % len(names)] for i in range(120)],
        }
    )
    df_b = pa.table(
        {
            "unique_id": list(range(120, 240)),
            "first_name": [names[(i * 3) % len(names)] for i in range(120)],
        }
    )
    settings = {
        "link_type": link_type,
        "comparisons": [cl.LevenshteinAtThresholds("first_name", 2)],
    }

    con_single = duckdb.connect(":memory:")
    con_single.sql("SET threads = 1")
    db_api_single = DuckDBAPI(connection=con_single)
    inputs_single = (
        db_api_single.register(df_a, table_name="df_a")
        if link_type == "dedupe_only"
        else [
            db_api_single.register(df_a, table_name="df_a"),
            db_api_single.register(df_b, table_name="df_b"),
        ]
    )
    linker_single = Linker(inputs_single, settings)
    linker_single.training.estimate_u_using_random_sampling(
        max_pairs=1e5, seed=42, num_chunks=2
    )

    con_multi = duckdb.connect(":memory:")
    con_multi.sql("SET threads = 4")
    db_api_multi = DuckDBAPI(connection=con_multi)
    inputs_multi = (
        db_api_multi.register(df_a, table_name="df_a")
        if link_type == "dedupe_only"
        else [
            db_api_multi.register(df_a, table_name="df_a"),
            db_api_multi.register(df_b, table_name="df_b"),
        ]
    )
    linker_multi = Linker(inputs_multi, settings)
    linker_multi.training.estimate_u_using_random_sampling(
        max_pairs=1e5, seed=42, num_chunks=2
    )

    assert (
        linker_multi._settings_obj._parameter_estimates_as_records
        == linker_single._settings_obj._parameter_estimates_as_records
    )
    assert _sample_tables_present(con_multi) == []
    assert _sample_tables_present(con_single) == []


@pytest.mark.duckdb
def test_duckdb_arrow_rebatching_output_schema_and_parquet_mode(tmp_path):
    names = ["Amanda", "Robin", "Robyn", "David", "Eve", "Sam"]
    df = pa.table(
        {
            "unique_id": list(range(150)),
            "first_name": [names[i % len(names)] for i in range(150)],
        }
    )
    settings = {
        "link_type": "dedupe_only",
        "comparisons": [cl.ExactMatch("first_name")],
    }

    con_schema = duckdb.connect(":memory:")
    con_schema.sql("SET threads = 4")
    db_api_schema = DuckDBAPI(connection=con_schema, output_schema="custom_u_schema")
    linker_schema = Linker(db_api_schema.register(df, table_name="df"), settings)
    linker_schema.training.estimate_u_using_random_sampling(max_pairs=1e5, seed=7)
    assert _sample_tables_present(con_schema) == []

    con_parquet = duckdb.connect(":memory:")
    con_parquet.sql("SET threads = 4")
    db_api_parquet = DuckDBAPI(
        connection=con_parquet,
        materialisation="parquet",
        materialisation_dir=tmp_path,
    )
    linker_parquet = Linker(db_api_parquet.register(df, table_name="df"), settings)
    linker_parquet.training.estimate_u_using_random_sampling(max_pairs=1e5, seed=7)
    assert _sample_tables_present(con_parquet) == []

    assert (
        linker_schema._settings_obj._parameter_estimates_as_records
        == linker_parquet._settings_obj._parameter_estimates_as_records
    )


@pytest.mark.duckdb
def test_duckdb_arrow_rebatching_helper_and_bit_fallback():
    con = duckdb.connect(":memory:")
    con.sql("SET threads = 4")
    db_api = DuckDBAPI(connection=con)

    # Normal multi-row table should be re-batched into a registered Arrow view.
    con.sql(
        "CREATE TABLE __splink__df_concat_sample_test AS "
        "SELECT i AS unique_id, 'name_' || (i % 5) AS first_name FROM range(200) t(i)"
    )
    df_sample = db_api.table_to_splink_dataframe(
        "__splink__df_concat_sample", "__splink__df_concat_sample_test"
    )
    df_sample.created_by_splink = True

    rebatched_df, arrow_name = _rebatch_sample_for_duckdb_parallelism(db_api, df_sample)
    assert arrow_name is not None
    assert arrow_name.startswith("__splink__df_concat_sample_")
    assert rebatched_df.templated_name == "__splink__df_concat_sample"
    assert rebatched_df.physical_name == arrow_name
    assert con.sql(f"SELECT count(*) FROM {arrow_name}").fetchall()[0][0] == 200
    con.unregister(arrow_name)
    assert arrow_name not in _sample_tables_present(con)

    # Single-threaded connection skips re-batching.
    con.sql("SET threads = 1")
    unchanged_df, unchanged_name = _rebatch_sample_for_duckdb_parallelism(
        db_api, df_sample
    )
    assert unchanged_df is df_sample
    assert unchanged_name is None

    # Tiny sample (<= 16 rows) skips re-batching.
    con.sql("SET threads = 4")
    con.sql(
        "CREATE TABLE __splink__df_concat_sample_tiny AS "
        "SELECT i AS unique_id FROM range(10) t(i)"
    )
    df_tiny = db_api.table_to_splink_dataframe(
        "__splink__df_concat_sample", "__splink__df_concat_sample_tiny"
    )
    tiny_df, tiny_name = _rebatch_sample_for_duckdb_parallelism(db_api, df_tiny)
    assert tiny_df is df_tiny
    assert tiny_name is None

    # BIT columns skip Arrow re-batching so values are not altered by Arrow round-trip.
    con.sql(
        "CREATE TABLE bit_input AS "
        "SELECT i AS unique_id, "
        "CASE WHEN i % 2 = 0 THEN '0101'::BIT ELSE '1010'::BIT END AS flags "
        "FROM range(60) t(i)"
    )
    df_bit = db_api.table_to_splink_dataframe("__splink__df_concat_sample", "bit_input")
    bit_df, bit_name = _rebatch_sample_for_duckdb_parallelism(db_api, df_bit)
    assert bit_df is df_bit
    assert bit_name is None

    settings = {
        "link_type": "dedupe_only",
        "comparisons": [
            {
                "output_column_name": "flags",
                "comparison_levels": [
                    {
                        "sql_condition": "flags_l IS NULL OR flags_r IS NULL",
                        "label_for_charts": "Null",
                        "is_null_level": True,
                    },
                    {
                        "sql_condition": "bit_count(xor(flags_l, flags_r)) = 0",
                        "label_for_charts": "Exact bit match",
                    },
                    {
                        "sql_condition": "ELSE",
                        "label_for_charts": "All other comparisons",
                    },
                ],
            }
        ],
    }
    bit_sdf = db_api.table_to_splink_dataframe("bit_input", "bit_input")
    linker = Linker(bit_sdf, settings)
    linker.training.estimate_u_using_random_sampling(
        max_pairs=1e5, seed=1, num_chunks=1
    )
    cl_exact = linker._settings_obj.comparisons[
        0
    ]._get_comparison_level_by_comparison_vector_value(1)
    # 30 records of each bit pattern out of 60 -> 2 * C(30, 2) / C(60, 2) = 29 / 59
    assert cl_exact.u_probability == pytest.approx(29 / 59)
