from __future__ import annotations

import logging
import math
import re
import time
from copy import deepcopy
from functools import partial
from typing import TYPE_CHECKING, Any, List

from splink.internals.blocking import _sql_gen_where_condition
from splink.internals.constants import LEVEL_NOT_OBSERVED_TEXT
from splink.internals.m_u_records_to_parameters import (
    append_u_probability_to_comparison_level_trained_probabilities,
    m_u_records_to_lookup_dict,
)
from splink.internals.misc import ascii_uid, indent_sql
from splink.internals.pipeline import CTEPipeline
from splink.internals.settings import LinkTypeLiteralType, Settings
from splink.internals.unique_id_concat import _composite_unique_id_from_nodes_sql
from splink.internals.vertically_concatenate import (
    enqueue_df_concat,
    split_df_concat_with_tf_into_two_tables_sqls,
)

from .expectation_maximisation import (
    compute_new_parameters_sql,
    compute_proportions_for_new_parameters,
)

# https://stackoverflow.com/questions/39740632/python-type-hinting-without-cyclic-imports
if TYPE_CHECKING:
    from splink.internals.comparison import Comparison
    from splink.internals.database_api import DatabaseAPISubClass
    from splink.internals.input_column import InputColumn
    from splink.internals.linker import Linker
    from splink.internals.splink_dataframe import SplinkDataFrame

logger = logging.getLogger(__name__)

_DUCKDB_ROW_GROUP_SIZE = 122_880
_DUCKDB_MIN_ARROW_BATCH_SIZE = 16
_DUCKDB_MAX_ARROW_BATCH_SIZE = 2048
_DUCKDB_TARGET_BATCHES_PER_THREAD = 4
_UNSAFE_ARROW_ROUNDTRIP_TYPE_RE = re.compile(r"\bBIT\b", re.IGNORECASE)


def _rebatch_sample_for_duckdb_parallelism(
    db_api: "DatabaseAPISubClass",
    df_sample: "SplinkDataFrame",
) -> tuple["SplinkDataFrame", str | None]:
    """Re-register a DuckDB sample as multiple Arrow RecordBatches for parallelism.

    DuckDB's default row group size is 122,880 rows, so u-estimation's sampled
    table usually fits in a single row group. When self-joined inside an inlined
    CTE, DuckDB schedules the scan and downstream comparison expressions on a
    single thread even when millions of pairs are evaluated. Re-registering the
    sample as smaller Arrow batches lets DuckDB parallelise across threads
    without materialising the pairs.
    """
    if db_api.sql_dialect.sql_dialect_str != "duckdb":
        return df_sample, None

    try:
        import pyarrow as pa
    except ModuleNotFoundError:
        return df_sample, None

    con = db_api.duckdb_con
    threads = int(con.sql("SELECT current_setting('threads')").fetchall()[0][0])
    if threads <= 1:
        return df_sample, None

    # Guard against DuckDB types whose Arrow round-trip alters values (e.g. BIT).
    col_types = [
        str(row[1]) for row in con.sql(f"DESCRIBE {df_sample.physical_name}").fetchall()
    ]
    if any(_UNSAFE_ARROW_ROUNDTRIP_TYPE_RE.search(t) for t in col_types):
        return df_sample, None

    n_rows = int(
        con.sql(f"SELECT count(*) FROM {df_sample.physical_name}").fetchall()[0][0]
    )
    if (
        n_rows <= _DUCKDB_MIN_ARROW_BATCH_SIZE
        or n_rows >= _DUCKDB_ROW_GROUP_SIZE * threads * 2
    ):
        return df_sample, None

    batch_size = max(
        _DUCKDB_MIN_ARROW_BATCH_SIZE,
        min(
            _DUCKDB_MAX_ARROW_BATCH_SIZE,
            math.ceil(n_rows / (threads * _DUCKDB_TARGET_BATCHES_PER_THREAD)),
        ),
    )
    if batch_size >= n_rows:
        return df_sample, None

    try:
        sample_arrow = con.sql(
            f"SELECT * FROM {df_sample.physical_name}"
        ).to_arrow_table()
        batches = sample_arrow.combine_chunks().to_batches(max_chunksize=batch_size)
        batched_sample = pa.Table.from_batches(batches, schema=sample_arrow.schema)
    except Exception:
        logger.debug(
            "Skipping Arrow re-batching of u-estimation sample due to conversion error",
            exc_info=True,
        )
        return df_sample, None

    arrow_name = f"__splink__df_concat_sample_{ascii_uid(8)}"
    con.register(arrow_name, batched_sample)
    arrow_df = db_api.table_to_splink_dataframe(
        "__splink__df_concat_sample", arrow_name
    )
    arrow_df.created_by_splink = True
    return arrow_df, arrow_name


def _estimate_u_comparison_vector_sqls(
    *,
    db_api: "DatabaseAPISubClass",
    input_tablename_l: str,
    input_tablename_r: str,
    link_type: LinkTypeLiteralType,
    source_dataset_input_column: "InputColumn | None",
    unique_id_input_column: "InputColumn",
    blocking_cols: list[str],
    cv_cols: list[str],
    rhs_chunk_num: int,
    rhs_num_chunks: int,
) -> list[dict[str, str]]:
    unique_id_columns = [unique_id_input_column]
    if source_dataset_input_column is not None:
        unique_id_columns = [source_dataset_input_column, *unique_id_columns]

    where_condition = _sql_gen_where_condition(
        link_type,
        unique_id_columns,
    )

    uid_l_expr = _composite_unique_id_from_nodes_sql(unique_id_columns, "l")
    uid_r_expr = _composite_unique_id_from_nodes_sql(unique_id_columns, "r")

    # An equijoin samples pairs across both inputs without a Cartesian product.
    # Different offsets select disjoint pairs, including when records are reused.
    num_buckets = rhs_num_chunks
    join_condition = (
        f"l.__splink__u_hash_l % {num_buckets} = "
        f"(r.__splink__u_hash_r % {num_buckets} + {rhs_chunk_num - 1}) "
        f"% {num_buckets}"
    )

    blocked_cols_expr = ",\n".join(
        indent_sql(col)
        for col in [
            f"{uid_l_expr} as join_key_l",
            f"{uid_r_expr} as join_key_r",
            *blocking_cols,
            "'0' as match_key",
        ]
    )
    blocked_sql = f"""
    select
{blocked_cols_expr}
    from {input_tablename_l} as l
    inner join {input_tablename_r} as r
    on
    {join_condition}
    {where_condition}
    """

    cv_cols_expr = ",\n".join(indent_sql(col) for col in cv_cols)
    cv_sql = f"""
    select
{cv_cols_expr}
    from __splink__blocked_id_pairs
    """

    return [
        {"sql": blocked_sql, "output_table_name": "__splink__blocked_id_pairs"},
        {"sql": cv_sql, "output_table_name": "__splink__df_comparison_vectors"},
    ]


class _MUCountsAccumulator:
    def __init__(self, comparison: "Comparison") -> None:
        self._output_column_name = comparison.output_column_name
        self._label_by_cvv: dict[int, str] = {}
        self._counts_by_cvv: dict[int, list[float]] = {
            int(cl.comparison_vector_value): [0.0]
            for cl in comparison._comparison_levels_excluding_null
        }

        comparison_levels = list(comparison._comparison_levels_excluding_null)
        for cl in comparison_levels:
            cvv = int(cl.comparison_vector_value)
            label = cl._label_for_charts_no_duplicates(comparison_levels)
            self._label_by_cvv[cvv] = str(label)

    def update_from_chunk_counts(self, chunk_counts: list[dict[str, Any]]) -> None:
        for r in chunk_counts:
            cvv = int(r["comparison_vector_value"])
            totals = self._counts_by_cvv.get(cvv)
            if totals is None:
                continue
            totals[0] += float(r["u_count"])

    def min_u_count(self) -> float:
        if not self._counts_by_cvv:
            return 0.0
        return min(totals[0] for totals in self._counts_by_cvv.values())

    def min_u_count_level(self) -> tuple[float, int | None, str | None]:
        """Return (min_u_count, cvv, label) for the current accumulator."""
        if not self._counts_by_cvv:
            return 0.0, None, None
        min_cvv: int | None = None
        min_u: float | None = None
        for cvv in sorted(self._counts_by_cvv):
            u_count = float(self._counts_by_cvv[cvv][0])
            if (min_u is None) or (u_count < min_u):
                min_u = u_count
                min_cvv = cvv
        assert min_u is not None
        label = self._label_by_cvv.get(min_cvv) if min_cvv is not None else None
        return min_u, min_cvv, label

    def all_levels_meet_min_u_count(self, min_count: int) -> bool:
        return self.min_u_count() >= min_count

    def to_record_list(self, with_extra_columns: bool = True) -> list[dict[str, Any]]:
        return [
            {
                "comparison_vector_value": cvv,
                "u_count": totals[0],
                **(
                    {
                        "output_column_name": self._output_column_name,
                        "m_count": 0.0,
                    }
                    if with_extra_columns
                    else {}
                ),
            }
            for cvv, totals in sorted(self._counts_by_cvv.items())
        ]

    def pretty_table(self) -> str:
        """
        Nice display, for debugging purposes.
        """
        recs = self.to_record_list(with_extra_columns=False)
        if not recs:
            return ""
        try:
            import pyarrow as pa

            return pa.Table.from_pylist(recs).to_string()
        except ModuleNotFoundError:
            pass
        # if no arrow, use a simple hand-rolled display
        cols = recs[0].keys()
        max_col_width = max(
            max(len(str(r[col])) for r in recs for col in cols),
            max((len(col) for col in cols)),
        )
        header = " | ".join(f"{col:>{max_col_width}}" for col in cols)
        divider = "-|-".join("-" * max_col_width for _ in cols)
        rows = []
        for r in recs:
            row = " | ".join(f"{str(r[col]):>{max_col_width}}" for col in cols)
            rows.append(row)
        return "\n".join([header, divider] + rows)


def _accumulate_u_counts_from_chunk_and_check_min_count(
    *,
    db_api: "DatabaseAPISubClass",
    df_sample: "SplinkDataFrame",
    split_sqls: list[dict[str, str]],
    input_tablename_sample_l: str,
    input_tablename_sample_r: str,
    link_type: LinkTypeLiteralType,
    source_dataset_input_column: "InputColumn | None",
    unique_id_input_column: "InputColumn",
    comparison: "Comparison",
    blocking_cols: list[str],
    cv_cols: list[str],
    rhs_chunk_num: int,
    rhs_num_chunks: int,
    counts_accumulator: _MUCountsAccumulator,
    min_count_per_level: int | None,
    probe_percent_of_max_pairs: float | None = None,
) -> bool:
    if probe_percent_of_max_pairs is not None:
        logger.info(
            f"  Running probe chunk (~{probe_percent_of_max_pairs:.2f}% of max_pairs)"
        )
    else:
        logger.info(f"  Running chunk {rhs_chunk_num}/{rhs_num_chunks}")

    t0 = time.perf_counter()

    pipeline = CTEPipeline(input_dataframes=[df_sample])

    if split_sqls:
        pipeline.enqueue_list_of_sqls(split_sqls)

    comparison_vector_sqls = _estimate_u_comparison_vector_sqls(
        db_api=db_api,
        input_tablename_l=input_tablename_sample_l,
        input_tablename_r=input_tablename_sample_r,
        link_type=link_type,
        source_dataset_input_column=source_dataset_input_column,
        unique_id_input_column=unique_id_input_column,
        blocking_cols=blocking_cols,
        cv_cols=cv_cols,
        rhs_chunk_num=rhs_chunk_num,
        rhs_num_chunks=rhs_num_chunks,
    )

    pipeline.enqueue_list_of_sqls(comparison_vector_sqls)

    # Add dummy match_probability column required by compute_new_parameters_sql
    sql = """
    select *, cast(0.0 as float8) as match_probability
    from __splink__df_comparison_vectors
    """
    pipeline.enqueue_sql(sql, "__splink__df_predict")

    sql = compute_new_parameters_sql(
        estimate_without_term_frequencies=False,
        comparisons=[comparison],
    )
    pipeline.enqueue_sql(sql, "__splink__m_u_counts")

    df_params = db_api.sql_pipeline_to_splink_dataframe(pipeline)
    try:
        chunk_counts = df_params.as_record_list()
    finally:
        df_params.drop_table_from_database_and_remove_from_cache()

    # Drop lambda row: it isn't additive and we don't use it here anyway
    chunk_counts = [
        row
        for row in chunk_counts
        if row["output_column_name"] != "_probability_two_random_records_match"
    ]

    counts_accumulator.update_from_chunk_counts(chunk_counts)

    chunk_elapsed_s = time.perf_counter() - t0

    if logger.isEnabledFor(logging.DEBUG):
        logger.debug("\n" + counts_accumulator.pretty_table())

    if min_count_per_level is None:
        logger.info(f"  Chunk took {chunk_elapsed_s:.1f} seconds")
        return False

    min_u, min_cvv, min_label = counts_accumulator.min_u_count_level()
    level_desc = (
        f"{min_label} (cvv={min_cvv})" if (min_label is not None) else str(min_cvv)
    )

    if probe_percent_of_max_pairs is not None:
        logger.info(f"  Min u_count: {min_u:,.0f} for comparison level {level_desc}")
    else:
        logger.info(
            f"  Count of {min_u:,.0f} for level {level_desc}. "
            f"Chunk took {chunk_elapsed_s:.1f} seconds."
        )

    if counts_accumulator.all_levels_meet_min_u_count(min_count_per_level):
        logger.info(
            f"  Exiting early since min count of {min_u:,.0f} exceeds "
            f"min_count_per_level = {min_count_per_level}"
        )
        return True

    if probe_percent_of_max_pairs is None:
        logger.info("  Min u_count not hit, continuing.")

    return False


def _rows_needed_for_n_pairs(n_pairs):
    # Number of pairs generated by cartesian product is
    # p(r) = r(r-1)/2, where r is input rows
    # Solve this for r
    # https://www.wolframalpha.com/input?i=Solve%5Bp%3Dr+*+%28r+-+1%29+%2F+2%2C+r%5D
    sample_rows = 0.5 * ((8 * n_pairs + 1) ** 0.5 + 1)
    return sample_rows


def _proportion_sample_size_link_only(
    row_counts_individual_dfs: List[int], max_pairs: float
) -> tuple[float, float]:
    # total valid links is sum of pairwise product of individual row counts
    # i.e. if frame_counts are [a, b, c, d, ...],
    # total_links = a*b + a*c + a*d + ... + b*c + b*d + ... + c*d + ...
    total_links = (
        sum(row_counts_individual_dfs) ** 2
        - sum([count**2 for count in row_counts_individual_dfs])
    ) / 2
    total_nodes = sum(row_counts_individual_dfs)

    # if we scale each frame by a proportion total_links scales with the square
    # i.e. (our target) max_pairs == proportion^2 * total_links
    proportion = (max_pairs / total_links) ** 0.5
    # sample size is for df_concat_with_tf, i.e. proportion of the total nodes
    sample_size = proportion * total_nodes
    return proportion, sample_size


def estimate_u_values(
    linker: Linker,
    max_pairs: float,
    seed: int | None = None,
    min_count_per_level: int | None = 100,
    num_chunks: int = 10,
) -> None:
    logger.info("----- Estimating u probabilities using random sampling -----")
    logger.info(
        "Estimating u with: "
        f"max_pairs = {max_pairs:,.0f}, min_count_per_level = {min_count_per_level}, "
        f"num_chunks = {num_chunks}"
    )
    if num_chunks < 1:
        raise ValueError("num_chunks must be >= 1")
    pipeline = CTEPipeline()

    pipeline = enqueue_df_concat(linker, pipeline)

    original_settings_obj = linker._settings_obj

    training_linker: Linker = deepcopy(linker)

    settings_obj = training_linker._settings_obj
    settings_obj._retain_matching_columns = False
    settings_obj._retain_intermediate_calculation_columns = False

    db_api = training_linker._db_api

    for cc in settings_obj.comparisons:
        for cl in cc.comparison_levels:
            # TODO: ComparisonLevel: manage access
            cl._tf_adjustment_column = None

    if settings_obj._link_type in ["dedupe_only", "link_and_dedupe"]:
        sql = """
        select count(*) as count
        from __splink__df_concat
        """

        pipeline.enqueue_sql(sql, "__splink__df_concat_count")
        count_dataframe = db_api.sql_pipeline_to_splink_dataframe(pipeline)

        result = count_dataframe.as_record_list()
        count_dataframe.drop_table_from_database_and_remove_from_cache()
        total_nodes = result[0]["count"]
        sample_size = _rows_needed_for_n_pairs(max_pairs)
        proportion = sample_size / total_nodes

    if settings_obj._link_type == "link_only":
        source_dataset_col = (
            settings_obj.column_info_settings.source_dataset_input_column
        )
        sql = f"""
        select count({source_dataset_col.name}) as count
        from __splink__df_concat
        group by {source_dataset_col.name}
        """
        pipeline.enqueue_sql(sql, "__splink__df_concat_count")
        counts_dataframe = db_api.sql_pipeline_to_splink_dataframe(pipeline)
        result = counts_dataframe.as_record_list()
        counts_dataframe.drop_table_from_database_and_remove_from_cache()
        frame_counts = [res["count"] for res in result]

        proportion, sample_size = _proportion_sample_size_link_only(
            frame_counts, max_pairs
        )

        total_nodes = sum(frame_counts)

    if proportion >= 1.0:
        proportion = 1.0

    if sample_size > total_nodes:
        sample_size = total_nodes

    pipeline = CTEPipeline()
    pipeline = enqueue_df_concat(training_linker, pipeline)

    uid_cols = settings_obj.column_info_settings.unique_id_input_columns
    sample_filter = training_linker._proportion_sample_sql(
        proportion, uid_cols, seed=seed
    )
    uid_expr = _composite_unique_id_from_nodes_sql(uid_cols)
    hash_columns = []
    for side in ("l", "r"):
        # Salt each role separately from the record-sampling hash.
        hash_expr = db_api.sql_dialect.hash_bucket_expression(
            f"({uid_expr}) || '__splink_u_{seed}_{side}'", 2**31
        )
        hash_columns.append(f"{hash_expr} as __splink__u_hash_{side}")
    sql = f"""
    select *, {", ".join(hash_columns)}
    from __splink__df_concat
    where 1=1
    {sample_filter}
    """

    pipeline.enqueue_sql(sql, "__splink__df_concat_sample")
    df_sample = db_api.sql_pipeline_to_splink_dataframe(pipeline)

    arrow_sample_name: str | None = None
    try:
        df_sample_for_join, arrow_sample_name = _rebatch_sample_for_duckdb_parallelism(
            db_api, df_sample
        )

        input_tablename_sample_l = "__splink__df_concat_sample"
        input_tablename_sample_r = "__splink__df_concat_sample"

        split_sqls: list[dict[str, str]] = []

        if (
            len(linker._input_tables_dict) == 2
            and linker._settings_obj._link_type == "link_only"
        ):
            split_sqls = split_df_concat_with_tf_into_two_tables_sqls(
                "__splink__df_concat",
                linker._settings_obj.column_info_settings.source_dataset_column_name,
                sample_switch=True,
            )
            input_tablename_sample_l = "__splink__df_concat_sample_left"
            input_tablename_sample_r = "__splink__df_concat_sample_right"

        # Chunk pairs across both sides of the record sample, rather than slicing RHS.
        rhs_num_chunks = num_chunks

        uid_columns = settings_obj.column_info_settings.unique_id_input_columns

        common_blocking_cols: list[str] = []
        for uid_column in uid_columns:
            common_blocking_cols.extend(uid_column.l_r_names_as_l_r)

        for i, comparison in enumerate(settings_obj.comparisons):
            logger.info(
                f"\nEstimating u for: {comparison.output_column_name} "
                f"(Comparison {i + 1} of {len(settings_obj.comparisons)})"
            )
            original_comparison = original_settings_obj.comparisons[i]

            counts_accumulator = _MUCountsAccumulator(comparison)

            # Blocking needs UIDs + comparison-specific columns
            blocking_cols = (
                common_blocking_cols + comparison._columns_to_select_for_blocking()
            )

            # Comparison vector needs UIDs + comparison output + match_key
            cv_cols = Settings.columns_to_select_for_comparison_vector_values(
                unique_id_input_columns=uid_columns,
                comparisons=[comparison],
                retain_matching_columns=False,
                additional_columns_to_retain=[],
            )

            use_probe = rhs_num_chunks > 1 and min_count_per_level is not None

            # Bind invariant args once to avoid repetition
            run_chunk = partial(
                _accumulate_u_counts_from_chunk_and_check_min_count,
                db_api=db_api,
                df_sample=df_sample_for_join,
                split_sqls=split_sqls,
                input_tablename_sample_l=input_tablename_sample_l,
                input_tablename_sample_r=input_tablename_sample_r,
                link_type=linker._settings_obj._link_type,
                source_dataset_input_column=settings_obj.column_info_settings.source_dataset_input_column,
                unique_id_input_column=settings_obj.column_info_settings.unique_id_input_column,
                comparison=comparison,
                blocking_cols=blocking_cols,
                cv_cols=cv_cols,
                min_count_per_level=min_count_per_level,
            )

            min_count_condition_met = False
            if use_probe:
                probe_multiplier = 10
                probe_rhs_num_chunks = rhs_num_chunks * probe_multiplier
                min_count_condition_met = run_chunk(
                    rhs_chunk_num=1,
                    rhs_num_chunks=probe_rhs_num_chunks,
                    counts_accumulator=counts_accumulator,
                    probe_percent_of_max_pairs=100.0
                    / (rhs_num_chunks * probe_multiplier),
                )

            if not min_count_condition_met:
                if use_probe:
                    logger.info(
                        "  Probe did not converge; restarting with normal chunking\n"
                    )
                    counts_accumulator = _MUCountsAccumulator(comparison)

                for rhs_chunk_num in range(1, rhs_num_chunks + 1):
                    min_count_condition_met = run_chunk(
                        rhs_chunk_num=rhs_chunk_num,
                        rhs_num_chunks=rhs_num_chunks,
                        counts_accumulator=counts_accumulator,
                    )
                    if min_count_condition_met and (min_count_per_level is not None):
                        break

            aggregated_counts_df = counts_accumulator.to_record_list()
            aggregated_counts_sdf = db_api.register(
                aggregated_counts_df,
                table_name=f"__splink__aggregated_m_u_counts_{ascii_uid(8)}",
            )

            # Convert aggregated counts to proportions (u probabilities)
            param_records = compute_proportions_for_new_parameters(
                aggregated_counts_sdf
            )
            aggregated_counts_sdf.drop_table_from_database_and_remove_from_cache(
                force_non_splink_table=True
            )

            # Handling of unobserved levels is consistent with splink 4
            # 'LEVEL_NOT_OBSERVED_TEXT' behaviour whilst enabling the
            # 'break early' check
            # - We explicitly include every level (via enumeration) so that convergence
            #   checks can treat missing GROUP BY rows as 0 counts.
            # - But for the final trained u values, a level with u_count == 0 should be
            #   treated as "not observed" (not as u_probability = 0.0).
            u_count_by_cvv = {
                int(row["comparison_vector_value"]): float(row["u_count"])
                for row in aggregated_counts_df
            }
            for r in param_records:
                cvv = int(r["comparison_vector_value"])
                if u_count_by_cvv.get(cvv, 0.0) == 0.0:
                    r["u_probability"] = LEVEL_NOT_OBSERVED_TEXT

            m_u_records = param_records
            m_u_records_lookup = m_u_records_to_lookup_dict(m_u_records)

            # Apply estimated u values to the original settings object
            for cl in original_comparison._comparison_levels_excluding_null:
                append_u_probability_to_comparison_level_trained_probabilities(
                    cl,
                    m_u_records_lookup,
                    original_comparison.output_column_name,
                    "estimate u by random sampling",
                )
    finally:
        if arrow_sample_name is not None:
            db_api.duckdb_con.unregister(arrow_sample_name)
        df_sample.drop_table_from_database_and_remove_from_cache()

    logger.info("\nEstimated u probabilities using random sampling")
