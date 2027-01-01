import splink.internals.comparison_library as cl
from splink.internals.column_expression import ColumnExpression
from splink.internals.duckdb.database_api import DuckDBAPI
from splink.internals.linker import Linker
from tests.decorator import mark_with_dialects_excluding
from tests.literal_utils import run_comparison_vector_value_tests
from tests.utils import assert_number_of_rows_with_gamma_value


def test_distance_function_comparison():
    data = [
        {"unique_id": 1, "forename": "Harry", "surname": "Jones"},
        {"unique_id": 2, "forename": "Garry", "surname": "Johns"},
        {"unique_id": 3, "forename": "Barry", "surname": "James"},
        {"unique_id": 4, "forename": "Carry", "surname": "Jones"},
        {"unique_id": 5, "forename": "Cally", "surname": "Bones"},
        {"unique_id": 6, "forename": "Sally", "surname": "Jonas"},
    ]

    settings = {
        "link_type": "dedupe_only",
        "comparisons": [
            cl.DistanceFunctionAtThresholds(
                "forename", "hamming", [1, 2], higher_is_more_similar=False
            ),
            cl.DistanceFunctionAtThresholds(
                "surname", "hamming", [1, 2], higher_is_more_similar=False
            ),
        ],
    }
    db_api = DuckDBAPI()
    df_sdf = db_api.register(data)

    linker = Linker(df_sdf, settings)

    predictions = linker.inference.predict()

    expected_gamma_counts = {
        "forename": {
            # exact match
            3: 0,
            # Hamming 1 : 3 + 2 + 1 + 1
            2: 7,
            # Hamming 2 : 1
            1: 1,
            # Else
            0: 7,
        },
        "surname": {
            # exact match
            3: 1,
            # Hamming 1 : 2 + 2
            2: 4,
            # Hamming 2 : 2 + 2 + 1 + 1
            1: 6,
            # Else
            0: 4,
        },
    }

    for col, expected_counts in expected_gamma_counts.items():
        for gamma_val, expected_count in expected_counts.items():
            assert_number_of_rows_with_gamma_value(
                predictions, f"gamma_{col}", gamma_val, expected_count
            )


@mark_with_dialects_excluding("sqlite", "postgres")
def test_pairwise_stringdistance_function_comparison(test_helpers, dialect):
    helper = test_helpers[dialect]
    db_api = helper.db_api()

    test_cases = [
        {
            "comparison": cl.PairwiseStringDistanceFunctionAtThresholds(
                "forename",
                "damerau_levenshtein",
                distance_threshold_or_thresholds=[1, 2],
            ),
            "inputs": [
                {
                    "forename_l": ["Cally", "Sally"],
                    "forename_r": ["Cally"],
                    "expected_value": 3,
                    "expected_label": "Array intersection size >= 1",
                },
                {
                    "forename_l": ["Geof"],
                    "forename_r": ["Geoff"],
                    "expected_value": 2,
                    "expected_label": "Min `damerau_levenshtein` distance of 'forename' <= than 1'",  # noqa: E501
                },
                {
                    "forename_l": ["Saly", "Barey"],
                    "forename_r": ["Sally", "Barry"],
                    "expected_value": 2,
                    "expected_label": "Min `damerau_levenshtein` distance of 'forename' <= than 1'",  # noqa: E501
                },
                {
                    "forename_l": ["Carry", "Different"],
                    "forename_r": ["Barry", "Completely"],
                    "expected_value": 2,
                    "expected_label": "Min `damerau_levenshtein` distance of 'forename' <= than 1'",  # noqa: E501
                },
                {
                    "forename_l": ["Carry", "Sabby"],
                    "forename_r": ["Cally"],
                    "expected_value": 1,
                    "expected_label": "Min `damerau_levenshtein` distance of 'forename' <= than 2'",  # noqa: E501
                },
                {
                    "forename_l": ["Completely", "Different"],
                    "forename_r": ["Something", "Else"],
                    "expected_value": 0,
                    "expected_label": "All other comparisons",
                },
            ],
        }
    ]

    run_comparison_vector_value_tests(test_cases, db_api)


@mark_with_dialects_excluding()
def test_set_to_lowercase(test_helpers, dialect):
    helper = test_helpers[dialect]
    db_api = helper.db_api()

    test_cases = [
        {
            "comparison": cl.ExactMatch(ColumnExpression("forename").lower()),
            "inputs": [
                {
                    "forename_l": "John",
                    "forename_r": "john",
                    "expected_value": 1,
                    "expected_label": "Exact match on transformed forename",
                },
                {
                    "forename_l": "Rob",
                    "forename_r": "Rob",
                    "expected_value": 1,
                    "expected_label": "Exact match on transformed forename",
                },
                {
                    "forename_l": "John",
                    "forename_r": "Jane",
                    "expected_value": 0,
                    "expected_label": "All other comparisons",
                },
            ],
        },
    ]

    run_comparison_vector_value_tests(test_cases, db_api)


def test_pairwise_string_distance_lambda_dialect_syntax():
    import pandas as pd

    from splink import DuckDBAPI, Linker, SettingsCreator, block_on
    from splink.internals.dialects import DuckDBDialect, SparkDialect

    level = cl.PairwiseStringDistanceFunctionAtThresholds(
        "names", "levenshtein", [1, 2]
    ).create_comparison_levels()[2]

    duckdb_sql = level.create_sql(DuckDBDialect())
    assert "lambda x:" in duckdb_sql
    assert "lambda y: [x, y]" in duckdb_sql
    assert "lambda pair:" in duckdb_sql
    assert "->" not in duckdb_sql

    spark_sql = level.create_sql(SparkDialect())
    assert "x ->" in spark_sql
    assert "y -> [x, y]" in spark_sql
    assert "pair ->" in spark_sql

    df = pd.DataFrame(
        [
            {"unique_id": 1, "city": "Leeds", "names": ["robert", "bob"]},
            {"unique_id": 2, "city": "Leeds", "names": ["roberta", "rob"]},
        ]
    )
    settings = SettingsCreator(
        link_type="dedupe_only",
        comparisons=[
            cl.PairwiseStringDistanceFunctionAtThresholds(
                "names", "levenshtein", [1, 2]
            )
        ],
        blocking_rules_to_generate_predictions=[block_on("city")],
    )
    linker = Linker(DuckDBAPI().register(df), settings)
    preds = linker.inference.predict().as_pandas_dataframe()
    assert len(preds) == 1
