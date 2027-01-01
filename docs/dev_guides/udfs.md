# User Defined Functions

User Defined Functions (UDFs) are functions that can be created to add functionality to a given [SQL backend](../topic_guides/splink_fundamentals/backends/backends.md) that does not already exist. These are particularly useful within Splink as it supports multiple SQL engines each with different inherent functionality. UDFs are an important tool for creating consistent functionality across backends.

For example, DuckDB has an in-built string comparison function for [Jaccard similarity](https://duckdb.org/docs/sql/functions/char.html#text-similarity-functions) whereas Spark SQL doesn't have [an equivalent function](https://spark.apache.org/docs/latest/api/sql/index.html). Therefore, a UDF is required to use functions like [`JaccardAtThresholds()`](../api_docs/comparison_library.md#splink.comparison_library.JaccardAtThresholds) and [`JaccardLevel()`](../api_docs/comparison_level_library.md#splink.comparison_level_library.JaccardLevel) with a Spark backend.

## :simple-apachespark: Spark

Spark supports [UDFs written in Scala and Java](https://spark.apache.org/docs/latest/sql-ref-functions-udf-scalar.html#:~:text=User%2DDefined%20Functions%20(UDFs),invoke%20them%20in%20Spark%20SQL.).

Splink ships its Scala UDFs as Java Archive (JAR) files in the [spark_jars folder](https://github.com/moj-analytical-services/splink/tree/main/splink/internals/files/spark_jars).
The [jar_location.py module](https://github.com/moj-analytical-services/splink/blob/main/splink/internals/spark/jar_location.py) selects the JAR for your Spark version and lists the Scala classes and SQL function names to register.

By default, [SparkAPI](https://github.com/moj-analytical-services/splink/blob/main/splink/internals/spark/database_api.py) registers these functions so you can use them in Spark SQL. For example,

```
jaccard("name_column_1", "name_column_2") >= 0.9
```

which provides the basis for functions such as [`JaccardAtThresholds()`](../api_docs/comparison_library.md#splink.comparison_library.JaccardAtThresholds) and [`JaccardLevel()`](../api_docs/comparison_level_library.md#splink.comparison_level_library.JaccardLevel).

## :simple-duckdb: DuckDB

Python UDFs can be registered to a DuckDB connection from version 0.8.0 onwards.

The documentation is [here](https://duckdb.org/docs/api/python/reference/#duckdb.DuckDBPyConnection.create_function), an examples are [here](https://github.com/duckdb/duckdb/pull/7171).  Note that these functions should be registered against the DuckDB connection provided to the linker using `connection.create_function`.

Note that performance will generally be substantially slower than using native DuckDB functions.  Consider using vectorised UDFs were possible - see [here](https://github.com/duckdb/duckdb/pull/7171).

## :simple-sqlite: SQLite

Python UDFs can be registered to a SQLite connection using the [`create_function` function](https://docs.python.org/3/library/sqlite3.html#sqlite3.Connection.create_function).  An example is as follows:

```
from rapidfuzz.distance.Levenshtein import distance
conn = sqlite3.connect(":memory:")
conn.create_function("levenshtein", 2, distance)
```

The function `levenshtein` is now available to use as a Python function

