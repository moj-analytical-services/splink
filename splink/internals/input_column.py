from __future__ import annotations

from copy import copy
from dataclasses import dataclass, replace
from functools import lru_cache
from typing import TYPE_CHECKING, Optional, Type

import sqlglot
import sqlglot.expressions as exp

from splink.internals.sql_transform import sqlglot_tree_signature

if TYPE_CHECKING:
    from splink.internals.settings import ColumnInfoSettings


_VALID_COLUMN_SIGNATURES: Optional[set[str]] = None


def _valid_column_signatures() -> set[str]:
    """Return the constant set of signatures accepted as plain column references."""
    global _VALID_COLUMN_SIGNATURES
    if _VALID_COLUMN_SIGNATURES is None:
        _VALID_COLUMN_SIGNATURES = {
            sqlglot_tree_signature(sqlglot.parse_one("col_name")),
            # negative indices are valid in certain contexts (postgres custom indexing,
            # duckdb), and are treated separately in newer sqlglot versions (28.7.0+)
            sqlglot_tree_signature(sqlglot.parse_one("col_name[-1]")),
            sqlglot_tree_signature(sqlglot.parse_one("col_name[1]")),
            sqlglot_tree_signature(sqlglot.parse_one("col_name['lat']")),
        }
    return _VALID_COLUMN_SIGNATURES


@dataclass(frozen=True)
class SqlglotColumnTreeBuilder:
    """
    Builds a sqlglot expression tree representing a column or column reference
    from its arguments.

    Since this is a frozen dataclass, it's easy to modify the column or column
    reference using the `replace` method.

    For instance, to add a `_l` to column_name, you can do:

        new_column_name = col_builder.column_name + "_l"
        replace(col_builder, column_name=new_column_name).sql


    The `sql` property returns the sql string corresopnding to the tree
    """

    column_name: str
    table: Optional[str] = None
    quoted: bool = True
    bracket_index: Optional[int] = None
    bracket_key: Optional[str] = None
    sqlglot_dialect: Optional[str] = None
    alias: Optional[str] = None

    @property
    def _has_key_or_index(self):
        return self.bracket_index is not None or self.bracket_key is not None

    def _add_key_or_index_to_tree(self, tree):
        if self.bracket_key is not None:
            is_string = True
            literal = self.bracket_key
        elif self.bracket_index is not None:
            is_string = False
            literal = f"{self.bracket_index}"

        tree = exp.Bracket(
            this=tree,
            expressions=[exp.Literal(this=literal, is_string=is_string)],
        )
        return tree

    def _wrap_if_has_alias(self, tree):
        if self.alias is None:
            return tree
        else:
            return exp.alias_(tree, self.alias)

    @property
    def as_sqlglot_tree(self):
        tree = sqlglot.column(
            col=self.column_name, table=self.table, quoted=self.quoted
        )
        if self._has_key_or_index:
            tree = self._add_key_or_index_to_tree(tree)
        if self.alias:
            return exp.alias_(tree, self.alias, quoted=self.quoted)
        return tree

    @property
    def sql(self) -> str:
        return self._sql_with()

    # Look up the SQL before creating a temporary builder. The frozen builder
    # includes dialect and quoting, and the cache holds only immutable results.
    @lru_cache(maxsize=512)  # noqa: B019 - bounded cache of frozen values
    def _sql_with(self, **changes: str | bool) -> str:
        builder = replace(self, **changes) if changes else self
        return builder.as_sqlglot_tree.sql(dialect=builder.sqlglot_dialect)

    @classmethod
    @lru_cache(maxsize=128)
    def from_raw_column_name_or_column_reference(cls, input_str, sqlglot_dialect):
        def tree_to_sqlglot_column_tree_builder_args(sqlglot_tree, sqlglot_dialect):
            args = {"sqlglot_dialect": sqlglot_dialect, "quoted": True}
            if sqlglot_tree.find(exp.Bracket):
                lit = sqlglot_tree.find(exp.Bracket).expressions[0]
                if lit.is_string:
                    args["bracket_key"] = lit.this
                else:
                    args["bracket_index"] = int(lit.sql())

            args["column_name"] = sqlglot_tree.find(exp.Identifier).args["this"]
            return args

        def add_quotes_to_column_name(input_str, q_s, q_e):
            if input_str.rfind("[") != -1 and input_str.endswith("]"):
                index = input_str.rfind("[")
                name = input_str[:index]
                key_or_index = input_str[index:]
                return f"{q_s}{name}{q_e}{key_or_index}"
            else:
                return f"{q_s}{input_str}{q_e}"

        valid_signatures = _valid_column_signatures()

        # If the raw string parses to a valid signature, use it
        try:
            tree = sqlglot.parse_one(input_str, read=sqlglot_dialect)
        except (sqlglot.ParseError, sqlglot.TokenError):
            pass
        else:
            sig = sqlglot_tree_signature(tree)
            if sig in valid_signatures:
                args = tree_to_sqlglot_column_tree_builder_args(tree, sqlglot_dialect)
                return cls(**args)

        # If not, it's probably an escaping issue.  We don't require that the input is
        # properly escaped using identifier quotes so e.g. if there is a space in the
        # input_str, it will be incorrectly parsed.
        # Possible cases are: first name, lat long[1] or lat long['lat']
        # The space could also be any arbitrary character e.g. first[name
        q_s, q_e = _get_dialect_quotes(sqlglot_dialect)
        input_str = add_quotes_to_column_name(input_str, q_s, q_e)
        try:
            tree = sqlglot.parse_one(input_str, read=sqlglot_dialect)
        except (sqlglot.ParseError, sqlglot.TokenError):
            pass
        else:
            sig = sqlglot_tree_signature(tree)
            if sig in valid_signatures:
                args = tree_to_sqlglot_column_tree_builder_args(tree, sqlglot_dialect)
                return cls(**args)

        raise ValueError(f"Could not parse input column: {input_str}")


class InputColumn:
    """
    Represents a column or column reference in the input data to Splink.

    Handles identifier quotes for the user, so the user can e.g. provide column names
    like "first name" instead of having to use '"first name"'.  The rationale is
    that:
    -  many users won't understand the difference between ` ' and " in SQL and are
    unlikely to provide correct identifier quotes
    - it's inconvenient and fiddly in Python to provide identifier quotes in a string

    Handles the various transformations needed by Splink such as adding `_l` and `_r`,
    table names etc.

    Uses `SqlglotColumnTreeBuilder` to manipulate the sqlglot expression tree
    representing the column or column reference

    The input can be either the raw identifier, or an identifier with
    SQL-specific identifier quotes.

    Examples of valid inputs include:
    - 'first_name' (column name with no identifier quotes)
    - 'first[name'  (column name with a special character)
    - '"first name"' (column name with identifier quotes)
    - 'coordinates['lat']' (Column name for a struct column)
    - '"sur NAME"['lat'] (Column name with identifier quotes for a struct column)
    - 'coordinates[1]' (Column name for an array column)
    """

    def __init__(
        self,
        raw_column_name_or_column_reference: str,
        *,
        column_info_settings: ColumnInfoSettings | None = None,
        sqlglot_dialect_str: str,
    ):
        # TODO: the sql_dialect is the sqlglot name.
        # Might need to be more careful with this
        self.column_info_settings = copy(column_info_settings)

        self.register_dialect(sqlglot_dialect_str)

        # Handle the case that the column name is a sql keyword like 'group'
        self.input_name: str = self._quote_if_sql_keyword(
            raw_column_name_or_column_reference
        )

        self.col_builder: SqlglotColumnTreeBuilder = (
            SqlglotColumnTreeBuilder.from_raw_column_name_or_column_reference(
                raw_column_name_or_column_reference,
                sqlglot_dialect=self.sqlglot_dialect,
            )
        )

    def register_dialect(self, sql_dialect_str: str) -> None:
        if self.column_info_settings is not None:
            column_info_sql_dialect = self.column_info_settings.sqlglot_dialect
            if sql_dialect_str is not None:
                if sql_dialect_str != column_info_sql_dialect:
                    raise ValueError(
                        f"Mismatched dialect in `InputColumn`: {sql_dialect_str=}, "
                        f"but `column_info_settings` has dialect: "
                        f"'{column_info_sql_dialect}'"
                    )
            else:
                sql_dialect_str = column_info_sql_dialect

        self.sqlglot_dialect = sql_dialect_str

    @property
    def _bf_prefix(self):
        # TODO: remove this temp compat
        return getattr(self.column_info_settings, "bayes_factor_column_prefix", "bf_")

    @property
    def _tf_prefix(self):
        return getattr(
            self.column_info_settings, "term_frequency_adjustment_column_prefix", "tf_"
        )

    def unquote(self) -> InputColumn:
        self_copy = copy(self)
        b = replace(self_copy.col_builder, quoted=False)
        self_copy.col_builder = b
        return self_copy

    def quote(self) -> InputColumn:
        self_copy = copy(self)
        b = replace(self_copy.col_builder, quoted=True)
        self_copy.col_builder = b
        return self_copy

    @property
    def name(self) -> str:
        return self.col_builder.sql

    @property
    def name_l(self) -> str:
        new_column_name = self.col_builder.column_name + "_l"
        return self.col_builder._sql_with(column_name=new_column_name)

    @property
    def name_r(self) -> str:
        new_column_name = self.col_builder.column_name + "_r"
        return self.col_builder._sql_with(column_name=new_column_name)

    @property
    def names_l_r(self):
        return [self.name_l, self.name_r]

    def _unquoted_alias(self, side: str) -> str:
        # Keep any bracket key or index in the alias, e.g. coords_l['lat'].
        return self.col_builder._sql_with(
            column_name=f"{self.col_builder.column_name}_{side}", quoted=False
        )

    @property
    def l_name_as_l(self) -> str:
        alias = self._unquoted_alias("l")
        return self.col_builder._sql_with(table="l", alias=alias)

    @property
    def r_name_as_r(self) -> str:
        alias = self._unquoted_alias("r")
        return self.col_builder._sql_with(table="r", alias=alias)

    @property
    def l_r_names_as_l_r(self) -> list[str]:
        return [self.l_name_as_l, self.r_name_as_r]

    @property
    def tf_name(self) -> str:
        new_column_name = self._tf_prefix + self.col_builder.column_name
        return self.col_builder._sql_with(column_name=new_column_name)

    @property
    def tf_name_l(self) -> str:
        new_column_name = self._tf_prefix + self.col_builder.column_name + "_l"
        return self.col_builder._sql_with(column_name=new_column_name)

    @property
    def tf_name_r(self) -> str:
        new_column_name = self._tf_prefix + self.col_builder.column_name + "_r"
        return self.col_builder._sql_with(column_name=new_column_name)

    @property
    def tf_name_l_r(self) -> list[str]:
        return [self.tf_name_l, self.tf_name_r]

    @property
    def l_tf_name_as_l(self) -> str:
        alias = self._tf_prefix + self._unquoted_alias("l")
        name = self._tf_prefix + self.col_builder.column_name
        return self.col_builder._sql_with(table="l", column_name=name, alias=alias)

    @property
    def r_tf_name_as_r(self) -> str:
        alias = self._tf_prefix + self._unquoted_alias("r")
        name = self._tf_prefix + self.col_builder.column_name
        return self.col_builder._sql_with(table="r", column_name=name, alias=alias)

    @property
    def l_r_tf_names_as_l_r(self) -> list[str]:
        return [self.l_tf_name_as_l, self.r_tf_name_as_r]

    def _quote_if_sql_keyword(self, name: str) -> str:
        if name not in {"group", "index"}:
            return name
        start, end = _get_dialect_quotes(self.sqlglot_dialect)
        return start + name + end

    @property
    def _equality_key(self) -> tuple[str | None, str | None, int | None]:
        """Returns a tuple of values that uniquely identify this column.

        Equality is based on the underlying column name, bracket key/index,
        irrespective of whether the column is quoted or unquoted.
        """
        return (
            self.col_builder.column_name,
            self.col_builder.bracket_key,
            self.col_builder.bracket_index,
        )

    def __eq__(self, other: object) -> bool:
        """Check equality with another InputColumn.

        Two InputColumns are considered equal if they refer to the same
        underlying column, regardless of quoting. This allows comparisons
        like `quoted_col == unquoted_col` to return True.
        """
        if not isinstance(other, InputColumn):
            return NotImplemented
        return self._equality_key == other._equality_key

    def __hash__(self) -> int:
        """This allows InputColumns to be used in sets and as dict keys."""
        return hash(self._equality_key)

    def __repr__(self):
        return f"{self.__class__.__name__}\n({self.col_builder.__repr__()}\n)"


def _get_dialect_quotes(dialect: str | None) -> tuple[str, str]:
    """
    Returns the appropriate quotation marks for identifiers based on the SQL dialect.

    For most SQL dialects, identifiers are quoted using double quotes.
    For example, "first name" is a quoted identifier that
    allows for a space in the column name.

    However, some SQL dialects, use other identifiers e.g. ` in Spark SQL
    """
    start = end = '"'
    if dialect is None:
        return start, end
    try:
        sqlglot_dialect_obj: Type[sqlglot.Dialect] = sqlglot.Dialect[dialect.lower()]
    except KeyError:
        return start, end
    return _get_sqlglot_dialect_quotes(sqlglot_dialect_obj)


def _get_sqlglot_dialect_quotes(
    sqlglot_dialect_obj: Type[sqlglot.Dialect],
) -> tuple[str, str]:
    try:
        start = sqlglot_dialect_obj.IDENTIFIER_START
        end = sqlglot_dialect_obj.IDENTIFIER_END
    except AttributeError:
        # For sqlglot < 16.0.0
        start = sqlglot_dialect_obj.identifier_start  # type: ignore [attr-defined]  # ty: ignore[unresolved-attribute]
        end = sqlglot_dialect_obj.identifier_end  # type: ignore [attr-defined]  # ty: ignore[unresolved-attribute]
    return start, end
