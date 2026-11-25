"""#25: DQ check interface + built-in checks. Works on pandas and Spark DataFrames.

A check answers one question about a DataFrame and returns which rows failed:

    check = NotNull(["ticker", "trade_date"], severity="critical", action="quarantine")
    result = check.run(df)          # CheckResult(passed, rows_checked, rows_failed, failed_rows, detail)

What happens next (block / quarantine / fix / warn) and the logging is done by dq/runner.py, so a check
never writes anything itself.
"""
from dataclasses import dataclass, field

SEVERITIES = ("critical", "major", "minor")
ACTIONS = ("block", "quarantine", "fix", "warn")


def is_spark(df):
    return hasattr(df, "sparkSession") and hasattr(df, "rdd")


@dataclass
class CheckResult:
    passed: bool
    rows_checked: int
    rows_failed: int
    failed_rows: object = None  # same engine as the input; None for table-level checks
    detail: dict = field(default_factory=dict)


class Check:
    """Base class. Row-level checks implement `failed_pandas` / `failed_spark` (return the failing rows);
    table-level checks override `run`. `fix` is only called when action == "fix"."""

    name = "check"
    row_level = True
    issue_per_row = False  # log one issue per (ticker, trade_date) instead of one per ticker with a date range

    def __init__(self, severity="major", action="warn", name=None, table=None):
        if severity not in SEVERITIES or action not in ACTIONS:
            raise ValueError(f"bad severity/action {severity}/{action}")
        self.severity, self.action, self.table = severity, action, table
        if name:
            self.name = name

    def failed_pandas(self, df):
        raise NotImplementedError

    def failed_spark(self, df):
        raise NotImplementedError

    def run(self, df):
        if is_spark(df):
            failed = self.failed_spark(df).cache()
            n, n_failed = df.count(), failed.count()
        else:
            failed = self.failed_pandas(df)
            n, n_failed = len(df), len(failed)
        return CheckResult(n_failed == 0, n, n_failed, failed, self.describe())

    def fix(self, df):
        raise NotImplementedError(f"{self.name} has no fix")

    def describe(self):
        return {}

    def __repr__(self):
        return f"{type(self).__name__}({self.name}, {self.severity}, {self.action})"


class NotNull(Check):
    name = "not_null"

    def __init__(self, columns, **kw):
        super().__init__(**kw)
        self.columns = list(columns)

    def failed_pandas(self, df):
        return df[df[self.columns].isna().any(axis=1)]

    def failed_spark(self, df):
        from pyspark.sql import functions as F
        cond = F.lit(False)
        for c in self.columns:
            cond = cond | F.col(c).isNull() | (F.isnan(c) if dict(df.dtypes)[c] in ("double", "float") else F.lit(False))
        return df.where(cond)

    def describe(self):
        return {"columns": self.columns}


class ValueBetween(Check):
    """Every column in `columns` within [low, high] (bounds optional, inclusive unless *_inclusive=False).
    Nulls fail when null_fails=True (a null price cannot be checked, so it is not a valid price)."""

    name = "value_between"

    def __init__(self, columns, low=None, high=None, low_inclusive=True, high_inclusive=True, null_fails=False, **kw):
        super().__init__(**kw)
        self.columns = [columns] if isinstance(columns, str) else list(columns)
        self.low, self.high = low, high
        self.low_inclusive, self.high_inclusive, self.null_fails = low_inclusive, high_inclusive, null_fails

    def failed_pandas(self, df):
        bad = None
        for c in self.columns:
            v = df[c]
            m = v.isna() if self.null_fails else v.isna() & False
            if self.low is not None:
                m |= (v < self.low) if self.low_inclusive else (v <= self.low)
            if self.high is not None:
                m |= (v > self.high) if self.high_inclusive else (v >= self.high)
            bad = m if bad is None else bad | m
        return df[bad.fillna(False)]

    def failed_spark(self, df):
        from pyspark.sql import functions as F
        cond = F.lit(False)
        for c in self.columns:
            v = F.col(c)
            if self.null_fails:
                cond = cond | v.isNull() | F.isnan(v)
            if self.low is not None:
                cond = cond | ((v < self.low) if self.low_inclusive else (v <= self.low))
            if self.high is not None:
                cond = cond | ((v > self.high) if self.high_inclusive else (v >= self.high))
        return df.where(F.coalesce(cond, F.lit(False)))

    def describe(self):
        return {"columns": self.columns, "low": self.low, "high": self.high, "null_fails": self.null_fails}


def PositivePrice(columns=("open", "high", "low", "close"), **kw):
    """Staging hard check: prices > 0, null counts as failure."""
    kw.setdefault("name", "positive_price")
    return ValueBetween(list(columns), low=0, low_inclusive=False, null_fails=True, **kw)


class UniqueKey(Check):
    """Failed rows = every row of a key that occurs more than once. Fix: keep one row per key, the one with
    the largest `order_by` value (e.g. latest ingested_at)."""

    name = "unique_key"

    def __init__(self, key, order_by=None, **kw):
        super().__init__(**kw)
        self.key, self.order_by = list(key), order_by

    def failed_pandas(self, df):
        return df[df.duplicated(self.key, keep=False)]

    def failed_spark(self, df):
        from pyspark.sql import Window, functions as F
        w = Window.partitionBy(*self.key)
        return df.withColumn("_n", F.count(F.lit(1)).over(w)).where("_n > 1").drop("_n")

    def fix(self, df):
        if is_spark(df):
            from pyspark.sql import Window, functions as F
            order = [F.col(self.order_by).desc()] if self.order_by else [F.lit(1)]
            w = Window.partitionBy(*self.key).orderBy(*order)
            return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
        if self.order_by:
            df = df.sort_values(self.order_by)
        return df.drop_duplicates(self.key, keep="last")

    def describe(self):
        return {"key": self.key, "order_by": self.order_by}


class PriceJump(Check):
    """|ret_1d| > threshold (#30). Rows where `exempt_col` is true (split on that day) are not failures."""

    name = "price_jump"
    issue_per_row = True  # #30: each flag is one DQ issue (a range would cover the good days between two jumps)

    def __init__(self, threshold=0.4, ret_col="ret_1d", exempt_col=None, **kw):
        super().__init__(**kw)
        self.threshold, self.ret_col, self.exempt_col = threshold, ret_col, exempt_col

    def failed_pandas(self, df):
        m = df[self.ret_col].abs() > self.threshold
        if self.exempt_col:
            m &= ~df[self.exempt_col].fillna(False).astype(bool)
        return df[m.fillna(False)]

    def failed_spark(self, df):
        from pyspark.sql import functions as F
        cond = F.abs(F.col(self.ret_col)) > self.threshold
        if self.exempt_col:
            cond = cond & ~F.coalesce(F.col(self.exempt_col), F.lit(False))
        return df.where(F.coalesce(cond, F.lit(False)))

    def describe(self):
        return {"threshold": self.threshold, "ret_col": self.ret_col, "exempt_col": self.exempt_col}

    def spark_reason(self):
        from pyspark.sql import functions as F
        return F.format_string(f"{self.ret_col} %+.4f, |{self.ret_col}| > {self.threshold}", F.col(self.ret_col))


class Expression(Check):
    """Ad-hoc row check from two predicates that return the FAILING rows' mask/condition."""

    def __init__(self, name, pandas_mask=None, spark_condition=None, spark_reason=None, **kw):
        super().__init__(name=name, **kw)
        self.pandas_mask, self.spark_condition = pandas_mask, spark_condition
        self.spark_reason = spark_reason  # optional lambda -> Column with a per-row dq_reason

    def failed_pandas(self, df):
        return df[self.pandas_mask(df).fillna(False)]

    def failed_spark(self, df):
        from pyspark.sql import functions as F
        return df.where(F.coalesce(self.spark_condition(), F.lit(False)))


class RowCountGt(Check):
    name = "row_count_gt"
    row_level = False

    def __init__(self, n=0, **kw):
        super().__init__(**kw)
        self.n = n

    def run(self, df):
        rows = df.count() if is_spark(df) else len(df)
        return CheckResult(rows > self.n, rows, 0 if rows > self.n else 1, None, {"min_rows_exclusive": self.n})


class SchemaMatches(Check):
    """Column names, order-insensitive, and types. `expected` is {column: type} with type names from
    pyarrow ('string', 'date32[day]', 'double', 'int64', 'timestamp[us, tz=UTC]', 'bool') or Spark
    simpleString ('string', 'date', 'double', 'bigint', 'timestamp', 'boolean')."""

    name = "schema_matches"
    row_level = False

    def __init__(self, expected, allow_extra=False, **kw):
        super().__init__(**kw)
        self.expected, self.allow_extra = dict(expected), allow_extra

    def actual(self, df):
        import pyarrow as pa
        if is_spark(df):
            return dict(df.dtypes)
        if isinstance(df, pa.Table):  # read the file's schema as written (pandas turns int64 + nulls into float)
            return {f.name: str(f.type) for f in df.schema}
        return {f.name: str(f.type) for f in pa.Schema.from_pandas(df, preserve_index=False)}

    def run(self, df):
        got = self.actual(df)
        missing = sorted(set(self.expected) - set(got))
        extra = [] if self.allow_extra else sorted(set(got) - set(self.expected))
        wrong = {c: {"expected": t, "got": got[c]} for c, t in self.expected.items() if c in got and got[c] != t}
        ok = not (missing or extra or wrong)
        n = df.count() if is_spark(df) else len(df)
        return CheckResult(ok, n, 0 if ok else n, None, {"missing": missing, "extra": extra, "wrong_type": wrong})
