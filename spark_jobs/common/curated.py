"""Window-scoped paths for pair outputs in the curated lake."""


def window_path(root, table, variant_id, start, end, suffix=None):
    start = start.isoformat() if hasattr(start, "isoformat") else str(start)
    end = end.isoformat() if hasattr(end, "isoformat") else str(end)
    label = f"{start}_{end}" + (f"__{suffix}" if suffix else "")
    return f"{root.rstrip('/')}/{table}/variant_id={variant_id}/window={label}"


def read_window(spark, root, table, variant_id, start, end, suffix=None):
    return spark.read.parquet(window_path(root, table, variant_id, start, end, suffix))


def write_window(df, root, table, variant_id, start, end, suffix=None):
    path = window_path(root, table, variant_id, start, end, suffix)
    df.write.mode("overwrite").parquet(path)
    return path
