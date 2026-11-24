"""Partition cleanup shared by the job writer (job.py) and the quarantine writer (dq/runner.py).

Dynamic partition overwrite replaces only the partitions present in the new data: a `dt` that had rows in an earlier
run and has none now would keep its old rows. Writers that know their window remove those partitions here.
"""
import datetime as dt


def clear_stale_partitions(spark, path, start, end, keep, partition_col="dt"):
    """Delete <path>/<partition_col>=D for every day D in [start, end] that is not in `keep`; returns the days."""
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return []
    removed = []
    for status in fs.listStatus(p):
        name, _, value = status.getPath().getName().partition("=")
        if name != partition_col:
            continue
        try:
            day = dt.date.fromisoformat(value)
        except ValueError:  # __HIVE_DEFAULT_PARTITION__: not a day, belongs to no window
            continue
        if start <= day <= end and day not in keep:
            fs.delete(status.getPath(), True)
            removed.append(day)
    return sorted(removed)


def days_in(df, partition_col="dt"):
    """The partition days present in df (null = default partition, left out)."""
    return {dt.date.fromisoformat(r[0]) for r in df.select(partition_col).distinct().collect() if r[0] is not None}
