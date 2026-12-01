from pyspark.sql import DataFrame


def write_parquet_batch(
    df: DataFrame,
    output_path: str,
) -> None:
    """
    Write one processed Spark batch to HDFS in Parquet format.

    The function is intentionally batch-oriented so it can be used
    inside Structured Streaming foreachBatch.
    """

    (
        df.write
        .mode("append")
        .format("parquet")
        .save(output_path)
    )