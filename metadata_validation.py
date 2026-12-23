
from pyspark.sql.functions import col

def validate_metadata(source_df, target_df):

    # SQL Server datatype mapping to Snowflake
    datatype_mapping = {
        "INT": "NUMBER",
        "BIGINT": "NUMBER",
        "DECIMAL": "NUMBER",
        "NVARCHAR": "VARCHAR",
        "VARCHAR": "VARCHAR",
        "DATETIME": "DATE",
        "BIT": "BOOLEAN"
    }

    # Convert source datatypes
    source_df = source_df.replace(
        datatype_mapping,
        subset=["DATA_TYPE"]
    )

    # Compare source and target metadata
    result = source_df.alias("src").join(
        target_df.alias("tgt"),
        (col("src.TABLE_NAME") == col("tgt.TABLE_NAME")) &
        (col("src.COLUMN_NAME") == col("tgt.COLUMN_NAME")),
        "full_outer"
    )

    # Find missing columns and datatype mismatches
    errors = result.filter(
        col("src.COLUMN_NAME").isNull() |
        col("tgt.COLUMN_NAME").isNull() |
        (col("src.DATA_TYPE") != col("tgt.DATA_TYPE"))
    )

    return errors
