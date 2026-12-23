
import json
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():

    spark = SparkSession.builder \
        .appName("ETL_QA_Practice") \
        .master("local[*]") \
        .getOrCreate()

    yield spark

    spark.stop()


@pytest.fixture
def table_data(spark):

    with open("config.json") as file:
        config = json.load(file)

    data = {}

    print("Tables in config:", list(config["tables"].keys()))

    for table, details in config["tables"].items():

        source_df = spark.read.option("header", True) \
            .option("inferSchema", True) \
            .csv(details["source_file"])

        target_df = spark.read.option("header", True) \
            .option("inferSchema", True) \
            .csv(details["target_file"])

        data[table] = {
            "source": source_df,
            "target": target_df,
            "keys": details["keys"],
            "load_date_column": details["load_date_column"],
            "load_date": config["load_date"],
            "mandatory_columns": details["mandatory_columns"]
        }

    print("Tables loaded:", list(data.keys()))

    return data
