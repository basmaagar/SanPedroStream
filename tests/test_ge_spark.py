"""Day-1 version check: Great Expectations validates a Spark 3.5 DataFrame.

Run inside the Spark image (or any env with the pinned versions):
    python tests/test_ge_spark.py
Exit code 0 = GE and Spark versions work together.
"""
import sys

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[1]").appName("ge-compat")
         .config("spark.ui.enabled", "false").getOrCreate())
rows = [("367000001", 33.7, -118.2, 0.3), ("367000002", 33.8, -118.1, 0.0),
        ("3670000", 33.7, -118.2, 0.1), ("367000004", 36.5, -118.2, 80.0)]
df = spark.createDataFrame(rows, "mmsi string, lat double, lon double, sog double")

ctx = gx.get_context(mode="ephemeral")
batch_def = (ctx.data_sources.add_spark("spark").add_dataframe_asset("ais")
             .add_batch_definition_whole_dataframe("micro_batch"))
suite = ctx.suites.add(gx.ExpectationSuite(name="ais_silver_entry_smoke"))
suite.add_expectation(gxe.ExpectColumnValuesToMatchRegex(column="mmsi", regex=r"^[0-9]{9}$"))
suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="lat", min_value=33.3, max_value=34.0))
suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="sog", min_value=0, max_value=50))
result = batch_def.get_batch(batch_parameters={"dataframe": df}).validate(suite)

unexpected = {r.expectation_config.type: r.result.get("unexpected_count") for r in result.results}
print(f"GE {gx.__version__} on Spark {spark.version}: success={result.success}, unexpected={unexpected}")
expected = {"expect_column_values_to_match_regex": 1, "expect_column_values_to_be_between": 1}
ok = (not result.success) and all(v == 1 for v in unexpected.values()) and len(result.results) == 3
spark.stop()
sys.exit(0 if ok else 1)
