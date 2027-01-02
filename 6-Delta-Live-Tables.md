# Delta Live Tables in a PySpark notebook

This Databricks example uses the Lakeflow Spark Declarative Pipelines Python API. A streaming Bronze table feeds a validated Silver table, a quarantine table and a Gold materialized view.

## Notebook setup

1. Create a Databricks ETL pipeline with a writable target catalog and schema. Attach a Python notebook as pipeline source code.
2. Create a Unity Catalog volume and an incoming folder. Set the pipeline configuration key orders.source to the folder path, for example /Volumes/main/demo/landing/incoming.
3. Place the following three lines in one new file named orders.json in that folder. Each line is an independent order event. Keep the input directory separate from output tables.
4. Add the Python block to the source notebook and run a triggered pipeline update. The pipeline manages execution and streaming checkpoints.

~~~jsonl
{"order_id":"A1","order_date":"2026-12-01","amount":"52.00"}
{"order_id":"A2","order_date":"2026-12-01","amount":"18.00"}
{"order_id":"A3","order_date":"2026-12-01","amount":"bad"}
~~~

## Pipeline source

~~~python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

source = spark.conf.get("orders.source")
valid = """order_id IS NOT NULL AND length(order_id) > 0
           AND order_date IS NOT NULL AND amount IS NOT NULL AND amount >= 0"""

@dp.table(name="bronze_order_events")
def bronze_order_events():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema("order_id STRING, order_date STRING, amount STRING")
            .load(source))

def typed_orders():
    return spark.readStream.table("bronze_order_events").selectExpr(
        "trim(order_id) AS order_id", "try_cast(order_date AS DATE) AS order_date",
        "amount AS raw_amount", "try_cast(amount AS DECIMAL(16,2)) AS amount")

@dp.table(name="silver_order_events")
@dp.expect_or_drop("valid_order", valid)
def silver_order_events():
    return typed_orders()

@dp.table(name="rejected_order_events")
def rejected_order_events():
    return typed_orders().filter(~F.expr(valid))

@dp.materialized_view(name="gold_daily_orders")
def gold_daily_orders():
    return (spark.read.table("silver_order_events").groupBy("order_date")
            .agg(F.count("*").alias("event_count"), F.sum("amount").alias("daily_amount")))
~~~

## Verify in a SQL notebook using the target catalog and schema

~~~sql
SELECT * FROM gold_daily_orders ORDER BY order_date;
SELECT order_id, raw_amount FROM rejected_order_events;
~~~

The first update should produce two valid events totaling 70.00 and one rejected event with raw amount bad. Inspect the pipeline graph and the valid_order expectation metrics. Each file should be delivered once. The metric counts events, so repeated business events under new filenames increase the total.

Keep actions such as collect, start and save outside dataset definitions. The runtime evaluates each definition to build its dependency graph.

[Databricks Python pipeline documentation](https://docs.databricks.com/aws/en/ldp/developer/python-dev)
