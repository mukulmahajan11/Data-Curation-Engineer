# Spark optimizations | Read the plan, measure the work and verify the result

Use one small orders dataset to compare execution strategies. Run the Python blocks in order in a dedicated PySpark 3.5 session named spark. The examples use local temporary storage and no external data. On a cluster use a shared path for the partition pruning experiment.

## 1. Lazy evaluation, actions and narrow transformations

A DataFrame describes a computation. Simple SELECT projections and FILTER predicates can process each input partition independently. An action such as show, count or write triggers execution. A projection containing a window expression may require a shuffle.

~~~python
from pyspark.sql import functions as F
from pyspark import StorageLevel
from tempfile import mkdtemp

lab = spark.newSession()
lab.conf.set("spark.sql.shuffle.partitions", "8")
lab.conf.set("spark.sql.adaptive.enabled", "true")
orders = lab.range(0, 10000, 1, 4).selectExpr(
    "id AS order_id", "cast(id % 10 as int) AS region",
    "CASE WHEN id < 8000 THEN 0 ELSE id % 100 END AS customer_id",
    "cast(1 + id % 50 as long) AS amount")
small = orders.select("order_id", "region", "amount").filter("amount > 40")
small.explain("extended")
assert small.count() == 2000
~~~

The first three columns are sufficient for this query. For columnar file scans, check ReadSchema and PushedFilters to see which work the reader can skip.

## 2. Wide transformations, GROUP BY and COUNT

Partial counts happen locally. Rows with a common grouping key may need to cross the network before a final aggregate. A plain DataFrame count is an action. A grouped count returns another lazy DataFrame.

~~~python
grouped = small.groupBy("region").count()
grouped.explain("formatted")
grouped.orderBy("region").show()
assert grouped.filter("count <> 200").count() == 0
~~~

Look for partial HashAggregate, Exchange and final HashAggregate. Spark can avoid the exchange if the existing partitioning satisfies the operation.

## 3. Jobs, stages, tasks and the Spark UI

Open the Spark UI for the application that executed the previous block.

| Where to look | What to inspect | What to do next |
| --- | --- | --- |
| SQL / DataFrame | Find the aggregation and its physical operators | Match Exchange and aggregate nodes to the plan |
| Jobs | Follow the linked job IDs and DAG | Identify dependencies and shuffle boundaries |
| Stages | Compare task duration, shuffle read, spill and GC time | Compare maximum with median to identify outliers |
| Executors | Check memory use, lost executors and failed tasks | Inspect the failed task and executor logs before changing memory |

An action may launch multiple jobs. Shuffle boundaries generally split stages. Each stage runs tasks over its partitions. Retries and speculative execution can produce multiple attempts for one partition. Small local jobs are useful for reading plans, while representative production data is needed for timing comparisons.

## 4. Partitions, shuffling, repartition and coalesce

Apache Spark 3.5 defaults spark.sql.shuffle.partitions to 200. That setting applies to SQL shuffles such as joins and aggregations. Input file splits and explicitly requested partition counts are separate. The lab uses eight to keep the example small.

~~~python
print("Original session", spark.conf.get("spark.sql.shuffle.partitions"))
print("Lab session", lab.conf.get("spark.sql.shuffle.partitions"))
balanced = orders.repartition(8)
by_customer = orders.repartition(8, "customer_id")
reduced = balanced.coalesce(2)
for frame in (balanced, by_customer, reduced):
    frame.groupBy(F.spark_partition_id().alias("partition_id")).count().orderBy(
        "partition_id").show()
~~~

Repartition redistributes records through a shuffle. Key partitioning keeps the same customer together, so the large customer can dominate one partition. Coalesce usually reduces partitions without another full shuffle and can preserve imbalance. Avoid forcing large datasets into a single output partition.

## 5. Logical and physical plans

Use extended mode for parsed, analyzed and optimized logical plans plus the physical plan. Formatted mode gives physical operator details. Cost mode exposes available estimates, which depend on statistics.

~~~python
grouped.explain("extended")
grouped.explain("cost")
grouped.explain("formatted")
~~~

Check which columns survive optimization, where filters run and whether an Exchange is necessary. A missing or inaccurate size estimate can change join selection.

## 6. Shuffle joins and broadcast joins

~~~python
regions = lab.range(10).selectExpr("cast(id as int) AS region",
                                  "concat('region-', id) AS label")
merge_join = orders.join(regions.hint("merge"), "region")
hash_join = orders.join(regions.hint("shuffle_hash"), "region")
broadcast_join = orders.join(F.broadcast(regions), "region")
for candidate in (merge_join, hash_join, broadcast_join):
    candidate.explain("formatted")
    assert candidate.count() == 10000
~~~

| Physical operator | How it works | Main risk |
| --- | --- | --- |
| SortMergeJoin | Compatible key partitions are sorted and merged | Large shuffle and disk spill during sorting |
| ShuffledHashJoin | Builds a hash table from one side in each partition | One large build partition exhausts executor memory |
| BroadcastHashJoin | Driver prepares and distributes a small build relation to executors | Driver pressure, broadcast timeout or insufficient executor memory |

Hints express a preference. Verify the plan for the actual join type. Project and filter the build side before broadcasting. Estimate its in-memory size and account for concurrent operations. Compressed file size alone is unreliable.

## 7. Data skew and salting

Customer 0 owns 8,020 rows. A salt derived from order_id spreads that customer's work over multiple groups. Sum partial results back to the original customer grain.

~~~python
orders.groupBy("customer_id").count().orderBy(F.desc("count")).show(3)
salted = orders.withColumn("salt", F.when(F.col("customer_id") == 0,
                      F.pmod(F.xxhash64("order_id"), F.lit(8))).otherwise(0))
partials = salted.groupBy("customer_id","salt").agg(F.sum("amount").alias("subtotal"))
actual = partials.groupBy("customer_id").agg(F.sum("subtotal").alias("total"))
expected = orders.groupBy("customer_id").agg(F.sum("amount").alias("total"))
assert not actual.exceptAll(expected).take(1)
assert not expected.exceptAll(actual).take(1)
~~~

For a salted join, give each hot fact row one salt and replicate only matching hot dimension rows across all salts. Join on both columns. Independent random salts on both sides lose matches. For averages, combine sums and counts. Averaging partial averages can bias the result.

## 8. Out-of-memory errors on the driver and executors

| Symptom | Likely cause | Safer response |
| --- | --- | --- |
| Driver OOM near df.collect() | All rows materialized in the driver process | Return a bounded sample or write distributed output |
| One executor repeatedly fails on a single task | Skewed join, oversized partition or very large group | Inspect task input sizes and hot keys, split work or preaggregate |
| Many executors spill heavily | Large working sets, cached data or high concurrency | Reduce row width, release unused cache and review partition sizing |

~~~python
# Only five rows cross to Python. Avoid collecting the full orders DataFrame.
sample = orders.select("order_id", "amount").limit(5).collect()
assert len(sample) == 5
orders.groupBy("customer_id").count().orderBy(F.desc("count")).show(5)
~~~

A bounded output may still require an expensive distributed scan. Raising driver result limits does not create more memory. Review error logs for JVM heap, Python worker or container memory failures.

## 9. Cache and persist

Cache is a convenient default. Persist accepts an explicit storage level. Both are lazy. Use them when separate actions reuse a costly intermediate result and release stored blocks after use.

~~~python
cached = small.cache()
try:
    assert cached.count() == 2000
    cached.groupBy("region").sum("amount").show()
    cached.filter("region = 1").explain("formatted")
finally:
    cached.unpersist(blocking=True)

stored = orders.persist(StorageLevel.MEMORY_AND_DISK)
try:
    stored.count()
    print(stored.storageLevel)
    stored.groupBy("region").count().show()
finally:
    stored.unpersist(blocking=True)
~~~

Look for InMemoryTableScan and inspect the Storage tab. Compare end-to-end runtime including materialization. Caching a one-use result often adds work.

## 10. Dynamic partition pruning (DPP)

Write the fact data physically partitioned by region. The dimension filter selects a label. Spark can use the matching region keys at runtime to skip unrelated fact partitions.

~~~python
lab.conf.set("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
root = mkdtemp()
orders.write.partitionBy("region").parquet(root + "/facts")
regions.write.parquet(root + "/regions")
facts = lab.read.parquet(root + "/facts")
selected = lab.read.parquet(root + "/regions").filter("label = 'region-3'")
pruned = facts.join(F.broadcast(selected), "region")
pruned.explain("formatted")
assert pruned.count() == 1000
~~~

Check the fact scan for dynamicpruningexpression in PartitionFilters. Compare files read and bytes scanned in the SQL UI. The count verifies correctness only. The optimizer may skip pruning on tiny inputs. A direct filter of region equals 3 would demonstrate static pruning.

## 11. Adaptive Query Execution (AQE)

AQE uses runtime statistics from materialized query stages. It can combine small shuffle partitions, switch eligible join strategies and split skewed shuffle join partitions.

~~~python
lab.conf.set("spark.sql.adaptive.enabled", "true")
lab.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
lab.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
summary = orders.groupBy("region").agg(F.sum("amount").alias("sales"))
summary.explain("formatted")
# At most ten regions exist in this fixture.
totals = summary.collect()
assert len(totals) == 10 and sum(r.sales for r in totals) == 255000
summary.explain("formatted")
~~~

Compare initial and final AdaptiveSparkPlan details for the same query. Look for coalesced AQEShuffleRead nodes. The final partition count depends on actual shuffle sizes. AQE cannot fix unbounded driver collection or an incorrect join key.

[Apache Spark 3.5.5 performance tuning](https://spark.apache.org/docs/3.5.5/sql-performance-tuning.html)
