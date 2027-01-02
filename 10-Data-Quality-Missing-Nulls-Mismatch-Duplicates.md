# Silver | Missing fields, nulls, type mismatches and duplicates

A missing key and an explicit JSON null can both become SQL null after parsing. Preserve the original JSON and check key presence before casting. Validate first so a bad refresh cannot displace a valid version.

Run with PySpark 3.5 and an active spark session. This flat JSON fixture uses positive integer IDs, nonnegative USD amounts with up to two decimal places and a source sequence per delivery.

~~~python
from pyspark.sql import functions as F, Window

rows = [(1,'{"id":1,"amount":20}'), (2,'{"id":1,"amount":25}'),
        (3,'{"id":2}'), (4,'{"id":3,"amount":null}'),
        (5,'{"id":4,"amount":"abc"}'), (6,'{"id":1,"amount":-1}'),
        (7,'{"id":5,"amount":"9.50"}'), (8,'{broken')]
raw = spark.createDataFrame(rows, "seq long, payload string")
typed = (raw.selectExpr("*", "json_object_keys(payload) AS keys",
                        "get_json_object(payload, '$.id') AS raw_id",
                        "get_json_object(payload, '$.amount') AS raw_amount")
         .withColumn("id", F.expr("try_cast(raw_id AS BIGINT)"))
         .withColumn("amount", F.expr("try_cast(raw_amount AS DECIMAL(14,2))")))

reason = (F.when(F.col("keys").isNull(), "invalid_object")
          .when(~F.array_contains("keys", "id"), "missing_id")
          .when(F.col("raw_id").isNull(), "null_id")
          .when(F.col("id").isNull() | (F.col("id") <= 0), "invalid_id")
          .when(~F.array_contains("keys", "amount"), "missing_amount")
          .when(F.col("raw_amount").isNull(), "null_amount")
          .when(F.col("amount").isNull() |
                ~F.col("raw_amount").rlike("^-?[0-9]+([.][0-9]{1,2})?$"), "type_mismatch")
          .when(F.col("amount") < 0, "negative_amount"))
checked = typed.withColumn("reason", reason)
rejects = checked.filter("reason IS NOT NULL").select("seq","payload","reason")
rank = Window.partitionBy("id").orderBy(F.desc("seq"))
ranked = checked.filter("reason IS NULL").withColumn("rn", F.row_number().over(rank))
clean = ranked.filter("rn=1").select("id","amount","seq")
superseded = ranked.filter("rn>1").select("id","amount","seq")
rejects.orderBy("seq").show(truncate=False)
clean.orderBy("id").show()
assert [clean.count(), superseded.count(), rejects.count()] == [2,1,5]
assert clean.filter("id=1").first().seq == 2
~~~

## Reconcile the eight deliveries

| Outcome | Source sequences | Reason |
| --- | --- | --- |
| Clean | 2, 7 | Latest valid values of 25.00 and 9.50 |
| Superseded | 1 | A later valid version exists for ID 1 |
| Quarantine | 3, 4, 5, 6, 8 | Missing field, explicit null, invalid number, negative amount, malformed object |

The first matching quality rule supplies the rejection reason. A repeated business key can represent an update. To distinguish exact replays from corrections, compare the event identifier or a normalized payload hash before ranking.
