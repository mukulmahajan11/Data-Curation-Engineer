# Gold | Model orders and calculate sales

**Step 3 of 3** · [Bronze](Bronze.md) → [Silver](Silver.md) → Gold

Gold turns validated order snapshots into a sales model for reporting. Run it after Silver completes in the same catalog. The model reads `silver_order_versions`, `silver_orders` and `silver_items` from the `curation` schema.

## Reporting model

| Object | Purpose |
| --- | --- |
| `gold_dim_customer` | Tracks changes to customer city and country using SCD Type 2. Each version has a distinct customer key. |
| `gold_dim_date` | Provides year, quarter, month and day for each observed order date. |
| `gold_fact_order_lines` | Stores one row per current order and line position, including quantity, unit price, line amount and recognized revenue. |
| `gold_order_detail` | Joins facts to both dimensions in one reporting view. |
| `gold_daily_sales` | Summarizes order counts, delivered units, revenue and average delivered order value by original order date. |

## Business rules

- Match the customer location at the order's latest update. A customer version applies from `valid_from` inclusive to `valid_to` exclusive. An open end means the version is current.
- Count each order once, regardless of its number of items. Recognize quantity times unit price as revenue only for delivered orders. Taxes, shipping and returns are outside this model.
- Divide delivered revenue by the number of distinct delivered orders. The average is null on days without deliveries.
- Rebuild Gold tables from Silver on every run so corrections can change earlier reporting dates. Use a single writer. The job stops if a fact key repeats or has no matching customer version.

## Expected demo result

The book, pen and bag contribute $20, $2 and $30. The cancelled order contributes $0.

| Order date | Orders | Cancelled | Delivered | Delivered units | Revenue | Average delivered order |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-01 | 2 | 1 | 1 | 3 | $52.00 | $52.00 |

## Complete PySpark code

Copy this entire block into a Python notebook with an active Spark session and Delta Lake support.

```python
# Databricks notebook source
"""03 • Reporting model. Refresh after Silver completes, with one writer per schema.
Date grain is the original order date. Revenue is delivered merchandise only.
All amounts are USD before tax, shipping and returns. Customer attributes are
those observed at the latest order update, using [valid_from, valid_to).
"""
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql("USE curation")


def publish(table, query):
    # Rebuild from the authoritative snapshots to include historical corrections.
    spark.sql(query).write.format("delta").mode("overwrite").saveAsTable(table)


# Collapse repeated observations before assigning SCD Type 2 intervals.
publish("gold_dim_customer", """
WITH observed AS (
  SELECT customer_id, updated_at, city, country,
         row_number() OVER (PARTITION BY customer_id, updated_at
                            ORDER BY ingested_at DESC, event_hash DESC) AS rn
  FROM silver_order_versions
), compared AS (
  SELECT *, lag(updated_at) OVER w AS previous_time,
         lag(city) OVER w AS previous_city, lag(country) OVER w AS previous_country
  FROM observed WHERE rn = 1
  WINDOW w AS (PARTITION BY customer_id ORDER BY updated_at)
), changes AS (
  SELECT customer_id, city, country, updated_at AS valid_from,
         lead(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at) AS valid_to
  FROM compared
  WHERE previous_time IS NULL OR NOT (city <=> previous_city AND country <=> previous_country)
)
SELECT sha2(concat_ws('|', customer_id, cast(valid_from AS STRING)), 256) AS customer_key,
       *, valid_to IS NULL AS is_current
FROM changes
""")

publish("gold_dim_date", """
SELECT DISTINCT order_date, year(order_date) AS order_year,
       quarter(order_date) AS order_quarter, month(order_date) AS order_month,
       dayofmonth(order_date) AS order_day
FROM silver_orders
""")

# COMMAND ----------

# Fact grain is one line in the current snapshot of an order.
publish("gold_fact_order_lines", """
SELECT i.order_id, i.line_no, i.order_date, d.customer_key, i.sku,
       i.channel, i.status, i.quantity, i.unit_price,
       i.quantity * i.unit_price AS line_amount,
       CASE WHEN i.status = 'DELIVERED' THEN i.quantity * i.unit_price
            ELSE 0 END AS revenue
FROM silver_items i JOIN silver_orders o ON i.order_id = o.order_id
LEFT JOIN gold_dim_customer d ON i.customer_id = d.customer_id
 AND o.updated_at >= d.valid_from AND (d.valid_to IS NULL OR o.updated_at < d.valid_to)
""")

if spark.sql("""
    SELECT order_id, line_no FROM gold_fact_order_lines
    GROUP BY order_id, line_no HAVING count(*) <> 1 OR count(customer_key) <> 1
    LIMIT 1
""").take(1):
    raise ValueError("Missing customer or duplicate fact key. Check dimension intervals.")

spark.sql("""
CREATE OR REPLACE VIEW gold_order_detail AS
SELECT f.*, d.customer_id, d.city, d.country, c.order_year, c.order_month
FROM gold_fact_order_lines f
JOIN gold_dim_customer d ON f.customer_key = d.customer_key
JOIN gold_dim_date c ON f.order_date = c.order_date
""")

publish("gold_daily_sales", """
SELECT order_date, count(DISTINCT order_id) AS orders,
       count(DISTINCT CASE WHEN status = 'CANCELLED' THEN order_id END) AS cancelled_orders,
       count(DISTINCT CASE WHEN status = 'DELIVERED' THEN order_id END) AS delivered_orders,
       sum(CASE WHEN status = 'DELIVERED' THEN quantity ELSE 0 END) AS delivered_units,
       sum(revenue) AS revenue_usd,
       round(sum(revenue) / nullif(count(DISTINCT CASE WHEN status = 'DELIVERED'
                  THEN order_id END), 0), 2) AS avg_delivered_order_usd
FROM gold_fact_order_lines GROUP BY order_date
""")

# Demo result for 2026-12-01: two orders, one cancelled, three delivered units, $52.
spark.table("gold_daily_sales").orderBy("order_date").show(20, truncate=False)
```
