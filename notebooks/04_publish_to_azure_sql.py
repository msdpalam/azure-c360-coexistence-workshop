# Databricks notebook source
# DBTITLE 1,04 title
# MAGIC %md
# MAGIC # 04 · Hand the answer back to the business (reverse ETL → Unity Catalog)
# MAGIC
# MAGIC On the Azure branch (`main`) this notebook writes `retention_targets` into the retailer's **Azure SQL**
# MAGIC (`dbo.retention_targets`) with Spark's built-in `sqlserver` data source — the CRM/marketing team keeps working
# MAGIC in their own tools (apps, Power BI, Excel): that's coexistence.
# MAGIC
# MAGIC Free Edition can't reach external databases, so we publish to a **serving table in Unity Catalog** — the same
# MAGIC "last mile" pattern: turn model output into a clean, typed, consumable table for downstream users (BI,
# MAGIC apps, export).

# COMMAND ----------

# DBTITLE 1,load config
# MAGIC %run ./_config

# COMMAND ----------

# DBTITLE 1,publish serving table
from pyspark.sql import functions as F

# Serving table: typed, clean, ready for BI/apps (the Azure branch writes this to Azure SQL).
serving = (spark.table(f"{FQ}.retention_targets")
           .select("user_id", "firstname", "lastname", "country", "canal",
                   F.col("order_count").cast("int"),
                   F.col("total_amount").cast("decimal(12,2)"),
                   F.col("days_since_last_activity").cast("int"),
                   F.col("churn_probability").cast("decimal(6,4)"),
                   "offer_tier", "retention_message", F.current_timestamp().alias("loaded_at")))

(serving.write.mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(f"{FQ}.retention_targets_serving"))
print(f"✅ published {serving.count()} rows to {FQ}.retention_targets_serving")

# COMMAND ----------

# DBTITLE 1,readback md
# MAGIC %md ### Read it back (proof it landed — this is what the CRM/BI team queries)

# COMMAND ----------

# DBTITLE 1,readback query
display(spark.sql(f"""
  SELECT firstname, lastname, country, offer_tier, total_amount, retention_message
  FROM {FQ}.retention_targets_serving
  WHERE retention_message IS NOT NULL
  ORDER BY total_amount DESC LIMIT 5"""))

# COMMAND ----------

# DBTITLE 1,closing md
# MAGIC %md
# MAGIC 🎉 **Workshop complete (Free Edition).**
# MAGIC
# MAGIC * Open **Catalog Explorer → `<catalog>.retail.retention_targets_serving`** — grant `SELECT` to share it
# MAGIC   with teammates, or export it for the "marketing team".
# MAGIC * Record your takeaways in `LEARNING_NOTES.md` and commit them to this branch.
# MAGIC * When you're done: run notebook `99_cleanup` (the Azure branch also runs `./teardown.sh` in Cloud Shell).