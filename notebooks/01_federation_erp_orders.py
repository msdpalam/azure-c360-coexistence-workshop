# Databricks notebook source
# DBTITLE 1,01 title
# MAGIC %md
# MAGIC # 01 · Query the ERP *in place* (mock federation → snapshot into the Lakehouse)
# MAGIC
# MAGIC On the Azure branch (`main`), notebook 00 registered the retailer's **Azure SQL** database (`dbo.orders`, ~178K rows)
# MAGIC in Unity Catalog as a **foreign catalog** via **Lakehouse Federation**: queries are pushed down to SQL Server,
# MAGIC nothing is copied until you decide to, and access is governed by Unity Catalog (grants, lineage, audit).
# MAGIC
# MAGIC Free Edition restricts outbound internet, so an external database is out of reach. Instead the "ERP" is the
# MAGIC mock schema `<catalog>.erp.orders` — **but the pattern is identical**: read the source system in place,
# MAGIC then take one governed snapshot so the pipeline (notebook 02) never puts analytics load on the ERP.
# MAGIC
# MAGIC ```
# MAGIC Azure branch :  Databricks serverless ──TDS 1433──▶ Azure SQL · dbo.orders   (Lakehouse Federation)
# MAGIC Free Edition :  Databricks serverless ──UC──────▶ <catalog>.erp.orders      (mock ERP, same pattern)
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,load config
# MAGIC %run ./_config

# COMMAND ----------

# DBTITLE 1,live erp md
# MAGIC %md ### 1 · Live ERP data with Databricks SQL
# MAGIC 👉 *Catalog Explorer → `<catalog>` → `erp` → `orders`. It looks like any other table — on the Azure branch this would be the foreign catalog over Azure SQL.*

# COMMAND ----------

# DBTITLE 1,daily orders query
display(spark.sql(f"""
  SELECT CAST(transaction_date AS DATE) AS day, COUNT(*) AS orders,
         COUNT(DISTINCT user_id) AS customers, ROUND(SUM(amount), 0) AS revenue
  FROM {ERP_FQ}
  GROUP BY 1 ORDER BY 1"""))

# COMMAND ----------

# DBTITLE 1,live moment md
# MAGIC %md
# MAGIC ### 2 · The "it's live" moment 🎬
# MAGIC A new order arrives in the ERP — on the Azure branch you INSERT from the Azure portal's query editor;
# MAGIC here we insert straight into the mock ERP. Either way the point is the same:
# MAGIC **nothing was copied yet**, so the source and the lakehouse stay in sync.

# COMMAND ----------

# DBTITLE 1,insert new order + verify
spark.sql(f"""INSERT INTO {ERP_FQ} (order_id, user_id, transaction_date, item_count, amount)
  SELECT order_id, user_id, current_timestamp(), item_count, 999
  FROM (SELECT order_id, user_id, item_count FROM {ERP_FQ} WHERE user_id IS NOT NULL LIMIT 1)""")
display(spark.sql(f"""
  SELECT order_id, user_id, transaction_date, item_count, amount, current_timestamp() AS queried_at
  FROM {ERP_FQ} ORDER BY transaction_date DESC LIMIT 5"""))

# COMMAND ----------

# DBTITLE 1,snapshot md
# MAGIC %md
# MAGIC ### 3 · Land a governed snapshot in Delta
# MAGIC Federated access is good for exploration and lookups. For heavy analytics we take **one snapshot**, so the pipeline
# MAGIC (notebook 02) doesn't put analytics load on the ERP — the exact coexistence pattern from the Azure branch.

# COMMAND ----------

# DBTITLE 1,snapshot orders_raw
spark.sql(f"""CREATE OR REPLACE TABLE {FQ}.orders_raw
              COMMENT 'Snapshot of the ERP orders (mock Azure SQL) — input for the c360 pipeline'
              AS SELECT * FROM {ERP_FQ}""")
display(spark.sql(f"SELECT COUNT(*) AS orders, ROUND(SUM(amount), 0) AS revenue FROM {FQ}.orders_raw"))

# COMMAND ----------

# DBTITLE 1,lineage + next
# MAGIC %md
# MAGIC 👉 *Open `<catalog>.retail.orders_raw` → **Lineage**: upstream is the ERP table.*
# MAGIC
# MAGIC **Next → notebook `02_run_c360_pipeline`.**