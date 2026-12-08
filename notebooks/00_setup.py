# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,00 setup title
# MAGIC %md
# MAGIC # 00 · Free Edition setup — catalog, landing volume, mock ERP (~2 min)
# MAGIC
# MAGIC This is the **Free Edition** variant of the workshop (branch `free-edition`). The Azure branch (`main`)
# MAGIC connects Databricks to a real Azure estate. Free Edition has no bring-your-own cloud storage and restricts
# MAGIC outbound internet, so the Azure pieces are replaced with Unity Catalog-native equivalents —
# MAGIC **the pipeline, medallion layers, and ML flow you run afterward are identical**:
# MAGIC
# MAGIC | Azure branch (`main`) | Free Edition (this branch) | What you still learn |
# MAGIC |---|---|---|
# MAGIC | Access Connector + storage credential + external locations | Managed **UC volume** | governed landing zone |
# MAGIC | ADLS Gen2 containers | **Volume paths** under `/Volumes` | file-based (Auto Loader) ingestion |
# MAGIC | Azure SQL `dbo.orders` via Lakehouse Federation | **Mock ERP schema** `<catalog>.erp` | the same query-then-snapshot pattern |
# MAGIC | `seed_c360.py` from Cloud Shell | **Synthetic data generated in Spark** (`_datagen`) | identical table shapes |
# MAGIC
# MAGIC Keep the default catalog name (or set your own), then click **Run all**. This notebook creates:
# MAGIC
# MAGIC | # | Object | What it is for |
# MAGIC |---|---|---|
# MAGIC | 1 | Catalog `c360_free` + schema `retail` | where all workshop tables live |
# MAGIC | 2 | Managed volume `landing` | the governed landing zone files "arrive" in |
# MAGIC | 3 | Schema `erp` + table `orders` | the mock ERP (stands in for Azure SQL) |
# MAGIC | 4 | Batch-1 CRM (JSON) + app events (CSV) files | Auto Loader input for the pipeline |
# MAGIC | 5 | Staged batch-2 files | notebook 02 "lands" them to demo incremental ingestion |

# COMMAND ----------

# DBTITLE 1,widget
dbutils.widgets.text("catalog", "c360_free", "catalog name")

# COMMAND ----------

# DBTITLE 1,load datagen helpers
# MAGIC %run ./_datagen

# COMMAND ----------

# DBTITLE 1,setup main
import json, re

CATALOG = dbutils.widgets.get("catalog").strip()
assert CATALOG, "catalog name required"
assert re.fullmatch(r"[A-Za-z0-9_]+", CATALOG), "catalog name must be letters/digits/underscore only"
SCHEMA = "retail"

# 1 · Catalog + schema (Free Edition provides managed storage — no external locations, no keys)
spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}` COMMENT 'c360 workshop (Free Edition)'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.{SCHEMA}")

# 2 · Landing volume: the governed "landing zone" (replaces external location + ADLS container)
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.{SCHEMA}.landing COMMENT 'c360 landing zone: source files arrive here'")
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
STAGING = f"{LANDING}/.staging/batch2"   # hidden (dot-prefix); notebook 02 copies it in to simulate new data

# 3 · Generate the dataset (same shapes as the dbdemos c360 data on the Azure branch)
users1, users2 = gen_users(1), gen_users(2)
all_users = users1.unionByName(users2)
orders = gen_orders(all_users)

# 4 · Mock ERP: stands in for Azure SQL dbo.orders (notebook 01 queries it "live", then snapshots it)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.erp COMMENT 'Mock ERP (stands in for Azure SQL)'")
(orders.write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{CATALOG}.erp.orders"))
ERP_FQ = f"{CATALOG}.erp.orders"

# 5 · Land batch-1 files; stage batch-2 (Auto Loader will only see batch 1 until notebook 02 lands the rest)
write_landing_files(users1, gen_events(users1), LANDING)
write_landing_files(users2, gen_events(users2), STAGING)

# 6 · Save the settings for the next notebooks (same mechanism as the Azure branch)
user = spark.sql("SELECT current_user()").first()[0]
cfg = {"catalog": CATALOG, "landing": LANDING, "erp": ERP_FQ, "staging": STAGING}
CONFIG_PATH = f"/Workspace/Users/{user}/.c360_workshop_config.json"
json.dump(cfg, open(CONFIG_PATH, "w"))
print("saved settings →", CONFIG_PATH)

# COMMAND ----------

# DBTITLE 1,ERP summary
display(spark.sql(f"""
  SELECT (SELECT COUNT(*) FROM {ERP_FQ})                          AS erp_orders,
         (SELECT COUNT(DISTINCT user_id) FROM {ERP_FQ})           AS erp_customers,
         (SELECT COUNT(*) FROM {ERP_FQ} WHERE amount > 500)       AS big_orders,
         (SELECT ROUND(SUM(amount), 0) FROM {ERP_FQ})             AS total_revenue"""))

# COMMAND ----------

# DBTITLE 1,closing notes
# MAGIC %md
# MAGIC ### What landed in the volume
# MAGIC 👉 *Catalog Explorer → `c360_free` → `retail` → `landing` (volume): you'll see `crm/users` JSON and `app/events` CSV files — exactly the layout Auto Loader will read in notebook 02.* Batch 2 is hidden under `.staging` until you land it.
# MAGIC
# MAGIC ✅ **All green?** Catalog Explorer shows `c360_free` (with `retail` and `erp` schemas) and the `landing` volume.
# MAGIC
# MAGIC **Next → notebook `01_federation_erp_orders`.**