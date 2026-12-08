# Databricks notebook source
# DBTITLE 1,99 title
# MAGIC %md
# MAGIC # 99 · Cleanup (Free Edition)
# MAGIC Removes everything this workshop created in Databricks: the **pipeline** and the **catalog**
# MAGIC (tables, volume, registered model — CASCADE drops them all) plus the saved settings.
# MAGIC
# MAGIC The Azure branch also removes a foreign catalog, connection, external locations, storage credential and
# MAGIC secret scope, then runs `./teardown.sh` in Cloud Shell — none of those exist here.
# MAGIC
# MAGIC ⚠️ This drops everything under the catalog, including your tables. Learning notes live in the repo
# MAGIC (`LEARNING_NOTES.md`), not in the catalog, so they survive.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# DBTITLE 1,cleanup code
from databricks.sdk import WorkspaceClient
import os

w = WorkspaceClient()

for p in w.pipelines.list_pipelines(filter=f"name LIKE 'c360 coexistence - {CATALOG}'"):
    w.pipelines.delete(p.pipeline_id)
    print("deleted pipeline", p.pipeline_id)

spark.sql(f"DROP CATALOG IF EXISTS `{CATALOG}` CASCADE")
print("dropped catalog", CATALOG)

os.remove(CONFIG_PATH)
print("removed", CONFIG_PATH,
      "\n✅ Databricks side clean. (The MLflow experiment runs under /Users/<you> remain — delete them from the Experiments UI if you want.)")