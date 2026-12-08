# Databricks notebook source
# DBTITLE 1,_config intro
# MAGIC %md
# MAGIC Helper loaded by the other notebooks with `%run ./_config`. **Don't run it on its own.**
# MAGIC It reads the settings that `00_setup` saved, so you only type them once.
# MAGIC
# MAGIC **Free Edition:** a UC volume replaces the ADLS landing zone, and the "ERP" is a UC schema seeded
# MAGIC with synthetic orders (Lakehouse Federation itself is out of reach — outbound internet is restricted —
# MAGIC but every query/snapshot pattern stays identical).

# COMMAND ----------

# DBTITLE 1,_config values
import json, os

_user = spark.sql("SELECT current_user()").first()[0]
CONFIG_PATH = f"/Workspace/Users/{_user}/.c360_workshop_config.json"
if not os.path.exists(CONFIG_PATH):
    raise Exception("Workshop not configured yet: run notebook 00_setup first.")
cfg = json.load(open(CONFIG_PATH))

CATALOG = cfg["catalog"]             # your workshop catalog (Free Edition managed storage)
SCHEMA  = "retail"
FQ      = f"`{CATALOG}`.{SCHEMA}"   # fully-qualified schema, e.g. `c360_free`.retail
LANDING = cfg["landing"]             # /Volumes/<catalog>/retail/landing — UC volume (replaces ADLS Gen2)
ERP_FQ  = cfg["erp"]                 # `<catalog>`.erp.orders — mock ERP (stands in for Azure SQL via federation)
STAGING = cfg["staging"]             # batch-2 files wait here until notebook 02 "lands" them
print(f"catalog={CATALOG}  landing={LANDING}  erp={ERP_FQ}")