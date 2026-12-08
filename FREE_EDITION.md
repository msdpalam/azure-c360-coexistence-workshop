# Customer 360 workshop — Databricks Free Edition variant

This branch (`free-edition`) adapts the Azure coexistence workshop so it runs **entirely inside a Databricks
Free Edition workspace** — no Azure subscription, no cloud costs. `main` stays untouched as the original
Azure reference.

## What changed vs. `main` (and why)

| Piece | Azure branch (`main`) | This branch | Why
|---|---|---|---|
| Landing zone | ADLS Gen2 containers via access connector + storage credential + external locations | **Managed UC volume** `/Volumes/<catalog>/retail/landing` | Free Edition has no bring-your-own storage
| ERP | Azure SQL `dbo.orders` via Lakehouse Federation | **Mock ERP schema** `<catalog>.erp.orders` | Outbound internet is restricted on Free Edition
| Seed data | `azure/seed_c360.py` downloads the dbdemos dataset & uploads to Azure | **`notebooks/_datagen`** generates the same table shapes in Spark (~30K customers, scaled down) | No outbound internet; fair-usage quotas
| LLM offers | `ai_query` + Foundation Model APIs | Warm **SQL templates** (FR/ES/EN) | Model availability limited on Free Edition
| Reverse ETL | Write to Azure SQL `dbo.retention_targets` | **UC serving table** `retention_targets_serving` | No external databases
| Cleanup | Cloud Shell `teardown.sh` + UC object drops | Notebook `99_cleanup` only | Nothing exists outside Databricks

**Everything else is identical**: the medallion Lakeflow pipeline (bronze/silver/gold SQL), Auto Loader
incremental ingestion, SDP expectations, MLflow + UC model registry, and the event-log data-quality queries.

## Run it (in a Free Edition workspace)

1. Clone this repo into the workspace and **checkout branch `free-edition`**.
2. `notebooks/00_setup` → Run all (creates catalog `c360_free`, volume, mock ERP, batch-1 files).
3. `01_federation_erp_orders` → query the ERP live, insert the $999 order, snapshot to `orders_raw`.
4. `02_run_c360_pipeline` → creates & runs the Lakeflow pipeline; check the graph, row counts, expectations.
   Re-run after landing batch-2 files (cell at the bottom) to see incremental ingestion (~15K → ~30K).
5. `03_churn_ml_and_ai` → train, register in UC, score everyone, build retention targets.
6. `04_publish_to_azure_sql` → publish the serving table in UC.
7. `99_cleanup` → drop everything when finished.

## Free Edition guardrails to remember

* **Serverless only**, limited compute size & daily usage quota — the dataset here is scaled to stay small.
* **One active Lakeflow pipeline** per pipeline type — fine for this workshop.
* **One SQL warehouse (2X-Small)**, max 5 concurrent job tasks.
* **Outbound internet restricted** to a trusted-domain allowlist — no external APIs or databases.
* Fair usage resets daily; if you hit it, resume tomorrow (data and settings are not deleted).

## DE Associate exam map (what each notebook teaches)

* `00` — Unity Catalog object model (catalog/schema/volume), governed storage without keys
* `01` — query-then-snapshot pattern (federation on `main`), lineage
* `02` — Lakeflow SDP: streaming tables vs. materialized views, Auto Loader, expectations (`ON VIOLATION DROP ROW`), event-log DQ analysis
* `03` — MLflow experiment tracking, UC model registry, aliases, batch scoring
* `04` — serving / reverse-ETL pattern, typed output tables
* `pipeline/transformations/*.sql` — read these line by line; they are the medallion heart
