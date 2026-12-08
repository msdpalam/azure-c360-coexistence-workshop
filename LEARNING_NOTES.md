# Learning notes — Free Edition workshop

Our playground journal for the `free-edition` branch. Add takeaways, gotchas, tips and fixes as we go;
commit after each session. (Keep `main` pristine — this file only lives here.)

## Session log

| Date | Notebooks | What I learned / did | Open questions |
|---|---|---|---|
| 2026-12-08 | 00_setup | Free Edition variant built & run: catalog `c360_free`, landing volume, mock ERP (30K customers / 74.7K orders). Hit & fixed 3 runtime bugs (see Tips) | none |

## 00_setup — Unity Catalog foundations

* Concepts in play: catalog → schema → volume; managed storage; why no keys/credentials are needed on Free Edition.

Takeaways:
- A managed volume gives a governed landing zone with zero cloud config — created in one `CREATE VOLUME` statement.
- Batch-2 files staged under a dot-prefixed path (`.staging`) stay invisible to Auto Loader until explicitly copied in.

Gotchas / tips:
- `CREATE OR REPLACE VOLUME` is NOT valid on this runtime — use `CREATE VOLUME IF NOT EXISTS`.
- In PySpark `concat_ws` (and `concat`), plain strings are COLUMN NAMES, not literals: `F.concat_ws("", a, ".")` fails with `[INVALID_ATTRIBUTE_NAME_SYNTAX]` — wrap literals in `F.lit()`.

## 01 — Query-then-snapshot (the federation pattern)

* Concepts: source systems stay authoritative; snapshot isolates analytics from the ERP; lineage.

Takeaways:
- 

## 02 — Lakeflow pipeline (the medallion heart)

* Concepts: STREAMING TABLE vs MATERIALIZED VIEW; Auto Loader incremental ingestion; expectations
  (EXPECT / ON VIOLATION DROP ROW); event_log() for data quality.

Takeaways:
- 

Bronze→Silver→Gold in one sentence (my own words):
- 

## 03 — MLflow + UC model registry

* Concepts: experiment vs run vs registered model; aliases (@prod); signature; batch scoring.

Takeaways:
- 

## 04 — Serving / reverse ETL

* Concepts: typed serving tables; who consumes the output.

Takeaways:
- 

## Tips & fixes (running list)

- `CREATE OR REPLACE VOLUME` → use `CREATE VOLUME IF NOT EXISTS` on this runtime.
- `F.concat_ws("", colA, ".")` — the `"."` is parsed as a column name → `[INVALID_ATTRIBUTE_NAME_SYNTAX]`. Literals need `F.lit(".")`.
- A lazy DataFrame's plan is only analyzed on action (`schema`, `count`, `write`) — a bad expression can fail far from where it's defined. Bisect column-by-column to find it.
- If a helper needs a column the final `.select()` drops (e.g. `last_activity_ts`), re-derive it from a kept column (`to_timestamp(last_activity_date, fmt)`).

## Free Edition quirks we hit

- 
