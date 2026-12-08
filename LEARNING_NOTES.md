# Learning notes — Free Edition workshop

Our playground journal for the `free-edition` branch. Add takeaways, gotchas, tips and fixes as we go;
commit after each session. (Keep `main` pristine — this file only lives here.)

## Session log

| Date | Notebooks | What I learned / did | Open questions |
|---|---|---|---|
| | | | |

## 00_setup — Unity Catalog foundations

* Concepts in play: catalog → schema → volume; managed storage; why no keys/credentials are needed on Free Edition.

Takeaways:
- 

Gotchas / tips:
- 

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

- 

## Free Edition quirks we hit

- 
