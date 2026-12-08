# Databricks notebook source
# DBTITLE 1,03 title
# MAGIC %md
# MAGIC # 03 · Predict churn and generate AI retention offers
# MAGIC
# MAGIC `churn_features` joins data from **three source systems** (CRM export, ERP orders, app events — arriving
# MAGIC via the landing volume + mock ERP on this branch, via three Azure systems on `main`).
# MAGIC Now we add what none of them can do alone:
# MAGIC 1. Train a **churn model** (scikit-learn + MLflow), registered in **Unity Catalog**
# MAGIC 2. Score every customer → `churn_predictions`
# MAGIC 3. Pick the high-value customers at risk and attach a **personal retention message** (Free Edition: warm SQL templates; the Azure branch uses an LLM via `ai_query`)
# MAGIC 4. Publish `retention_targets`. The Azure branch sends it back to Azure SQL; Free Edition publishes it to Unity Catalog (notebook 04).

# COMMAND ----------

# MAGIC %pip install -q scikit-learn mlflow
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import mlflow, pandas as pd
from mlflow.models import infer_signature
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score, f1_score, accuracy_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

MODEL = f"{CATALOG}.{SCHEMA}.c360_churn_model"
CAT = ["canal", "country", "platform"]
NUM = ["age_group", "gender", "order_count", "total_amount", "total_item", "event_count",
       "session_count", "days_since_creation", "days_since_last_activity", "days_last_event"]

pdf = spark.table(f"{FQ}.churn_features").toPandas()
pdf[CAT] = pdf[CAT].fillna("unknown").astype(str)
pdf[NUM] = pdf[NUM].astype("float64")  # model input; integer copies are kept for output below
print(f"{len(pdf):,} customers · churn rate {pdf['churn'].mean():.1%}")

# COMMAND ----------

# MAGIC %md ### 1 · Train and register the model

# COMMAND ----------

X, y = pdf[CAT + NUM], pdf["churn"].astype(int)
X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
model = Pipeline([
    ("prep", ColumnTransformer([("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), CAT)],
                               remainder="passthrough")),
    ("clf", HistGradientBoostingClassifier(max_iter=200, learning_rate=0.1, random_state=42)),
])

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment(f"/Users/{spark.sql('SELECT current_user()').first()[0]}/c360_workshop_churn")
with mlflow.start_run(run_name="hist_gradient_boosting") as run:
    model.fit(X_tr, y_tr)
    proba = model.predict_proba(X_te)[:, 1]
    metrics = {"auc": roc_auc_score(y_te, proba), "f1": f1_score(y_te, proba > 0.5),
               "accuracy": accuracy_score(y_te, proba > 0.5)}
    mlflow.log_metrics(metrics)
    info = mlflow.sklearn.log_model(model, name="model", input_example=X_tr.head(5),
                                    signature=infer_signature(X_tr, proba), registered_model_name=MODEL)
print({k: round(v, 3) for k, v in metrics.items()})

client = mlflow.MlflowClient()
version = max(int(v.version) for v in client.search_model_versions(f"name='{MODEL}'"))
client.set_registered_model_alias(MODEL, "prod", version)
print(f"Registered {MODEL} v{version} as @prod")

# COMMAND ----------

# MAGIC %md ### 2 · Score every customer → `churn_predictions`

# COMMAND ----------

prod = mlflow.sklearn.load_model(f"models:/{MODEL}@prod")
pdf["churn_probability"] = prod.predict_proba(pdf[CAT + NUM])[:, 1].round(4)
pdf["churn_prediction"] = (pdf["churn_probability"] > 0.5).astype(int)
for c in ["order_count", "days_since_last_activity"]:
    pdf[c + "_out"] = pdf[c].round().astype("Int64")
pdf["total_amount_out"] = pdf["total_amount"].round(2)
out = pdf.drop(columns=["order_count", "days_since_last_activity", "total_amount"]).rename(
    columns={"order_count_out": "order_count", "days_since_last_activity_out": "days_since_last_activity",
             "total_amount_out": "total_amount"})
cols = ["user_id", "firstname", "lastname", "email", "country", "canal", "platform", "order_count",
        "total_amount", "days_since_last_activity", "churn", "churn_probability", "churn_prediction"]
(spark.createDataFrame(out[cols]).write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"{FQ}.churn_predictions"))

# COMMAND ----------

display(spark.sql(f"""
  -- Where is the revenue at risk?
  SELECT canal, country, COUNT(*) AS customers,
         ROUND(AVG(churn_prediction) * 100, 1) AS pct_predicted_churn,
         ROUND(SUM(CASE WHEN churn_prediction = 1 THEN total_amount END), 0) AS revenue_at_risk
  FROM {FQ}.churn_predictions
  GROUP BY ALL ORDER BY revenue_at_risk DESC LIMIT 10"""))

# COMMAND ----------

# DBTITLE 1,retention md
# MAGIC %md ### 3 · Retention targets + offer messages
# MAGIC The top 500 at-risk customers by spend get an offer tier and a personal message **in the customer's own
# MAGIC language** (FR / ES / EN). On the Azure branch an LLM writes each message (`ai_query` + Foundation Model
# MAGIC APIs, capped at 20 rows because each row is one LLM call). Free Edition model access is limited, so here
# MAGIC we generate warm template-based messages in SQL — same output shape, zero tokens.

# COMMAND ----------

# DBTITLE 1,retention targets SQL
# Free Edition: template-based retention messages (the Azure branch uses ai_query + an LLM here).
spark.sql(f"""
CREATE OR REPLACE TABLE {FQ}.retention_targets
COMMENT 'High-value customers predicted to churn, with offer tier and retention message.'
AS
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (ORDER BY total_amount DESC, churn_probability DESC) AS rnk
  FROM {FQ}.churn_predictions
  WHERE churn_prediction = 1
), targets AS (
  SELECT *, CASE WHEN rnk <= 50 THEN 'VIP' WHEN rnk <= 200 THEN 'GOLD' ELSE 'SILVER' END AS offer_tier,
         CASE WHEN rnk <= 50 THEN '25%' WHEN rnk <= 200 THEN '15%' ELSE '10%' END AS discount
  FROM ranked WHERE rnk <= 500
)
SELECT user_id, firstname, lastname, email, country, canal, platform, order_count, total_amount,
       days_since_last_activity, churn_probability, offer_tier,
       CASE country
         WHEN 'FR'    THEN concat('Bonjour ', firstname, ' ! Merci pour vos ', order_count,
                                  ' commandes — voici -', discount, ' sur votre prochaine commande. A tres vite !')
         WHEN 'SPAIN' THEN concat('Hola ', firstname, '! Gracias por tus ', order_count,
                                  ' pedidos: disfruta de un ', discount, ' en tu proximo pedido. Nos vemos pronto !')
         ELSE              concat('Hi ', firstname, ', thanks for your ', order_count,
                                  ' orders — here is ', discount, ' off your next one. See you soon !')
       END AS retention_message
FROM targets""")
display(spark.sql(f"""SELECT firstname, lastname, country, offer_tier, total_amount, retention_message
                      FROM {FQ}.retention_targets ORDER BY total_amount DESC LIMIT 10"""))

# COMMAND ----------

# DBTITLE 1,closing md
# MAGIC %md
# MAGIC ### 4 · Optional (2 min): explore in plain SQL
# MAGIC Cell 9 already answered "which acquisition channel has the most revenue at risk?" — try variations:
# MAGIC `platform` instead of `canal`, or filter to a single `country`. (On the Azure branch this section suggests
# MAGIC a **Genie space** over these tables — Genie isn't available on Free Edition.)
# MAGIC
# MAGIC **Next → notebook `04_publish_to_azure_sql`**: publishes `retention_targets` for the business
# MAGIC (Azure branch: back to Azure SQL; here: a Unity Catalog serving table).