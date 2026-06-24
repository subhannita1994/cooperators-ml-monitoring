# Databricks notebook source
# MAGIC %md
# MAGIC # ML Platform Monitoring — Synthetic Data Generator
# MAGIC **Co-operators | ML Enablement | FEVM Demo**
# MAGIC
# MAGIC Creates realistic synthetic data in `serverless_nv91sa_catalog.ml_monitoring` to back the
# MAGIC **ML Platform Cost & Operations Observability** dashboard.
# MAGIC
# MAGIC Run once before deploying the dashboard. Safe to re-run — all tables are dropped and recreated.

# COMMAND ----------

import datetime
import random
import uuid
from datetime import date, timedelta
from pyspark.sql import Row
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, DateType,
    TimestampType, MapType, BooleanType, IntegerType
)

CATALOG = "serverless_nv91sa_catalog"
SCHEMA  = "ml_monitoring"
TODAY   = date.today()
random.seed(42)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"Ready: {CATALOG}.{SCHEMA}")

# COMMAND ----------
# MAGIC %md ## Constants — Co-operators ML Platform

# COMMAND ----------

# Teams and their associated metadata
TEAMS = [
    {"team": "ace",          "product": "ace_clv",          "ds": "alice.chen@cooperators.ca",               "mle": "mle.ace@cooperators.ca"},
    {"team": "risk_assist",  "product": "risk_assist",       "ds": "mauricio_diel_cancela@cooperators.ca",    "mle": "mle.riskassist@cooperators.ca"},
    {"team": "charm",        "product": "charm",             "ds": "ds.charm@cooperators.ca",                 "mle": "bright.elyon@cooperators.ca"},
    {"team": "fraud",        "product": "fraud_detection",   "ds": "ds.fraud@cooperators.ca",                 "mle": "mle.fraud@cooperators.ca"},
    {"team": "mlai",         "product": "mlai_platform",     "ds": "irtiza.kaleem@cooperators.ca",            "mle": "bright.elyon@cooperators.ca"},
]

SPS = {
    "ace":         "svc-ace-clv-prod@cooperators.onmicrosoft.com",
    "risk_assist": "svc-risk-assist-prod@cooperators.onmicrosoft.com",
    "charm":       "svc-charm-prod@cooperators.onmicrosoft.com",
    "fraud":       "svc-fraud-det-prod@cooperators.onmicrosoft.com",
    "mlai":        "svc-mlai-ops-prod@cooperators.onmicrosoft.com",
}

POLICIES = {
    ("ds",  "interactive", "dev"):  "DS-Interactive-Dev",
    ("ds",  "interactive", "lab"):  "DS-Interactive-Lab",
    ("mle", "interactive", "dev"):  "MLE-Interactive-Dev",
    ("mle", "interactive", "lab"):  "MLE-Interactive-Lab",
    ("mle", "job",         "dev"):  "MLE-JobCluster-Dev",
    ("mle", "job",         "lab"):  "MLE-JobCluster-Lab",
    ("mle", "job",         "prod"): "MLE-JobCluster-Prod",
    ("mla", "job",         "dev"):  "MLA-JobCluster-Dev",
    ("mla", "job",         "lab"):  "MLA-JobCluster-Lab",
    ("mla", "job",         "prod"): "MLA-JobCluster-Prod",
}

# DBU rates per hour per node (Azure, approximate)
DBU_RATES = {
    "E8ds_v4":  2.0,   # DS interactive (single node)
    "E16ds_v4": 4.0,   # MLE interactive / job worker
    "DS4_v2":   1.5,   # PROD job worker (fixed PROD type)
    "E48ds_v5": 12.0,  # CHARM simulation (memory-optimised)
    "F8s_v2":   2.5,   # MLA job worker
}

SKU_PRICES = {
    "PREMIUM_ALL_PURPOSE_COMPUTE": 0.55,
    "PREMIUM_JOBS_COMPUTE":        0.30,
    "MODEL_SERVING":               0.07,
}


def cluster_id(seed_str):
    """Deterministic cluster-ID-style string from a seed."""
    random.seed(hash(seed_str) % (2**31))
    h = "".join(random.choices("abcdefghijklmnopqrstuvwxyz0123456789", k=12))
    random.seed(42)
    return f"{random.randint(1000,9999)}-{random.randint(100000,999999)}-{h}"


def ts(d: date, hour: int = 8, minute: int = 0):
    return datetime.datetime(d.year, d.month, d.day, hour, minute, 0)

# COMMAND ----------
# MAGIC %md ## 1. list_prices

# COMMAND ----------

list_prices_schema = StructType([
    StructField("sku_name",           StringType()),
    StructField("cloud",              StringType()),
    StructField("price_start_time",   TimestampType()),
    StructField("price_end_time",     TimestampType()),
    StructField("default_unit_price", DoubleType()),
    StructField("currency_code",      StringType()),
])

list_prices_data = [
    ("PREMIUM_ALL_PURPOSE_COMPUTE",          "AZURE", ts(date(2024, 1, 1)), None, 0.55, "USD"),
    ("PREMIUM_JOBS_COMPUTE",                 "AZURE", ts(date(2024, 1, 1)), None, 0.30, "USD"),
    ("STANDARD_ALL_PURPOSE_COMPUTE",         "AZURE", ts(date(2024, 1, 1)), None, 0.40, "USD"),
    ("STANDARD_JOBS_COMPUTE",                "AZURE", ts(date(2024, 1, 1)), None, 0.20, "USD"),
    ("PREMIUM_ALL_PURPOSE_COMPUTE_PHOTON",   "AZURE", ts(date(2024, 1, 1)), None, 0.65, "USD"),
    ("PREMIUM_JOBS_COMPUTE_PHOTON",          "AZURE", ts(date(2024, 1, 1)), None, 0.35, "USD"),
    ("MODEL_SERVING",                        "AZURE", ts(date(2024, 1, 1)), None, 0.07, "USD"),
    ("PREMIUM_SQL_COMPUTE",                  "AZURE", ts(date(2024, 1, 1)), None, 0.22, "USD"),
    ("PREMIUM_ALL_PURPOSE_SERVERLESS",       "AZURE", ts(date(2024, 1, 1)), None, 0.70, "USD"),
    ("PREMIUM_JOBS_SERVERLESS",              "AZURE", ts(date(2024, 1, 1)), None, 0.45, "USD"),
]

list_prices_rows = [
    {"sku_name": r[0], "cloud": r[1], "price_start_time": r[2], "price_end_time": r[3],
     "default_unit_price": r[4], "currency_code": r[5]}
    for r in list_prices_data
]

spark.createDataFrame(list_prices_rows, schema=list_prices_schema) \
    .write.format("delta").mode("overwrite") \
    .saveAsTable(f"{CATALOG}.{SCHEMA}.list_prices")
print(f"list_prices: {len(list_prices_rows)} rows")

# COMMAND ----------
# MAGIC %md ## 2. compute_clusters

# COMMAND ----------

clusters_schema = StructType([
    StructField("cluster_id",              StringType()),
    StructField("cluster_name",            StringType()),
    StructField("cluster_source",          StringType()),  # API (interactive) or JOB
    StructField("owned_by",                StringType()),
    StructField("policy_id",               StringType()),
    StructField("policy_name",             StringType()),
    StructField("tags",                    MapType(StringType(), StringType())),
    StructField("create_time",             TimestampType()),
    StructField("delete_time",             TimestampType()),
    StructField("autotermination_minutes", IntegerType()),
    StructField("spark_version",           StringType()),
    StructField("driver_node_type",        StringType()),
    StructField("worker_node_type",        StringType()),
    StructField("num_workers",             IntegerType()),
])

clusters_data = []

def make_cluster(cid, name, source, owner, persona, ctype, env, team, product,
                 workload, create_days_ago, delete_days_ago=None,
                 auto_term=None, dbr="15.4.x-scala2.12",
                 driver="E8ds_v4", worker="E8ds_v4", num_workers=0,
                 policy_override=None):
    pol_key = (persona, ctype, env)
    pol_id  = policy_override or f"pol-{POLICIES.get(pol_key, 'UNKNOWN').lower().replace('-', '')}"
    pol_nm  = POLICIES.get(pol_key, "UNKNOWN")
    if auto_term is None:
        auto_term = 60 if env == "dev" else 30 if env == "lab" else None
    return {
        "cluster_id":              cid,
        "cluster_name":            name,
        "cluster_source":          source,
        "owned_by":                owner,
        "policy_id":               pol_id,
        "policy_name":             pol_nm,
        "tags":                    {"env": env, "team": team, "product": product,
                                    "workload": workload, "persona": persona, "owner": f"{team}-team"},
        "create_time":             ts(TODAY - timedelta(days=create_days_ago)),
        "delete_time":             ts(TODAY - timedelta(days=delete_days_ago)) if delete_days_ago else None,
        "autotermination_minutes": auto_term,
        "spark_version":           dbr,
        "driver_node_type":        driver,
        "worker_node_type":        worker,
        "num_workers":             num_workers,
    }

# ---- DS Interactive clusters (per team, DEV + LAB) ----
for t in TEAMS[:4]:  # ace, risk_assist, charm, fraud
    clusters_data.append(make_cluster(
        cid=cluster_id(f"{t['team']}-ds-dev"), name=f"cl-dev-{t['team']}-exp-ds",
        source="API", owner=t["ds"], persona="ds", ctype="interactive", env="dev",
        team=t["team"], product=t["product"], workload="exp",
        create_days_ago=random.randint(20, 60), driver="E8ds_v4", worker="E8ds_v4", num_workers=0
    ))
    clusters_data.append(make_cluster(
        cid=cluster_id(f"{t['team']}-ds-lab"), name=f"cl-lab-{t['team']}-trn-ds",
        source="API", owner=t["ds"], persona="ds", ctype="interactive", env="lab",
        team=t["team"], product=t["product"], workload="trn",
        create_days_ago=random.randint(30, 80), driver="E8ds_v4", worker="E8ds_v4", num_workers=0
    ))

# ---- MLE Job clusters (training, LAB + PROD) ----
for t in TEAMS[:4]:
    clusters_data.append(make_cluster(
        cid=cluster_id(f"{t['team']}-mle-lab-trn"), name=f"cl-lab-{t['team']}-trn-mle",
        source="JOB", owner=t["mle"], persona="mle", ctype="job", env="lab",
        team=t["team"], product=t["product"], workload="trn",
        create_days_ago=random.randint(5, 30), delete_days_ago=random.randint(1, 4),
        auto_term=None, driver="E16ds_v4", worker="E16ds_v4", num_workers=4
    ))
    clusters_data.append(make_cluster(
        cid=cluster_id(f"{t['team']}-mle-prod-inf"), name=f"cl-prod-{t['team']}-inf-sp",
        source="JOB", owner=SPS[t["team"]], persona="mle", ctype="job", env="prod",
        team=t["team"], product=t["product"], workload="inf",
        create_days_ago=random.randint(1, 5), delete_days_ago=random.randint(0, 1),
        auto_term=None, driver="DS4_v2", worker="DS4_v2", num_workers=4
    ))

# ---- MLE Interactive (LAB) for MLE engineers ----
for t in TEAMS[:3]:
    clusters_data.append(make_cluster(
        cid=cluster_id(f"{t['team']}-mle-interactive-lab"), name=f"cl-lab-{t['team']}-exp-mle",
        source="API", owner=t["mle"], persona="mle", ctype="interactive", env="lab",
        team=t["team"], product=t["product"], workload="exp",
        create_days_ago=random.randint(10, 40), driver="E16ds_v4", worker="E16ds_v4", num_workers=0
    ))

# ---- CHARM simulation cluster (special: E48ds_v5) ----
clusters_data.append(make_cluster(
    cid=cluster_id("charm-mle-lab-sim"), name="cl-lab-charm-sim-mle",
    source="JOB", owner=TEAMS[2]["mle"], persona="mle", ctype="job", env="lab",
    team="charm", product="charm", workload="sim",
    create_days_ago=3, delete_days_ago=2,
    auto_term=None, driver="E48ds_v5", worker="E48ds_v5", num_workers=2
))

# ---- MLA Job clusters ----
clusters_data.append(make_cluster(
    cid=cluster_id("mlai-mla-lab-etl"), name="cl-lab-mlai-etl-mla",
    source="JOB", owner=TEAMS[4]["mle"], persona="mla", ctype="job", env="lab",
    team="mlai", product="mlai_platform", workload="etl",
    create_days_ago=15, delete_days_ago=14,
    auto_term=None, driver="F8s_v2", worker="F8s_v2", num_workers=2
))

# ---- DELIBERATE VIOLATIONS ----

# Violation 1: Human-owned interactive cluster in PROD (CRITICAL)
clusters_data.append({
    "cluster_id":              cluster_id("violation-human-prod"),
    "cluster_name":            "cl-prod-risk-assist-adhoc-mauricio",
    "cluster_source":          "API",
    "owned_by":                "mauricio_diel_cancela@cooperators.ca",
    "policy_id":               None,
    "policy_name":             None,
    "tags":                    {"env": "prod", "team": "risk_assist", "product": "risk_assist",
                                "workload": "exp", "persona": "ds", "owner": "risk-assist-team"},
    "create_time":             ts(TODAY - timedelta(days=3)),
    "delete_time":             None,
    "autotermination_minutes": None,
    "spark_version":           "15.4.x-scala2.12",
    "driver_node_type":        "E16ds_v4",
    "worker_node_type":        "E16ds_v4",
    "num_workers":             0,
})

# Violation 2: DEV cluster with auto-termination > 60 min
clusters_data.append(make_cluster(
    cid=cluster_id("ace-ds-dev-autoterm-violation"), name="cl-dev-ace-exp-ds-long",
    source="API", owner=TEAMS[0]["ds"], persona="ds", ctype="interactive", env="dev",
    team="ace", product="ace_clv", workload="exp",
    create_days_ago=12, auto_term=120,  # VIOLATION: > 60 min DEV limit
    driver="E8ds_v4", worker="E8ds_v4", num_workers=0
))

# Violation 3: LAB cluster with auto-termination > 30 min
clusters_data.append(make_cluster(
    cid=cluster_id("fraud-ds-lab-autoterm-violation"), name="cl-lab-fraud-exp-ds-long",
    source="API", owner=TEAMS[3]["ds"], persona="ds", ctype="interactive", env="lab",
    team="fraud", product="fraud_detection", workload="exp",
    create_days_ago=8, auto_term=60,  # VIOLATION: > 30 min LAB limit
    driver="E8ds_v4", worker="E8ds_v4", num_workers=0
))

# Violation 4: older DBR version
clusters_data.append(make_cluster(
    cid=cluster_id("charm-old-dbr"), name="cl-lab-charm-exp-ds-legacy",
    source="API", owner=TEAMS[2]["ds"], persona="ds", ctype="interactive", env="lab",
    team="charm", product="charm", workload="exp",
    create_days_ago=45, dbr="13.3.x-scala2.12",  # old runtime
    driver="E8ds_v4", worker="E8ds_v4", num_workers=0
))

spark.createDataFrame(clusters_data, schema=clusters_schema) \
    .write.format("delta").mode("overwrite") \
    .saveAsTable(f"{CATALOG}.{SCHEMA}.compute_clusters")
print(f"compute_clusters: {len(clusters_data)} rows")

# COMMAND ----------
# MAGIC %md ## 3. billing_usage (90 days)

# COMMAND ----------

billing_schema = StructType([
    StructField("record_id",             StringType()),
    StructField("usage_date",            DateType()),
    StructField("sku_name",              StringType()),
    StructField("cloud",                 StringType()),
    StructField("usage_quantity",        DoubleType()),
    StructField("usage_unit",            StringType()),
    StructField("billing_origin_product",StringType()),
    StructField("custom_tags",           MapType(StringType(), StringType())),
    StructField("usage_metadata",        StructType([
        StructField("cluster_id",   StringType()),
        StructField("job_id",       StringType()),
        StructField("job_run_id",   StringType()),
        StructField("endpoint_name",StringType()),
    ])),
])

billing_rows = []

# ---- Interactive cluster usage (daily, 90 days) ----
interactive_clusters = [
    # (team, product, env, workload, sku, dbu_per_day_range, owner, cluster_seed)
    ("ace",         "ace_clv",       "dev", "exp", "PREMIUM_ALL_PURPOSE_COMPUTE",  (4, 10),  TEAMS[0]["ds"],  "ace-ds-dev"),
    ("ace",         "ace_clv",       "lab", "trn", "PREMIUM_ALL_PURPOSE_COMPUTE",  (8, 20),  TEAMS[0]["ds"],  "ace-ds-lab"),
    ("ace",         "ace_clv",       "lab", "exp", "PREMIUM_ALL_PURPOSE_COMPUTE",  (10, 25), TEAMS[0]["mle"], "ace-mle-interactive-lab"),
    ("risk_assist", "risk_assist",   "dev", "exp", "PREMIUM_ALL_PURPOSE_COMPUTE",  (4, 10),  TEAMS[1]["ds"],  "risk_assist-ds-dev"),
    ("risk_assist", "risk_assist",   "lab", "trn", "PREMIUM_ALL_PURPOSE_COMPUTE",  (8, 20),  TEAMS[1]["ds"],  "risk_assist-ds-lab"),
    ("risk_assist", "risk_assist",   "lab", "exp", "PREMIUM_ALL_PURPOSE_COMPUTE",  (10, 25), TEAMS[1]["mle"], "risk_assist-mle-interactive-lab"),
    ("charm",       "charm",         "dev", "exp", "PREMIUM_ALL_PURPOSE_COMPUTE",  (3, 8),   TEAMS[2]["ds"],  "charm-ds-dev"),
    ("charm",       "charm",         "lab", "trn", "PREMIUM_ALL_PURPOSE_COMPUTE",  (6, 15),  TEAMS[2]["ds"],  "charm-ds-lab"),
    ("fraud",       "fraud_detection","dev", "exp", "PREMIUM_ALL_PURPOSE_COMPUTE", (4, 10),  TEAMS[3]["ds"],  "fraud-ds-dev"),
    ("fraud",       "fraud_detection","lab", "trn", "PREMIUM_ALL_PURPOSE_COMPUTE", (8, 18),  TEAMS[3]["ds"],  "fraud-ds-lab"),
    ("mlai",        "mlai_platform", "lab", "etl", "PREMIUM_ALL_PURPOSE_COMPUTE",  (5, 12),  TEAMS[4]["mle"], "mlai-ds-lab"),
]

for team, product, env, workload, sku, dbu_range, owner, cseed in interactive_clusters:
    cid = cluster_id(cseed)
    persona = "mle" if "mle" in owner else "ds"
    for day_offset in range(90):
        d = TODAY - timedelta(days=day_offset)
        # Skip weekends for interactive usage (more realistic)
        if d.weekday() >= 5 and random.random() < 0.7:
            continue
        # CHARM lab: spike DBUs on Tuesdays (weekly simulation prep)
        if team == "charm" and env == "lab" and d.weekday() == 1:
            dbus = random.uniform(40, 60)
        else:
            dbus = round(random.uniform(*dbu_range), 2)
        billing_rows.append({
            "record_id":              str(uuid.uuid4()),
            "usage_date":             d,
            "sku_name":               sku,
            "cloud":                  "AZURE",
            "usage_quantity":         dbus,
            "usage_unit":             "DBU",
            "billing_origin_product": "ALL_PURPOSE",
            "custom_tags":            {"team": team, "env": env, "workload": workload,
                                       "product": product, "owner": f"{team}-team", "persona": persona},
            "usage_metadata":         {"cluster_id": cid, "job_id": None, "job_run_id": None, "endpoint_name": None},
        })

# ---- Job cluster usage (training runs, 2-3x per week per team) ----
training_jobs = [
    # (team, product, env, workload, sku, dbu_per_run_range, duration_hrs, cluster_seed, job_prefix)
    ("ace",         "ace_clv",        "lab",  "trn", "PREMIUM_JOBS_COMPUTE", (25, 55), (1.5, 3.0), "ace-mle-lab-trn",        "job-ace-train"),
    ("risk_assist", "risk_assist",    "lab",  "trn", "PREMIUM_JOBS_COMPUTE", (30, 60), (2.0, 4.0), "risk_assist-mle-lab-trn", "job-ra-train"),
    ("fraud",       "fraud_detection","lab",  "trn", "PREMIUM_JOBS_COMPUTE", (20, 45), (1.0, 2.5), "fraud-mle-lab-trn",       "job-fraud-train"),
    ("charm",       "charm",          "lab",  "sim", "PREMIUM_JOBS_COMPUTE", (80, 140),(3.0, 5.0), "charm-mle-lab-sim",       "job-charm-sim"),
    ("mlai",        "mlai_platform",  "lab",  "etl", "PREMIUM_JOBS_COMPUTE", (10, 25), (0.5, 1.5), "mlai-mla-lab-etl",        "job-mlai-etl"),
]

for team, product, env, workload, sku, dbu_range, _, cseed, jprefix in training_jobs:
    cid = cluster_id(cseed)
    for day_offset in range(90):
        d = TODAY - timedelta(days=day_offset)
        if d.weekday() >= 5:  # no weekend job runs for training
            continue
        freq = 0.4 if team == "charm" else 0.55  # charm sims: weekly
        if random.random() > freq:
            continue
        jid = f"{jprefix}-{random.randint(10000,99999)}"
        rid = f"run-{random.randint(100000,999999)}"
        dbus = round(random.uniform(*dbu_range), 2)
        billing_rows.append({
            "record_id":              str(uuid.uuid4()),
            "usage_date":             d,
            "sku_name":               sku,
            "cloud":                  "AZURE",
            "usage_quantity":         dbus,
            "usage_unit":             "DBU",
            "billing_origin_product": "JOBS",
            "custom_tags":            {"team": team, "env": env, "workload": workload,
                                       "product": product, "owner": f"{team}-team", "persona": "mle"},
            "usage_metadata":         {"cluster_id": cid, "job_id": jid, "job_run_id": rid, "endpoint_name": None},
        })

# ---- PROD batch inference (daily, short ephemeral runs) ----
prod_jobs = [
    ("ace",         "ace_clv",        "prod", "inf", "PREMIUM_JOBS_COMPUTE", (8, 18),  "ace-mle-prod-inf",        "job-ace-inf",    SPS["ace"]),
    ("risk_assist", "risk_assist",    "prod", "inf", "PREMIUM_JOBS_COMPUTE", (10, 22), "risk_assist-mle-prod-inf","job-ra-inf",     SPS["risk_assist"]),
    ("fraud",       "fraud_detection","prod", "inf", "PREMIUM_JOBS_COMPUTE", (6, 14),  "fraud-mle-prod-inf",      "job-fraud-inf",  SPS["fraud"]),
]

for team, product, env, workload, sku, dbu_range, cseed, jprefix, sp in prod_jobs:
    cid = cluster_id(cseed)
    for day_offset in range(60):  # 60 days of PROD runs
        d = TODAY - timedelta(days=day_offset)
        jid = f"{jprefix}-{random.randint(10000,99999)}"
        rid = f"run-{random.randint(100000,999999)}"
        billing_rows.append({
            "record_id":              str(uuid.uuid4()),
            "usage_date":             d,
            "sku_name":               sku,
            "cloud":                  "AZURE",
            "usage_quantity":         round(random.uniform(*dbu_range), 2),
            "usage_unit":             "DBU",
            "billing_origin_product": "JOBS",
            "custom_tags":            {"team": team, "env": env, "workload": workload,
                                       "product": product, "owner": f"{team}-team", "persona": "mle"},
            "usage_metadata":         {"cluster_id": cid, "job_id": jid, "job_run_id": rid, "endpoint_name": None},
        })

# ---- Model serving usage ----
serving_endpoints = [
    ("risk-assist-rt-endpoint",  "risk_assist", "risk_assist",    "inf"),
    ("ace-clv-batch-endpoint",   "ace",         "ace_clv",        "inf"),
    ("charm-sim-endpoint",       "charm",       "charm",          "sim"),
]

for ep_name, team, product, workload in serving_endpoints:
    for day_offset in range(60):
        d = TODAY - timedelta(days=day_offset)
        billing_rows.append({
            "record_id":              str(uuid.uuid4()),
            "usage_date":             d,
            "sku_name":               "MODEL_SERVING",
            "cloud":                  "AZURE",
            "usage_quantity":         round(random.uniform(1.5, 8.0), 2),
            "usage_unit":             "DBU",
            "billing_origin_product": "MODEL_SERVING",
            "custom_tags":            {"team": team, "env": "prod", "workload": workload,
                                       "product": product, "owner": f"{team}-team", "persona": "mle"},
            "usage_metadata":         {"cluster_id": None, "job_id": None, "job_run_id": None, "endpoint_name": ep_name},
        })

# ---- Budget violation: force ACE lab MLE cluster to >500 DBU in current month ----
# Add extra records for current month to push ACE lab MLE over the 500 DBU monthly cap
ace_mle_lab_cid = cluster_id("ace-mle-interactive-lab")
for day_offset in range(0, 23):  # current month so far
    d = TODAY - timedelta(days=day_offset)
    if d.month != TODAY.month:
        break
    billing_rows.append({
        "record_id":              str(uuid.uuid4()),
        "usage_date":             d,
        "sku_name":               "PREMIUM_ALL_PURPOSE_COMPUTE",
        "cloud":                  "AZURE",
        "usage_quantity":         25.0,  # extra top-up → ~575 DBU this month
        "usage_unit":             "DBU",
        "billing_origin_product": "ALL_PURPOSE",
        "custom_tags":            {"team": "ace", "env": "lab", "workload": "trn",
                                   "product": "ace_clv", "owner": "ace-team", "persona": "mle"},
        "usage_metadata":         {"cluster_id": ace_mle_lab_cid, "job_id": None, "job_run_id": None, "endpoint_name": None},
    })

# CHARM lab cluster near-limit (450-490 DBU/month) — weekly simulation spikes
charm_lab_cid = cluster_id("charm-ds-lab")
for day_offset in range(0, 28):
    d = TODAY - timedelta(days=day_offset)
    if d.month != TODAY.month:
        break
    if d.weekday() == 1:  # Tuesday simulation spike
        billing_rows.append({
            "record_id":              str(uuid.uuid4()),
            "usage_date":             d,
            "sku_name":               "PREMIUM_ALL_PURPOSE_COMPUTE",
            "cloud":                  "AZURE",
            "usage_quantity":         120.0,
            "usage_unit":             "DBU",
            "billing_origin_product": "ALL_PURPOSE",
            "custom_tags":            {"team": "charm", "env": "lab", "workload": "sim",
                                       "product": "charm", "owner": "charm-team", "persona": "ds"},
            "usage_metadata":         {"cluster_id": charm_lab_cid, "job_id": None, "job_run_id": None, "endpoint_name": None},
        })

spark.createDataFrame(billing_rows, schema=billing_schema) \
    .write.format("delta").mode("overwrite") \
    .saveAsTable(f"{CATALOG}.{SCHEMA}.billing_usage")
print(f"billing_usage: {len(billing_rows)} rows")

# COMMAND ----------
# MAGIC %md ## 4. job_run_timeline (30 days)

# COMMAND ----------

job_schema = StructType([
    StructField("job_id",           StringType()),
    StructField("run_id",           StringType()),
    StructField("result_state",     StringType()),
    StructField("state_message",    StringType()),
    StructField("period_start_time",TimestampType()),
    StructField("period_end_time",  TimestampType()),
    StructField("run_as",           StringType()),
    StructField("compute_id",       StringType()),
    StructField("team",             StringType()),
    StructField("env",              StringType()),
    StructField("product",          StringType()),
    StructField("workload",         StringType()),
])

job_runs = []

job_configs = [
    # (team, product, env, workload, owner, dur_min_range, fail_rate, cluster_seed)
    ("ace",         "ace_clv",        "lab",  "trn", TEAMS[0]["mle"],   (90, 180),  0.05, "ace-mle-lab-trn"),
    ("ace",         "ace_clv",        "prod", "inf", SPS["ace"],        (15, 30),   0.02, "ace-mle-prod-inf"),
    ("risk_assist", "risk_assist",    "lab",  "trn", TEAMS[1]["mle"],   (120, 240), 0.05, "risk_assist-mle-lab-trn"),
    ("risk_assist", "risk_assist",    "prod", "inf", SPS["risk_assist"],(20, 40),   0.02, "risk_assist-mle-prod-inf"),
    ("charm",       "charm",          "lab",  "sim", TEAMS[2]["mle"],   (180, 300), 0.08, "charm-mle-lab-sim"),
    ("fraud",       "fraud_detection","lab",  "trn", TEAMS[3]["mle"],   (60, 120),  0.06, "fraud-mle-lab-trn"),
    ("fraud",       "fraud_detection","prod", "inf", SPS["fraud"],      (10, 25),   0.02, "fraud-mle-prod-inf"),
    ("mlai",        "mlai_platform",  "lab",  "etl", TEAMS[4]["mle"],   (30, 60),   0.03, "mlai-mla-lab-etl"),
]

for cfg in job_configs:
    team, product, env, workload, owner, dur_range, fail_rate, cseed = cfg

    cid = cluster_id(cseed)
    jprefix = f"job-{team}-{workload}"

    for day_offset in range(30):
        d = TODAY - timedelta(days=day_offset)
        runs_today = 1 if env == "prod" else (random.randint(0, 1) if random.random() < 0.6 else 0)
        for _ in range(runs_today):
            start_hr = random.randint(1, 20)
            dur_min  = random.randint(*dur_range) if isinstance(dur_range, tuple) else random.randint(30, 120)
            start_ts = datetime.datetime(d.year, d.month, d.day, start_hr, random.randint(0, 59))
            end_ts   = start_ts + timedelta(minutes=dur_min)
            state    = "FAILED" if random.random() < (fail_rate if isinstance(fail_rate, float) else 0.05) else "SUCCEEDED"
            msg      = "Exceeded maximum execution time" if state == "TIMED_OUT" else ("OOM: Java heap space" if state == "FAILED" else None)
            job_runs.append({
                "job_id":            f"{jprefix}-{random.randint(10000,99999)}",
                "run_id":            f"run-{random.randint(100000,999999)}",
                "result_state":      state,
                "state_message":     msg,
                "period_start_time": start_ts,
                "period_end_time":   end_ts,
                "run_as":            owner,
                "compute_id":        cid,
                "team":              team,
                "env":               env,
                "product":           product,
                "workload":          workload,
            })

# ---- DELIBERATE PROD FAILURES (last 7 days, critical alert) ----
def prod_failure(team, product, jprefix, owner, cid, days_ago, state, msg):
    d = TODAY - timedelta(days=days_ago)
    return {
        "job_id":            f"{jprefix}-CRIT-{random.randint(10000,99999)}",
        "run_id":            f"run-FAIL-{random.randint(100000,999999)}",
        "result_state":      state,
        "state_message":     msg,
        "period_start_time": datetime.datetime(d.year, d.month, d.day, 3, 15),
        "period_end_time":   datetime.datetime(d.year, d.month, d.day, 3, 45),
        "run_as":            owner,
        "compute_id":        cid,
        "team":              team,
        "env":               "prod",
        "product":           product,
        "workload":          "inf",
    }

job_runs.append(prod_failure("ace",         "ace_clv",     "job-ace-inf",  SPS["ace"],         cluster_id("ace-mle-prod-inf"),         days_ago=2, state="FAILED",    msg="RuntimeError: model artifact not found at dbfs:/models/ace_clv/v3.2"))
job_runs.append(prod_failure("risk_assist", "risk_assist", "job-ra-inf",   SPS["risk_assist"], cluster_id("risk_assist-mle-prod-inf"),  days_ago=5, state="TIMED_OUT", msg="Exceeded 30-minute execution limit"))

spark.createDataFrame(job_runs, schema=job_schema) \
    .write.format("delta").mode("overwrite") \
    .saveAsTable(f"{CATALOG}.{SCHEMA}.job_run_timeline")
print(f"job_run_timeline: {len(job_runs)} rows")

# COMMAND ----------
# MAGIC %md ## 5. served_entities

# COMMAND ----------

served_schema = StructType([
    StructField("name",          StringType()),
    StructField("entity_name",   StringType()),
    StructField("entity_version",StringType()),
    StructField("state",         StringType()),
    StructField("creator",       StringType()),
    StructField("config_update", TimestampType()),
    StructField("team",          StringType()),
    StructField("product",       StringType()),
])

served_data = [
    {"name": "risk-assist-rt-endpoint",  "entity_name": "cgic_gold_prod.data_ml_product_risk_assist.risk_score_model",      "entity_version": "7",  "state": "READY",    "creator": SPS["risk_assist"], "config_update": ts(TODAY - timedelta(days=14)), "team": "risk_assist", "product": "risk_assist"},
    {"name": "ace-clv-batch-endpoint",   "entity_name": "cgic_gold_prod.data_ml_product_ace_clv.clv_regressor",             "entity_version": "12", "state": "READY",    "creator": SPS["ace"],         "config_update": ts(TODAY - timedelta(days=7)),  "team": "ace",         "product": "ace_clv"},
    {"name": "charm-sim-endpoint",       "entity_name": "cgic_gold_lab.data_ml_product_charm.simulation_scorer",            "entity_version": "3",  "state": "READY",    "creator": SPS["charm"],       "config_update": ts(TODAY - timedelta(days=21)), "team": "charm",       "product": "charm"},
    {"name": "fraud-rt-endpoint",        "entity_name": "cgic_gold_prod.data_ml_product_fraud.fraud_classifier",            "entity_version": "5",  "state": "UPDATING", "creator": SPS["fraud"],       "config_update": ts(TODAY - timedelta(days=1)),  "team": "fraud",       "product": "fraud_detection"},
    {"name": "ace-clv-challenger",       "entity_name": "cgic_gold_lab.data_ml_product_ace_clv.clv_regressor_v2",           "entity_version": "2",  "state": "READY",    "creator": TEAMS[0]["mle"],    "config_update": ts(TODAY - timedelta(days=3)),  "team": "ace",         "product": "ace_clv"},
    {"name": "risk-assist-challenger",   "entity_name": "cgic_gold_lab.data_ml_product_risk_assist.risk_score_model_v2",    "entity_version": "1",  "state": "READY",    "creator": TEAMS[1]["mle"],    "config_update": ts(TODAY - timedelta(days=5)),  "team": "risk_assist", "product": "risk_assist"},
]

spark.createDataFrame(served_data, schema=served_schema) \
    .write.format("delta").mode("overwrite") \
    .saveAsTable(f"{CATALOG}.{SCHEMA}.served_entities")
print(f"served_entities: {len(served_data)} rows")

# COMMAND ----------
# MAGIC %md ## 6. audit_log (14 days)

# COMMAND ----------

audit_schema = StructType([
    StructField("event_time",    TimestampType()),
    StructField("event_date",    DateType()),
    StructField("action_name",   StringType()),
    StructField("service_name",  StringType()),
    StructField("source_ip",     StringType()),
    StructField("request_id",    StringType()),
    StructField("audit_level",   StringType()),
    StructField("user_email",    StringType()),
    StructField("is_service_principal", BooleanType()),
    StructField("status_code",   StringType()),
    StructField("object_path",   StringType()),
    StructField("policy_id",     StringType()),
    StructField("policy_name",   StringType()),
])

audit_rows = []

def audit_event(d, hour, action, service, user, is_sp, obj_path=None, status="200",
                policy_id=None, policy_name=None):
    return {
        "event_time":           datetime.datetime(d.year, d.month, d.day, hour, random.randint(0, 59)),
        "event_date":           d,
        "action_name":          action,
        "service_name":         service,
        "source_ip":            f"10.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}",
        "request_id":           str(uuid.uuid4()),
        "audit_level":          "WORKSPACE",
        "user_email":           user,
        "is_service_principal": is_sp,
        "status_code":          status,
        "object_path":          obj_path,
        "policy_id":            policy_id,
        "policy_name":          policy_name,
    }

# Normal service-principal activity (PROD writes via SPs — legitimate)
sp_write_actions = ["createTable", "updateTable", "alterTable"]
for day_offset in range(14):
    d = TODAY - timedelta(days=day_offset)
    for team, sp in SPS.items():
        for _ in range(random.randint(3, 8)):
            audit_rows.append(audit_event(
                d, random.randint(0, 23), random.choice(sp_write_actions),
                "unityCatalog", sp, True,
                obj_path=f"cgic_gold_prod.data_ml_product_{team}.feature_table"
            ))

# Normal read activity (DS/MLE)
for day_offset in range(14):
    d = TODAY - timedelta(days=day_offset)
    for t in TEAMS:
        for _ in range(random.randint(5, 15)):
            audit_rows.append(audit_event(
                d, random.randint(8, 20), "getTable",
                "unityCatalog", t["ds"], False,
                obj_path=f"cgic_gold_lab.{t['team']}_fs.features"
            ))

# Cluster policy changes (MLA activity — 3 events in last 30 days)
for i, (pol_name, days_ago) in enumerate([
    ("DS-Interactive-Lab", 12),
    ("MLE-JobCluster-Prod", 8),
    ("DS-Interactive-Dev",  3),
]):
    d = TODAY - timedelta(days=days_ago)
    audit_rows.append(audit_event(
        d, 14, "editClusterPolicy", "clusters",
        "irtiza.kaleem@cooperators.ca", False,
        policy_id=f"pol-{pol_name.lower().replace('-', '')}",
        policy_name=pol_name
    ))

# DELIBERATE VIOLATION 1: Human write to cgic_gold_prod (1 event, 4 days ago)
d = TODAY - timedelta(days=4)
audit_rows.append(audit_event(
    d, 16, "createTable", "unityCatalog",
    "mauricio_diel_cancela@cooperators.ca", False,
    obj_path="cgic_gold_prod.data_ml_product_risk_assist.temp_debug_table",
    status="200"
))

# DELIBERATE VIOLATION 2: High-frequency PROD access (anomaly, 2 days ago)
d = TODAY - timedelta(days=2)
for _ in range(75):  # >50 actions = MEDIUM anomaly
    audit_rows.append(audit_event(
        d, random.randint(9, 17), "getTable", "unityCatalog",
        "ds.fraud@cooperators.ca", False,
        obj_path="cgic_gold_prod.enterprise_fs.shared_features"
    ))

spark.createDataFrame(audit_rows, schema=audit_schema) \
    .write.format("delta").mode("overwrite") \
    .saveAsTable(f"{CATALOG}.{SCHEMA}.audit_log")
print(f"audit_log: {len(audit_rows)} rows")

# COMMAND ----------
# MAGIC %md ## Validation

# COMMAND ----------

for tbl in ["list_prices", "compute_clusters", "billing_usage", "job_run_timeline", "served_entities", "audit_log"]:
    cnt = spark.sql(f"SELECT COUNT(*) AS n FROM {CATALOG}.{SCHEMA}.{tbl}").collect()[0]["n"]
    print(f"{tbl:<25} {cnt:>5} rows")

# COMMAND ----------
# MAGIC %md
# MAGIC ## ✅ Done
# MAGIC
# MAGIC All synthetic tables created in `serverless_nv91sa_catalog.ml_monitoring`.
# MAGIC
# MAGIC **Deliberate violations baked in (visible on dashboard):**
# MAGIC - 🔴 1 human-owned interactive cluster in PROD (`mauricio_diel_cancela@cooperators.ca`)
# MAGIC - 🔴 1 human write to `cgic_gold_prod` (4 days ago)
# MAGIC - 🟡 2 auto-termination policy violations (DEV 120min, LAB 60min)
# MAGIC - 🟡 2 PROD job failures in last 7 days (ACE inference, Risk Assist timeout)
# MAGIC - 🟡 1 ACE lab MLE cluster over 500 DBU monthly cap
# MAGIC - 🟡 1 CHARM lab cluster near 500 DBU monthly cap
# MAGIC - 🟡 1 cluster on legacy DBR 13.3.x
# MAGIC - 🟡 1 high-frequency PROD access anomaly (fraud DS, 75 actions)
# MAGIC
# MAGIC **Next:** Run `02_deploy_dashboard.py` to create the Lakeview dashboard.
