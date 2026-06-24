# Databricks notebook source
# MAGIC %md
# MAGIC # ML Platform Cost & Operations Observability — Deploy Dashboard
# MAGIC **Co-operators | ML Enablement | FEVM Demo**
# MAGIC
# MAGIC Deploys a 6-page Lakeview AI/BI dashboard backed by `serverless_nv91sa_catalog.ml_monitoring`.
# MAGIC
# MAGIC **Prerequisites:** `01_generate_synthetic_data.py` must have run successfully first.
# MAGIC
# MAGIC **How to run:**
# MAGIC 1. Set `WAREHOUSE_ID` below to your SQL Warehouse ID (from the compute tab)
# MAGIC 2. Set `INSTALL_PATH` to your preferred workspace folder
# MAGIC 3. Run All

# COMMAND ----------

# ── CONFIGURATION ──────────────────────────────────────────────────────────
WAREHOUSE_ID  = "fc56ed6708dfb7c1"  # test_arc_1 — fevm-serverless-nv91sa
INSTALL_PATH  = "/Workspace/Shared/cooperators-ml-monitoring"
DASHBOARD_NAME = "ML Platform Cost & Operations Observability"
CATALOG        = "serverless_nv91sa_catalog"
SCHEMA         = "ml_monitoring"
# ───────────────────────────────────────────────────────────────────────────

assert WAREHOUSE_ID, "Set WAREHOUSE_ID before running (SQL > Compute > your warehouse ID)"

# COMMAND ----------
# MAGIC %md ## Dataset SQL Queries

# COMMAND ----------

C = f"{CATALOG}.{SCHEMA}"

DATASETS = [
    # ─────────────────────────────────────────────
    # PAGE 1 — Executive Summary
    # ─────────────────────────────────────────────
    {
        "name": "exec_summary_kpis",
        "displayName": "Executive KPIs",
        "queryLines": [f"""
WITH spend_30d AS (
  SELECT ROUND(SUM(usage_quantity), 0) AS total_dbus_30d
  FROM {C}.billing_usage
  WHERE usage_date >= CURRENT_DATE - INTERVAL 30 DAYS
),
job_stats AS (
  SELECT ROUND(SUM(CASE WHEN result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS success_rate_pct
  FROM {C}.job_run_timeline
  WHERE period_start_time >= CURRENT_TIMESTAMP - INTERVAL 30 DAYS
),
endpoint_stats AS (
  SELECT COUNT(DISTINCT name) AS active_endpoints
  FROM {C}.served_entities
  WHERE state = 'READY'
),
compliance_stats AS (
  SELECT ROUND(SUM(CASE WHEN policy_id IS NOT NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS compliance_pct
  FROM {C}.compute_clusters
  WHERE CAST(create_time AS DATE) >= CURRENT_DATE - INTERVAL 30 DAYS
),
prod_violations AS (
  SELECT COUNT(*) AS prod_violation_count
  FROM {C}.compute_clusters
  WHERE tags['env'] = 'prod'
    AND cluster_source != 'JOB'
    AND owned_by NOT LIKE '%svc%'
    AND owned_by NOT LIKE '%onmicrosoft%'
)
SELECT
  s.total_dbus_30d,
  j.success_rate_pct       AS job_success_rate_pct,
  e.active_endpoints,
  c.compliance_pct         AS governance_compliance_pct,
  p.prod_violation_count
FROM spend_30d s
CROSS JOIN job_stats j
CROSS JOIN endpoint_stats e
CROSS JOIN compliance_stats c
CROSS JOIN prod_violations p
"""],
    },

    # ─────────────────────────────────────────────
    # PAGE 2 — Cost Attribution
    # ─────────────────────────────────────────────
    {
        "name": "cost_by_team_env_workload",
        "displayName": "Cost by Team / Env / Workload",
        "queryLines": [f"""
SELECT
  u.usage_date,
  COALESCE(u.custom_tags['team'],    'untagged') AS team,
  COALESCE(u.custom_tags['env'],     'untagged') AS env,
  COALESCE(u.custom_tags['workload'],'untagged') AS workload,
  COALESCE(u.custom_tags['product'], 'untagged') AS product,
  u.sku_name,
  ROUND(SUM(u.usage_quantity), 2)                              AS total_dbus,
  ROUND(SUM(u.usage_quantity * lp.default_unit_price), 2)     AS estimated_usd_cost
FROM {C}.billing_usage u
LEFT JOIN {C}.list_prices lp
  ON u.sku_name = lp.sku_name AND u.cloud = lp.cloud
WHERE u.usage_date >= CURRENT_DATE - INTERVAL 90 DAYS
GROUP BY 1,2,3,4,5,6
ORDER BY usage_date DESC, estimated_usd_cost DESC
"""],
    },
    {
        "name": "budget_compliance_monthly",
        "displayName": "Monthly Budget Compliance (500 DBU cap)",
        "queryLines": [f"""
SELECT
  DATE_TRUNC('MONTH', u.usage_date)             AS month,
  u.usage_metadata.cluster_id                   AS cluster_id,
  COALESCE(u.custom_tags['team'],  'untagged')  AS team,
  COALESCE(u.custom_tags['env'],   'untagged')  AS env,
  COALESCE(u.custom_tags['owner'], 'untagged')  AS owner,
  ROUND(SUM(u.usage_quantity), 1)               AS monthly_dbus,
  500                                            AS dbu_cap,
  CASE
    WHEN SUM(u.usage_quantity) > 500 THEN 'OVER_BUDGET'
    WHEN SUM(u.usage_quantity) > 400 THEN 'NEAR_LIMIT'
    ELSE 'WITHIN_BUDGET'
  END                                            AS budget_status
FROM {C}.billing_usage u
WHERE u.usage_date >= CURRENT_DATE - INTERVAL 90 DAYS
  AND u.usage_metadata.cluster_id IS NOT NULL
GROUP BY 1,2,3,4,5
ORDER BY month DESC, monthly_dbus DESC
"""],
    },
    {
        "name": "top_consumers_30d",
        "displayName": "Top 10 Consumers (30d)",
        "queryLines": [f"""
SELECT
  COALESCE(u.custom_tags['owner'],   'untagged') AS owner,
  COALESCE(u.custom_tags['team'],    'untagged') AS team,
  COALESCE(u.custom_tags['product'], 'untagged') AS product,
  COALESCE(u.custom_tags['workload'],'untagged') AS workload,
  ROUND(SUM(u.usage_quantity), 1)                AS total_dbus,
  ROUND(SUM(u.usage_quantity * lp.default_unit_price), 2) AS estimated_usd_cost
FROM {C}.billing_usage u
LEFT JOIN {C}.list_prices lp
  ON u.sku_name = lp.sku_name AND u.cloud = lp.cloud
WHERE u.usage_date >= CURRENT_DATE - INTERVAL 30 DAYS
GROUP BY 1,2,3,4
ORDER BY total_dbus DESC
LIMIT 10
"""],
    },

    # ─────────────────────────────────────────────
    # PAGE 3 — Compute Governance
    # ─────────────────────────────────────────────
    {
        "name": "prod_cluster_violations",
        "displayName": "PROD Cluster Violations",
        "queryLines": [f"""
SELECT
  c.cluster_id,
  c.cluster_name,
  c.owned_by,
  COALESCE(c.tags['team'],    'untagged') AS team,
  COALESCE(c.tags['product'], 'untagged') AS product,
  CAST(c.create_time AS DATE)             AS created_date,
  c.cluster_source,
  'HUMAN_IN_PROD'                         AS violation_type
FROM {C}.compute_clusters c
WHERE c.tags['env'] = 'prod'
  AND c.cluster_source != 'JOB'
  AND c.owned_by NOT LIKE '%svc%'
  AND c.owned_by NOT LIKE '%onmicrosoft%'
ORDER BY created_date DESC
"""],
    },
    {
        "name": "cluster_policy_compliance",
        "displayName": "Cluster Policy Compliance",
        "queryLines": [f"""
SELECT
  c.cluster_id,
  c.cluster_name,
  c.cluster_source,
  c.policy_name,
  COALESCE(c.tags['env'],     'untagged') AS env,
  COALESCE(c.tags['team'],    'untagged') AS team,
  COALESCE(c.tags['workload'],'untagged') AS workload,
  c.owned_by,
  CAST(c.create_time AS DATE)             AS created_date,
  CASE
    WHEN c.policy_id IS NULL AND c.cluster_source = 'API' THEN 'NO_POLICY_INTERACTIVE'
    WHEN c.policy_id IS NULL AND c.cluster_source = 'JOB' THEN 'NO_POLICY_JOB'
    WHEN c.tags['env'] = 'prod' AND c.cluster_source != 'JOB' THEN 'PROD_AD_HOC_VIOLATION'
    ELSE 'COMPLIANT'
  END AS compliance_status
FROM {C}.compute_clusters c
WHERE CAST(c.create_time AS DATE) >= CURRENT_DATE - INTERVAL 30 DAYS
ORDER BY created_date DESC
"""],
    },
    {
        "name": "idle_clusters_audit",
        "displayName": "Auto-Termination Audit",
        "queryLines": [f"""
SELECT
  c.cluster_id,
  c.cluster_name,
  COALESCE(c.tags['env'],   'untagged') AS env,
  COALESCE(c.tags['team'],  'untagged') AS team,
  COALESCE(c.tags['owner'], 'untagged') AS owner,
  c.owned_by,
  c.autotermination_minutes,
  CASE
    WHEN c.tags['env'] = 'dev'  AND (c.autotermination_minutes IS NULL OR c.autotermination_minutes > 60)  THEN 'DEV_VIOLATION'
    WHEN c.tags['env'] = 'lab'  AND (c.autotermination_minutes IS NULL OR c.autotermination_minutes > 30)  THEN 'LAB_VIOLATION'
    WHEN c.tags['env'] = 'prod' AND c.delete_time IS NULL                                                  THEN 'PROD_PERSISTENT'
    ELSE 'COMPLIANT'
  END AS termination_status
FROM {C}.compute_clusters c
WHERE c.delete_time IS NULL
ORDER BY env, team
"""],
    },
    {
        "name": "dbr_version_audit",
        "displayName": "DBR Version Distribution",
        "queryLines": [f"""
SELECT
  COALESCE(c.tags['env'],  'untagged') AS env,
  COALESCE(c.tags['team'], 'untagged') AS team,
  c.spark_version                       AS dbr_version,
  COUNT(DISTINCT c.cluster_id)          AS cluster_count
FROM {C}.compute_clusters c
WHERE CAST(c.create_time AS DATE) >= CURRENT_DATE - INTERVAL 30 DAYS
GROUP BY 1,2,3
ORDER BY env, cluster_count DESC
"""],
    },

    # ─────────────────────────────────────────────
    # PAGE 4 — Job & Pipeline Operations
    # ─────────────────────────────────────────────
    {
        "name": "job_run_stats",
        "displayName": "Job Run Stats",
        "queryLines": [f"""
SELECT
  DATE_TRUNC('DAY', j.period_start_time) AS run_date,
  j.team,
  j.env,
  j.workload,
  j.result_state,
  COUNT(*)                                AS run_count,
  ROUND(AVG(
    (UNIX_TIMESTAMP(j.period_end_time) - UNIX_TIMESTAMP(j.period_start_time)) / 60.0
  ), 1)                                   AS avg_duration_minutes
FROM {C}.job_run_timeline j
WHERE j.period_start_time >= CURRENT_TIMESTAMP - INTERVAL 30 DAYS
GROUP BY 1,2,3,4,5
ORDER BY run_date DESC, team
"""],
    },
    {
        "name": "prod_job_failures",
        "displayName": "PROD Job Failures (7d)",
        "queryLines": [f"""
SELECT
  j.job_id,
  j.run_id,
  j.result_state,
  j.state_message,
  j.period_start_time AS started_at,
  ROUND(
    (UNIX_TIMESTAMP(j.period_end_time) - UNIX_TIMESTAMP(j.period_start_time)) / 60.0, 1
  )                   AS duration_minutes,
  j.team,
  j.product,
  j.run_as            AS owner
FROM {C}.job_run_timeline j
WHERE j.result_state IN ('FAILED','TIMED_OUT','CANCELED')
  AND j.env = 'prod'
  AND j.period_start_time >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS
ORDER BY started_at DESC
"""],
    },
    {
        "name": "job_duration_percentiles",
        "displayName": "Job Duration Percentiles",
        "queryLines": [f"""
SELECT
  DATE_TRUNC('WEEK', j.period_start_time) AS week,
  j.team,
  j.env,
  ROUND(PERCENTILE_APPROX(
    (UNIX_TIMESTAMP(j.period_end_time) - UNIX_TIMESTAMP(j.period_start_time)) / 60.0, 0.5
  ), 1) AS p50_minutes,
  ROUND(PERCENTILE_APPROX(
    (UNIX_TIMESTAMP(j.period_end_time) - UNIX_TIMESTAMP(j.period_start_time)) / 60.0, 0.9
  ), 1) AS p90_minutes,
  COUNT(*) AS total_runs
FROM {C}.job_run_timeline j
WHERE j.period_start_time >= CURRENT_TIMESTAMP - INTERVAL 90 DAYS
  AND j.result_state = 'SUCCEEDED'
GROUP BY 1,2,3
ORDER BY week DESC, team
"""],
    },

    # ─────────────────────────────────────────────
    # PAGE 5 — Model Serving
    # ─────────────────────────────────────────────
    {
        "name": "serving_endpoints_active",
        "displayName": "Active Serving Endpoints",
        "queryLines": [f"""
SELECT
  se.name           AS endpoint_name,
  se.entity_name    AS model_name,
  se.entity_version AS model_version,
  se.state,
  se.team,
  se.product,
  se.creator,
  ROUND(SUM(COALESCE(u.usage_quantity, 0)), 2)                               AS dbus_30d,
  ROUND(SUM(COALESCE(u.usage_quantity * lp.default_unit_price, 0)), 2)      AS est_cost_usd_30d
FROM {C}.served_entities se
LEFT JOIN {C}.billing_usage u
  ON u.usage_metadata.endpoint_name = se.name
  AND u.usage_date >= CURRENT_DATE - INTERVAL 30 DAYS
LEFT JOIN {C}.list_prices lp
  ON u.sku_name = lp.sku_name AND u.cloud = lp.cloud
GROUP BY 1,2,3,4,5,6,7
ORDER BY dbus_30d DESC
"""],
    },
    {
        "name": "serving_cost_trend",
        "displayName": "Serving Cost Trend (30d)",
        "queryLines": [f"""
SELECT
  u.usage_date,
  u.usage_metadata.endpoint_name           AS endpoint_name,
  ROUND(SUM(u.usage_quantity), 2)          AS daily_dbus,
  ROUND(SUM(u.usage_quantity * lp.default_unit_price), 2) AS daily_cost_usd
FROM {C}.billing_usage u
LEFT JOIN {C}.list_prices lp
  ON u.sku_name = lp.sku_name AND u.cloud = lp.cloud
WHERE u.usage_date >= CURRENT_DATE - INTERVAL 30 DAYS
  AND u.billing_origin_product = 'MODEL_SERVING'
  AND u.usage_metadata.endpoint_name IS NOT NULL
GROUP BY 1,2
ORDER BY usage_date DESC
"""],
    },

    # ─────────────────────────────────────────────
    # PAGE 6 — Security & Access
    # ─────────────────────────────────────────────
    {
        "name": "prod_write_by_humans",
        "displayName": "PROD Writes by Humans",
        "queryLines": [f"""
SELECT
  a.event_time,
  a.user_email,
  a.action_name,
  a.object_path,
  a.source_ip,
  a.status_code
FROM {C}.audit_log a
WHERE a.event_time >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS
  AND a.action_name IN (
    'createTable','updateTable','deleteTable','truncateTable',
    'alterTable','createSchema','deleteSchema',
    'updatePermissions','grantPermission','revokePermission'
  )
  AND a.object_path LIKE 'cgic_gold_prod%'
  AND a.is_service_principal = false
ORDER BY a.event_time DESC
"""],
    },
    {
        "name": "policy_change_events",
        "displayName": "Policy Change Events (30d)",
        "queryLines": [f"""
SELECT
  a.event_time,
  a.user_email  AS changed_by,
  a.action_name,
  a.policy_id,
  a.policy_name,
  a.status_code
FROM {C}.audit_log a
WHERE a.event_time >= CURRENT_TIMESTAMP - INTERVAL 30 DAYS
  AND a.action_name IN (
    'createClusterPolicy','editClusterPolicy',
    'deleteClusterPolicy','updateClusterPolicy'
  )
ORDER BY a.event_time DESC
"""],
    },
    {
        "name": "access_anomalies",
        "displayName": "Access Anomalies",
        "queryLines": [f"""
SELECT
  DATE_TRUNC('DAY', a.event_time) AS event_date,
  a.user_email,
  a.service_name,
  COUNT(*)                         AS action_count,
  CASE
    WHEN COUNT(*) > 200 THEN 'HIGH'
    WHEN COUNT(*) > 50  THEN 'MEDIUM'
    ELSE 'LOW'
  END                              AS anomaly_level
FROM {C}.audit_log a
WHERE a.event_time >= CURRENT_TIMESTAMP - INTERVAL 14 DAYS
  AND a.object_path LIKE 'cgic_gold_prod%'
GROUP BY 1,2,3
HAVING COUNT(*) > 50
ORDER BY event_date DESC, action_count DESC
"""],
    },
]

# COMMAND ----------
# MAGIC %md ## Dashboard Pages & Widgets

# COMMAND ----------

PAGES = [
    # ═══════════════════════════════════════════════
    # PAGE 1 — Executive Summary
    # ═══════════════════════════════════════════════
    {
        "name": "page_exec_summary",
        "displayName": "Executive Summary",
        "pageType": "PAGE_TYPE_CANVAS",
        "layout": [
            {
                "widget": {
                    "name": "kpi_total_dbus",
                    "queries": [{"name": "main_query", "query": {"datasetName": "exec_summary_kpis", "fields": [{"name": "total_dbus_30d", "expression": "`total_dbus_30d`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "total_dbus_30d", "displayName": "DBUs"}}, "frame": {"title": "Total DBU Spend (30d)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 0, "width": 2, "height": 3},
            },
            {
                "widget": {
                    "name": "kpi_job_success",
                    "queries": [{"name": "main_query", "query": {"datasetName": "exec_summary_kpis", "fields": [{"name": "job_success_rate_pct", "expression": "`job_success_rate_pct`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "job_success_rate_pct", "displayName": "% Success"}}, "frame": {"title": "Job Success Rate (30d)", "showTitle": True}},
                },
                "position": {"x": 2, "y": 0, "width": 1, "height": 3},
            },
            {
                "widget": {
                    "name": "kpi_endpoints",
                    "queries": [{"name": "main_query", "query": {"datasetName": "exec_summary_kpis", "fields": [{"name": "active_endpoints", "expression": "`active_endpoints`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "active_endpoints", "displayName": "Endpoints"}}, "frame": {"title": "Active Model Endpoints", "showTitle": True}},
                },
                "position": {"x": 3, "y": 0, "width": 1, "height": 3},
            },
            {
                "widget": {
                    "name": "kpi_compliance",
                    "queries": [{"name": "main_query", "query": {"datasetName": "exec_summary_kpis", "fields": [{"name": "governance_compliance_pct", "expression": "`governance_compliance_pct`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "governance_compliance_pct", "displayName": "% Compliant"}}, "frame": {"title": "Governance Compliance %", "showTitle": True}},
                },
                "position": {"x": 4, "y": 0, "width": 1, "height": 3},
            },
            {
                "widget": {
                    "name": "kpi_prod_violations",
                    "queries": [{"name": "main_query", "query": {"datasetName": "exec_summary_kpis", "fields": [{"name": "prod_violation_count", "expression": "`prod_violation_count`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "prod_violation_count", "displayName": "CRITICAL"}}, "frame": {"title": "PROD Cluster Violations", "showTitle": True}},
                },
                "position": {"x": 5, "y": 0, "width": 1, "height": 3},
            },
        ],
    },

    # ═══════════════════════════════════════════════
    # PAGE 2 — Cost Attribution
    # ═══════════════════════════════════════════════
    {
        "name": "page_cost",
        "displayName": "Cost Attribution (FinOps)",
        "pageType": "PAGE_TYPE_CANVAS",
        "layout": [
            # Filter: env
            {
                "widget": {
                    "name": "filter_env",
                    "queries": [],
                    "spec": {"version": 2, "widgetType": "filter-multi-select", "encodings": {"fields": [{"datasetName": "cost_by_team_env_workload", "fieldName": "env", "displayName": "Environment"}]}, "frame": {"showTitle": False}},
                },
                "position": {"x": 0, "y": 0, "width": 2, "height": 1},
            },
            # Filter: team
            {
                "widget": {
                    "name": "filter_team",
                    "queries": [],
                    "spec": {"version": 2, "widgetType": "filter-multi-select", "encodings": {"fields": [{"datasetName": "cost_by_team_env_workload", "fieldName": "team", "displayName": "Team"}]}, "frame": {"showTitle": False}},
                },
                "position": {"x": 2, "y": 0, "width": 2, "height": 1},
            },
            # Filter: workload
            {
                "widget": {
                    "name": "filter_workload",
                    "queries": [],
                    "spec": {"version": 2, "widgetType": "filter-multi-select", "encodings": {"fields": [{"datasetName": "cost_by_team_env_workload", "fieldName": "workload", "displayName": "Workload"}]}, "frame": {"showTitle": False}},
                },
                "position": {"x": 4, "y": 0, "width": 2, "height": 1},
            },
            # Stacked bar: cost by team × env
            {
                "widget": {
                    "name": "bar_cost_by_team",
                    "queries": [{"name": "main_query", "query": {"datasetName": "cost_by_team_env_workload", "fields": [{"name": "team", "expression": "`team`"}, {"name": "env", "expression": "`env`"}, {"name": "estimated_usd_cost", "expression": "SUM(`estimated_usd_cost`)"}], "disaggregated": False}}],
                    "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "team", "scale": {"type": "categorical"}}, "y": {"fieldName": "estimated_usd_cost", "displayName": "Est. USD Cost"}, "color": {"fieldName": "env", "scale": {"type": "categorical"}}}, "frame": {"title": "DBU Cost by Team & Environment (90d)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 1, "width": 3, "height": 5},
            },
            # Bar: cost by workload type
            {
                "widget": {
                    "name": "bar_cost_by_workload",
                    "queries": [{"name": "main_query", "query": {"datasetName": "cost_by_team_env_workload", "fields": [{"name": "workload", "expression": "`workload`"}, {"name": "estimated_usd_cost", "expression": "SUM(`estimated_usd_cost`)"}], "disaggregated": False}}],
                    "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "workload", "scale": {"type": "categorical"}}, "y": {"fieldName": "estimated_usd_cost", "displayName": "Est. USD Cost"}}, "frame": {"title": "Cost by Workload (trn/inf/exp/etl/sim)", "showTitle": True}},
                },
                "position": {"x": 3, "y": 1, "width": 3, "height": 5},
            },
            # Line: daily cost trend by team
            {
                "widget": {
                    "name": "line_cost_trend",
                    "queries": [{"name": "main_query", "query": {"datasetName": "cost_by_team_env_workload", "fields": [{"name": "usage_date", "expression": "`usage_date`"}, {"name": "team", "expression": "`team`"}, {"name": "estimated_usd_cost", "expression": "SUM(`estimated_usd_cost`)"}], "disaggregated": False}}],
                    "spec": {"version": 3, "widgetType": "line", "encodings": {"x": {"fieldName": "usage_date", "scale": {"type": "temporal"}}, "y": {"fieldName": "estimated_usd_cost", "displayName": "Daily Cost USD"}, "color": {"fieldName": "team", "scale": {"type": "categorical"}}}, "frame": {"title": "Daily Cost Trend by Team (90d)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 6, "width": 6, "height": 5},
            },
            # Table: monthly budget compliance
            {
                "widget": {
                    "name": "table_budget_compliance",
                    "queries": [{"name": "main_query", "query": {"datasetName": "budget_compliance_monthly", "fields": [{"name": "month", "expression": "`month`"}, {"name": "cluster_id", "expression": "`cluster_id`"}, {"name": "team", "expression": "`team`"}, {"name": "env", "expression": "`env`"}, {"name": "owner", "expression": "`owner`"}, {"name": "monthly_dbus", "expression": "`monthly_dbus`"}, {"name": "dbu_cap", "expression": "`dbu_cap`"}, {"name": "budget_status", "expression": "`budget_status`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "month"}, {"fieldName": "cluster_id"}, {"fieldName": "team"}, {"fieldName": "env"}, {"fieldName": "monthly_dbus"}, {"fieldName": "dbu_cap"}, {"fieldName": "budget_status"}]}, "frame": {"title": "Monthly Budget vs 500 DBU Cap", "showTitle": True}},
                },
                "position": {"x": 0, "y": 11, "width": 3, "height": 6},
            },
            # Table: top consumers
            {
                "widget": {
                    "name": "table_top_consumers",
                    "queries": [{"name": "main_query", "query": {"datasetName": "top_consumers_30d", "fields": [{"name": "owner", "expression": "`owner`"}, {"name": "team", "expression": "`team`"}, {"name": "product", "expression": "`product`"}, {"name": "workload", "expression": "`workload`"}, {"name": "total_dbus", "expression": "`total_dbus`"}, {"name": "estimated_usd_cost", "expression": "`estimated_usd_cost`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "owner"}, {"fieldName": "team"}, {"fieldName": "product"}, {"fieldName": "workload"}, {"fieldName": "total_dbus"}, {"fieldName": "estimated_usd_cost"}]}, "frame": {"title": "Top 10 Consumers (Last 30 Days)", "showTitle": True}},
                },
                "position": {"x": 3, "y": 11, "width": 3, "height": 6},
            },
        ],
    },

    # ═══════════════════════════════════════════════
    # PAGE 3 — Compute Governance
    # ═══════════════════════════════════════════════
    {
        "name": "page_governance",
        "displayName": "Compute Governance",
        "pageType": "PAGE_TYPE_CANVAS",
        "layout": [
            # CRITICAL counter: PROD violations
            {
                "widget": {
                    "name": "counter_prod_violations",
                    "queries": [{"name": "main_query", "query": {"datasetName": "prod_cluster_violations", "fields": [{"name": "violation_count", "expression": "COUNT(*)"}], "disaggregated": False}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "violation_count", "displayName": "Violations"}}, "frame": {"title": "CRITICAL: Human Clusters in PROD", "showTitle": True}},
                },
                "position": {"x": 0, "y": 0, "width": 2, "height": 3},
            },
            # Table: PROD violations detail
            {
                "widget": {
                    "name": "table_prod_violations",
                    "queries": [{"name": "main_query", "query": {"datasetName": "prod_cluster_violations", "fields": [{"name": "cluster_id", "expression": "`cluster_id`"}, {"name": "cluster_name", "expression": "`cluster_name`"}, {"name": "owned_by", "expression": "`owned_by`"}, {"name": "team", "expression": "`team`"}, {"name": "created_date", "expression": "`created_date`"}, {"name": "violation_type", "expression": "`violation_type`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "cluster_name"}, {"fieldName": "owned_by"}, {"fieldName": "team"}, {"fieldName": "created_date"}, {"fieldName": "violation_type"}]}, "frame": {"title": "PROD Violation Details", "showTitle": True}},
                },
                "position": {"x": 2, "y": 0, "width": 4, "height": 3},
            },
            # Bar: compliance status by team
            {
                "widget": {
                    "name": "bar_compliance",
                    "queries": [{"name": "main_query", "query": {"datasetName": "cluster_policy_compliance", "fields": [{"name": "team", "expression": "`team`"}, {"name": "compliance_status", "expression": "`compliance_status`"}, {"name": "count", "expression": "COUNT(*)"}], "disaggregated": False}}],
                    "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "team", "scale": {"type": "categorical"}}, "y": {"fieldName": "count", "displayName": "Cluster Count"}, "color": {"fieldName": "compliance_status", "scale": {"type": "categorical"}}}, "frame": {"title": "Compliance Status by Team", "showTitle": True}},
                },
                "position": {"x": 0, "y": 3, "width": 3, "height": 5},
            },
            # Table: auto-termination audit
            {
                "widget": {
                    "name": "table_idle_clusters",
                    "queries": [{"name": "main_query", "query": {"datasetName": "idle_clusters_audit", "fields": [{"name": "cluster_name", "expression": "`cluster_name`"}, {"name": "env", "expression": "`env`"}, {"name": "team", "expression": "`team`"}, {"name": "owner", "expression": "`owner`"}, {"name": "autotermination_minutes", "expression": "`autotermination_minutes`"}, {"name": "termination_status", "expression": "`termination_status`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "cluster_name"}, {"fieldName": "env"}, {"fieldName": "team"}, {"fieldName": "autotermination_minutes"}, {"fieldName": "termination_status"}]}, "frame": {"title": "Auto-Termination Policy Audit", "showTitle": True}},
                },
                "position": {"x": 3, "y": 3, "width": 3, "height": 5},
            },
            # Bar: DBR version distribution
            {
                "widget": {
                    "name": "bar_dbr",
                    "queries": [{"name": "main_query", "query": {"datasetName": "dbr_version_audit", "fields": [{"name": "dbr_version", "expression": "`dbr_version`"}, {"name": "env", "expression": "`env`"}, {"name": "cluster_count", "expression": "`cluster_count`"}], "disaggregated": True}}],
                    "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "dbr_version", "scale": {"type": "categorical"}}, "y": {"fieldName": "cluster_count", "displayName": "Clusters"}, "color": {"fieldName": "env", "scale": {"type": "categorical"}}}, "frame": {"title": "DBR Version Distribution (flag non-15.4.x)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 8, "width": 6, "height": 4},
            },
        ],
    },

    # ═══════════════════════════════════════════════
    # PAGE 4 — Job & Pipeline Operations
    # ═══════════════════════════════════════════════
    {
        "name": "page_jobs",
        "displayName": "Job & Pipeline Ops",
        "pageType": "PAGE_TYPE_CANVAS",
        "layout": [
            # CRITICAL counter: PROD failures
            {
                "widget": {
                    "name": "counter_prod_failures",
                    "queries": [{"name": "main_query", "query": {"datasetName": "prod_job_failures", "fields": [{"name": "failure_count", "expression": "COUNT(*)"}], "disaggregated": False}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "failure_count", "displayName": "Failures"}}, "frame": {"title": "CRITICAL: PROD Failures (7d)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 0, "width": 2, "height": 3},
            },
            # Stacked bar: runs by env × result state
            {
                "widget": {
                    "name": "bar_job_runs",
                    "queries": [{"name": "main_query", "query": {"datasetName": "job_run_stats", "fields": [{"name": "env", "expression": "`env`"}, {"name": "result_state", "expression": "`result_state`"}, {"name": "run_count", "expression": "SUM(`run_count`)"}], "disaggregated": False}}],
                    "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "env", "scale": {"type": "categorical"}}, "y": {"fieldName": "run_count", "displayName": "Run Count"}, "color": {"fieldName": "result_state", "scale": {"type": "categorical"}}}, "frame": {"title": "Job Runs by Environment & Status (30d)", "showTitle": True}},
                },
                "position": {"x": 2, "y": 0, "width": 4, "height": 4},
            },
            # Line: run volume by team
            {
                "widget": {
                    "name": "line_run_volume",
                    "queries": [{"name": "main_query", "query": {"datasetName": "job_run_stats", "fields": [{"name": "run_date", "expression": "`run_date`"}, {"name": "team", "expression": "`team`"}, {"name": "run_count", "expression": "SUM(`run_count`)"}], "disaggregated": False}}],
                    "spec": {"version": 3, "widgetType": "line", "encodings": {"x": {"fieldName": "run_date", "scale": {"type": "temporal"}}, "y": {"fieldName": "run_count", "displayName": "Daily Runs"}, "color": {"fieldName": "team", "scale": {"type": "categorical"}}}, "frame": {"title": "Daily Job Volume by Team", "showTitle": True}},
                },
                "position": {"x": 0, "y": 4, "width": 6, "height": 4},
            },
            # Table: PROD failures detail
            {
                "widget": {
                    "name": "table_prod_failures",
                    "queries": [{"name": "main_query", "query": {"datasetName": "prod_job_failures", "fields": [{"name": "job_id", "expression": "`job_id`"}, {"name": "run_id", "expression": "`run_id`"}, {"name": "result_state", "expression": "`result_state`"}, {"name": "state_message", "expression": "`state_message`"}, {"name": "started_at", "expression": "`started_at`"}, {"name": "duration_minutes", "expression": "`duration_minutes`"}, {"name": "team", "expression": "`team`"}, {"name": "product", "expression": "`product`"}, {"name": "owner", "expression": "`owner`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "result_state"}, {"fieldName": "state_message"}, {"fieldName": "started_at"}, {"fieldName": "duration_minutes"}, {"fieldName": "team"}, {"fieldName": "product"}, {"fieldName": "owner"}]}, "frame": {"title": "PROD Job Failure Detail", "showTitle": True}},
                },
                "position": {"x": 0, "y": 8, "width": 6, "height": 5},
            },
            # Line: P90 duration by team
            {
                "widget": {
                    "name": "line_p90_duration",
                    "queries": [{"name": "main_query", "query": {"datasetName": "job_duration_percentiles", "fields": [{"name": "week", "expression": "`week`"}, {"name": "team", "expression": "`team`"}, {"name": "p90_minutes", "expression": "`p90_minutes`"}], "disaggregated": True}}],
                    "spec": {"version": 3, "widgetType": "line", "encodings": {"x": {"fieldName": "week", "scale": {"type": "temporal"}}, "y": {"fieldName": "p90_minutes", "displayName": "P90 Duration (min)"}, "color": {"fieldName": "team", "scale": {"type": "categorical"}}}, "frame": {"title": "P90 Job Duration Trend by Team (Weekly)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 13, "width": 6, "height": 4},
            },
        ],
    },

    # ═══════════════════════════════════════════════
    # PAGE 5 — Model Serving
    # ═══════════════════════════════════════════════
    {
        "name": "page_serving",
        "displayName": "Model Serving",
        "pageType": "PAGE_TYPE_CANVAS",
        "layout": [
            # Counter: active endpoints
            {
                "widget": {
                    "name": "counter_active_endpoints",
                    "queries": [{"name": "main_query", "query": {"datasetName": "serving_endpoints_active", "fields": [{"name": "endpoint_count", "expression": "COUNT(DISTINCT `endpoint_name`)"}], "disaggregated": False}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "endpoint_count", "displayName": "Endpoints"}}, "frame": {"title": "Active Model Endpoints", "showTitle": True}},
                },
                "position": {"x": 0, "y": 0, "width": 1, "height": 3},
            },
            # Counter: endpoints in UPDATING state
            {
                "widget": {
                    "name": "counter_updating_endpoints",
                    "queries": [{"name": "main_query", "query": {"datasetName": "serving_endpoints_active", "fields": [{"name": "updating_count", "expression": "SUM(CASE WHEN `state` = 'UPDATING' THEN 1 ELSE 0 END)"}], "disaggregated": False}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "updating_count", "displayName": "Updating"}}, "frame": {"title": "Endpoints Updating", "showTitle": True}},
                },
                "position": {"x": 1, "y": 0, "width": 1, "height": 3},
            },
            # Table: endpoints with cost
            {
                "widget": {
                    "name": "table_endpoints",
                    "queries": [{"name": "main_query", "query": {"datasetName": "serving_endpoints_active", "fields": [{"name": "endpoint_name", "expression": "`endpoint_name`"}, {"name": "model_name", "expression": "`model_name`"}, {"name": "model_version", "expression": "`model_version`"}, {"name": "state", "expression": "`state`"}, {"name": "team", "expression": "`team`"}, {"name": "creator", "expression": "`creator`"}, {"name": "dbus_30d", "expression": "`dbus_30d`"}, {"name": "est_cost_usd_30d", "expression": "`est_cost_usd_30d`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "endpoint_name"}, {"fieldName": "model_name"}, {"fieldName": "model_version"}, {"fieldName": "state"}, {"fieldName": "team"}, {"fieldName": "dbus_30d"}, {"fieldName": "est_cost_usd_30d"}]}, "frame": {"title": "Serving Endpoints — Status & Cost (30d)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 3, "width": 6, "height": 5},
            },
            # Line: serving cost trend
            {
                "widget": {
                    "name": "line_serving_cost",
                    "queries": [{"name": "main_query", "query": {"datasetName": "serving_cost_trend", "fields": [{"name": "usage_date", "expression": "`usage_date`"}, {"name": "endpoint_name", "expression": "`endpoint_name`"}, {"name": "daily_cost_usd", "expression": "`daily_cost_usd`"}], "disaggregated": True}}],
                    "spec": {"version": 3, "widgetType": "line", "encodings": {"x": {"fieldName": "usage_date", "scale": {"type": "temporal"}}, "y": {"fieldName": "daily_cost_usd", "displayName": "Daily Cost USD"}, "color": {"fieldName": "endpoint_name", "scale": {"type": "categorical"}}}, "frame": {"title": "Serving Cost Trend by Endpoint (30d)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 8, "width": 6, "height": 5},
            },
        ],
    },

    # ═══════════════════════════════════════════════
    # PAGE 6 — Security & Access
    # ═══════════════════════════════════════════════
    {
        "name": "page_security",
        "displayName": "Security & Access",
        "pageType": "PAGE_TYPE_CANVAS",
        "layout": [
            # CRITICAL counter: human PROD writes
            {
                "widget": {
                    "name": "counter_prod_writes",
                    "queries": [{"name": "main_query", "query": {"datasetName": "prod_write_by_humans", "fields": [{"name": "write_count", "expression": "COUNT(*)"}], "disaggregated": False}}],
                    "spec": {"version": 2, "widgetType": "counter", "encodings": {"target": {"fieldName": "write_count", "displayName": "Writes"}}, "frame": {"title": "CRITICAL: PROD Writes by Humans (7d)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 0, "width": 2, "height": 3},
            },
            # Table: PROD human write events
            {
                "widget": {
                    "name": "table_prod_writes",
                    "queries": [{"name": "main_query", "query": {"datasetName": "prod_write_by_humans", "fields": [{"name": "event_time", "expression": "`event_time`"}, {"name": "user_email", "expression": "`user_email`"}, {"name": "action_name", "expression": "`action_name`"}, {"name": "object_path", "expression": "`object_path`"}, {"name": "source_ip", "expression": "`source_ip`"}, {"name": "status_code", "expression": "`status_code`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "event_time"}, {"fieldName": "user_email"}, {"fieldName": "action_name"}, {"fieldName": "object_path"}, {"fieldName": "status_code"}]}, "frame": {"title": "PROD Write Events by Humans", "showTitle": True}},
                },
                "position": {"x": 2, "y": 0, "width": 4, "height": 3},
            },
            # Table: policy change audit
            {
                "widget": {
                    "name": "table_policy_changes",
                    "queries": [{"name": "main_query", "query": {"datasetName": "policy_change_events", "fields": [{"name": "event_time", "expression": "`event_time`"}, {"name": "changed_by", "expression": "`changed_by`"}, {"name": "action_name", "expression": "`action_name`"}, {"name": "policy_id", "expression": "`policy_id`"}, {"name": "policy_name", "expression": "`policy_name`"}, {"name": "status_code", "expression": "`status_code`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "event_time"}, {"fieldName": "changed_by"}, {"fieldName": "action_name"}, {"fieldName": "policy_name"}, {"fieldName": "status_code"}]}, "frame": {"title": "Cluster Policy Change Audit (30d)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 3, "width": 6, "height": 4},
            },
            # Table: access anomalies
            {
                "widget": {
                    "name": "table_anomalies",
                    "queries": [{"name": "main_query", "query": {"datasetName": "access_anomalies", "fields": [{"name": "event_date", "expression": "`event_date`"}, {"name": "user_email", "expression": "`user_email`"}, {"name": "service_name", "expression": "`service_name`"}, {"name": "action_count", "expression": "`action_count`"}, {"name": "anomaly_level", "expression": "`anomaly_level`"}], "disaggregated": True}}],
                    "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "event_date"}, {"fieldName": "user_email"}, {"fieldName": "service_name"}, {"fieldName": "action_count"}, {"fieldName": "anomaly_level"}]}, "frame": {"title": "High-Frequency PROD Access (>50 actions/day)", "showTitle": True}},
                },
                "position": {"x": 0, "y": 7, "width": 6, "height": 4},
            },
        ],
    },
]

# COMMAND ----------
# MAGIC %md ## Deploy

# COMMAND ----------

import json, requests
from databricks.sdk import WorkspaceClient

w    = WorkspaceClient()
host = w.config.host.rstrip("/")

# Retrieve current notebook token (works across all SDK versions)
token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type":  "application/json",
}

dashboard_dict = {"datasets": DATASETS, "pages": PAGES}
serialized     = json.dumps(dashboard_dict)

# Ensure parent folder exists
try:
    w.workspace.mkdirs(INSTALL_PATH)
except Exception:
    pass

# Check if a dashboard with this name already exists at the path
existing_id = None
try:
    status = w.workspace.get_status(path=f"{INSTALL_PATH}/{DASHBOARD_NAME}.lvdash.json")
    existing_id = status.resource_id
except Exception:
    pass

payload = {
    "display_name":         DASHBOARD_NAME,
    "warehouse_id":         WAREHOUSE_ID,
    "parent_path":          INSTALL_PATH,
    "serialized_dashboard": serialized,
}

if existing_id:
    resp = requests.patch(f"{host}/api/2.0/lakeview/dashboards/{existing_id}", headers=headers, json=payload)
    action = "UPDATED"
else:
    resp = requests.post(f"{host}/api/2.0/lakeview/dashboards", headers=headers, json=payload)
    action = "CREATED"

resp.raise_for_status()
result       = resp.json()
dashboard_id = result["dashboard_id"]

# Publish
pub_resp = requests.post(
    f"{host}/api/2.0/lakeview/dashboards/{dashboard_id}/published",
    headers=headers,
    json={"warehouse_id": WAREHOUSE_ID, "embed_credentials": True},
)
published = pub_resp.status_code == 200
if not published:
    print(f"Publish returned {pub_resp.status_code}: {pub_resp.text[:200]}")

url = f"{host}/sql/dashboardsv3/{dashboard_id}"

print("=" * 60)
print(f"  {action}: {DASHBOARD_NAME}")
print(f"  Dashboard ID : {dashboard_id}")
print(f"  Published    : {published}")
print(f"  URL          : {url}")
print("=" * 60)

displayHTML(f'<a href="{url}" target="_blank">Open Dashboard →</a>')

# COMMAND ----------
# MAGIC %md
# MAGIC ## Swap to Production System Tables
# MAGIC
# MAGIC When running against Co-operators' real workspace, replace the catalog/schema references:
# MAGIC
# MAGIC | Synthetic table | Real system table |
# MAGIC |---|---|
# MAGIC | `serverless_nv91sa_catalog.ml_monitoring.billing_usage` | `system.billing.usage` |
# MAGIC | `serverless_nv91sa_catalog.ml_monitoring.list_prices` | `system.billing.list_prices` |
# MAGIC | `serverless_nv91sa_catalog.ml_monitoring.compute_clusters` | `system.compute.clusters` |
# MAGIC | `serverless_nv91sa_catalog.ml_monitoring.job_run_timeline` | `system.lakeflow.job_run_timeline` |
# MAGIC | `serverless_nv91sa_catalog.ml_monitoring.served_entities` | `system.serving.served_entities` |
# MAGIC | `serverless_nv91sa_catalog.ml_monitoring.audit_log` | `system.access.audit` |
# MAGIC
# MAGIC **Schema differences to re-adapt for real system tables:**
# MAGIC - `audit_log.user_email` → `audit.user_identity.email`
# MAGIC - `audit_log.is_service_principal` → `audit.user_identity.is_service_principal`
# MAGIC - `audit_log.object_path` → `audit.request_params['full_name_arg']`
# MAGIC - `audit_log.status_code` → `audit.response.status_code`
# MAGIC - `job_run_timeline.team/env/product` → join on `billing.usage_metadata.job_id`
# MAGIC   and use `billing.custom_tags['team']` etc.
