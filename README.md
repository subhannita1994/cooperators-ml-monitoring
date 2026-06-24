# Co-operators ML Platform — Cost & Operations Observability Dashboard

A self-contained Databricks Lakeview (AI/BI) dashboard for monitoring the Co-operators ML Platform against the governance standards defined in:

- **Cluster Policy Standard** — 10 named policies, auto-termination rules, PROD SP-only
- **FinOps Cost Management** — tag-based cost attribution (`team`, `env`, `workload`, `product`)
- **ST_320 Tagging Standard** — mandatory tag compliance enforcement

---

## Dashboard Pages

| Page | Key Widgets |
|------|-------------|
| Executive Summary | Total DBUs (30d), Job success rate, Active endpoints, Governance compliance %, PROD violations counter |
| Cost Attribution (FinOps) | Cost by team × env, cost by workload, daily cost trend, monthly 500 DBU cap compliance, top 10 consumers |
| Compute Governance | PROD human cluster violations (critical), policy compliance by team, idle cluster audit, DBR version distribution |
| Job & Pipeline Ops | PROD job failures (critical), job runs by env × result, duration P90 trend |
| Model Serving | Active endpoint count, endpoint cost/state table, daily serving cost trend |
| Security & Access | PROD writes by humans (critical), policy change audit, high-frequency access anomalies |

---

## Files

| File | Purpose |
|------|---------|
| `01_generate_synthetic_data.py` | Creates `ml_monitoring` schema with 6 Delta tables of realistic synthetic data. Run once before deploying. |
| `02_deploy_dashboard.py` | Builds and publishes the Lakeview dashboard. Configure `WAREHOUSE_ID` and `CATALOG` at the top. |

---

## Prerequisites

- Databricks workspace (serverless-enabled)
- SQL Warehouse — note the warehouse ID from **SQL > SQL Warehouses**
- Unity Catalog enabled
- `CREATE SCHEMA` permission on the target catalog

---

## Deployment (Demo / FEVM)

These steps deploy the dashboard backed by **synthetic Co-operators data**. Use this for demos and stakeholder walkthroughs.

### Step 1 — Generate synthetic data

Upload and run `01_generate_synthetic_data.py` as a notebook in your workspace.

```bash
databricks workspace import \
  --format SOURCE --language PYTHON --overwrite \
  --file 01_generate_synthetic_data.py \
  "/Workspace/Users/<your-email>/cooperators-ml-monitoring/01_generate_synthetic_data"

databricks jobs submit --json '{
  "run_name": "generate-synthetic-data",
  "tasks": [{
    "task_key": "run",
    "notebook_task": {
      "notebook_path": "/Workspace/Users/<your-email>/cooperators-ml-monitoring/01_generate_synthetic_data",
      "source": "WORKSPACE"
    }
  }]
}'
```

Runtime: ~60–90 seconds.

### Step 2 — Deploy the dashboard

Set `WAREHOUSE_ID` at the top of `02_deploy_dashboard.py` (line 18) to your warehouse ID, then run:

```bash
databricks workspace import \
  --format SOURCE --language PYTHON --overwrite \
  --file 02_deploy_dashboard.py \
  "/Workspace/Users/<your-email>/cooperators-ml-monitoring/02_deploy_dashboard"

databricks jobs submit --json '{
  "run_name": "deploy-dashboard",
  "tasks": [{
    "task_key": "deploy",
    "notebook_task": {
      "notebook_path": "/Workspace/Users/<your-email>/cooperators-ml-monitoring/02_deploy_dashboard",
      "source": "WORKSPACE"
    }
  }]
}'
```

The notebook prints a clickable dashboard URL on completion.

---

## Production Deployment — Swapping to Real System Tables

When deploying against a **live Co-operators workspace** (not FEVM), replace the synthetic tables with Databricks system tables. All SQL queries live in the `DATASETS` list in `02_deploy_dashboard.py` (lines 34–425).

### Table mapping

| Synthetic table (`serverless_nv91sa_catalog.ml_monitoring.*`) | Real system table | Notes |
|---|---|---|
| `billing_usage` | `system.billing.usage` | Column names identical |
| `list_prices` | `system.billing.list_prices` | Column names identical |
| `compute_clusters` | `system.compute.clusters` | See column differences below |
| `job_run_timeline` | `system.lakeflow.job_run_timeline` | Column names identical |
| `served_entities` | `system.serving.served_entities` | See column differences below |
| `audit_log` | `system.access.audit` | See column differences below |

### Step-by-step

**1. Update the catalog/schema constants** at the top of `02_deploy_dashboard.py`:

```python
# Change these two lines:
CATALOG = "serverless_nv91sa_catalog"   # → your production catalog, e.g. "cgic_gold_prod"
SCHEMA  = "ml_monitoring"               # → remove or set to any schema (not used in prod)

# And update C:
C = "system"    # All real tables live in the system catalog
```

**2. Update each dataset SQL** — replace `{C}.<table>` with the real `system.*` path:

```python
# Synthetic (demo):
FROM serverless_nv91sa_catalog.ml_monitoring.billing_usage

# Production:
FROM system.billing.usage
```

You can do a bulk find-and-replace:
- Replace `serverless_nv91sa_catalog.ml_monitoring.billing_usage` → `system.billing.usage`
- Replace `serverless_nv91sa_catalog.ml_monitoring.list_prices` → `system.billing.list_prices`
- Replace `serverless_nv91sa_catalog.ml_monitoring.compute_clusters` → `system.compute.clusters`
- Replace `serverless_nv91sa_catalog.ml_monitoring.job_run_timeline` → `system.lakeflow.job_run_timeline`
- Replace `serverless_nv91sa_catalog.ml_monitoring.served_entities` → `system.serving.served_entities`
- Replace `serverless_nv91sa_catalog.ml_monitoring.audit_log` → `system.access.audit`

### Column differences to fix after the swap

#### `system.compute.clusters`

| Synthetic column | Real column | Fix |
|---|---|---|
| `tags['env']` | `custom_tags['env']` | Replace `c.tags[` with `c.custom_tags[` |
| `owned_by` | `created_by` | Replace `c.owned_by` with `c.created_by` |
| `delete_time` | `deleted_at` | Replace `c.delete_time` with `c.deleted_at` |
| `create_time` | `created_at` | Replace `c.create_time` with `c.created_at` |
| `policy_id` | `cluster_policy_id` | Replace `c.policy_id` with `c.cluster_policy_id` |
| `policy_name` | *(not a direct column — join `system.compute.cluster_policies` on `cluster_policy_id`)* | Optional: add join to get policy name |

#### `system.serving.served_entities`

The real table exposes individual model versions, not endpoint-level records. Key column differences:

| Synthetic column | Real column |
|---|---|
| `name` (endpoint name) | `endpoint_name` |
| `state` | `endpoint_state` |
| `entity_name` | `entity_name` |
| `entity_version` | `entity_version` |
| `creator` | `creator` |
| `config_update` | `config_update_time` |

Update the `serving_endpoints_active` and `serving_cost_trend` dataset queries accordingly.

#### `system.access.audit`

| Synthetic column | Real column |
|---|---|
| `event_time` | `event_time` ✓ |
| `user_email` | `user_identity.email` (nested struct — use `a.user_identity.email`) |
| `action_name` | `action_name` ✓ |
| `service_name` | `service_name` ✓ |
| `object_path` | `request_params.full_name_arg` or `request_params.name` depending on action |

For audit queries, update `a.user_email` → `a.user_identity.email` and confirm the `object_path` filter logic maps to the right `request_params` field.

### 3. Update the SP detection heuristic

The `prod_cluster_violations` query filters PROD human clusters using:

```sql
AND owned_by NOT LIKE '%svc%'
AND owned_by NOT LIKE '%onmicrosoft%'
```

After the swap, confirm the actual service principal naming convention with the Co-operators MLA team (Irtiza Kaleem). Typical patterns:
- `svc-*@cooperators.onmicrosoft.com` — already covered by `%onmicrosoft%`
- Any additional SP patterns should be added as `AND owned_by NOT LIKE '%<pattern>%'`

### 4. Grant the SQL warehouse access to system tables

The warehouse running the dashboard must have `SELECT` on all used system tables:

```sql
GRANT USE CATALOG ON CATALOG system TO `<warehouse-service-principal>`;
GRANT USE SCHEMA ON SCHEMA system.billing TO `<warehouse-service-principal>`;
GRANT USE SCHEMA ON SCHEMA system.compute TO `<warehouse-service-principal>`;
GRANT USE SCHEMA ON SCHEMA system.lakeflow TO `<warehouse-service-principal>`;
GRANT USE SCHEMA ON SCHEMA system.serving TO `<warehouse-service-principal>`;
GRANT USE SCHEMA ON SCHEMA system.access TO `<warehouse-service-principal>`;
GRANT SELECT ON ALL TABLES IN SCHEMA system.billing TO `<warehouse-service-principal>`;
GRANT SELECT ON ALL TABLES IN SCHEMA system.compute TO `<warehouse-service-principal>`;
GRANT SELECT ON ALL TABLES IN SCHEMA system.lakeflow TO `<warehouse-service-principal>`;
GRANT SELECT ON ALL TABLES IN SCHEMA system.serving TO `<warehouse-service-principal>`;
GRANT SELECT ON ALL TABLES IN SCHEMA system.access TO `<warehouse-service-principal>`;
```

---

## Personas and Access

Per the Co-operators ML Platform governance model:

| Role | Dashboard Access |
|------|-----------------|
| MLA (ML Architect) — Irtiza, Bright, Alireza, Quadri, Subhannita | Full edit + publish rights |
| MLE (ML Engineer) — Bright Elyon + MLOps owners | Viewer |
| DS (Data Scientist) — per team | Viewer |

Share the published dashboard URL from the `Shared` workspace folder. Do not share the deployment notebooks.

---

## Architecture Reference

- **Compute**: Serverless-only (no cluster spec needed for jobs)
- **Dashboard file format**: Lakeview `.lvdash.json` via `POST /api/2.0/lakeview/dashboards`
- **Warehouse**: Dedicated SQL warehouse — keeps dashboard query costs separate from ML workloads
- **Refresh**: On-demand (click Refresh in dashboard) or scheduled via the dashboard Schedule button
- **Source of truth**: Databricks system tables (Zero-ETL, always current, no pipeline needed)
