# Azure Databricks Platform POC

A production-ready reference implementation for an enterprise Azure Databricks platform — demonstrating Terraform-managed workspace provisioning, Delta Lake medallion architecture, PySpark pipelines, and a fully automated GitHub Actions CI/CD pipeline.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Azure Subscription                            │
│                                                                   │
│  ┌──────────────┐    ┌──────────────────────────────────────┐   │
│  │  Networking  │    │         Databricks Workspace          │   │
│  │              │    │                                       │   │
│  │  VNet        │───▶│  ┌──────────┐  ┌──────────────────┐  │   │
│  │  NSG Rules   │    │  │ Clusters │  │  Unity Catalog   │  │   │
│  │  Private Link│    │  │ Auto-    │  │  Metastore       │  │   │
│  └──────────────┘    │  │ scaling  │  │  Governance      │  │   │
│                       │  └──────────┘  └──────────────────┘  │   │
│  ┌──────────────┐    │                                       │   │
│  │  Key Vault   │    │  Delta Lake Storage                   │   │
│  │  Secrets     │───▶│  ┌──────────┐  ┌──────┐  ┌────────┐ │   │
│  └──────────────┘    │  │  Bronze  │─▶│Silver│─▶│  Gold  │ │   │
│                       │  │  Raw     │  │Clean │  │Curated │ │   │
│                       │  └──────────┘  └──────┘  └────────┘ │   │
│                       └──────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

## Modules

### Terraform (`terraform/modules/`)

| Module | Purpose |
|--------|---------|
| `databricks_workspace` | Workspace, cluster policies, auto-scaling pools |
| `unity_catalog` | Metastore, catalogs, schemas, access grants |
| `networking` | VNet, subnets, NSG rules, Private Link for Databricks |

### PySpark Pipelines (`databricks/pipelines/`)

| File | Purpose |
|------|---------|
| `bronze_ingestion.py` | Raw data landing → Bronze Delta table with schema enforcement |
| `silver_transform.py` | Bronze → Silver: cleanse, deduplicate, apply MERGE upserts |

### Governance (`databricks/governance/`)

| File | Purpose |
|------|---------|
| `cost_monitor.py` | Query Databricks Billing API; flag clusters exceeding DBU thresholds |

### CI/CD (`cicd/pipeline.yml`)

GitHub Actions pipeline:
1. `terraform-validate` — `terraform init -backend=false` + `terraform validate` + `fmt -check`
2. `security-scan` — `checkov` IaC scan; fails on CRITICAL findings
3. `deploy-databricks` — `terraform apply` + Databricks Jobs API deployment (main branch only)
4. `verify` — smoke test: check workspace is reachable, cluster policy exists

## Key Design Decisions

- **VNet injection** for all Databricks traffic — no public IP exposure
- **Unity Catalog** as the single governance layer — column-level security, lineage
- **Delta Lake medallion** — Bronze/Silver/Gold with enforced schemas and `MERGE` (not `INSERT OVERWRITE`) to prevent data loss on reruns
- **Cluster auto-termination** at 20 minutes idle — eliminates zombie compute spend
- **Spot instances** for batch jobs; on-demand reserved for streaming workloads

## Running Tests

```bash
pip install pytest pyspark delta-spark
pytest tests/ -v
```

## Infrastructure Deployment

```bash
cd terraform/environments/dev
terraform init
terraform plan -out=tfplan
terraform apply tfplan
```
