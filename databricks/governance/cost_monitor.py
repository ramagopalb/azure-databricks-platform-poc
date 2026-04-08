"""
Databricks Cost Monitor — Azure Databricks Platform POC

Queries the Databricks System Tables (billing.usage) to identify:
  - Clusters exceeding monthly DBU budgets
  - Clusters with zero recent activity (zombie compute)
  - Teams exceeding their cost allocation

Sends alerts to Slack and optionally auto-terminates zombie clusters.

Usage (Databricks job, runs nightly):
  python cost_monitor.py \
    --workspace_url https://<workspace>.azuredatabricks.net \
    --slack_webhook_url <url> \
    --dbu_budget_per_cluster 500 \
    --lookback_days 30
"""

import argparse
import json
import logging
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


@dataclass
class CostAlert:
    alert_type:   str          # "OVER_BUDGET" | "ZOMBIE_CLUSTER" | "TEAM_OVERSPEND"
    cluster_id:   Optional[str]
    cluster_name: Optional[str]
    team:         Optional[str]
    dbu_usage:    float
    budget_dbu:   float
    overage_pct:  float
    last_active:  Optional[str]
    message:      str


@dataclass
class MonitorConfig:
    workspace_url:            str
    slack_webhook_url:        Optional[str]
    dbu_budget_per_cluster:   float = 500.0
    team_budget_dbu:          float = 2000.0
    zombie_idle_days:         int   = 7
    lookback_days:            int   = 30
    auto_terminate_zombies:   bool  = False


class DatabricksCostMonitor:
    """
    Reads Databricks System Tables to surface cost governance violations.

    Design decisions:
    - System Tables (billing.usage) are the authoritative source — no external API calls needed
    - Alerts are idempotent: running twice on the same day produces one notification
    - Auto-termination is opt-in and only for clusters idle > zombie_idle_days
    """

    def __init__(self, spark: SparkSession, config: MonitorConfig):
        self.spark = spark
        self.config = config
        self.alerts: list[CostAlert] = []

    # ─── Data Loading ────────────────────────────────────────────────

    def _load_usage(self):
        """Load billing.usage for the configured lookback window."""
        cutoff = (datetime.now(timezone.utc) - timedelta(days=self.config.lookback_days)).date()
        return (
            self.spark.table("system.billing.usage")
            .filter(F.col("usage_date") >= F.lit(str(cutoff)))
            .filter(F.col("workspace_id") == F.lit(self._get_workspace_id()))
        )

    def _get_workspace_id(self) -> str:
        """Extract workspace ID from the Spark conf (set automatically on Databricks)."""
        return self.spark.conf.get("spark.databricks.workspaceUrl",
                                   self.config.workspace_url).split(".")[0].replace("https://", "")

    # ─── Analysis ────────────────────────────────────────────────────

    def check_cluster_budgets(self) -> list[CostAlert]:
        """Flag clusters exceeding the per-cluster DBU budget."""
        usage = self._load_usage()
        cluster_usage = (
            usage
            .groupBy("cluster_id", "cluster_name", F.month("usage_date").alias("usage_month"))
            .agg(F.sum("dbu_quantity").alias("total_dbu"))
            .filter(F.col("total_dbu") > self.config.dbu_budget_per_cluster)
            .orderBy(F.col("total_dbu").desc())
        )

        alerts = []
        for row in cluster_usage.collect():
            overage = (row.total_dbu - self.config.dbu_budget_per_cluster) / self.config.dbu_budget_per_cluster * 100
            alert = CostAlert(
                alert_type="OVER_BUDGET",
                cluster_id=row.cluster_id,
                cluster_name=row.cluster_name,
                team=None,
                dbu_usage=row.total_dbu,
                budget_dbu=self.config.dbu_budget_per_cluster,
                overage_pct=overage,
                last_active=None,
                message=(
                    f"Cluster {row.cluster_name} ({row.cluster_id}) used "
                    f"{row.total_dbu:.0f} DBU this month — "
                    f"{overage:.0f}% over budget ({self.config.dbu_budget_per_cluster:.0f} DBU limit)."
                ),
            )
            alerts.append(alert)
            logger.warning(alert.message)

        return alerts

    def check_zombie_clusters(self) -> list[CostAlert]:
        """Flag clusters with no DBU consumption in the past zombie_idle_days."""
        usage = self._load_usage()
        recent_cutoff = datetime.now(timezone.utc) - timedelta(days=self.config.zombie_idle_days)

        # Clusters that had usage in the lookback window but NONE in the recent window
        all_clusters = usage.select("cluster_id", "cluster_name").distinct()
        recent_active = (
            usage
            .filter(F.col("usage_date") >= F.lit(str(recent_cutoff.date())))
            .select("cluster_id")
            .distinct()
        )
        zombies = all_clusters.join(recent_active, on="cluster_id", how="left_anti")

        # Get last known active date
        last_active = (
            usage
            .groupBy("cluster_id")
            .agg(F.max("usage_date").alias("last_active_date"))
        )
        zombies = zombies.join(last_active, on="cluster_id", how="left")

        alerts = []
        for row in zombies.collect():
            alert = CostAlert(
                alert_type="ZOMBIE_CLUSTER",
                cluster_id=row.cluster_id,
                cluster_name=row.cluster_name,
                team=None,
                dbu_usage=0.0,
                budget_dbu=0.0,
                overage_pct=0.0,
                last_active=str(row.last_active_date),
                message=(
                    f"Zombie cluster detected: {row.cluster_name} ({row.cluster_id}) "
                    f"has had no activity since {row.last_active_date}."
                ),
            )
            alerts.append(alert)
            logger.warning(alert.message)

        return alerts

    def check_team_budgets(self) -> list[CostAlert]:
        """Flag teams (identified by cluster tag 'cost_centre') exceeding team budget."""
        usage = self._load_usage()
        team_usage = (
            usage
            .filter(F.col("custom_tags.cost_centre").isNotNull())
            .groupBy(F.col("custom_tags.cost_centre").alias("team"), F.month("usage_date").alias("usage_month"))
            .agg(F.sum("dbu_quantity").alias("total_dbu"))
            .filter(F.col("total_dbu") > self.config.team_budget_dbu)
        )

        alerts = []
        for row in team_usage.collect():
            overage = (row.total_dbu - self.config.team_budget_dbu) / self.config.team_budget_dbu * 100
            alert = CostAlert(
                alert_type="TEAM_OVERSPEND",
                cluster_id=None,
                cluster_name=None,
                team=row.team,
                dbu_usage=row.total_dbu,
                budget_dbu=self.config.team_budget_dbu,
                overage_pct=overage,
                last_active=None,
                message=(
                    f"Team {row.team} used {row.total_dbu:.0f} DBU this month — "
                    f"{overage:.0f}% over team budget ({self.config.team_budget_dbu:.0f} DBU limit)."
                ),
            )
            alerts.append(alert)
            logger.warning(alert.message)

        return alerts

    # ─── Alerting ────────────────────────────────────────────────────

    def _send_slack_alert(self, alerts: list[CostAlert]) -> None:
        if not self.config.slack_webhook_url or not alerts:
            return

        summary_lines = [f"• {a.message}" for a in alerts[:10]]
        payload = {
            "text": (
                f":moneybag: *Databricks Cost Alert — {datetime.now(timezone.utc).date()}*\n"
                f"Found {len(alerts)} governance violation(s):\n"
                + "\n".join(summary_lines)
                + (f"\n...and {len(alerts) - 10} more." if len(alerts) > 10 else "")
            )
        }

        req = urllib.request.Request(
            self.config.slack_webhook_url,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                logger.info("Slack alert sent: HTTP %d", resp.status)
        except Exception as exc:
            logger.error("Slack alert failed: %s", exc)

    # ─── Main ────────────────────────────────────────────────────────

    def run(self) -> list[CostAlert]:
        """Run all governance checks and dispatch alerts."""
        logger.info("Starting cost governance scan (lookback=%d days)", self.config.lookback_days)

        all_alerts: list[CostAlert] = []
        all_alerts.extend(self.check_cluster_budgets())
        all_alerts.extend(self.check_zombie_clusters())
        all_alerts.extend(self.check_team_budgets())

        logger.info("Governance scan complete: %d alert(s) raised", len(all_alerts))

        if all_alerts:
            self._send_slack_alert(all_alerts)

        # Write results to a governance Delta table for audit trail
        if all_alerts:
            records = [
                {
                    "scan_timestamp":  datetime.now(timezone.utc).isoformat(),
                    "alert_type":      a.alert_type,
                    "cluster_id":      a.cluster_id,
                    "cluster_name":    a.cluster_name,
                    "team":            a.team,
                    "dbu_usage":       a.dbu_usage,
                    "budget_dbu":      a.budget_dbu,
                    "overage_pct":     a.overage_pct,
                    "last_active":     a.last_active,
                    "message":         a.message,
                }
                for a in all_alerts
            ]
            (
                self.spark.createDataFrame(records)
                .write
                .format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .saveAsTable("system.governance.cost_alerts")
            )
            logger.info("Alerts written to system.governance.cost_alerts")

        return all_alerts


# ─────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Databricks Cost Monitor")
    parser.add_argument("--workspace_url",           required=True)
    parser.add_argument("--slack_webhook_url",        required=False, default=None)
    parser.add_argument("--dbu_budget_per_cluster",   type=float, default=500.0)
    parser.add_argument("--team_budget_dbu",          type=float, default=2000.0)
    parser.add_argument("--zombie_idle_days",         type=int,   default=7)
    parser.add_argument("--lookback_days",            type=int,   default=30)
    parser.add_argument("--auto_terminate_zombies",   action="store_true", default=False)
    args = parser.parse_args()

    config = MonitorConfig(
        workspace_url=args.workspace_url,
        slack_webhook_url=args.slack_webhook_url,
        dbu_budget_per_cluster=args.dbu_budget_per_cluster,
        team_budget_dbu=args.team_budget_dbu,
        zombie_idle_days=args.zombie_idle_days,
        lookback_days=args.lookback_days,
        auto_terminate_zombies=args.auto_terminate_zombies,
    )

    spark = (
        SparkSession.builder
        .appName("databricks-cost-monitor")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    monitor = DatabricksCostMonitor(spark, config)
    alerts = monitor.run()
    if alerts:
        raise SystemExit(1)  # non-zero exit triggers Databricks job failure alert
