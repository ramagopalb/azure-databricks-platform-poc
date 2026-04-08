"""
Unit tests for Azure Databricks Platform POC

Tests cover:
- BronzeIngestionPipeline metadata column logic and MERGE SQL
- CostMonitor alert generation and governance checks
- IngestionConfig / MonitorConfig property methods

Run with: pytest tests/test_platform.py -v
"""

import sys
import types
from unittest.mock import MagicMock, patch

# ─────────────────────────────────────────────────────────────────────
# Mock heavy dependencies (pyspark, delta) before importing pipeline modules
# ─────────────────────────────────────────────────────────────────────

def _make_mock_module(name, **attrs):
    mod = types.ModuleType(name)
    for k, v in attrs.items():
        setattr(mod, k, v)
    return mod

# pyspark.sql
_sql_mod = _make_mock_module("pyspark.sql",
    SparkSession=MagicMock, DataFrame=MagicMock)
class _ColMock:
    """Lightweight column mock that supports comparison and chaining operators."""
    def __call__(self, *a, **k): return _ColMock()
    def __gt__(self, other): return _ColMock()
    def __ge__(self, other): return _ColMock()
    def __lt__(self, other): return _ColMock()
    def __le__(self, other): return _ColMock()
    def __and__(self, other): return _ColMock()
    def __or__(self, other): return _ColMock()
    def alias(self, *a, **k): return _ColMock()
    def isNotNull(self): return _ColMock()
    def desc(self): return _ColMock()
    def asc(self): return _ColMock()

_sql_functions = _make_mock_module("pyspark.sql.functions")
for _fn in ["current_timestamp", "current_date", "input_file_name", "lit",
            "col", "sum", "max", "month"]:
    setattr(_sql_functions, _fn, lambda *a, **k: _ColMock())

_noop = lambda *a, **k: MagicMock()
_sql_types = _make_mock_module("pyspark.sql.types",
    StructType=_noop, StructField=_noop,
    StringType=_noop, LongType=_noop,
    TimestampType=_noop, MapType=_noop,
    BooleanType=_noop)

_pyspark = _make_mock_module("pyspark")

sys.modules.setdefault("pyspark",            _pyspark)
sys.modules.setdefault("pyspark.sql",         _sql_mod)
sys.modules.setdefault("pyspark.sql.functions", _sql_functions)
sys.modules.setdefault("pyspark.sql.types",   _sql_types)

# Now safe to import our modules
sys.path.insert(0, "databricks/pipelines")
sys.path.insert(0, "databricks/governance")

from bronze_ingestion import IngestionConfig, BronzeIngestionPipeline  # noqa: E402
from cost_monitor import MonitorConfig, DatabricksCostMonitor, CostAlert  # noqa: E402


# ─────────────────────────────────────────────────────────────────────
# Factories
# ─────────────────────────────────────────────────────────────────────

def make_ingestion_config(**kwargs):
    defaults = dict(
        source_path="abfss://raw@storage.dfs.core.windows.net/events/",
        target_catalog="raw",
        target_schema="bronze",
        target_table="events",
        checkpoint_path="abfss://checkpoints@storage.dfs.core.windows.net/events/",
    )
    defaults.update(kwargs)
    return IngestionConfig(**defaults)


def make_monitor_config(**kwargs):
    defaults = dict(
        workspace_url="https://adb-1234567890.1.azuredatabricks.net",
        slack_webhook_url=None,
    )
    defaults.update(kwargs)
    return MonitorConfig(**defaults)


def make_cost_alert(alert_type="OVER_BUDGET", dbu_usage=600.0, budget=500.0):
    overage = (dbu_usage - budget) / budget * 100 if budget > 0 else 0.0
    return CostAlert(
        alert_type=alert_type,
        cluster_id="0101-123456-abc123",
        cluster_name="analytics-prod",
        team="data-engineering",
        dbu_usage=dbu_usage,
        budget_dbu=budget,
        overage_pct=overage,
        last_active=None,
        message=f"Test alert: {alert_type}",
    )


# ─────────────────────────────────────────────────────────────────────
# IngestionConfig tests
# ─────────────────────────────────────────────────────────────────────

class TestIngestionConfig:
    def test_full_table_name(self):
        cfg = make_ingestion_config()
        assert cfg.full_table_name == "raw.bronze.events"

    def test_quarantine_table_name(self):
        cfg = make_ingestion_config()
        assert cfg.quarantine_table == "raw.bronze.events_quarantine"

    def test_custom_table_name(self):
        cfg = make_ingestion_config(target_catalog="curated", target_schema="silver", target_table="orders")
        assert cfg.full_table_name == "curated.silver.orders"

    def test_default_batch_size(self):
        assert make_ingestion_config().batch_size == 50_000

    def test_custom_batch_size(self):
        assert make_ingestion_config(batch_size=10_000).batch_size == 10_000

    def test_quarantine_path_none_by_default(self):
        assert make_ingestion_config().quarantine_path is None

    def test_quarantine_path_custom(self):
        path = "abfss://quarantine@storage.dfs.core.windows.net/events/"
        assert make_ingestion_config(quarantine_path=path).quarantine_path == path

    def test_source_path_stored(self):
        cfg = make_ingestion_config()
        assert "raw@storage" in cfg.source_path

    def test_checkpoint_path_stored(self):
        cfg = make_ingestion_config()
        assert "checkpoints@storage" in cfg.checkpoint_path


# ─────────────────────────────────────────────────────────────────────
# MonitorConfig tests
# ─────────────────────────────────────────────────────────────────────

class TestMonitorConfig:
    def test_default_dbu_budget(self):
        assert make_monitor_config().dbu_budget_per_cluster == 500.0

    def test_default_team_budget(self):
        assert make_monitor_config().team_budget_dbu == 2000.0

    def test_default_zombie_days(self):
        assert make_monitor_config().zombie_idle_days == 7

    def test_default_lookback_days(self):
        assert make_monitor_config().lookback_days == 30

    def test_default_auto_terminate_false(self):
        assert make_monitor_config().auto_terminate_zombies is False

    def test_custom_dbu_budget(self):
        assert make_monitor_config(dbu_budget_per_cluster=1000.0).dbu_budget_per_cluster == 1000.0

    def test_slack_webhook_none_by_default(self):
        assert make_monitor_config().slack_webhook_url is None

    def test_custom_lookback(self):
        assert make_monitor_config(lookback_days=14).lookback_days == 14

    def test_workspace_url_stored(self):
        url = "https://adb-1234567890.1.azuredatabricks.net"
        assert make_monitor_config(workspace_url=url).workspace_url == url


# ─────────────────────────────────────────────────────────────────────
# CostAlert tests
# ─────────────────────────────────────────────────────────────────────

class TestCostAlert:
    def test_over_budget_alert_type(self):
        assert make_cost_alert("OVER_BUDGET").alert_type == "OVER_BUDGET"

    def test_zombie_alert_type(self):
        assert make_cost_alert("ZOMBIE_CLUSTER", dbu_usage=0.0, budget=0.0).alert_type == "ZOMBIE_CLUSTER"

    def test_team_overspend_alert_type(self):
        assert make_cost_alert("TEAM_OVERSPEND").alert_type == "TEAM_OVERSPEND"

    def test_overage_calculation_20pct(self):
        alert = make_cost_alert(dbu_usage=600.0, budget=500.0)
        assert abs(alert.overage_pct - 20.0) < 0.01

    def test_overage_calculation_50pct(self):
        alert = make_cost_alert(dbu_usage=750.0, budget=500.0)
        assert abs(alert.overage_pct - 50.0) < 0.01

    def test_cluster_id_stored(self):
        assert make_cost_alert().cluster_id == "0101-123456-abc123"

    def test_cluster_name_stored(self):
        assert make_cost_alert().cluster_name == "analytics-prod"

    def test_team_stored(self):
        assert make_cost_alert().team == "data-engineering"

    def test_message_stored(self):
        alert = make_cost_alert("OVER_BUDGET")
        assert "OVER_BUDGET" in alert.message

    def test_dbu_usage_stored(self):
        alert = make_cost_alert(dbu_usage=750.0)
        assert alert.dbu_usage == 750.0


# ─────────────────────────────────────────────────────────────────────
# BronzeIngestionPipeline tests (mocked Spark)
# ─────────────────────────────────────────────────────────────────────

class TestBronzeIngestionPipeline:
    def _make_pipeline(self, **kwargs):
        spark = MagicMock()
        config = make_ingestion_config(**kwargs)
        return BronzeIngestionPipeline(spark, config), spark, config

    def test_pipeline_instantiation(self):
        pipeline, _, _ = self._make_pipeline()
        assert pipeline.config.full_table_name == "raw.bronze.events"

    def test_pipeline_stores_spark(self):
        spark = MagicMock()
        pipeline = BronzeIngestionPipeline(spark, make_ingestion_config())
        assert pipeline.spark is spark

    def test_ensure_table_calls_sql(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline._ensure_table_exists()
        spark.sql.assert_called_once()

    def test_ensure_table_sql_contains_create_if_not_exists(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline._ensure_table_exists()
        sql = spark.sql.call_args[0][0]
        assert "CREATE TABLE IF NOT EXISTS" in sql

    def test_ensure_table_sql_references_target_table(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline._ensure_table_exists()
        sql = spark.sql.call_args[0][0]
        assert "raw.bronze.events" in sql

    def test_ensure_table_uses_delta(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline._ensure_table_exists()
        sql = spark.sql.call_args[0][0]
        assert "USING DELTA" in sql

    def test_ensure_table_partitioned_by_ingestion_date(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline._ensure_table_exists()
        sql = spark.sql.call_args[0][0]
        assert "PARTITIONED BY" in sql
        assert "_ingestion_date" in sql

    def test_ensure_table_enables_cdf(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline._ensure_table_exists()
        sql = spark.sql.call_args[0][0]
        assert "enableChangeDataFeed" in sql

    def test_upsert_batch_deduplicates(self):
        pipeline, spark, _ = self._make_pipeline()
        batch_df = MagicMock()
        metadata_df = MagicMock()
        batch_df.withColumns.return_value = metadata_df
        dedup_df = MagicMock()
        metadata_df.dropDuplicates.return_value = dedup_df
        dedup_df.count.return_value = 100
        filter_df = MagicMock()
        dedup_df.filter.return_value = filter_df
        filter_df.count.return_value = 98

        pipeline._upsert_batch(batch_df, batch_id=1)
        metadata_df.dropDuplicates.assert_called_once_with(["event_id"])

    def test_upsert_batch_creates_temp_view(self):
        pipeline, spark, _ = self._make_pipeline()
        batch_df = MagicMock()
        metadata_df = MagicMock()
        batch_df.withColumns.return_value = metadata_df
        dedup_df = MagicMock()
        metadata_df.dropDuplicates.return_value = dedup_df
        dedup_df.count.return_value = 10
        filter_df = MagicMock()
        dedup_df.filter.return_value = filter_df
        filter_df.count.return_value = 10

        pipeline._upsert_batch(batch_df, batch_id=1)
        dedup_df.createOrReplaceTempView.assert_called_once_with("_bronze_batch")

    def test_upsert_batch_calls_merge_sql(self):
        pipeline, spark, _ = self._make_pipeline()
        batch_df = MagicMock()
        metadata_df = MagicMock()
        batch_df.withColumns.return_value = metadata_df
        dedup_df = MagicMock()
        metadata_df.dropDuplicates.return_value = dedup_df
        dedup_df.count.return_value = 10
        filter_df = MagicMock()
        dedup_df.filter.return_value = filter_df
        filter_df.count.return_value = 10

        pipeline._upsert_batch(batch_df, batch_id=1)
        sql = spark.sql.call_args[0][0]
        assert "MERGE INTO" in sql
        assert "raw.bronze.events" in sql

    def test_upsert_batch_merge_handles_matched_and_unmatched(self):
        pipeline, spark, _ = self._make_pipeline()
        batch_df = MagicMock()
        metadata_df = MagicMock()
        batch_df.withColumns.return_value = metadata_df
        dedup_df = MagicMock()
        metadata_df.dropDuplicates.return_value = dedup_df
        dedup_df.count.return_value = 5
        filter_df = MagicMock()
        dedup_df.filter.return_value = filter_df
        filter_df.count.return_value = 5

        pipeline._upsert_batch(batch_df, batch_id=1)
        sql = spark.sql.call_args[0][0]
        assert "WHEN MATCHED" in sql
        assert "WHEN NOT MATCHED" in sql

    def test_run_optimize_calls_optimize(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline.run_optimize()
        assert spark.sql.call_count == 2
        optimize_sql = spark.sql.call_args_list[0][0][0]
        assert "OPTIMIZE" in optimize_sql

    def test_run_optimize_calls_vacuum(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline.run_optimize()
        vacuum_sql = spark.sql.call_args_list[1][0][0]
        assert "VACUUM" in vacuum_sql
        assert "RETAIN 168 HOURS" in vacuum_sql

    def test_run_optimize_zorders_by_event_type_and_user(self):
        pipeline, spark, _ = self._make_pipeline()
        pipeline.run_optimize()
        optimize_sql = spark.sql.call_args_list[0][0][0]
        assert "ZORDER BY" in optimize_sql
        assert "event_type" in optimize_sql
        assert "user_id" in optimize_sql


# ─────────────────────────────────────────────────────────────────────
# DatabricksCostMonitor tests (mocked Spark)
# ─────────────────────────────────────────────────────────────────────

class TestDatabricksCostMonitor:
    def _make_monitor(self, **kwargs):
        spark = MagicMock()
        config = make_monitor_config(**kwargs)
        return DatabricksCostMonitor(spark, config), spark

    def test_monitor_instantiation(self):
        monitor, _ = self._make_monitor()
        assert monitor.config.dbu_budget_per_cluster == 500.0

    def test_initial_alerts_empty(self):
        monitor, _ = self._make_monitor()
        assert monitor.alerts == []

    def test_send_slack_no_op_without_webhook(self):
        monitor, _ = self._make_monitor()
        alert = make_cost_alert()
        monitor._send_slack_alert([alert])  # should not raise

    def test_send_slack_no_op_for_empty_list(self):
        monitor, _ = self._make_monitor(slack_webhook_url="https://hooks.slack.com/test")
        with patch("urllib.request.urlopen") as mock_url:
            monitor._send_slack_alert([])
            mock_url.assert_not_called()

    def test_check_cluster_budgets_returns_list(self):
        monitor, spark = self._make_monitor()
        mock_df = MagicMock()
        mock_df.filter.return_value = mock_df
        mock_df.groupBy.return_value = mock_df
        mock_df.agg.return_value = mock_df
        mock_df.orderBy.return_value = mock_df
        mock_df.collect.return_value = []
        spark.table.return_value = mock_df
        with patch.object(monitor, "_load_usage", return_value=mock_df):
            result = monitor.check_cluster_budgets()
        assert isinstance(result, list)

    def test_check_zombie_clusters_returns_list(self):
        monitor, spark = self._make_monitor()
        mock_df = MagicMock()
        mock_df.filter.return_value = mock_df
        mock_df.select.return_value = mock_df
        mock_df.distinct.return_value = mock_df
        mock_df.groupBy.return_value = mock_df
        mock_df.agg.return_value = mock_df
        mock_df.join.return_value = mock_df
        mock_df.collect.return_value = []
        with patch.object(monitor, "_load_usage", return_value=mock_df):
            result = monitor.check_zombie_clusters()
        assert isinstance(result, list)

    def test_run_returns_empty_list_when_no_violations(self):
        monitor, _ = self._make_monitor()
        with patch.object(monitor, "check_cluster_budgets", return_value=[]):
            with patch.object(monitor, "check_zombie_clusters", return_value=[]):
                with patch.object(monitor, "check_team_budgets", return_value=[]):
                    result = monitor.run()
        assert result == []

    def test_run_calls_all_three_checks(self):
        monitor, _ = self._make_monitor()
        with patch.object(monitor, "check_cluster_budgets", return_value=[]) as m1:
            with patch.object(monitor, "check_zombie_clusters", return_value=[]) as m2:
                with patch.object(monitor, "check_team_budgets", return_value=[]) as m3:
                    monitor.run()
        m1.assert_called_once()
        m2.assert_called_once()
        m3.assert_called_once()

    def test_run_aggregates_all_alerts(self):
        monitor, _ = self._make_monitor()
        budget_alerts = [make_cost_alert("OVER_BUDGET")]
        zombie_alerts = [make_cost_alert("ZOMBIE_CLUSTER", dbu_usage=0, budget=0)]
        team_alerts   = [make_cost_alert("TEAM_OVERSPEND")]
        with patch.object(monitor, "check_cluster_budgets", return_value=budget_alerts):
            with patch.object(monitor, "check_zombie_clusters", return_value=zombie_alerts):
                with patch.object(monitor, "check_team_budgets", return_value=team_alerts):
                    with patch.object(monitor, "_send_slack_alert"):
                        with patch.object(monitor.spark, "createDataFrame") as mock_df:
                            mock_df.return_value.write.format.return_value.mode.return_value\
                                .option.return_value.saveAsTable = MagicMock()
                            result = monitor.run()
        assert len(result) == 3
        assert {a.alert_type for a in result} == {"OVER_BUDGET", "ZOMBIE_CLUSTER", "TEAM_OVERSPEND"}

    def test_send_slack_posts_to_webhook(self):
        monitor, _ = self._make_monitor(slack_webhook_url="https://hooks.slack.com/services/test")
        alert = make_cost_alert("OVER_BUDGET", dbu_usage=750, budget=500)
        mock_response = MagicMock()
        mock_response.__enter__ = MagicMock(return_value=mock_response)
        mock_response.__exit__ = MagicMock(return_value=False)
        mock_response.status = 200
        with patch("urllib.request.urlopen", return_value=mock_response) as mock_url:
            monitor._send_slack_alert([alert])
            mock_url.assert_called_once()
