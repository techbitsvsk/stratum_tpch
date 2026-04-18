"""
Tests for airflow/plugins/spark_operators.py

All Airflow, Spark, and OpenLineage imports are patched so this suite runs
without a live Airflow installation or Spark cluster.

Coverage:
  - _source_to_ol()               — tpch and nessie source formats
  - _build_column_lineage_facet() — facet structure and field mapping
  - TpchGenerateOperator          — init, execute, OL facets
  - SparkJobOperator              — init, execute, OL facets on start + complete
"""

from __future__ import annotations

import sys
import types
from unittest.mock import MagicMock, patch, call


# ---------------------------------------------------------------------------
# Stub out Airflow + OpenLineage before any operator code is imported
# ---------------------------------------------------------------------------

def _make_airflow_stubs():
    airflow_pkg            = types.ModuleType("airflow")
    airflow_models         = types.ModuleType("airflow.models")
    airflow_providers      = types.ModuleType("airflow.providers")
    airflow_providers_ol   = types.ModuleType("airflow.providers.openlineage")
    airflow_providers_ol_e = types.ModuleType("airflow.providers.openlineage.extractors")
    airflow_providers_ol_b = types.ModuleType("airflow.providers.openlineage.extractors.base")

    class _BaseOperator:
        template_fields = ()
        def __init__(self, **kwargs):
            self.task_id = kwargs.get("task_id", "test_task")
        def execute(self, context):  # pragma: no cover
            raise NotImplementedError

    class _OperatorLineage:
        def __init__(self, inputs=None, outputs=None):
            self.inputs  = inputs or []
            self.outputs = outputs or []

    airflow_models.BaseOperator                                        = _BaseOperator
    airflow_providers_ol_b.OperatorLineage                             = _OperatorLineage

    ol_pkg     = types.ModuleType("openlineage")
    ol_client  = types.ModuleType("openlineage.client")
    ol_run     = types.ModuleType("openlineage.client.run")

    class _Dataset:
        def __init__(self, namespace, name, facets=None):
            self.namespace = namespace
            self.name      = name
            self.facets    = facets or {}

    ol_run.Dataset = _Dataset

    for name, mod in [
        ("airflow",                                              airflow_pkg),
        ("airflow.models",                                       airflow_models),
        ("airflow.providers",                                    airflow_providers),
        ("airflow.providers.openlineage",                        airflow_providers_ol),
        ("airflow.providers.openlineage.extractors",             airflow_providers_ol_e),
        ("airflow.providers.openlineage.extractors.base",        airflow_providers_ol_b),
        ("openlineage",                                          ol_pkg),
        ("openlineage.client",                                   ol_client),
        ("openlineage.client.run",                               ol_run),
    ]:
        sys.modules.setdefault(name, mod)


_make_airflow_stubs()

# Now safe to import the module under test.
# The plugins directory is not a package on sys.path by default; add it explicitly.
import os as _os
_PLUGINS_DIR = _os.path.join(_os.path.dirname(__file__), "..", "..", "airflow", "plugins")
sys.path.insert(0, _os.path.abspath(_PLUGINS_DIR))

from airflow.providers.openlineage.extractors.base import OperatorLineage  # noqa: E402
from openlineage.client.run import Dataset  # noqa: E402
import spark_operators as sop  # noqa: E402  (resolved from plugins dir)


# ---------------------------------------------------------------------------
# Helper: minimal fake task_instance
# ---------------------------------------------------------------------------

class _FakeTI:
    def __init__(self, xcom_data=None):
        self._xcom: dict = xcom_data or {}
        self._pushed: dict = {}

    def xcom_push(self, key, value):
        self._pushed[key] = value

    def xcom_pull(self, key, **_):
        return self._xcom.get(key)


# ===========================================================================
# _source_to_ol
# ===========================================================================

class TestSourceToOl:

    def test_tpch_source(self):
        result = sop._source_to_ol("tpch.orders", "o_orderkey")
        assert result["namespace"] == "tpch://raw"
        assert result["name"]      == "tpch/orders"
        assert result["field"]     == "o_orderkey"

    def test_nessie_silver_source(self):
        result = sop._source_to_ol("nessie.silver.orders", "o_total")
        assert result["namespace"].startswith("s3://")
        assert result["name"]  == "silver/orders"
        assert result["field"] == "o_total"

    def test_nessie_gold_source(self):
        result = sop._source_to_ol("nessie.gold.fact_orders", "revenue")
        assert result["name"]  == "gold/fact_orders"
        assert result["field"] == "revenue"

    def test_s3_namespace_uses_env_bucket(self):
        import os
        os.environ["MINIO_BUCKET"] = "mybucket"
        result = sop._source_to_ol("nessie.bronze.orders", "col")
        assert result["namespace"] == "s3://mybucket"
        os.environ["MINIO_BUCKET"] = "stratum"


# ===========================================================================
# _build_column_lineage_facet
# ===========================================================================

class TestBuildColumnLineageFacet:

    _LINEAGE = {
        "o_orderkey": [("tpch.orders", "o_orderkey")],
        "o_custkey":  [("tpch.orders", "o_custkey"), ("tpch.customer", "c_custkey")],
    }

    def test_top_level_key(self):
        facet = sop._build_column_lineage_facet(self._LINEAGE)
        assert "columnLineage" in facet

    def test_fields_present(self):
        facet = sop._build_column_lineage_facet(self._LINEAGE)
        fields = facet["columnLineage"]["fields"]
        assert "o_orderkey" in fields
        assert "o_custkey"  in fields

    def test_single_source_input_fields(self):
        facet = sop._build_column_lineage_facet(self._LINEAGE)
        inputs = facet["columnLineage"]["fields"]["o_orderkey"]["inputFields"]
        assert len(inputs) == 1
        assert inputs[0]["field"] == "o_orderkey"

    def test_multi_source_input_fields(self):
        facet = sop._build_column_lineage_facet(self._LINEAGE)
        inputs = facet["columnLineage"]["fields"]["o_custkey"]["inputFields"]
        assert len(inputs) == 2

    def test_schema_url_present(self):
        facet = sop._build_column_lineage_facet(self._LINEAGE)
        assert "_schemaURL" in facet["columnLineage"]

    def test_empty_lineage_returns_empty_fields(self):
        facet = sop._build_column_lineage_facet({})
        assert facet["columnLineage"]["fields"] == {}


# ===========================================================================
# TpchGenerateOperator
# ===========================================================================

class TestTpchGenerateOperator:

    def _make_op(self, **kwargs):
        return sop.TpchGenerateOperator(
            scale_factor=0.01,
            tables=["orders", "nation"],
            task_id="gen_test",
            **kwargs,
        )

    def test_init_stores_params(self):
        op = self._make_op()
        assert op.scale_factor == 0.01
        assert op.tables == ["orders", "nation"]

    def test_init_default_tables(self):
        op = sop.TpchGenerateOperator(task_id="t")
        assert len(op.tables) == 8  # all TPC-H tables

    def test_template_fields(self):
        assert "scale_factor" in sop.TpchGenerateOperator.template_fields
        assert "tables"       in sop.TpchGenerateOperator.template_fields

    def test_execute_calls_generate(self):
        op = self._make_op()
        fake_counts = {"orders": 1500, "nation": 25}
        ti = _FakeTI()
        ctx = {"task_instance": ti}

        fake_mod = MagicMock()
        fake_mod.generate.return_value = fake_counts
        with patch.dict(sys.modules, {"scripts": MagicMock(generate_tpch=fake_mod),
                                      "scripts.generate_tpch": fake_mod}):
            result = op.execute(ctx)

        assert result == fake_counts
        assert ti._pushed["row_counts"] == fake_counts

    def test_execute_pushes_xcom(self):
        op = self._make_op()
        ti = _FakeTI()
        fake_mod = MagicMock()
        fake_mod.generate.return_value = {"orders": 10}

        with patch.dict(sys.modules, {"scripts.generate_tpch": fake_mod}):
            op.execute({"task_instance": ti})

        assert "row_counts" in ti._pushed

    def test_ol_facets_on_complete_outputs(self):
        op = self._make_op()
        ti = _FakeTI()
        lineage = op.get_openlineage_facets_on_complete(ti)
        assert isinstance(lineage, OperatorLineage)
        assert len(lineage.outputs) == 2  # orders + nation
        names = {ds.name for ds in lineage.outputs}
        assert "raw/tpch/orders" in names
        assert "raw/tpch/nation" in names

    def test_ol_facets_on_complete_namespace(self):
        import os
        os.environ["MINIO_BUCKET"] = "stratum"
        op = self._make_op()
        lineage = op.get_openlineage_facets_on_complete(_FakeTI())
        for ds in lineage.outputs:
            assert ds.namespace == "s3://stratum"


# ===========================================================================
# SparkJobOperator
# ===========================================================================

class TestSparkJobOperator:

    def _make_op(self, **kwargs):
        return sop.SparkJobOperator(
            table_name="orders",
            job_module="bronze_ingest",
            lineage_const="BRONZE_COLUMN_LINEAGE",
            input_datasets=[("raw", "orders")],
            output_layer="bronze",
            task_id="bronze_orders",
            **kwargs,
        )

    def test_init_stores_params(self):
        op = self._make_op()
        assert op.table_name    == "orders"
        assert op.job_module    == "bronze_ingest"
        assert op.lineage_const == "BRONZE_COLUMN_LINEAGE"
        assert op.output_layer  == "bronze"
        assert op.input_datasets == [("raw", "orders")]

    def test_init_default_run_kwargs(self):
        op = self._make_op()
        assert op.run_kwargs == {}

    def test_init_custom_run_kwargs(self):
        op = self._make_op(run_kwargs={"scale_factor": 1.0})
        assert op.run_kwargs == {"scale_factor": 1.0}

    def test_template_fields(self):
        assert "table_name" in sop.SparkJobOperator.template_fields

    def test_execute_calls_module_run(self):
        op = self._make_op()
        ti = _FakeTI()
        ctx = {"task_instance": ti}

        fake_cfg    = MagicMock()
        fake_spark  = MagicMock()
        fake_module = MagicMock()
        fake_module.run.return_value = 1500

        with patch("spark.config.get_config", return_value=fake_cfg), \
             patch("spark.spark_factory.create_spark_session", return_value=fake_spark), \
             patch("importlib.import_module", return_value=fake_module) as mock_import:
            result = op.execute(ctx)

        mock_import.assert_called_once_with("spark.jobs.bronze_ingest")
        fake_module.run.assert_called_once_with(fake_spark, "orders")
        fake_spark.stop.assert_called_once()
        assert result == 1500

    def test_execute_stops_spark_on_exception(self):
        op = self._make_op()
        ti = _FakeTI()
        fake_spark  = MagicMock()
        fake_module = MagicMock()
        fake_module.run.side_effect = RuntimeError("boom")

        with patch("spark.config.get_config", return_value=MagicMock()), \
             patch("spark.spark_factory.create_spark_session", return_value=fake_spark), \
             patch("importlib.import_module", return_value=fake_module):
            try:
                op.execute({"task_instance": ti})
            except RuntimeError:
                pass

        fake_spark.stop.assert_called_once()

    def test_execute_pushes_xcom(self):
        op = self._make_op()
        ti = _FakeTI()
        fake_module = MagicMock()
        fake_module.run.return_value = 42

        with patch("spark.config.get_config", return_value=MagicMock()), \
             patch("spark.spark_factory.create_spark_session", return_value=MagicMock()), \
             patch("importlib.import_module", return_value=fake_module):
            op.execute({"task_instance": ti})

        assert ti._pushed["row_count"] == 42

    def test_execute_forwards_run_kwargs(self):
        op = self._make_op(run_kwargs={"scale_factor": 0.5})
        fake_module = MagicMock()
        fake_module.run.return_value = 10

        with patch("spark.config.get_config", return_value=MagicMock()), \
             patch("spark.spark_factory.create_spark_session", return_value=MagicMock()), \
             patch("importlib.import_module", return_value=fake_module):
            op.execute({"task_instance": _FakeTI()})

        fake_module.run.assert_called_once_with(
            fake_module.run.call_args[0][0],  # spark session (any)
            "orders",
            scale_factor=0.5,
        )

    def test_ol_facets_on_start_inputs(self):
        op = self._make_op()
        lineage = op.get_openlineage_facets_on_start()
        assert isinstance(lineage, OperatorLineage)
        assert len(lineage.inputs) == 1
        assert lineage.inputs[0].name == "raw/orders"

    def test_ol_facets_on_complete_output_name(self):
        op = self._make_op()
        fake_module = MagicMock()
        fake_module.BRONZE_COLUMN_LINEAGE = {
            "orders": {"o_orderkey": [("tpch.orders", "o_orderkey")]}
        }
        ti = _FakeTI({"row_count": 1500})

        with patch("importlib.import_module", return_value=fake_module):
            lineage = op.get_openlineage_facets_on_complete(ti)

        assert isinstance(lineage, OperatorLineage)
        assert len(lineage.outputs) == 1
        assert lineage.outputs[0].name == "bronze/orders"

    def test_ol_facets_on_complete_row_count_in_facets(self):
        op = self._make_op()
        fake_module = MagicMock()
        fake_module.BRONZE_COLUMN_LINEAGE = {"orders": {}}
        ti = _FakeTI({"row_count": 999})

        with patch("importlib.import_module", return_value=fake_module):
            lineage = op.get_openlineage_facets_on_complete(ti)

        stats = lineage.outputs[0].facets["outputStatistics"]
        assert stats["rowCount"] == 999

    def test_ol_facets_on_complete_includes_col_lineage_facet(self):
        op = self._make_op()
        fake_module = MagicMock()
        fake_module.BRONZE_COLUMN_LINEAGE = {
            "orders": {"o_orderkey": [("tpch.orders", "o_orderkey")]}
        }
        ti = _FakeTI({"row_count": 5})

        with patch("importlib.import_module", return_value=fake_module):
            lineage = op.get_openlineage_facets_on_complete(ti)

        assert "columnLineage" in lineage.outputs[0].facets

    def test_ol_facets_on_complete_no_col_lineage_when_table_missing(self):
        op = self._make_op()
        fake_module = MagicMock()
        fake_module.BRONZE_COLUMN_LINEAGE = {}  # table not declared
        ti = _FakeTI({"row_count": 0})

        with patch("importlib.import_module", return_value=fake_module):
            lineage = op.get_openlineage_facets_on_complete(ti)

        assert "columnLineage" not in lineage.outputs[0].facets

    def test_ol_facets_on_complete_missing_xcom_defaults_to_zero(self):
        op = self._make_op()
        fake_module = MagicMock()
        fake_module.BRONZE_COLUMN_LINEAGE = {"orders": {}}
        ti = _FakeTI()  # no row_count pushed

        with patch("importlib.import_module", return_value=fake_module):
            lineage = op.get_openlineage_facets_on_complete(ti)

        stats = lineage.outputs[0].facets["outputStatistics"]
        assert stats["rowCount"] == 0

    def test_ol_facets_on_complete_inputs_preserved(self):
        op = self._make_op()
        fake_module = MagicMock()
        fake_module.BRONZE_COLUMN_LINEAGE = {"orders": {}}
        ti = _FakeTI({"row_count": 1})

        with patch("importlib.import_module", return_value=fake_module):
            lineage = op.get_openlineage_facets_on_complete(ti)

        assert len(lineage.inputs) == 1
        assert lineage.inputs[0].name == "raw/orders"
