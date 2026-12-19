"""Quality rules -> Spark SQL routing + Great Expectations suite, from one YAML file.

The typed DataFrame given to `route()` and `validate()` must carry, for every column used by a
`parseable` rule, its raw text in a column named `_raw_<column>`.
"""
from __future__ import annotations

import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

RULES_FILE = Path(os.environ.get("QUALITY_RULES", Path(__file__).resolve().parents[2]
                                  / "great_expectations" / "quality_rules.yml"))
KINDS = {"not_null", "regex", "between", "in_set", "parseable"}

# Great Expectations keeps ONE current context per process and is not thread-safe, while the
# silver and silver_zones queries run their micro-batches in parallel threads. So every suite
# shares a single ephemeral context, and building / validating is serialised by this lock.
_GX_LOCK = threading.RLock()
_GX_CTX = None


def _gx_context():
    global _GX_CTX
    if _GX_CTX is None:
        import logging
        import great_expectations as gx
        from great_expectations.data_context.types.base import ProgressBarsConfig
        for name in ("great_expectations", "posthog"):   # keep the job logs readable
            logging.getLogger(name).setLevel(logging.ERROR)
        _GX_CTX = gx.get_context(mode="ephemeral")
        _GX_CTX.variables.progress_bars = ProgressBarsConfig(globally=False)
    return _GX_CTX


@dataclass
class Suite:
    name: str
    rules: list[dict[str, Any]]
    max_rejection_rate: float
    _gx: Any = field(default=None, repr=False)

    # ---------------------------------------------------------------- Spark SQL
    @staticmethod
    def _passes(rule: dict) -> Column:
        c = F.col(rule["column"])
        kind = rule["kind"]
        if kind == "not_null":
            return c.isNotNull()
        if kind == "regex":
            return c.isNull() | c.cast("string").rlike(rule["pattern"])
        if kind == "between":
            return c.isNull() | c.between(rule["min"], rule["max"])
        if kind == "in_set":
            return c.isNull() | c.isin(rule["values"])
        if kind == "parseable":
            raw = F.trim(F.col(f"_raw_{rule['column']}"))
            return raw.isNull() | (raw == "") | raw.cast("double").isNotNull()
        raise ValueError(kind)

    def route(self, df: DataFrame) -> DataFrame:
        """Adds `failed_rules` (array of rule names, empty = valid) and helper columns for GE."""
        out = df
        for r in self.rules:
            if r["kind"] == "parseable":  # GE checks this helper column (in_set [True])
                out = out.withColumn(f"_ok_{r['name']}", self._passes(r))
        failed = F.array(*[F.when(~F.coalesce(self._passes(r), F.lit(False)), F.lit(r["name"]))
                           for r in self.rules])
        return out.withColumn("failed_rules", F.filter(failed, lambda x: x.isNotNull()))

    # ---------------------------------------------------------------- Great Expectations
    def _expectation(self, rule: dict):
        import great_expectations.expectations as gxe
        col, kind = rule["column"], rule["kind"]
        meta = {"rule": rule["name"]}
        if kind == "not_null":
            return gxe.ExpectColumnValuesToNotBeNull(column=col, meta=meta)
        if kind == "regex":
            return gxe.ExpectColumnValuesToMatchRegex(column=col, regex=rule["pattern"], meta=meta)
        if kind == "between":
            return gxe.ExpectColumnValuesToBeBetween(column=col, min_value=rule["min"],
                                                     max_value=rule["max"], meta=meta)
        if kind == "in_set":
            return gxe.ExpectColumnValuesToBeInSet(column=col, value_set=rule["values"], meta=meta)
        if kind == "parseable":
            return gxe.ExpectColumnValuesToBeInSet(column=f"_ok_{rule['name']}", value_set=[True],
                                                   meta=meta)
        raise ValueError(kind)

    def _batch_definition(self):
        if self._gx is None:
            import great_expectations as gx
            ctx = _gx_context()
            batch_def = (ctx.data_sources.add_spark(f"spark_{self.name}")
                         .add_dataframe_asset(self.name)
                         .add_batch_definition_whole_dataframe("micro_batch"))
            suite = ctx.suites.add(gx.ExpectationSuite(name=self.name))
            for r in self.rules:
                suite.add_expectation(self._expectation(r))
            self._gx = (batch_def, suite)
        return self._gx

    def validate(self, routed: DataFrame) -> dict[str, Any]:
        """Runs the GE suite on a routed micro-batch. Returns a JSON-serialisable summary."""
        with _GX_LOCK:
            batch_def, suite = self._batch_definition()
            res = batch_def.get_batch(batch_parameters={"dataframe": routed}).validate(suite)
        per_rule = {}
        for r in res.results:
            name = (r.expectation_config.meta or {}).get("rule", r.expectation_config.type)
            per_rule[name] = {"success": bool(r.success),
                              "unexpected": int(r.result.get("unexpected_count") or 0)}
        return {"suite": self.name, "ge_success": bool(res.success), "rules": per_rule}


def load_suites(path: Path = RULES_FILE) -> dict[str, Suite]:
    cfg = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    suites = {}
    for name, s in cfg["suites"].items():
        names = [r["name"] for r in s["rules"]]
        if len(names) != len(set(names)):
            raise ValueError(f"{name}: duplicate rule names")
        for r in s["rules"]:
            if r["kind"] not in KINDS:
                raise ValueError(f"{name}.{r['name']}: unknown kind {r['kind']}")
        suites[name] = Suite(name, s["rules"], float(s.get("max_rejection_rate", 0.05)))
    return suites