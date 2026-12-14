"""Spark job code for Databricks: generated from templates with the fixes a layout diagnosis calls for (salting, broadcast
joins, AQE and shuffle sizing, repartitioning before writes, OPTIMIZE / ZORDER), and a checker for any job code, whether
generated here or written by the agent: safety (shell, eval, secrets, destructive SQL) and Spark anti-patterns
(collect / toPandas on big data, single-task writes, Python UDFs, cross joins, counts in loops, ...)."""

from __future__ import annotations

import ast
import json
import re
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
TABLE = re.compile(r"^(`?[A-Za-z0-9_\-]+`?\.){0,2}`?[A-Za-z0-9_\-]+`?$")
PATHLIKE = re.compile(r"^(/|dbfs:/|abfss://|s3a?://|gs://)[^'\"\n;]+$")
AGGS = {"sum", "avg", "mean", "count", "max", "min"}


class SparkJobSpec(BaseModel):
    kind: Literal["aggregate", "join", "compact", "repartition"] = Field(description="aggregate: group + measures; join: fact + dimension; "
                                                                                     "compact: OPTIMIZE small files; repartition: rewrite with a better layout")
    source: str = Field(description="Source table (catalog.schema.table) or a Delta path (/Volumes/..., abfss://...)")
    target: str | None = Field(default=None, description="Target table or Delta path (not needed for compact)")
    keys: list[str] = Field(default_factory=list, description="Group-by / join keys")
    measures: dict[str, str] = Field(default_factory=dict, description="column -> sum | avg | count | max | min (aggregate)")
    dim: str | None = Field(default=None, description="Dimension table or path (join)")
    join_type: Literal["inner", "left", "right", "full"] = "left"
    filter: str | None = Field(default=None, description="Optional SQL predicate on the source, e.g. \"week_ending >= '2024-01-01'\"")
    partition_by: list[str] = Field(default_factory=list, description="Write partition columns (low cardinality: date / region)")
    cluster_by: list[str] = Field(default_factory=list, description="ZORDER / clustering columns (the columns you filter on)")
    salt: int = Field(default=0, ge=0, le=128, description="Salt buckets for hot keys (0 = none)")
    broadcast: bool = Field(default=False, description="Broadcast the dimension (join): only when it is small (< ~100 MB)")
    shuffle_partitions: int | None = Field(default=None, ge=1, le=100000)
    mode: Literal["overwrite", "append", "merge"] = "overwrite"

    @field_validator("keys", "partition_by", "cluster_by")
    @classmethod
    def _cols(cls, v: list[str]) -> list[str]:
        bad = [c for c in v if not IDENT.match(c)]
        if bad:
            raise ValueError(f"not plain column names: {bad}")
        return v

    @field_validator("measures")
    @classmethod
    def _measures(cls, v: dict[str, str]) -> dict[str, str]:
        for c, a in v.items():
            if not IDENT.match(c) or a.lower() not in AGGS:
                raise ValueError(f"measure {c!r}: {a!r} (use a plain column and one of {sorted(AGGS)})")
        return {c: a.lower().replace("mean", "avg") for c, a in v.items()}

    @field_validator("source", "target", "dim")
    @classmethod
    def _table(cls, v: str | None) -> str | None:
        if v is not None and not (TABLE.match(v) or PATHLIKE.match(v)):
            raise ValueError(f"{v!r} is not a table name or a Delta path")
        return v

    @field_validator("filter")
    @classmethod
    def _filter(cls, v: str | None) -> str | None:
        if v and (";" in v or "--" in v or re.search(r"\b(drop|delete|insert|update|merge|alter|create)\b", v, re.I)):
            raise ValueError("the filter must be a plain predicate")
        return v


def _sql_ref(ref: str) -> str:
    return f"delta.`{ref}`" if PATHLIKE.match(ref) else ref


def _read(ref: str) -> str:
    return f"spark.read.format('delta').load({ref!r})" if PATHLIKE.match(ref) else f"spark.read.table({ref!r})"


def _agg_exprs(measures: dict[str, str], salted: bool) -> tuple[list[str], list[str], list[str]]:
    """(partial aggs, final aggs, post-select) — a two-phase aggregation when salted."""
    part, final, post = [], [], []
    for c, a in measures.items():
        if not salted:
            fn = "count" if a == "count" else a
            final.append(f"F.{fn}({c!r}).alias({(c + '_' + a)!r})")
            continue
        if a in ("sum", "count"):
            part.append(f"F.{a}({c!r}).alias({('_p_' + c + '_' + a)!r})")
            final.append(f"F.sum({('_p_' + c + '_' + a)!r}).alias({(c + '_' + a)!r})")
        elif a in ("max", "min"):
            part.append(f"F.{a}({c!r}).alias({('_p_' + c + '_' + a)!r})")
            final.append(f"F.{a}({('_p_' + c + '_' + a)!r}).alias({(c + '_' + a)!r})")
        else:  # avg = sum / count, combined after the salt is removed
            part += [f"F.sum({c!r}).alias({('_p_' + c + '_s')!r})", f"F.count({c!r}).alias({('_p_' + c + '_n')!r})"]
            final += [f"F.sum({('_p_' + c + '_s')!r}).alias({('_s_' + c)!r})", f"F.sum({('_p_' + c + '_n')!r}).alias({('_n_' + c)!r})"]
            post.append(c)
    return part, final, post


def generate(spec: SparkJobSpec, conf: dict[str, str] | None = None) -> dict[str, Any]:
    """PySpark code for the spec, plus a plain-words list of what it does and why."""
    explain: list[str] = []
    conf = dict(conf or {})
    if spec.shuffle_partitions:
        conf["spark.sql.shuffle.partitions"] = str(spec.shuffle_partitions)
    conf.setdefault("spark.sql.adaptive.enabled", "true")
    conf.setdefault("spark.sql.adaptive.skewJoin.enabled", "true")
    explain.append("Adaptive query execution on: Spark coalesces small shuffle partitions and splits skewed ones at run time.")
    if spec.shuffle_partitions:
        explain.append(f"{spec.shuffle_partitions} shuffle partitions (~128 MB each for this data) instead of the default 200.")
    L = [f"# Generated by TimeSeries Harness: {spec.kind} {spec.source}" + (f" -> {spec.target}" if spec.target else ""),
         "# Review it, then schedule it (or ask the agent to). Re-generate rather than hand-edit if the data changes shape.",
         "from pyspark.sql import SparkSession, functions as F", "", "spark = SparkSession.builder.getOrCreate()", "",
         f"CONF = {json.dumps(conf, indent=4, sort_keys=True)}", "for k, v in CONF.items():", "    try:", "        spark.conf.set(k, v)",
         "    except Exception as e:  # serverless allows only some settings; the job still runs", "        print(f'conf {k} not set here: {e}')", ""]
    keys = spec.keys
    if spec.kind == "compact":
        z = [c for c in spec.cluster_by if c not in spec.partition_by]
        ref = _sql_ref(spec.source)
        props = "'delta.autoOptimize.optimizeWrite' = 'true', 'delta.autoOptimize.autoCompact' = 'true'"
        L += [f"spark.sql({f'ALTER TABLE {ref} SET TBLPROPERTIES ({props})'!r})",
              f"spark.sql({('OPTIMIZE ' + ref + (' ZORDER BY (' + ', '.join(z) + ')' if z else ''))!r})",
              f"print(spark.sql({('DESCRIBE DETAIL ' + ref)!r}).select('numFiles', 'sizeInBytes').first())"]
        explain.append("Compacts small files into ~1 GB files (OPTIMIZE)" + (f", co-locating rows by {', '.join(z)} so filters on them skip files (ZORDER)." if z else "."))
        explain.append("Turns on optimized writes and auto compaction so new writes stop creating small files.")
        return {"language": "pyspark", "code": "\n".join(L) + "\n", "explain": explain}
    L.append(f"src = {_read(spec.source)}")
    if spec.filter:
        L.append(f"src = src.where({spec.filter!r})")
        explain.append(f"Filters the source first ({spec.filter}) so less data is shuffled.")
    if spec.kind == "aggregate":
        if not keys or not spec.measures:
            raise ValueError("aggregate needs keys and measures")
        part, final, post = _agg_exprs(spec.measures, spec.salt > 1)
        if spec.salt > 1:
            L += [f"SALT = {spec.salt}", "salted = src.withColumn('_salt', (F.rand(seed=7) * SALT).cast('int'))",
                  f"partial = salted.groupBy({', '.join(map(repr, keys))}, '_salt').agg({', '.join(part)})",
                  f"out = partial.groupBy({', '.join(map(repr, keys))}).agg({', '.join(final)})"]
            for c in post:
                L.append(f"out = out.withColumn({(c + '_avg')!r}, F.col({('_s_' + c)!r}) / F.col({('_n_' + c)!r})).drop({('_s_' + c)!r}, {('_n_' + c)!r})")
            explain.append(f"Hot keys: each key is first split over {spec.salt} random salt buckets and aggregated, then combined, so no single task "
                           "carries a whole hot key.")
        else:
            L.append(f"out = src.groupBy({', '.join(map(repr, keys))}).agg({', '.join(final)})")
    elif spec.kind == "join":
        if not keys or not spec.dim:
            raise ValueError("join needs keys and dim")
        L.append(f"dim = {_read(spec.dim)}")
        if spec.broadcast:
            L.append(f"out = src.join(F.broadcast(dim), on={keys!r}, how={spec.join_type!r})")
            explain.append("Broadcasts the small dimension to every task: the big table is never shuffled.")
        elif spec.salt > 1:
            L += [f"SALT = {spec.salt}", "src = src.withColumn('_salt', (F.rand(seed=7) * SALT).cast('int'))",
                  "dim = dim.crossJoin(spark.range(SALT).withColumnRenamed('id', '_salt').withColumn('_salt', F.col('_salt').cast('int')))",
                  f"out = src.join(dim, on={[*keys, '_salt']!r}, how={spec.join_type!r}).drop('_salt')"]
            explain.append(f"Salted join: hot keys on the big side are spread over {spec.salt} buckets and the dimension is replicated "
                           f"{spec.salt}× to match, so the hot keys are joined by {spec.salt} tasks instead of one.")
        else:
            L.append(f"out = src.join(dim, on={keys!r}, how={spec.join_type!r})")
    else:  # repartition
        L.append("out = src")
    if spec.kind != "compact":
        if not spec.target:
            raise ValueError("give a target table or path")
        n = spec.shuffle_partitions or 200
        if spec.partition_by:
            L.append(f"out = out.repartition({n}, {', '.join(map(repr, spec.partition_by))})")
            explain.append(f"Repartitions by {', '.join(spec.partition_by)} before writing: each table partition is written by a few tasks, "
                           "not by every task (which would create many small files).")
        is_path = bool(PATHLIKE.match(spec.target))
        if spec.mode == "merge":
            on = " AND ".join(f"t.{k} = s.{k}" for k in (keys or spec.partition_by))
            if not on:
                raise ValueError("merge needs keys")
            L += ["from delta.tables import DeltaTable", "",
                  f"tgt = DeltaTable.forPath(spark, {spec.target!r})" if is_path else f"tgt = DeltaTable.forName(spark, {spec.target!r})",
                  f"(tgt.alias('t').merge(out.alias('s'), {on!r}).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())"]
            explain.append(f"Upserts into {spec.target} on {', '.join(keys)} (MERGE): reruns do not duplicate rows.")
        else:
            w = f"out.write.format('delta').mode({spec.mode!r}).option('overwriteSchema', 'true')" if spec.mode == "overwrite" else f"out.write.format('delta').mode({spec.mode!r})"
            if spec.partition_by:
                w += f".partitionBy({', '.join(map(repr, spec.partition_by))})"
            L.append(f"{w}.save({spec.target!r})" if is_path else f"{w}.saveAsTable({spec.target!r})")
        z = [c for c in spec.cluster_by if c not in spec.partition_by]
        tref = _sql_ref(spec.target)
        if z:
            L.append(f"spark.sql({('OPTIMIZE ' + tref + ' ZORDER BY (' + ', '.join(z) + ')')!r})")
            explain.append(f"Compacts the output and co-locates rows by {', '.join(z)} so later filters on them read less (ZORDER).")
        # Delta answers COUNT(*) from the log, so this does not re-run the pipeline
        L.append(f"print('rows in target:', spark.sql({('SELECT COUNT(*) AS n FROM ' + tref)!r}).first()['n'])")
    return {"language": "pyspark", "code": "\n".join(L) + "\n", "explain": explain}


# ============================================================================================ checking any job code
SECRET_PATTERNS = [(re.compile(r"dapi[0-9a-f]{32}"), "a Databricks personal access token"), (re.compile(r"AKIA[0-9A-Z]{16}"), "an AWS access key"),
                   (re.compile(r"(?i)\b(password|passwd|secret|token|api_key|account_key)\s*=\s*['\"][^'\"]{8,}['\"]"), "a hard-coded secret")]
BANNED_CALLS = {"os.system": "runs a shell command", "os.popen": "runs a shell command", "subprocess.run": "runs a program",
                "subprocess.Popen": "runs a program", "subprocess.call": "runs a program", "subprocess.check_output": "runs a program",
                "eval": "evaluates arbitrary code", "exec": "executes arbitrary code", "compile": "compiles arbitrary code",
                "__import__": "imports modules dynamically", "shutil.rmtree": "deletes folders"}
DESTRUCTIVE_CALLS = {"dbutils.fs.rm": "deletes files", "os.remove": "deletes a file", "os.unlink": "deletes a file", "os.rmdir": "deletes a folder"}


def _name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return f"{_name(node.value)}.{node.attr}"
    return ""


def check_code(code: str, language: str = "pyspark", allow_destructive: bool = False) -> dict[str, Any]:
    """Errors block a job; warnings and tips are shown with the code. Each finding has a line, a rule and a fix."""
    out: list[dict[str, Any]] = []

    def add(sev: str, line: int | None, rule: str, msg: str, fix: str = "") -> None:
        out.append({"severity": sev, "line": line, "rule": rule, "message": msg, "fix": fix})

    for i, ln in enumerate(code.splitlines(), 1):
        what = next((w for rx, w in SECRET_PATTERNS if rx.search(ln)), None)
        if what:
            add("error", i, "hardcoded_secret", f"line {i} contains {what}", "read it from a secret scope: dbutils.secrets.get(scope, key)")
    if language == "sql":
        for stmt in [s.strip() for s in code.split(";") if s.strip()]:
            low = re.sub(r"\s+", " ", stmt.lower())
            line = code[: code.find(stmt)].count("\n") + 1 if stmt in code else None
            if re.match(r"^(drop (table|schema|database|catalog)|truncate)\b", low) and not allow_destructive:
                add("error", line, "destructive_sql", f"'{stmt[:60]}' deletes data", "remove it, or allow destructive statements explicitly")
            if re.match(r"^delete from\b", low) and " where " not in low:
                add("error", line, "delete_without_where", "DELETE without WHERE empties the table", "add a WHERE clause")
            if re.search(r"\bselect \*", low):
                add("tip", line, "select_star", "SELECT * reads every column", "list the columns you need (Delta skips the rest)")
            if " cross join " in f" {low} ":
                add("warning", line, "cross_join", "CROSS JOIN multiplies rows", "join on keys")
        return _finish(out)
    try:
        tree = ast.parse(code)
    except SyntaxError as e:
        add("error", e.lineno, "syntax", f"not valid Python: {e.msg}", "fix the syntax")
        return _finish(out)
    has_unpersist = ".unpersist(" in code
    loops = [n for n in ast.walk(tree) if isinstance(n, (ast.For, ast.While))]
    in_loop = {id(x) for lp in loops for x in ast.walk(lp)}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        fn, line = _name(node.func), getattr(node, "lineno", None)
        attr = node.func.attr if isinstance(node.func, ast.Attribute) else fn
        if fn in BANNED_CALLS:
            add("error", line, "unsafe_call", f"{fn}() {BANNED_CALLS[fn]}", "jobs may only read and write data through Spark / SQL")
        elif fn in DESTRUCTIVE_CALLS and not allow_destructive:
            add("error", line, "destructive_call", f"{fn}() {DESTRUCTIVE_CALLS[fn]}", "remove it, or allow destructive statements explicitly")
        if attr == "collect" and not node.args:
            add("warning", line, "collect", ".collect() pulls every row to the driver (out-of-memory on big data)", "aggregate or .limit() first, or write the result")
        elif attr == "toPandas":
            add("warning", line, "to_pandas", ".toPandas() pulls the whole frame to the driver", "aggregate first, or use .limit()")
        elif attr in ("coalesce", "repartition") and len(node.args) == 1 and isinstance(node.args[0], ast.Constant) and node.args[0].value == 1:
            add("warning", line, "single_partition", f".{attr}(1) makes one task do all the work", "let AQE size partitions, or repartition by a column")
        elif attr == "udf" or fn in ("F.udf", "udf"):
            add("warning", line, "python_udf", "a Python UDF runs row by row outside the JVM", "use built-in functions (F.*) or a vectorised pandas_udf")
        elif attr == "crossJoin" and not (node.args and "range" in ast.unparse(node.args[0])):
            add("warning", line, "cross_join", ".crossJoin() multiplies rows", "join on keys (a cross join with spark.range for salting is fine)")
        elif attr == "groupByKey":
            add("warning", line, "group_by_key", "groupByKey shuffles every value", "use DataFrame groupBy().agg() or reduceByKey")
        elif attr == "count" and id(node) in in_loop:
            add("warning", line, "count_in_loop", ".count() inside a loop runs a full job every iteration", "count once, outside the loop")
        elif attr in ("cache", "persist") and not has_unpersist:
            add("tip", line, "cache_without_unpersist", f".{attr}() without .unpersist() keeps memory busy", "unpersist when done")
        elif attr == "option" and len(node.args) >= 2 and isinstance(node.args[0], ast.Constant) and node.args[0].value == "inferSchema":
            add("tip", line, "infer_schema", "inferSchema reads the data twice", "pass an explicit schema")
        elif attr == "set" and node.args and isinstance(node.args[0], ast.Constant) and node.args[0].value == "spark.sql.adaptive.enabled" \
                and len(node.args) > 1 and isinstance(node.args[1], ast.Constant) and str(node.args[1].value).lower() == "false":
            add("warning", line, "aqe_off", "turning AQE off loses run-time skew and partition handling", "keep spark.sql.adaptive.enabled = true")
    for i, ln in enumerate(code.splitlines(), 1):
        if re.search(r"\.write\b", ln) and ".mode(" not in ln and "writeStream" not in ln and ".mode(" not in code[code.find(ln):code.find(ln) + 400]:
            add("tip", i, "write_mode", "a write without .mode() fails when the target exists", "set .mode('overwrite'|'append') or MERGE")
    return _finish(out)


def _finish(out: list[dict[str, Any]]) -> dict[str, Any]:
    order = {"error": 0, "warning": 1, "tip": 2}
    out.sort(key=lambda f: (order[f["severity"]], f["line"] or 0))
    return {"ok": not any(f["severity"] == "error" for f in out), "errors": sum(f["severity"] == "error" for f in out),
            "warnings": sum(f["severity"] == "warning" for f in out), "findings": out}
