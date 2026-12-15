# Databricks notebook source
# MAGIC %md
# MAGIC # Step 5 - Attribute-rule classification engine (explainable)
# MAGIC
# MAGIC For every column x every active rule in `gov.attribute_rule`, the engine runs the rule's checks on the three inputs:
# MAGIC
# MAGIC | Check | Input | Passes when |
# MAGIC |---|---|---|
# MAGIC | `METADATA_NAME` | `gov.column_inventory` (Unity Catalog) | column name matches `name_pattern` |
# MAGIC | `METADATA_COMMENT` | `gov.column_inventory` | column comment matches `comment_pattern` |
# MAGIC | `METADATA_TYPE` | `gov.column_inventory` | data type is in `allowed_data_types` |
# MAGIC | `CONTRACT` | `gov.contract_attribute` (Step 3) | the contract declares the rule's label |
# MAGIC | `SAMPLE_VALUE` | sample of **selected** columns only (`sample_scope`) | match rate >= `min_match_rate` |
# MAGIC
# MAGIC A rule becomes a **candidate** for a column when its metadata or sample check passes; the contract adds weight.
# MAGIC Confidence = sum of the weights of passed checks (max 1.0). The best candidate wins (confidence, then priority).
# MAGIC If the contract declares a label and no rule matched, a `SYS_CONTRACT_ONLY` candidate is proposed for review.
# MAGIC
# MAGIC **Decision order:** steward decision > contract conflict > competing rule > thresholds.
# MAGIC
# MAGIC | Output | Content |
# MAGIC |---|---|
# MAGIC | `gov.classification_evidence` | one row per check per candidate: input, observed, expected, PASS/FAIL, weight |
# MAGIC | `gov.classification_result` | one row per column: label, **rule_id**, confidence, **explanation**, **classification_status**, **review_status** |
# MAGIC | `gov.classification_review` | review queue (`PENDING` rows added or refreshed; steward decisions kept) |
# MAGIC | `gov.sample_log` | which columns of which table were sampled, and how many rows |
# MAGIC | `*_history` tables | every run, for audit |
# MAGIC
# MAGIC No raw sample values are stored, only counts and match rates.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
catalog = dbutils.widgets.get("catalog")
gov = f"{catalog}.gov"

import uuid
from pyspark.sql import functions as F, Window

run_id = str(uuid.uuid4())[:8]
cfg = {r.config_key: r.config_value for r in spark.table(f"{gov}.classification_config").collect()}
SAMPLE_SIZE = int(cfg["sample_size"])
DEFAULT_RATE = float(cfg["default_min_match_rate"])
AUTO_T = float(cfg["auto_apply_threshold"])
REVIEW_T = float(cfg["review_threshold"])
CONTRACT_ONLY = float(cfg["contract_only_confidence"])
print(f"run_id={run_id} sample_size={SAMPLE_SIZE} auto>={AUTO_T} review>={REVIEW_T}")

inventory = (spark.table(f"{gov}.column_inventory")
             .select("column_path", "schema_name", "table_name", "column_name", "table_full_name", "data_type", "column_comment")
             .withColumn("base_type", F.regexp_extract("data_type", r"^([A-Z_]+)", 1)))
rules = spark.table(f"{gov}.attribute_rule").where("active")
contract = (spark.table(f"{gov}.contract_attribute").where("declared_class_id IS NOT NULL")
            .select("column_path", "contract_name", "declared_class_id"))

# COMMAND ----------

# MAGIC %md ## 1. Metadata and contract checks (all column x rule pairs)

# COMMAND ----------

pairs = (
    inventory.crossJoin(F.broadcast(rules))
    .where(F.col("schema_scope").isNull() | F.expr("schema_name rlike schema_scope"))
    .join(contract, "column_path", "left")
    .withColumn("name_pass", F.when(F.col("name_pattern").isNotNull(), F.expr("column_name rlike name_pattern")).otherwise(F.lit(False)))
    .withColumn("comment_pass", F.when(F.col("comment_pattern").isNotNull(),
                                       F.expr("coalesce(column_comment, '') rlike comment_pattern")).otherwise(F.lit(False)))
    .withColumn("metadata_pass", F.col("name_pass") | F.col("comment_pass"))
    .withColumn("type_checked", F.col("allowed_data_types").isNotNull())
    .withColumn("type_pass", F.when(F.col("type_checked"),
                                    F.array_contains(F.split(F.regexp_replace("allowed_data_types", " ", ""), ","), F.col("base_type"))))
    .withColumn("contract_pass", F.coalesce(F.col("declared_class_id") == F.col("class_id"), F.lit(False)))
    # Sample selection: only rules with a value pattern, only the columns their sample_scope selects
    .withColumn("sample_selected",
                F.col("value_pattern").isNotNull() & (
                    ((F.col("sample_scope") == "ALL_COLUMNS") & F.coalesce(F.col("type_pass"), F.lit(True))) |
                    ((F.col("sample_scope") == "NAME_MATCH") & F.col("metadata_pass"))))
    .withColumn("min_rate", F.coalesce(F.col("min_match_rate"), F.lit(DEFAULT_RATE)))
).cache()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Sample values (selected columns only)
# MAGIC One `LIMIT` sample per table, reading only the selected columns, and one aggregation for every (column, rule) pair.

# COMMAND ----------

selected = pairs.where("sample_selected").select("table_full_name", "column_path", "column_name", "rule_id", "value_pattern").collect()
by_table = {}
for r in selected:
    by_table.setdefault(r.table_full_name, []).append(r)

value_rows, log_rows = [], []
for table, items in by_table.items():
    cols = sorted({i.column_name for i in items})
    sample = spark.table(table).select(*[F.col(f"`{c}`") for c in cols]).limit(SAMPLE_SIZE)
    aggs = [F.count(F.lit(1)).alias("rows_sampled")]
    for k, i in enumerate(items):
        txt = F.col(f"`{i.column_name}`").cast("string")
        aggs += [F.count(txt).alias(f"n{k}"),
                 F.sum(F.when(txt.isNotNull() & txt.rlike(i.value_pattern), 1).otherwise(0)).alias(f"m{k}")]
    res = sample.agg(*aggs).first()
    for k, i in enumerate(items):
        n, m = res[f"n{k}"], res[f"m{k}"] or 0
        value_rows.append((i.column_path, i.rule_id, int(n), int(m), (m / n) if n else None))
    log_rows.append((run_id, table, ",".join(cols), int(res["rows_sampled"]), len(items)))

value_df = spark.createDataFrame(value_rows, "column_path string, rule_id string, sampled_values long, matched_values long, match_rate double")
(spark.createDataFrame(log_rows, "run_id string, table_full_name string, sampled_columns string, rows_sampled long, checks long")
      .withColumn("run_ts", F.current_timestamp())
      .write.mode("append").option("mergeSchema", "true").saveAsTable(f"{gov}.sample_log"))
print(f"Sampled {len(by_table)} tables, {len({r.column_path for r in selected})} columns, {len(selected)} (column, rule) checks")

# COMMAND ----------

# MAGIC %md ## 3. Candidates, confidence and evidence

# COMMAND ----------

def w(cond, weight):
    return F.when(cond, F.col(weight)).otherwise(F.lit(0.0))

checked = (
    pairs.join(value_df, ["column_path", "rule_id"], "left")
    .withColumn("value_pass", F.when(F.col("sample_selected"), F.coalesce(F.col("match_rate") >= F.col("min_rate"), F.lit(False))))
    # A rule must recognise the column itself (metadata or sample). The contract only adds weight to it;
    # a contract label with no matching rule is handled by SYS_CONTRACT_ONLY below.
    .withColumn("candidate", F.col("metadata_pass") | F.coalesce(F.col("value_pass"), F.lit(False)))
    .where("candidate")
    .withColumn("confidence", F.least(
        w(F.col("metadata_pass"), "weight_metadata") + w(F.coalesce(F.col("type_pass"), F.lit(False)), "weight_type") +
        w(F.coalesce(F.col("value_pass"), F.lit(False)), "weight_value") + w(F.col("contract_pass"), "weight_contract"),
        F.lit(1.0)))
)

def ev(order, check, source, observed, expected, passed, weight):
    return F.struct(F.lit(order).alias("check_order"), F.lit(check).alias("check_type"), source.alias("input_source"),
                    observed.alias("observed"), expected.alias("expected"), passed.alias("passed"),
                    F.round(weight, 2).alias("weight_awarded"))

evidence_array = F.array(
    F.when(F.col("name_pattern").isNotNull(), ev(1, "METADATA_NAME", F.lit("information_schema.columns"), F.col("column_name"),
           F.col("name_pattern"), F.col("name_pass"), w(F.col("name_pass"), "weight_metadata"))),
    F.when(F.col("comment_pattern").isNotNull(), ev(2, "METADATA_COMMENT", F.lit("information_schema.columns"),
           F.coalesce(F.col("column_comment"), F.lit("(no comment)")), F.col("comment_pattern"), F.col("comment_pass"),
           w(F.col("comment_pass") & ~F.col("name_pass"), "weight_metadata"))),
    F.when(F.col("type_checked"), ev(3, "METADATA_TYPE", F.lit("information_schema.columns"), F.col("data_type"),
           F.concat(F.lit("one of "), F.col("allowed_data_types")), F.col("type_pass"), w(F.col("type_pass"), "weight_type"))),
    F.when(F.col("declared_class_id").isNotNull(), ev(4, "CONTRACT", F.concat(F.lit("contract "), F.col("contract_name")),
           F.concat(F.lit("declares "), F.col("declared_class_id")), F.concat(F.lit("declares "), F.col("class_id")),
           F.col("contract_pass"), w(F.col("contract_pass"), "weight_contract"))),
    F.when(F.col("sample_selected"), ev(5, "SAMPLE_VALUE", F.concat(F.lit("sample, "), F.coalesce(F.col("sampled_values"), F.lit(0)),
           F.lit(" non-null values")),
           F.concat(F.coalesce(F.col("matched_values"), F.lit(0)), F.lit(" of "), F.coalesce(F.col("sampled_values"), F.lit(0)),
                    F.lit(" matched ("),
                    F.coalesce(F.round(F.col("match_rate") * 100, 1), F.lit(0)), F.lit("%)")),
           F.concat(F.col("value_pattern"), F.lit(" in >= "), F.round(F.col("min_rate") * 100, 0), F.lit("%")),
           F.col("value_pass"), w(F.col("value_pass"), "weight_value"))),
)

candidates = checked.select(
    "column_path", "rule_id", "rule_version", "attribute_name", "class_id", "priority", "confidence", "declared_class_id",
    F.filter(evidence_array, lambda x: x.isNotNull()).alias("evidence"))

# Contract declares a label, but no attribute rule of that label matched the column
contract_only = (
    contract.join(inventory.select("column_path"), "column_path")
    .join(candidates.where("class_id = declared_class_id").select("column_path").distinct(), "column_path", "left_anti")
    .select("column_path", F.lit("SYS_CONTRACT_ONLY").alias("rule_id"), F.lit(0).alias("rule_version"),
            F.lit("Declared in data contract").alias("attribute_name"), F.col("declared_class_id").alias("class_id"),
            F.lit(99).alias("priority"), F.lit(CONTRACT_ONLY).alias("confidence"), "declared_class_id",
            F.array(ev(4, "CONTRACT", F.concat(F.lit("contract "), F.col("contract_name")),
                       F.concat(F.lit("declares "), F.col("declared_class_id")), F.lit("no attribute rule matched"),
                       F.lit(True), F.lit(CONTRACT_ONLY))).alias("evidence")))

candidates = candidates.unionByName(contract_only).cache()

evidence = (candidates.select("column_path", "rule_id", "rule_version", "class_id", F.explode("evidence").alias("e"))
            .select("column_path", "rule_id", "rule_version", "class_id", "e.*")
            .withColumn("run_id", F.lit(run_id)).withColumn("run_ts", F.current_timestamp()))
evidence.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gov}.classification_evidence")
evidence.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{gov}.classification_evidence_history")
display(spark.table(f"{gov}.classification_evidence").orderBy("column_path", "rule_id", "check_order"))

# COMMAND ----------

# MAGIC %md ## 4. Decide: winner, conflicts, steward decisions, status

# COMMAND ----------

win = Window.partitionBy("column_path").orderBy(F.desc("confidence"), F.asc("priority"), F.asc("rule_id"))
ranked = candidates.withColumn("rnk", F.row_number().over(win))
best = ranked.where("rnk = 1").drop("rnk")
competing = (ranked.alias("o").join(best.select("column_path", F.col("class_id").alias("best_class")), "column_path")
             .where("o.class_id <> best_class")
             .groupBy("column_path").agg(F.max("confidence").alias("competing_confidence"),
                                         F.max_by("rule_id", "confidence").alias("competing_rule_id"),
                                         F.max_by("class_id", "confidence").alias("competing_class_id")))

def evidence_text(arr):
    return F.array_join(F.transform(F.array_sort(arr), lambda e: F.concat(
        e["check_type"], F.lit(" "), F.when(e["passed"], F.lit("PASS")).otherwise(F.lit("FAIL")),
        F.lit(" (+"), e["weight_awarded"].cast("string"), F.lit("): "), e["observed"], F.lit(" vs "), e["expected"])), "; ")

review_all = spark.table(f"{gov}.classification_review")
latest_decision = (review_all.where("review_status IN ('APPROVED', 'REJECTED')")
                   .withColumn("r", F.row_number().over(Window.partitionBy("column_path").orderBy(F.desc("reviewed_at"))))
                   .where("r = 1")
                   .select("column_path", F.col("review_status").alias("decision"),
                           F.coalesce("decided_class_id", "proposed_class_id").alias("decided_class"), "reviewer", "review_comment",
                           F.col("proposed_rule_id").alias("decision_rule_id")))
master = spark.table(f"{gov}.classification_master").select("class_id", "sensitivity")
contract_cols = contract.select("column_path", F.col("declared_class_id").alias("contract_class"), "contract_name")

r = (inventory.select("column_path", "schema_name", "table_name", "column_name", "table_full_name", "data_type")
     .join(best.select("column_path", "rule_id", "rule_version", "attribute_name", F.col("class_id").alias("candidate_class_id"),
                       "confidence", F.col("evidence")), "column_path", "left")
     .join(competing, "column_path", "left")
     .join(contract_cols, "column_path", "left")
     .join(latest_decision, "column_path", "left")
     .withColumn("confidence", F.round(F.coalesce("confidence", F.lit(0.0)), 2)))

conf_txt = F.format_number(F.col("confidence"), 2)
r = (r
  .withColumn("contract_conflict", F.col("contract_class").isNotNull() & F.col("candidate_class_id").isNotNull()
              & (F.col("contract_class") != F.col("candidate_class_id")))
  .withColumn("competing", F.coalesce(F.col("competing_confidence") >= REVIEW_T, F.lit(False)))
  .withColumn("classification_status", F.expr(f"""CASE
      WHEN decision = 'APPROVED' THEN 'STEWARD_APPROVED'
      WHEN decision = 'REJECTED' THEN 'STEWARD_REJECTED'
      WHEN candidate_class_id IS NULL THEN 'UNCLASSIFIED'
      WHEN contract_conflict OR competing THEN 'PENDING_REVIEW'
      WHEN confidence >= {AUTO_T} THEN 'AUTO_APPLIED'
      WHEN confidence >= {REVIEW_T} THEN 'PENDING_REVIEW'
      ELSE 'UNCLASSIFIED' END"""))
  .withColumn("review_status", F.expr("""CASE classification_status
      WHEN 'STEWARD_APPROVED' THEN 'APPROVED' WHEN 'STEWARD_REJECTED' THEN 'REJECTED'
      WHEN 'PENDING_REVIEW' THEN 'PENDING' ELSE 'NOT_REQUIRED' END"""))
  .withColumn("decision_reason", F.when(F.col("decision").isNotNull(),
        F.concat(F.lit("Steward "), F.lower("decision"), F.lit(" proposal "), F.coalesce("decision_rule_id", F.lit("?")),
                 F.lit(" by "), F.coalesce("reviewer", F.lit("?")), F.lit(": "), F.coalesce("review_comment", F.lit(""))))
     .when(F.col("candidate_class_id").isNull(), F.lit("No attribute rule or contract matched"))
     .when(F.col("contract_conflict"), F.concat(F.lit("Contract "), F.col("contract_name"), F.lit(" declares "),
           F.col("contract_class"), F.lit(" but rule proposes "), F.col("candidate_class_id")))
     .when(F.col("competing"), F.concat(F.lit("Competing rule "), F.col("competing_rule_id"), F.lit(" proposes "),
           F.col("competing_class_id"), F.lit(" with confidence "), F.format_number("competing_confidence", 2)))
     .when(F.col("confidence") >= AUTO_T, F.concat(F.lit("Confidence "), conf_txt, F.lit(f" >= auto-apply threshold {AUTO_T}")))
     .when(F.col("confidence") >= REVIEW_T, F.concat(F.lit("Confidence "), conf_txt, F.lit(f" below auto-apply threshold {AUTO_T}")))
     .otherwise(F.concat(F.lit("Confidence "), conf_txt, F.lit(f" below review threshold {REVIEW_T}"))))
  .withColumn("class_id", F.expr("""CASE classification_status
      WHEN 'STEWARD_APPROVED' THEN decided_class WHEN 'AUTO_APPLIED' THEN candidate_class_id ELSE NULL END"""))
  .withColumn("explanation", F.when(F.col("rule_id").isNull(), F.col("decision_reason")).otherwise(F.concat(
        F.col("rule_id"), F.lit(" v"), F.col("rule_version"), F.lit(" '"), F.col("attribute_name"), F.lit("' -> "),
        F.col("candidate_class_id"), F.lit(", confidence "), conf_txt, F.lit(". Evidence: "), evidence_text(F.col("evidence")),
        F.lit(". Decision: "), F.col("decision_reason"))))
  .withColumn("inputs_used", F.array_sort(F.array_distinct(F.transform(F.coalesce(F.col("evidence"), F.array().cast(
        "array<struct<check_order:int,check_type:string,input_source:string,observed:string,expected:string,passed:boolean,weight_awarded:double>>")),
        lambda e: F.split(e["check_type"], "_")[0]))))
  .join(master, "class_id", "left")
  .withColumn("run_id", F.lit(run_id)).withColumn("run_ts", F.current_timestamp())
  .select("column_path", "schema_name", "table_name", "column_name", "table_full_name", "data_type",
          "class_id", "sensitivity", "candidate_class_id", "rule_id", "rule_version", "attribute_name", "confidence",
          "classification_status", "review_status", "decision_reason", "explanation", "inputs_used",
          "contract_class", "competing_rule_id", "run_id", "run_ts")
)

r.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gov}.classification_result")
spark.table(f"{gov}.classification_result").write.mode("append").option("mergeSchema", "true") \
    .saveAsTable(f"{gov}.classification_result_history")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Update the review queue
# MAGIC New `PENDING_REVIEW` columns get a `PENDING` row; existing `PENDING` rows get the latest proposal.
# MAGIC Columns that already have a steward decision are left alone.

# COMMAND ----------

from datetime import datetime

existing = spark.table(f"{gov}.classification_review").collect()
pending_now = {x.column_path: x for x in spark.table(f"{gov}.classification_result")
               .where("classification_status = 'PENDING_REVIEW'").collect()}
decided = {x.column_path for x in existing if x.review_status in ("APPROVED", "REJECTED")}
now = datetime.now()

rows, seen = [], set()
for x in existing:
    if x.review_status == "PENDING" and x.source == "ENGINE" and x.column_path in pending_now:
        p = pending_now[x.column_path]
        rows.append(x.asDict() | dict(proposed_class_id=p.candidate_class_id, proposed_rule_id=p.rule_id, confidence=p.confidence,
                                      explanation=p.explanation, reason_for_review=p.decision_reason))
    elif x.review_status == "PENDING" and x.source == "ENGINE":
        continue            # no longer needs review (e.g. a rule changed): drop the stale request
    else:
        rows.append(x.asDict())
    seen.add(x.column_path)
for path, p in pending_now.items():
    if path not in seen and path not in decided:
        rows.append(dict(column_path=path, proposed_class_id=p.candidate_class_id, proposed_rule_id=p.rule_id,
                         confidence=p.confidence, explanation=p.explanation, reason_for_review=p.decision_reason,
                         source="ENGINE", review_status="PENDING", decided_class_id=None, reviewer=None,
                         review_comment=None, created_run_id=run_id, created_at=now, reviewed_at=None))

review_schema = spark.table(f"{gov}.classification_review").schema
spark.createDataFrame(rows, review_schema).write.mode("overwrite").saveAsTable(f"{gov}.classification_review")

# COMMAND ----------

display(spark.sql(f"""
SELECT column_path, class_id, rule_id, confidence, classification_status, review_status, explanation
FROM {gov}.classification_result ORDER BY classification_status, column_path"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT classification_status, review_status, count(*) AS columns
FROM {gov}.classification_result GROUP BY ALL ORDER BY ALL"""))
