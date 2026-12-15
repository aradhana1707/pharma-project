# Databricks notebook source
# MAGIC %md
# MAGIC # Step 9 - Validate the implementation
# MAGIC
# MAGIC Automated checks that the core works as designed. Results go to `gov.validation_report`, and the notebook
# MAGIC **fails** if any check fails, so a scheduled job turns red.
# MAGIC
# MAGIC | Category | What is proven |
# MAGIC |---|---|
# MAGIC | `INTEGRITY` | one result per column; statuses, thresholds and review queue are consistent |
# MAGIC | `INPUTS` | metadata, contracts and selected samples were **actually used**; only selected columns were sampled; no raw values stored |
# MAGIC | `EXPLAIN` | every decision has a rule ID, version, evidence rows and a readable explanation |
# MAGIC | `EXPECTED` | known cases in the synthetic data get the expected label, rule and status |
# MAGIC | `UNITY_CATALOG` | tags in Unity Catalog match the results; masks / ABAC policies are in the expected state |
# MAGIC
# MAGIC Status: `PASS`, `FAIL`, `WARN` (a prerequisite outside the code, e.g. ABAC not enabled) or `SKIP` (not applicable).

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
dbutils.widgets.dropdown("fail_on_error", "yes", ["yes", "no"])
catalog = dbutils.widgets.get("catalog")
gov = f"{catalog}.gov"

import re
from pyspark.sql import functions as F

cfg = {r.config_key: r.config_value for r in spark.table(f"{gov}.classification_config").collect()}
AUTO_T, REVIEW_T = float(cfg["auto_apply_threshold"]), float(cfg["review_threshold"])
SAMPLE_SIZE = int(cfg["sample_size"])

inventory = spark.table(f"{gov}.column_inventory").collect()
results = spark.table(f"{gov}.classification_result").collect()
res = {r.column_path: r for r in results}
run_id = results[0].run_id if results else None
evidence = spark.table(f"{gov}.classification_evidence").collect()
rules = {r.rule_id: r for r in spark.table(f"{gov}.attribute_rule").collect()}
review = spark.table(f"{gov}.classification_review").collect()
contract = spark.table(f"{gov}.contract_attribute").where("declared_class_id IS NOT NULL").collect()

report = []
def check(check_id, category, description, ok, detail="", warn_only=False):
    status = "PASS" if ok else ("WARN" if warn_only else "FAIL")
    report.append((check_id, category, description, status, str(detail)[:1000]))

def skip(check_id, category, description, detail):
    report.append((check_id, category, description, "SKIP", str(detail)[:1000]))

ev_by_pair = {}
for e in evidence:
    ev_by_pair.setdefault((e.column_path, e.rule_id), []).append(e)

# COMMAND ----------

# MAGIC %md ## Integrity

# COMMAND ----------

inv_paths = {r.column_path for r in inventory}
check("C01", "INTEGRITY", "Exactly one result per inventory column",
      inv_paths == set(res) and len(results) == len(res),
      f"inventory={len(inv_paths)} results={len(results)} missing={sorted(inv_paths - set(res))[:5]}")

bad = [r.column_path for r in results if r.classification_status == "AUTO_APPLIED" and r.confidence < AUTO_T]
check("C02", "INTEGRITY", f"AUTO_APPLIED only at confidence >= {AUTO_T}", not bad, bad[:5])

bad = [r.column_path for r in results if r.classification_status == "PENDING_REVIEW"
       and r.confidence < REVIEW_T and r.rule_id != "SYS_CONTRACT_ONLY" and not r.contract_class and not r.competing_rule_id]
check("C03", "INTEGRITY", f"PENDING_REVIEW only at confidence >= {REVIEW_T} (or conflict)", not bad, bad[:5])

expected_review = {"AUTO_APPLIED": "NOT_REQUIRED", "UNCLASSIFIED": "NOT_REQUIRED", "PENDING_REVIEW": "PENDING",
                   "STEWARD_APPROVED": "APPROVED", "STEWARD_REJECTED": "REJECTED"}
bad = [r.column_path for r in results if expected_review.get(r.classification_status) != r.review_status]
check("C04", "INTEGRITY", "classification_status and review_status agree", not bad, bad[:5])

bad = [r.column_path for r in results if (r.class_id is not None) != (r.classification_status in ("AUTO_APPLIED", "STEWARD_APPROVED"))]
check("C05", "INTEGRITY", "Only AUTO_APPLIED / STEWARD_APPROVED columns carry a label", not bad, bad[:5])

pending_queue = {x.column_path for x in review if x.review_status == "PENDING"}
bad = [r.column_path for r in results if r.classification_status == "PENDING_REVIEW" and r.column_path not in pending_queue]
check("C06", "INTEGRITY", "Every PENDING_REVIEW column is in the review queue", not bad, bad[:5])

decisions = {}
for x in sorted([x for x in review if x.review_status in ("APPROVED", "REJECTED")], key=lambda x: x.reviewed_at):
    decisions[x.column_path] = x
bad = []
for path, d in decisions.items():
    r = res.get(path)
    want = "STEWARD_APPROVED" if d.review_status == "APPROVED" else "STEWARD_REJECTED"
    if r is None or r.classification_status != want or (want == "STEWARD_APPROVED" and r.class_id != (d.decided_class_id or d.proposed_class_id)):
        bad.append(path)
check("C07", "INTEGRITY", "Steward decisions are applied by the engine", not bad,
      f"{len(decisions)} decisions; mismatched: {bad[:5]}" if decisions else "no decisions recorded yet")

# COMMAND ----------

# MAGIC %md ## Inputs actually used

# COMMAND ----------

types = {e.check_type for e in evidence}
check("I01", "INPUTS", "Metadata is an input (METADATA_NAME / METADATA_TYPE evidence exists)",
      {"METADATA_NAME", "METADATA_TYPE"} <= types, sorted(types))
check("I02", "INPUTS", "Column comments are an input (a METADATA_COMMENT check passed)",
      any(e.check_type == "METADATA_COMMENT" and e.passed for e in evidence),
      "comment_pattern rules exist but none matched" if any(r.comment_pattern for r in rules.values()) else "no comment rules",
      warn_only=True)

declared_existing = [c for c in contract if c.column_path in inv_paths]
bad = [c.column_path for c in declared_existing
       if not any(e.check_type == "CONTRACT" and e.column_path == c.column_path for e in evidence)]
check("I03", "INPUTS", "Contracts are an input (every declared, existing column has CONTRACT evidence)",
      declared_existing and not bad, f"{len(declared_existing)} declared columns; missing evidence: {bad[:5]}")

samples = [e for e in evidence if e.check_type == "SAMPLE_VALUE"]
check("I04", "INPUTS", "Sample values are an input (SAMPLE_VALUE evidence exists)", bool(samples), f"{len(samples)} sample checks")

bad = []
for e in samples:
    rule = rules.get(e.rule_id)
    if rule is None or rule.value_pattern is None or rule.sample_scope == "NONE":
        bad.append(f"{e.column_path}/{e.rule_id}: rule does not allow sampling")
    elif rule.sample_scope == "NAME_MATCH" and not any(
            x.check_type in ("METADATA_NAME", "METADATA_COMMENT") and x.passed for x in ev_by_pair[(e.column_path, e.rule_id)]):
        bad.append(f"{e.column_path}/{e.rule_id}: sampled without a metadata match")
not_sampled_rules = [rid for rid, r in rules.items() if r.sample_scope == "NONE"]
check("I05", "INPUTS", "Only selected columns were sampled (sample_scope respected)", not bad,
      bad[:5] or f"rules never sampling: {not_sampled_rules}")

log = spark.table(f"{gov}.sample_log").where(F.col("run_id") == run_id).collect()
check("I06", "INPUTS", f"Samples limited to sample_size ({SAMPLE_SIZE}) rows per table",
      bool(log) and all(l.rows_sampled <= SAMPLE_SIZE for l in log),
      [(l.table_full_name, l.rows_sampled, l.sampled_columns) for l in log][:5])

bad = [e.observed for e in samples if not re.fullmatch(r"\d+ of \d+ matched \([\d.]+%\)", e.observed or "")]
check("I07", "INPUTS", "No raw sample values stored in evidence (counts only)", not bad, bad[:3])

# COMMAND ----------

# MAGIC %md ## Explainability

# COMMAND ----------

decided = [r for r in results if r.rule_id]
bad = [r.column_path for r in decided if not ev_by_pair.get((r.column_path, r.rule_id))]
check("E01", "EXPLAIN", "Every proposed label has evidence rows for its rule", not bad, bad[:5])

bad = [r.column_path for r in decided
       if not (r.explanation and r.rule_id in r.explanation and "Evidence:" in r.explanation and "Decision:" in r.explanation)]
check("E02", "EXPLAIN", "Every explanation names the rule, its evidence and the decision", not bad, bad[:5])

bad = [r.column_path for r in decided if r.rule_version is None or (r.rule_id != "SYS_CONTRACT_ONLY" and r.rule_id not in rules)]
check("E03", "EXPLAIN", "Every rule ID resolves to a versioned rule in gov.attribute_rule", not bad, bad[:5])

bad = [r.column_path for r in results if not r.decision_reason]
check("E04", "EXPLAIN", "Every column, labelled or not, has a decision reason", not bad, bad[:5])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Expected outcomes on the synthetic data
# MAGIC Columns that a steward has since decided are skipped: their outcome is the steward's.

# COMMAND ----------

expected = [
    # column_path, candidate label, winning rule, status, what it proves
    ("clinical.dm.usubjid", "PHI", "AR_SUBJECT_ID", "AUTO_APPLIED", "metadata + contract + sample agree"),
    ("clinical.dm.brthdtc", "PHI", "AR_BIRTH_DATE", "AUTO_APPLIED", "metadata + contract, no sampling needed"),
    ("clinical.ae.aesev", "PHI", "AR_HEALTH_EVENT", "AUTO_APPLIED", "recognised from the column COMMENT only"),
    ("crm.customer.contact_email", "PII", "AR_EMAIL", "AUTO_APPLIED", "name + type + sample"),
    ("crm.customer.col_17", "PII", "AR_EMAIL", "PENDING_REVIEW", "found by SAMPLE values only, sent to review"),
    ("crm.customer.email_opt_in", "PII", "AR_EMAIL", "UNCLASSIFIED", "name matched but BOOLEAN type failed"),
    ("clinical.dm.subjid", "PHI", "AR_SUBJECT_ID", "PENDING_REVIEW", "name matched, sample did not confirm"),
    ("manufacturing.batch.site_code", "INTERNAL", "AR_SITE", "PENDING_REVIEW", "CONTRACT conflict (contract says CONF_IP)"),
    ("manufacturing.batch.batch_date", "INTERNAL", "SYS_CONTRACT_ONLY", "PENDING_REVIEW", "label from the contract alone"),
    ("manufacturing.batch.compound_code", "CONF_IP", "AR_COMPOUND_CODE", "AUTO_APPLIED", "all inputs agree"),
    ("clinical.dm.sex", None, None, "UNCLASSIFIED", "no rule covers it (the KG layer can suggest one)"),
]
for i, (path, label, rule, status, why) in enumerate(expected, 1):
    cid, desc = f"X{i:02d}", f"{path}: {why}"
    r = res.get(path)
    if r is None:
        check(cid, "EXPECTED", desc, False, "column missing from results")
    elif path in decisions:
        skip(cid, "EXPECTED", desc, f"steward decided: {r.classification_status}")
    else:
        got = (r.candidate_class_id, r.rule_id, r.classification_status)
        check(cid, "EXPECTED", desc, got == (label, rule, status), f"expected {(label, rule, status)} got {got}")

# COMMAND ----------

# MAGIC %md ## Unity Catalog state (tags, masks, ABAC)

# COMMAND ----------

def try_collect(sql):
    try:
        return spark.sql(sql).collect(), None
    except Exception as e:
        return None, str(e)[:300]

schemas = ",".join(f"'{s.strip()}'" for s in cfg["in_scope_schemas"].split(","))
tags, err = try_collect(f"""SELECT schema_name, table_name, column_name, tag_name, tag_value
    FROM {catalog}.information_schema.column_tags WHERE schema_name IN ({schemas})""")
if tags is None:
    skip("U01", "UNITY_CATALOG", "Column tags match classification results", f"column_tags not readable: {err}")
else:
    tag = {(f"{t.schema_name}.{t.table_name}.{t.column_name}", t.tag_name): t.tag_value for t in tags}
    bad = []
    for r in results:
        have = tag.get((r.column_path, "classification"))
        want = r.class_id if r.classification_status in ("AUTO_APPLIED", "STEWARD_APPROVED") else None
        if have != want:
            bad.append(f"{r.column_path}: tag={have} expected={want}")
        if r.rule_id and r.classification_status in ("AUTO_APPLIED", "STEWARD_APPROVED") \
                and tag.get((r.column_path, "classification_rule")) != r.rule_id:
            bad.append(f"{r.column_path}: classification_rule tag missing")
    check("U01", "UNITY_CATALOG", "Column tags match classification results (labels and rule IDs)", not bad, bad[:5])

mode = cfg.get("masking_mode", "column_masks")
masks, err = try_collect(f"""SELECT table_schema, table_name, column_name
    FROM {catalog}.information_schema.column_masks WHERE table_schema IN ({schemas})""")
if mode == "abac":
    if masks is None:
        skip("U02", "UNITY_CATALOG", "No per-column masks in ABAC mode", f"column_masks not readable: {err}")
    else:
        check("U02", "UNITY_CATALOG", "No per-column masks in ABAC mode (they would conflict)", not masks,
              [f"{m.table_schema}.{m.table_name}.{m.column_name}" for m in masks][:5])
    st, err = try_collect(f"SELECT policy_name, status, error FROM {gov}.abac_policy_status")
    if st is None:
        check("U03", "UNITY_CATALOG", "ABAC policies created", False, f"Step 8 has not run: {err}", warn_only=True)
    else:
        failed = [f"{s.policy_name}: {s.error}" for s in st if s.status != "CREATED"]
        check("U03", "UNITY_CATALOG", "ABAC policies created", st and not failed, failed[:3] or [s.policy_name for s in st],
              warn_only=True)
elif mode == "column_masks":
    if masks is None:
        skip("U02", "UNITY_CATALOG", "Per-column masks on labelled PHI/PII columns", f"column_masks not readable: {err}")
    else:
        masked = {f"{m.table_schema}.{m.table_name}.{m.column_name}" for m in masks}
        policies = {p.class_id for p in spark.table(f"{gov}.protection_policy").collect()}
        bad = [r.column_path for r in results if r.class_id in policies and r.data_type.split("(")[0] in ("STRING", "DATE")
               and r.column_path not in masked]
        check("U02", "UNITY_CATALOG", "Per-column masks on labelled PHI/PII columns", not bad, bad[:5])
    skip("U03", "UNITY_CATALOG", "ABAC policies created", "masking_mode = column_masks")
else:
    skip("U02", "UNITY_CATALOG", "Masks", "masking_mode = none")
    skip("U03", "UNITY_CATALOG", "ABAC policies created", "masking_mode = none")

# COMMAND ----------

# MAGIC %md ## Report

# COMMAND ----------

report_df = (spark.createDataFrame(report, "check_id string, category string, description string, status string, detail string")
             .withColumn("engine_run_id", F.lit(run_id)).withColumn("validated_at", F.current_timestamp()))
report_df.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{gov}.validation_report")
display(report_df.orderBy("category", "check_id"))

summary = {s: sum(1 for x in report if x[3] == s) for s in ("PASS", "FAIL", "WARN", "SKIP")}
print("SUMMARY:", summary)
for x in report:
    if x[3] in ("FAIL", "WARN"):
        print(f"{x[3]} {x[0]} {x[2]} -> {x[4]}")

if summary["FAIL"] and dbutils.widgets.get("fail_on_error") == "yes":
    raise Exception(f"Validation failed: {summary['FAIL']} check(s). See {gov}.validation_report")
