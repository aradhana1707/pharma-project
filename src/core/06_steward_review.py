# Databricks notebook source
# MAGIC %md
# MAGIC # Step 6 - Steward review
# MAGIC
# MAGIC The engine never guesses silently: anything below the auto-apply threshold, in conflict with its contract, or
# MAGIC contested by another rule lands here with its **rule ID, confidence and full explanation**.
# MAGIC
# MAGIC A data steward:
# MAGIC 1. Reads the queue below.
# MAGIC 2. Calls `approve(...)` or `reject(...)` (optionally choosing a different label).
# MAGIC 3. Re-runs Steps 5, 7 and 8 (or the job). Approved columns become `STEWARD_APPROVED`, get tags and protection;
# MAGIC    rejected ones become `STEWARD_REJECTED` and stay unlabelled. Decisions are kept on every later run.
# MAGIC
# MAGIC In production this would be a Databricks App or a ticketing integration; the table design stays the same.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
catalog = dbutils.widgets.get("catalog")
gov = f"{catalog}.gov"

from datetime import datetime

# COMMAND ----------

display(spark.sql(f"""
SELECT column_path, proposed_class_id, proposed_rule_id, confidence, reason_for_review, explanation, source
FROM {gov}.classification_review WHERE review_status = 'PENDING' ORDER BY column_path"""))

# COMMAND ----------

def _decide(column_path, status, class_id=None, comment=None, reviewer=None):
    """Record a steward decision on the latest PENDING request of a column."""
    reviewer = reviewer or spark.sql("SELECT current_user()").first()[0]
    rows, found = [], False
    for x in spark.table(f"{gov}.classification_review").collect():
        d = x.asDict()
        if d["column_path"] == column_path and d["review_status"] == "PENDING" and not found:
            d.update(review_status=status, reviewer=reviewer, review_comment=comment, reviewed_at=datetime.now(),
                     decided_class_id=(class_id or d["proposed_class_id"]) if status == "APPROVED" else None)
            found = True
        rows.append(d)
    if not found:
        raise ValueError(f"No PENDING review for {column_path}")
    schema = spark.table(f"{gov}.classification_review").schema
    spark.createDataFrame(rows, schema).write.mode("overwrite").saveAsTable(f"{gov}.classification_review")
    print(f"{status}: {column_path}" + (f" as {class_id}" if class_id else ""))

def approve(column_path, class_id=None, comment=None, reviewer=None):
    _decide(column_path, "APPROVED", class_id, comment, reviewer)

def reject(column_path, comment=None, reviewer=None):
    _decide(column_path, "REJECTED", None, comment, reviewer)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example decisions (edit, then run)
# MAGIC ```python
# MAGIC approve("crm.customer.col_17", comment="Confirmed: secondary personal email of the HCP")
# MAGIC approve("clinical.ae.ae_comment", comment="Free text can contain patient details")
# MAGIC approve("manufacturing.batch.site_code", class_id="INTERNAL", comment="Site codes are not IP; contract to be corrected")
# MAGIC reject("clinical.dm.subjid", comment="Study-local sequence number, cannot identify a subject alone")
# MAGIC ```

# COMMAND ----------

display(spark.sql(f"""
SELECT column_path, review_status, proposed_class_id, decided_class_id, reviewer, review_comment, reviewed_at
FROM {gov}.classification_review WHERE review_status <> 'PENDING' ORDER BY reviewed_at DESC"""))
