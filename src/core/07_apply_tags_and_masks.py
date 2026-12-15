# Databricks notebook source
# MAGIC %md
# MAGIC # Step 7 - Apply results in Unity Catalog: tags and masks
# MAGIC
# MAGIC 1. **Tags** make every decision visible in Catalog Explorer:
# MAGIC
# MAGIC    | Result status | Tags set |
# MAGIC    |---|---|
# MAGIC    | `AUTO_APPLIED`, `STEWARD_APPROVED` | `classification`, `sensitivity`, `classification_rule` (rule ID), `classification_status` |
# MAGIC    | `PENDING_REVIEW` | `classification_status = pending_review`, `classification_candidate`; any old `classification` tag removed |
# MAGIC    | `UNCLASSIFIED`, `STEWARD_REJECTED` | old classification tags removed (only `classification_status` kept) |
# MAGIC
# MAGIC    Only applied labels carry the `classification` tag, so only they are protected by ABAC.
# MAGIC 2. **Masks**: behaviour depends on `masking_mode` in `gov.classification_config`:
# MAGIC    - `abac` (default): no per-column masks. Existing ones are **removed**, because a per-column mask conflicts
# MAGIC      with an ABAC policy on the same column. Protection is applied by tag-driven ABAC policies in **Step 8**.
# MAGIC    - `column_masks`: each row of `gov.protection_policy` becomes a mask function set on every column with that label.
# MAGIC    - `none`: tags only.
# MAGIC
# MAGIC **Exempt user.** If the person or service principal running the engine is masked, the next run of Step 5
# MAGIC samples `****` instead of real values and the SAMPLE_VALUE checks stop working. In production the engine runs as a
# MAGIC privileged principal. Here, `exempt_current_user = yes` keeps your own reads unmasked.
# MAGIC Set it to `no` to see masking on yourself.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
dbutils.widgets.dropdown("exempt_current_user", "yes", ["yes", "no"])
catalog = dbutils.widgets.get("catalog")
exempt_user = spark.sql("SELECT current_user()").first()[0] if dbutils.widgets.get("exempt_current_user") == "yes" else None
gov = f"{catalog}.gov"
cfg = {r.config_key: r.config_value for r in spark.table(f"{gov}.classification_config").collect()}
masking_mode = cfg.get("masking_mode", "column_masks")
print("masking_mode =", masking_mode)

def q(name):
    """Quote an identifier with backticks."""
    return f"`{name}`"

# COMMAND ----------

# MAGIC %md ## 1. Tags

# COMMAND ----------

results = spark.table(f"{gov}.classification_result").collect()
LABEL_TAGS = ["classification", "sensitivity", "classification_rule", "classification_candidate"]

def unset(target, keys):
    for k in keys:   # one key at a time: a missing key must not block the others
        try:
            spark.sql(f"{target} UNSET TAGS ('{k}')")
        except Exception:
            pass

counts = {}
for r in results:
    target = f"ALTER TABLE {r.table_full_name} ALTER COLUMN {q(r.column_name)}"
    st = r.classification_status
    if st in ("AUTO_APPLIED", "STEWARD_APPROVED"):
        unset(target, ["classification_candidate"])
        spark.sql(f"{target} SET TAGS ('classification' = '{r.class_id}', 'sensitivity' = '{r.sensitivity}', "
                  f"'classification_rule' = '{r.rule_id}', 'classification_status' = '{st.lower()}')")
    elif st == "PENDING_REVIEW":
        unset(target, ["classification", "sensitivity", "classification_rule"])
        spark.sql(f"{target} SET TAGS ('classification_status' = 'pending_review', "
                  f"'classification_candidate' = '{r.candidate_class_id}')")
    else:
        unset(target, LABEL_TAGS)
        spark.sql(f"{target} SET TAGS ('classification_status' = '{st.lower()}')")
    counts[st] = counts.get(st, 0) + 1
print("Tags written per status:", counts)

# COMMAND ----------

display(spark.sql(f"""
SELECT schema_name, table_name, column_name, tag_name, tag_value
FROM {catalog}.information_schema.column_tags
WHERE schema_name IN ('clinical', 'crm', 'manufacturing')
ORDER BY ALL"""))

# COMMAND ----------

# MAGIC %md ## 2. Per-column masks (masking_mode = column_masks) or cleanup for ABAC

# COMMAND ----------

SUPPORTED = {"STRING": ("STRING", "'****'"), "DATE": ("DATE", "CAST(NULL AS DATE)")}

if masking_mode == "abac":
    # Remove per-column masks left from earlier runs: they would conflict with ABAC policies
    for r in results:
        try:
            spark.sql(f"ALTER TABLE {r.table_full_name} ALTER COLUMN {q(r.column_name)} DROP MASK")
        except Exception:
            pass
    print("masking_mode = abac: per-column masks removed; run Step 8 to create ABAC policies")
elif masking_mode == "column_masks":
    exempt_sql = f" OR current_user() = '{exempt_user}'" if exempt_user else ""
    policies = spark.table(f"{gov}.protection_policy").where("action = 'MASK'").collect()
    for p in policies:
        for dtype, (sql_type, masked_value) in SUPPORTED.items():
            fn = f"{gov}.mask_{p.class_id.lower()}_{dtype.lower()}"
            spark.sql(f"""
                CREATE OR REPLACE FUNCTION {fn}(val {sql_type})
                RETURNS {sql_type}
                COMMENT 'Policy {p.policy_id}: {p.description}'
                RETURN CASE WHEN is_account_group_member('{p.allowed_group}'){exempt_sql} THEN val ELSE {masked_value} END""")

        cols = [r for r in results if r.class_id == p.class_id and r.classification_status in ("AUTO_APPLIED", "STEWARD_APPROVED")]
        for r in cols:
            base = r.data_type.split("(")[0]
            if base not in SUPPORTED:
                print(f"SKIP {r.column_path}: no mask function for type {r.data_type}")
                continue
            fn = f"{gov}.mask_{p.class_id.lower()}_{base.lower()}"
            spark.sql(f"ALTER TABLE {r.table_full_name} ALTER COLUMN {q(r.column_name)} SET MASK {fn}")
            print(f"MASK {r.column_path} -> {fn}")
else:
    print("masking_mode = none: masks skipped")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Remove all masks (run only when you want to reset)
# MAGIC ```python
# MAGIC for r in spark.table(f"{gov}.classification_result").collect():
# MAGIC     spark.sql(f"ALTER TABLE {r.table_full_name} ALTER COLUMN `{r.column_name}` DROP MASK")
# MAGIC ```
