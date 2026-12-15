# Databricks notebook source
# MAGIC %md
# MAGIC # Step 8 - Apply security policies using ABAC (attribute-based access control)
# MAGIC
# MAGIC With per-column masks (Step 7, `column_masks` mode) someone must set a mask on **each column**.
# MAGIC With ABAC, you write **one policy per rule** and attach it to the catalog. Unity Catalog applies it to
# MAGIC every column whose **tags** match, now and in future:
# MAGIC
# MAGIC ```
# MAGIC classification engine ─► tag column  classification = PHI ─► ABAC policy "mask PHI outside phi_readers" applies automatically
# MAGIC ```
# MAGIC
# MAGIC So the classification **is** the access control: once a steward approves a label, protection follows with no extra work.
# MAGIC
# MAGIC | Policy (from `gov.abac_policy`) | Type | Matches columns tagged | Exempt group |
# MAGIC |---|---|---|---|
# MAGIC | `abac_mask_phi` | Column mask | `classification = PHI` | `phi_readers` |
# MAGIC | `abac_mask_pii` | Column mask | `classification = PII` | `pii_readers` |
# MAGIC | `abac_mask_conf_ip` | Column mask | `classification = CONF_IP` | `rnd_ip_readers` |
# MAGIC | `abac_filter_site_country` | Row filter | `row_filter_key = site_country` | `global_clinical_team` |
# MAGIC
# MAGIC ## Before you run: one-time admin setup
# MAGIC 1. **ABAC enabled** for the workspace (it may be in preview on your account; a workspace admin enables it under Previews).
# MAGIC 2. **Governed tags** created at account level (Catalog > Govern > Governed Tags > Create governed tag).
# MAGIC    ABAC only works with governed tags. Cell 2 prints exactly which keys and values to create.
# MAGIC 3. You have `MANAGE` on the catalog (or own it), `ASSIGN` on the governed tags, and serverless or DBR 16.4+ compute.
# MAGIC 4. `masking_mode = abac` in `gov.classification_config` (the default), and Step 7 has run.
# MAGIC
# MAGIC Only columns with an **applied** label (`AUTO_APPLIED` or `STEWARD_APPROVED`) carry the `classification` tag,
# MAGIC so a column waiting for review is not protected by mistake, and is protected the moment a steward approves it.
# MAGIC
# MAGIC Groups such as `phi_readers` don't have to exist for the policies to be created; without them, everyone is masked.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
dbutils.widgets.dropdown("exempt_current_user", "yes", ["yes", "no"])
catalog = dbutils.widgets.get("catalog")
gov = f"{catalog}.gov"
exempt_user = spark.sql("SELECT current_user()").first()[0] if dbutils.widgets.get("exempt_current_user") == "yes" else None

cfg = {r.config_key: r.config_value for r in spark.table(f"{gov}.classification_config").collect()}
masking_mode = cfg.get("masking_mode", "column_masks")
row_filter_columns = [c.strip() for c in cfg.get("row_filter_columns", "").split(",") if c.strip()]
row_filter_value = cfg.get("row_filter_allowed_value", "IN")

if masking_mode != "abac":
    dbutils.notebook.exit(f"masking_mode = {masking_mode}: ABAC step skipped")

def q(name):
    return f"`{name}`"

def principals(csv):
    return ", ".join(q(p.strip()) for p in csv.split(",") if p.strip())

# COMMAND ----------

# MAGIC %md ## 1. Governed tags required (create these once, as an account admin)

# COMMAND ----------

labels = [r.class_id for r in spark.table(f"{gov}.classification_master").collect()]
required_tags = spark.createDataFrame([
    ("classification", ", ".join(labels), "Set by the classification engine (Step 7); drives the column mask policies"),
    ("row_filter_key", ", ".join(row_filter_columns), "Marks the column a row filter policy uses (set below)"),
], "governed_tag_key string, allowed_values string, purpose string")
display(required_tags)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Policy functions (UDFs)
# MAGIC - `abac_mask` takes a **VARIANT**, so one function masks STRING, DATE and numeric columns: Unity Catalog casts the
# MAGIC   result back to each column's type. Strings become `****`, dates `1900-01-01`, numbers `0`.
# MAGIC - `abac_country_filter` returns TRUE for rows that may be shown.
# MAGIC
# MAGIC Who is masked is decided by the policy's `TO` / `EXCEPT` clauses, not inside the function.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE FUNCTION {gov}.abac_mask(data VARIANT)
RETURNS VARIANT
COMMENT 'ABAC mask: redacts any supported type'
RETURN CASE
  WHEN data IS NULL                              THEN NULL
  WHEN schema_of_variant(data) = 'STRING'        THEN '****'::VARIANT
  WHEN schema_of_variant(data) = 'DATE'          THEN DATE'1900-01-01'::VARIANT
  WHEN schema_of_variant(data) = 'BIGINT'        THEN 0::VARIANT
  WHEN schema_of_variant(data) LIKE 'DECIMAL%'   THEN 0::VARIANT
  WHEN schema_of_variant(data) = 'DOUBLE'        THEN 0.0::VARIANT
  ELSE NULL::VARIANT
END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {gov}.abac_country_filter(country STRING)
RETURNS BOOLEAN
COMMENT 'ABAC row filter: only rows of the allowed country'
RETURN country = '{row_filter_value}'
""")
print("Functions created")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Tag the row-filter key columns
# MAGIC Classification tags were set in Step 7. Here the columns used by the row filter get `row_filter_key`.

# COMMAND ----------

inventory = spark.table(f"{gov}.column_inventory").collect()
tag_errors = []
for r in inventory:
    if r.column_name in row_filter_columns:
        try:
            spark.sql(f"ALTER TABLE {r.table_full_name} ALTER COLUMN {q(r.column_name)} "
                      f"SET TAGS ('row_filter_key' = '{r.column_name}')")
            print("tagged", r.column_path)
        except Exception as e:
            tag_errors.append(r.column_path)
            print("FAILED", r.column_path, str(e)[:200])
if tag_errors:
    print("\nTagging failed. Check that the governed tag 'row_filter_key' exists and you have ASSIGN on it.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create the policies from `gov.abac_policy`
# MAGIC Every statement is printed, then run. Failures are recorded rather than stopping the notebook,
# MAGIC so you can see exactly which prerequisite is missing.

# COMMAND ----------

from pyspark.sql import functions as F

def build_policy_sql(p):
    fn = p.function_name.replace("{catalog}", catalog)
    excepts = [x for x in [p.except_principals, exempt_user] if x]
    sql = [f"CREATE OR REPLACE POLICY {p.policy_name}",
           f"ON CATALOG {catalog}",
           f"COMMENT '{p.description}'"]
    sql.append(f"{'COLUMN MASK' if p.policy_type == 'COLUMN_MASK' else 'ROW FILTER'} {fn}")
    sql.append(f"TO {principals(p.to_principals)}")
    if excepts:
        sql.append(f"EXCEPT {principals(','.join(excepts))}")
    sql.append("FOR TABLES")
    if p.when_condition:
        sql.append(f"WHEN {p.when_condition}")
    sql.append(f"MATCH COLUMNS {p.match_condition} AS col")
    sql.append("ON COLUMN col" if p.policy_type == "COLUMN_MASK" else "USING COLUMNS (col)")
    return "\n".join(sql)

status = []
for p in spark.table(f"{gov}.abac_policy").where("active").collect():
    stmt = build_policy_sql(p)
    print(stmt, "\n")
    try:
        spark.sql(stmt)
        status.append((p.policy_name, p.policy_type, "CREATED", None, stmt))
    except Exception as e:
        status.append((p.policy_name, p.policy_type, "FAILED", str(e)[:500], stmt))

status_df = (spark.createDataFrame(status, "policy_name string, policy_type string, status string, error string, statement string")
             .withColumn("applied_at", F.current_timestamp()))
status_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gov}.abac_policy_status")
display(status_df.select("policy_name", "policy_type", "status", "error"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Verify
# MAGIC - **Catalog Explorer**: open the catalog > **Policies** tab.
# MAGIC - **As yourself** (exempt): you see real values.
# MAGIC - **As another user** outside the groups, or yourself after re-running with `exempt_current_user = no`:
# MAGIC   PHI/PII columns show `****` or `1900-01-01`, and `clinical.dm` shows only `site_country = 'IN'` rows.
# MAGIC
# MAGIC Re-running with `exempt_current_user = no` also masks what the engine samples in Step 5, so switch back afterwards.

# COMMAND ----------

try:
    display(spark.sql(f"SHOW POLICIES ON CATALOG {catalog}"))
except Exception as e:
    print("SHOW POLICIES not available here, check the Policies tab instead:", str(e)[:200])

display(spark.sql(f"""
SELECT usubjid, brthdtc, investigator_email, site_country
FROM {catalog}.clinical.dm LIMIT 10"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remove the ABAC policies (run only to reset)
# MAGIC ```python
# MAGIC for p in spark.table(f"{gov}.abac_policy").collect():
# MAGIC     try:
# MAGIC         spark.sql(f"DROP POLICY {p.policy_name} ON CATALOG {catalog}")
# MAGIC     except Exception as e:
# MAGIC         print(p.policy_name, str(e)[:120])
# MAGIC ```
