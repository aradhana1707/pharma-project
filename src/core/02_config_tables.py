# Databricks notebook source
# MAGIC %md
# MAGIC # Step 2 - Configurable attribute-level rules (the primary classification mechanism)
# MAGIC
# MAGIC Classification is driven by **one configurable rule per attribute** in `gov.attribute_rule`.
# MAGIC Each rule says how to recognise an attribute (e.g. *Email address*) from three inputs, and what label it gets:
# MAGIC
# MAGIC | Input | Rule columns | Evidence type written by the engine |
# MAGIC |---|---|---|
# MAGIC | **Metadata** (Unity Catalog) | `name_pattern`, `comment_pattern`, `allowed_data_types`, `schema_scope` | `METADATA_NAME`, `METADATA_COMMENT`, `METADATA_TYPE` |
# MAGIC | **Data contract** | the contract's declared classification is compared with the rule's `class_id` | `CONTRACT` |
# MAGIC | **Selected sample values** | `value_pattern`, `sample_scope`, `min_match_rate` | `SAMPLE_VALUE` |
# MAGIC
# MAGIC `sample_scope` decides **which columns are sampled**, so only selected attributes read data:
# MAGIC - `NONE` - never sample (metadata and contract only)
# MAGIC - `NAME_MATCH` - sample only columns whose metadata already matched, to **confirm** them
# MAGIC - `ALL_COLUMNS` - sample every type-compatible column, to **discover** badly named ones
# MAGIC
# MAGIC Confidence = sum of the weights of the checks that passed (capped at 1.0). Change behaviour by editing rows, not code.
# MAGIC
# MAGIC Other tables: `classification_master` (labels), `classification_config` (thresholds, modes),
# MAGIC `classification_review` (steward review queue and decisions), `protection_policy` and `abac_policy` (security).

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
catalog = dbutils.widgets.get("catalog")
gov = f"{catalog}.gov"

# COMMAND ----------

# MAGIC %md ## Classification labels

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gov}.classification_master (
  class_id STRING NOT NULL, class_name STRING, sensitivity STRING,
  parent_class STRING COMMENT 'Parent label (taxonomy)', description STRING
) COMMENT 'Allowed classification labels'
""")
spark.createDataFrame([
    ("SENSITIVE", "Sensitive personal data", "Restricted", None, "Abstract parent of PII and PHI"),
    ("PII", "Personally identifiable", "Restricted", "SENSITIVE", "Identifies a person: name, email, phone"),
    ("PHI", "Protected health info", "Restricted", "SENSITIVE", "Health data linked to a person"),
    ("CONF_IP", "Confidential / IP", "Confidential", None, "Business secrets: compound codes, formulations"),
    ("INTERNAL", "Internal", "Internal", None, "Normal business data, not for outsiders"),
    ("PUBLIC", "Public", "Public", None, "Safe to publish"),
], "class_id string, class_name string, sensitivity string, parent_class string, description string") \
    .write.mode("append").saveAsTable(f"{gov}.classification_master")

# COMMAND ----------

# MAGIC %md ## Attribute rules (primary mechanism)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gov}.attribute_rule (
  rule_id            STRING  NOT NULL COMMENT 'Stable rule ID shown in every explanation',
  rule_version       INT     NOT NULL COMMENT 'Bump when the rule changes (audit)',
  attribute_name     STRING  NOT NULL COMMENT 'Business attribute the rule recognises',
  class_id           STRING  NOT NULL COMMENT 'Label assigned when the rule wins',
  schema_scope       STRING           COMMENT 'Regex on schema name; NULL = all schemas',
  name_pattern       STRING           COMMENT 'Metadata: regex on column name',
  comment_pattern    STRING           COMMENT 'Metadata: regex on column comment',
  allowed_data_types STRING           COMMENT 'Metadata: comma-separated base types; NULL = no type check',
  value_pattern      STRING           COMMENT 'Sample: regex on sampled values; NULL = no sampling',
  sample_scope       STRING  NOT NULL COMMENT 'NONE | NAME_MATCH | ALL_COLUMNS',
  min_match_rate     DOUBLE           COMMENT 'Sample: share of non-null values that must match; NULL = config default',
  weight_metadata    DOUBLE  NOT NULL COMMENT 'Awarded when name or comment matches',
  weight_type        DOUBLE  NOT NULL COMMENT 'Awarded when data type is allowed',
  weight_value       DOUBLE  NOT NULL COMMENT 'Awarded when the sample match rate is reached',
  weight_contract    DOUBLE  NOT NULL COMMENT 'Awarded when the contract declares the same label',
  priority           INT     NOT NULL COMMENT 'Tie-break: lower wins',
  active             BOOLEAN NOT NULL,
  rule_owner         STRING,
  description        STRING
) COMMENT 'Configurable attribute-level classification rules'
""")

rules = [
 # rule_id, ver, attribute, class, schema_scope, name_pattern, comment_pattern, types, value_pattern, sample_scope, min_rate, w_meta, w_type, w_value, w_contract, prio, active, owner, description
 ("AR_EMAIL", 1, "Email address", "PII", None, r"(?i).*(e_?mail|mail_id).*", None, "STRING",
  r"^[\w.+-]+@[\w-]+\.[\w.-]+$", "ALL_COLUMNS", None, 0.35, 0.05, 0.50, 0.50, 10, True, "privacy-office",
  "Email addresses; values scanned in all string columns to find badly named ones"),
 ("AR_PHONE", 1, "Phone number", "PII", None, r"(?i).*(phone|mobile|contact_no).*", None, "STRING",
  r"^\+?\d{10,13}$", "NAME_MATCH", None, 0.40, 0.05, 0.50, 0.50, 10, True, "privacy-office",
  "Phone numbers; values sampled only to confirm a name match"),
 ("AR_PERSON_NAME", 1, "Person name", "PII", None, r"(?i)^(full_name|first_name|last_name|name|patient_name)$", None, "STRING",
  None, "NONE", None, 0.80, 0.05, 0.00, 0.50, 10, True, "privacy-office", "Names of people (metadata and contract only)"),
 ("AR_SUBJECT_ID", 1, "Trial subject identifier", "PHI", "clinical", r"(?i)^(usubjid|subjid|subject_id|patient_id)$", None, "STRING",
  r"^CA\d{3}-\d{3}-\d{5}$", "NAME_MATCH", None, 0.60, 0.05, 0.35, 0.50, 5, True, "clinical-data-mgmt",
  "CDISC subject IDs; sample confirms the study-site-subject format"),
 ("AR_BIRTH_DATE", 1, "Date of birth", "PHI", None, r"(?i).*(brthdtc|dob|birth).*", None, "DATE,STRING",
  None, "NONE", None, 0.75, 0.10, 0.00, 0.50, 5, True, "clinical-data-mgmt", "Birth dates"),
 ("AR_HEALTH_EVENT", 1, "Adverse event / health event", "PHI", "clinical", r"(?i)^(aeterm|aedecod|diagnosis)$",
  r"(?i).*(adverse event|diagnosis|medical history).*", "STRING",
  None, "NONE", None, 0.75, 0.10, 0.00, 0.50, 5, True, "drug-safety", "Health events, by name or by column comment"),
 ("AR_FREE_TEXT", 1, "Free-text note", "PHI", None, r"(?i).*(comment|note|remarks).*", None, "STRING",
  None, "NONE", None, 0.50, 0.05, 0.00, 0.50, 20, True, "privacy-office", "Free text may hold PHI: always reviewed"),
 ("AR_COMPOUND_CODE", 1, "Compound code", "CONF_IP", None, r"(?i).*(compound|molecule).*", None, "STRING",
  r"^BMS-\d{6}$", "ALL_COLUMNS", None, 0.35, 0.05, 0.50, 0.50, 10, True, "rnd-informatics", "Internal compound codes"),
 ("AR_SITE", 1, "Trial or manufacturing site", "INTERNAL", None, r"(?i).*(siteid|site_id|site_code|site_country).*", None, "STRING",
  None, "NONE", None, 0.80, 0.05, 0.00, 0.50, 30, True, "data-governance", "Site identifiers and countries"),
 ("AR_BUSINESS_ID", 1, "Business record identifier", "INTERNAL", None, r"(?i)^(customer_id|ae_id|batch_id)$", None, None,
  None, "NONE", None, 0.80, 0.00, 0.00, 0.50, 30, True, "data-governance", "Technical identifiers of business records"),
 ("AR_OPERATIONAL", 1, "Operational attribute", "INTERNAL", None, r"(?i).*(yield|armcd|specialty|city).*", None, None,
  None, "NONE", None, 0.80, 0.00, 0.00, 0.50, 40, True, "data-governance", "Operational business attributes"),
]
schema = """rule_id string, rule_version int, attribute_name string, class_id string, schema_scope string, name_pattern string,
  comment_pattern string, allowed_data_types string, value_pattern string, sample_scope string, min_match_rate double,
  weight_metadata double, weight_type double, weight_value double, weight_contract double, priority int, active boolean,
  rule_owner string, description string"""
spark.createDataFrame(rules, schema).write.mode("append").saveAsTable(f"{gov}.attribute_rule")

# COMMAND ----------

# MAGIC %md ## Engine settings

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gov}.classification_config (
  config_key STRING NOT NULL, config_value STRING, description STRING
)""")
spark.createDataFrame([
    ("in_scope_schemas", "clinical,crm,manufacturing", "Schemas the engine classifies"),
    ("sample_size", "500", "Rows sampled per table, only for selected columns"),
    ("default_min_match_rate", "0.8", "Default share of sampled values that must match"),
    ("auto_apply_threshold", "0.8", "Confidence at or above this is applied without review"),
    ("review_threshold", "0.5", "Confidence at or above this (below auto) goes to the review queue"),
    ("contract_only_confidence", "0.6", "Confidence when only the contract declares a label (no rule matched)"),
    ("masking_mode", "abac", "abac (Step 8) | column_masks (Step 7) | none"),
    ("row_filter_columns", "site_country", "Columns tagged row_filter_key for the ABAC row filter"),
    ("row_filter_allowed_value", "IN", "Country visible to users outside the exempt group"),
], "config_key string, config_value string, description string").write.mode("append").saveAsTable(f"{gov}.classification_config")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Review queue and steward decisions
# MAGIC The engine adds a `PENDING` row for every column it cannot decide alone. A steward sets
# MAGIC `APPROVED` (optionally with a different `decided_class_id`) or `REJECTED` in Step 6.
# MAGIC Decisions are applied on every later run and keep their audit trail.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {gov}.classification_review (
  column_path       STRING NOT NULL,
  proposed_class_id STRING,
  proposed_rule_id  STRING,
  confidence        DOUBLE,
  explanation       STRING,
  reason_for_review STRING,
  source            STRING COMMENT 'ENGINE | KG_SUGGESTION',
  review_status     STRING COMMENT 'PENDING | APPROVED | REJECTED',
  decided_class_id  STRING COMMENT 'Label chosen by the steward (defaults to the proposal)',
  reviewer          STRING,
  review_comment    STRING,
  created_run_id    STRING,
  created_at        TIMESTAMP,
  reviewed_at       TIMESTAMP
) COMMENT 'Steward review queue and decisions'
""")

# COMMAND ----------

# MAGIC %md ## Security policies (used by Steps 7 and 8)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gov}.protection_policy (
  policy_id STRING, class_id STRING, action STRING, allowed_group STRING, description STRING
)""")
spark.createDataFrame([
    ("POL_MASK_PHI", "PHI", "MASK", "phi_readers", "Mask PHI for everyone outside phi_readers"),
    ("POL_MASK_PII", "PII", "MASK", "pii_readers", "Mask PII for everyone outside pii_readers"),
], "policy_id string, class_id string, action string, allowed_group string, description string") \
    .write.mode("append").saveAsTable(f"{gov}.protection_policy")

spark.sql(f"""
CREATE OR REPLACE TABLE {gov}.abac_policy (
  policy_name STRING NOT NULL, policy_type STRING NOT NULL COMMENT 'COLUMN_MASK | ROW_FILTER',
  class_id STRING, function_name STRING NOT NULL, to_principals STRING NOT NULL, except_principals STRING,
  when_condition STRING, match_condition STRING NOT NULL, active BOOLEAN NOT NULL, description STRING
) COMMENT 'Attribute-based access control policies, driven by governed tags'
""")
spark.createDataFrame([
    ("abac_mask_phi", "COLUMN_MASK", "PHI", "{catalog}.gov.abac_mask", "account users", "phi_readers", None,
     "has_tag_value('classification', 'PHI')", True, "Mask PHI for everyone outside phi_readers"),
    ("abac_mask_pii", "COLUMN_MASK", "PII", "{catalog}.gov.abac_mask", "account users", "pii_readers", None,
     "has_tag_value('classification', 'PII')", True, "Mask PII for everyone outside pii_readers"),
    ("abac_mask_conf_ip", "COLUMN_MASK", "CONF_IP", "{catalog}.gov.abac_mask", "account users", "rnd_ip_readers", None,
     "has_tag_value('classification', 'CONF_IP')", True, "Mask compound codes and other IP outside R&D"),
    ("abac_filter_site_country", "ROW_FILTER", None, "{catalog}.gov.abac_country_filter", "account users",
     "global_clinical_team", None, "has_tag_value('row_filter_key', 'site_country')", True,
     "Users outside global_clinical_team see only the allowed country"),
], """policy_name string, policy_type string, class_id string, function_name string, to_principals string,
     except_principals string, when_condition string, match_condition string, active boolean, description string""") \
    .write.mode("append").saveAsTable(f"{gov}.abac_policy")

# COMMAND ----------

display(spark.table(f"{gov}.attribute_rule").orderBy("priority", "rule_id"))
