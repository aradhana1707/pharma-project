# Databricks notebook source
# MAGIC %md
# MAGIC # E1 - Ontology: the blueprint of the knowledge graph
# MAGIC
# MAGIC > **Enhancement layer (optional).** Reads the core outputs (`gov.*`) and writes only to the `kg` schema.
# MAGIC > The core classification never depends on it. Its suggestions reach the core only through the steward review queue.
# MAGIC
# MAGIC An ontology defines **which kinds of things exist**, **which relationships are allowed** between them,
# MAGIC and the **business meaning** of the data. The knowledge graph (E2) is this blueprint filled with real data.
# MAGIC
# MAGIC | Table | Holds |
# MAGIC |---|---|
# MAGIC | `kg.ontology_class` | Node types (Column, Table, BusinessEntity, ...) |
# MAGIC | `kg.ontology_relation` | Allowed edge types, with from/to node types. E3 validates the graph against it |
# MAGIC | `kg.business_entity` | Business concepts: Patient, Investigator, HCP, Adverse Event, Compound, Batch |
# MAGIC | `kg.business_attribute` | Properties of each entity, the label they **should** carry, and how to recognise their physical columns |
# MAGIC
# MAGIC The `expected_class_id` on a business attribute is what lets the ontology **suggest classifications**
# MAGIC for columns the attribute rules missed (E3).

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
catalog = dbutils.widgets.get("catalog")
kg = f"{catalog}.kg"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {kg} COMMENT 'Ontology and knowledge graph (enhancement layer)'")

# COMMAND ----------

# MAGIC %md ## Node types

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {kg}.ontology_class (
  class_name STRING NOT NULL, description STRING
) COMMENT 'Node types allowed in the knowledge graph'
""")
spark.sql(f"""
INSERT INTO {kg}.ontology_class VALUES
 ('BusinessEntity',    'A business concept, e.g. Patient'),
 ('BusinessAttribute', 'A property of a business entity, e.g. Date of birth'),
 ('Domain',            'A business domain, e.g. Clinical'),
 ('Table',             'A Unity Catalog table'),
 ('Column',            'A physical column'),
 ('Owner',             'Team or person responsible for data'),
 ('Classification',    'A label from gov.classification_master'),
 ('Policy',            'A protection policy (ABAC or column mask)')
""")

# COMMAND ----------

# MAGIC %md ## Allowed relationships

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {kg}.ontology_relation (
  relation STRING NOT NULL, from_class STRING NOT NULL, to_class STRING NOT NULL,
  cardinality STRING, description STRING
) COMMENT 'Edge types allowed in the knowledge graph'
""")
spark.sql(f"""
INSERT INTO {kg}.ontology_relation VALUES
 ('HAS_ATTRIBUTE',          'BusinessEntity',    'BusinessAttribute', '1:N', 'Entity has a property'),
 ('IMPLEMENTED_BY',         'BusinessAttribute', 'Column',            '1:N', 'Property is stored in a physical column'),
 ('EXPECTS_CLASSIFICATION', 'BusinessAttribute', 'Classification',    'N:1', 'Label the property should carry'),
 ('BELONGS_TO',             'Column',            'Table',             'N:1', 'Column is part of a table'),
 ('IN_DOMAIN',              'Table',             'Domain',            'N:1', 'Table belongs to a business domain'),
 ('OWNED_BY',               'Table',             'Owner',             'N:1', 'Table owner'),
 ('CLASSIFIED_AS',          'Column',            'Classification',    'N:1', 'Label decided by the engine or a steward'),
 ('SUBCLASS_OF',            'Classification',    'Classification',    'N:1', 'Taxonomy: PHI is a kind of SENSITIVE'),
 ('GOVERNED_BY',            'Classification',    'Policy',            'N:1', 'Protection applied to a label'),
 ('DERIVED_FROM',           'Column',            'Column',            'N:N', 'Column lineage from Unity Catalog')
""")

# COMMAND ----------

# MAGIC %md ## Business entities

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {kg}.business_entity (
  entity_id STRING NOT NULL, entity_name STRING, domain STRING, description STRING
)""")
spark.sql(f"""
INSERT INTO {kg}.business_entity VALUES
 ('ENT_PATIENT',      'Patient (trial subject)', 'clinical',      'Person enrolled in a clinical trial'),
 ('ENT_INVESTIGATOR', 'Investigator',            'clinical',      'Doctor running a trial site'),
 ('ENT_AE',           'Adverse event',           'clinical',      'Untoward medical event in a subject'),
 ('ENT_HCP',          'HCP customer',            'crm',           'Healthcare professional in the CRM'),
 ('ENT_COMPOUND',     'Compound',                'manufacturing', 'Drug substance under development or production'),
 ('ENT_BATCH',        'Manufacturing batch',     'manufacturing', 'A production lot')
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Business attributes
# MAGIC `column_name_pattern` + `schema_name` map business meaning to physical columns (semantic mapping).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {kg}.business_attribute (
  attribute_id STRING NOT NULL, entity_id STRING NOT NULL, attribute_name STRING,
  expected_class_id STRING COMMENT 'Label this attribute should carry',
  schema_name STRING COMMENT 'Schema where its columns live (NULL = any)',
  column_name_pattern STRING COMMENT 'Regex matching physical column names',
  description STRING
)""")
spark.sql(f"""
INSERT INTO {kg}.business_attribute VALUES
 ('ATT_SUBJECT_ID',  'ENT_PATIENT',      'Subject identifier', 'PHI',      'clinical',      '(?i)^(usubjid|subjid|subject_id)$', 'Unique ID of a trial subject'),
 ('ATT_DOB',         'ENT_PATIENT',      'Date of birth',      'PHI',      'clinical',      '(?i).*(brthdtc|dob|birth).*',      'Birth date of the subject'),
 ('ATT_AGE',         'ENT_PATIENT',      'Age',                'PHI',      'clinical',      '(?i)^(age|age_years)$',            'Age of the subject'),
 ('ATT_SEX',         'ENT_PATIENT',      'Sex',                'PHI',      'clinical',      '(?i)^sex$',                        'Sex of the subject (quasi-identifier)'),
 ('ATT_INV_EMAIL',   'ENT_INVESTIGATOR', 'Investigator email', 'PII',      'clinical',      '(?i)^investigator_email$',         'Work email of the investigator'),
 ('ATT_AE_TERM',     'ENT_AE',           'Adverse event term', 'PHI',      'clinical',      '(?i)^aeterm$',                     'Reported AE term'),
 ('ATT_AE_COMMENT',  'ENT_AE',           'AE free-text note',  'PHI',      'clinical',      '(?i)^ae_comment$',                 'Free text, may contain PHI'),
 ('ATT_HCP_NAME',    'ENT_HCP',          'HCP name',           'PII',      'crm',           '(?i)^full_name$',                  'Name of the professional'),
 ('ATT_HCP_EMAIL',   'ENT_HCP',          'HCP email',          'PII',      'crm',           '(?i)^contact_email$',              'Email of the professional'),
 ('ATT_HCP_PHONE',   'ENT_HCP',          'HCP phone',          'PII',      'crm',           '(?i)^phone_number$',               'Phone of the professional'),
 ('ATT_COMPOUND',    'ENT_COMPOUND',     'Compound code',      'CONF_IP',  'manufacturing', '(?i)^compound_code$',              'Internal code of the compound'),
 ('ATT_BATCH_YIELD', 'ENT_BATCH',        'Batch yield',        'INTERNAL', 'manufacturing', '(?i)^yield_pct$',                  'Yield of the batch in percent')
""")

# COMMAND ----------

display(spark.sql(f"""
SELECT e.entity_name, a.attribute_name, a.expected_class_id, a.schema_name, a.column_name_pattern
FROM {kg}.business_attribute a JOIN {kg}.business_entity e USING (entity_id)
ORDER BY e.entity_name, a.attribute_name
"""))
