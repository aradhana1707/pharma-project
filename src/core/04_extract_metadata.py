# Databricks notebook source
# MAGIC %md
# MAGIC # Step 4 - Extract metadata from Unity Catalog
# MAGIC
# MAGIC Builds `gov.column_inventory`: one row per column in the in-scope schemas, with its data type,
# MAGIC column comment and table owner. This is the list of **attributes** the engine will classify.
# MAGIC
# MAGIC `column_path` = `schema.table.column` is the key used in every governance table.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
catalog = dbutils.widgets.get("catalog")
gov = f"{catalog}.gov"

cfg = {r.config_key: r.config_value for r in spark.table(f"{gov}.classification_config").collect()}
schemas = [s.strip() for s in cfg["in_scope_schemas"].split(",")]
schema_list = ", ".join(f"'{s}'" for s in schemas)
print("In-scope schemas:", schemas)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gov}.column_inventory AS
SELECT
  c.table_catalog                                              AS catalog_name,
  c.table_schema                                               AS schema_name,
  c.table_name,
  c.column_name,
  concat_ws('.', c.table_schema, c.table_name, c.column_name)  AS column_path,
  concat_ws('.', c.table_catalog, c.table_schema, c.table_name) AS table_full_name,
  upper(c.data_type)                                           AS data_type,
  c.ordinal_position,
  c.is_nullable,
  c.comment                                                    AS column_comment,
  t.table_owner,
  t.table_type,
  current_timestamp()                                          AS extracted_at
FROM {catalog}.information_schema.columns c
JOIN {catalog}.information_schema.tables  t
  ON  c.table_schema = t.table_schema AND c.table_name = t.table_name
WHERE c.table_schema IN ({schema_list})
""")

display(spark.sql(f"""
SELECT schema_name, table_name, count(*) AS columns
FROM {gov}.column_inventory GROUP BY ALL ORDER BY ALL"""))

# COMMAND ----------

display(spark.table(f"{gov}.column_inventory").orderBy("schema_name", "table_name", "ordinal_position"))
