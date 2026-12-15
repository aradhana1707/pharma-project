# Databricks notebook source
# MAGIC %md
# MAGIC # Step 0 - Setup: catalog and schemas
# MAGIC
# MAGIC Creates the namespace for the whole project.
# MAGIC
# MAGIC | Schema | Purpose |
# MAGIC |---|---|
# MAGIC | `clinical`, `crm`, `manufacturing` | Synthetic **source data** to be classified |
# MAGIC | `gov` | **Governance**: attribute rules, config, metadata inventory, evidence, results, review queue |
# MAGIC
# MAGIC The optional ontology / knowledge-graph layer creates its own `kg` schema (see `src/enhancement`).
# MAGIC
# MAGIC If you cannot create catalogs in your workspace, set `catalog` to an existing catalog you own
# MAGIC and set `create_catalog` to `no`.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
dbutils.widgets.dropdown("create_catalog", "yes", ["yes", "no"])

catalog = dbutils.widgets.get("catalog")
create_catalog = dbutils.widgets.get("create_catalog") == "yes"

# COMMAND ----------

if create_catalog:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'BMS-style data governance POC'")

for schema, comment in [
    ("clinical", "Synthetic clinical trial source data"),
    ("crm", "Synthetic HCP / customer source data"),
    ("manufacturing", "Synthetic manufacturing source data"),
    ("gov", "Governance: attribute rules, config, metadata, evidence, results, review queue"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
