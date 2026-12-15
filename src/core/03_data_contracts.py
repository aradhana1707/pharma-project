# Databricks notebook source
# MAGIC %md
# MAGIC # Step 3 - Data contracts: load and validate
# MAGIC
# MAGIC Reads the YAML contracts in `/contracts`, and:
# MAGIC 1. Stores every declared column in `gov.contract_attribute`, including its **declared classification**.
# MAGIC    This is a direct input to the engine (Step 5): it becomes `CONTRACT` evidence for matching attribute rules,
# MAGIC    flags a conflict when it disagrees with the rules, or proposes a label on its own for review.
# MAGIC 2. Validates the real tables against the contract, writing `gov.contract_validation`:
# MAGIC    missing columns, undeclared columns, type mismatches, nulls in required columns, values outside `allowed_values`.

# COMMAND ----------

# MAGIC %pip install pyyaml --quiet

# COMMAND ----------

import os
dbutils.widgets.text("catalog", "bms_gov_poc")
dbutils.widgets.text("contracts_dir", "")
catalog = dbutils.widgets.get("catalog")
contracts_dir = dbutils.widgets.get("contracts_dir") or os.path.abspath(os.path.join(os.getcwd(), "..", "..", "contracts"))
gov = f"{catalog}.gov"
print("Reading contracts from:", contracts_dir)

# COMMAND ----------

import yaml, glob, json
from pyspark.sql import Row

contracts = []
for path in sorted(glob.glob(os.path.join(contracts_dir, "*.yml"))):
    with open(path) as f:
        contracts.append(yaml.safe_load(f))
print(f"Loaded {len(contracts)} contracts:", [c["contract_name"] for c in contracts])
assert contracts, "No contracts found - set the contracts_dir widget to the folder holding the .yml files"

# COMMAND ----------

# MAGIC %md ## 1. Store declared attributes

# COMMAND ----------

rows = []
for c in contracts:
    for col in c["columns"]:
        rows.append(Row(
            contract_name=c["contract_name"], dataset=c["dataset"], owner=c.get("owner"),
            column_path=f'{c["dataset"]}.{col["name"]}', column_name=col["name"],
            declared_type=col.get("type"), required=bool(col.get("required", False)),
            is_unique=bool(col.get("unique", False)),
            allowed_values=json.dumps(col["allowed_values"]) if col.get("allowed_values") else None,
            declared_class_id=col.get("classification"), description=col.get("description"),
        ))
contract_df = spark.createDataFrame(rows)
contract_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gov}.contract_attribute")
display(contract_df)

# COMMAND ----------

# MAGIC %md ## 2. Validate tables against their contracts

# COMMAND ----------

issues = []
for c in contracts:
    schema_name, table_name = c["dataset"].split(".")
    full = f"{catalog}.{c['dataset']}"
    actual = {r.column_name: r.data_type.lower() for r in spark.sql(f"""
        SELECT column_name, data_type FROM {catalog}.information_schema.columns
        WHERE table_schema = '{schema_name}' AND table_name = '{table_name}'""").collect()}
    if not actual:
        issues.append((c["contract_name"], c["dataset"], None, "TABLE_MISSING", "Table not found"))
        continue
    declared = {col["name"]: col for col in c["columns"]}

    for name, col in declared.items():
        if name not in actual:
            issues.append((c["contract_name"], c["dataset"], name, "COLUMN_MISSING", "Declared in contract, absent in table"))
            continue
        if col.get("type") and col["type"].lower() != actual[name]:
            issues.append((c["contract_name"], c["dataset"], name, "TYPE_MISMATCH",
                           f"contract={col['type']} table={actual[name]}"))
        if col.get("required"):
            nulls = spark.table(full).where(f"`{name}` IS NULL").count()
            if nulls:
                issues.append((c["contract_name"], c["dataset"], name, "REQUIRED_HAS_NULLS", f"{nulls} null rows"))
        if col.get("allowed_values"):
            bad = spark.table(full).where(~spark.table(full)[name].isin(col["allowed_values"])).count()
            if bad:
                issues.append((c["contract_name"], c["dataset"], name, "VALUE_NOT_ALLOWED", f"{bad} rows outside {col['allowed_values']}"))
    for name in actual:
        if name not in declared:
            issues.append((c["contract_name"], c["dataset"], name, "UNDECLARED_COLUMN", "In table, not in contract"))

validation_df = spark.createDataFrame(
    issues, "contract_name string, dataset string, column_name string, issue_type string, detail string")
validation_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gov}.contract_validation")
display(validation_df)
