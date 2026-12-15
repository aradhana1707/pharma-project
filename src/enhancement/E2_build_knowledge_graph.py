# Databricks notebook source
# MAGIC %md
# MAGIC # E2 - Build the knowledge graph
# MAGIC
# MAGIC > **Enhancement layer (optional).** Reads the core outputs (`gov.*`) and writes only to the `kg` schema.
# MAGIC > The core classification never depends on it. Its suggestions reach the core only through the steward review queue.
# MAGIC
# MAGIC Turns metadata, classification results, the ontology and lineage into a property graph stored as two Delta tables:
# MAGIC
# MAGIC - `kg.kg_nodes (node_id, node_type, name, properties)`
# MAGIC - `kg.kg_edges (src_id, relation, dst_id, properties)`
# MAGIC
# MAGIC | Edge | Built from |
# MAGIC |---|---|
# MAGIC | Column `BELONGS_TO` Table, Table `IN_DOMAIN` Domain, Table `OWNED_BY` Owner | `gov.column_inventory` |
# MAGIC | Column `CLASSIFIED_AS` Classification | `gov.classification_result` (AUTO_APPLIED / STEWARD_APPROVED), with rule ID |
# MAGIC | Classification `SUBCLASS_OF` Classification | taxonomy in `gov.classification_master` |
# MAGIC | Classification `GOVERNED_BY` Policy | `gov.abac_policy` (masking_mode = abac) or `gov.protection_policy` |
# MAGIC | Entity `HAS_ATTRIBUTE` Attribute, Attribute `EXPECTS_CLASSIFICATION` Classification | ontology (E1) |
# MAGIC | Attribute `IMPLEMENTED_BY` Column | **semantic mapping**: attribute regex matched to column names |
# MAGIC | Column `DERIVED_FROM` Column | `system.access.column_lineage` |
# MAGIC
# MAGIC Node IDs are readable: `column:clinical.dm.brthdtc`, `class:PHI`, `entity:ENT_PATIENT`.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
dbutils.widgets.dropdown("lineage_fallback", "yes", ["yes", "no"])
catalog = dbutils.widgets.get("catalog")
lineage_fallback = dbutils.widgets.get("lineage_fallback") == "yes"
gov, kg = f"{catalog}.gov", f"{catalog}.kg"

from functools import reduce
from pyspark.sql import functions as F, DataFrame

def props(**cols):
    """Build a map<string,string> of properties from columns, dropping NULL values."""
    pairs = []
    for k, v in cols.items():
        pairs += [F.lit(k), F.coalesce(v.cast("string"), F.lit(""))]
    m = F.create_map(*pairs).cast("map<string,string>")
    return F.map_filter(m, lambda k, v: v != "")

def nodes(df, node_type, id_col, name_col, **p):
    return df.select(id_col.alias("node_id"), F.lit(node_type).alias("node_type"),
                     name_col.alias("name"), props(**p).alias("properties"))

def edges(df, src, relation, dst, **p):
    return df.select(src.alias("src_id"), F.lit(relation).alias("relation"),
                     dst.alias("dst_id"), props(**p).alias("properties"))

inv = spark.table(f"{gov}.column_inventory")
res = spark.table(f"{gov}.classification_result")
master = spark.table(f"{gov}.classification_master")
cfg = {r.config_key: r.config_value for r in spark.table(f"{gov}.classification_config").collect()}
if cfg.get("masking_mode") == "abac":   # protection comes from ABAC policies (core Step 8)
    policy = (spark.table(f"{gov}.abac_policy").where("active AND policy_type = 'COLUMN_MASK'")
              .select(F.col("policy_name").alias("policy_id"), "class_id", F.lit("ABAC_COLUMN_MASK").alias("action"),
                      F.col("except_principals").alias("allowed_group"), "description"))
else:
    policy = spark.table(f"{gov}.protection_policy")
entity = spark.table(f"{kg}.business_entity")
attr = spark.table(f"{kg}.business_attribute")

col_id = F.concat(F.lit("column:"), F.col("column_path"))
tbl_id = F.concat(F.lit("table:"), F.col("schema_name"), F.lit("."), F.col("table_name"))

# COMMAND ----------

# MAGIC %md ## Nodes

# COMMAND ----------

tables = inv.select("schema_name", "table_name", "table_full_name", "table_owner").distinct()
col_info = inv.join(res.select("column_path", "classification_status", "confidence", "candidate_class_id", "rule_id"), "column_path", "left")

all_nodes = reduce(DataFrame.unionByName, [
    nodes(inv.select("schema_name").distinct(), "Domain", F.concat(F.lit("domain:"), F.col("schema_name")), F.col("schema_name")),
    nodes(tables, "Table", tbl_id, F.concat_ws(".", "schema_name", "table_name"), full_name=F.col("table_full_name")),
    nodes(tables.select("table_owner").distinct(), "Owner", F.concat(F.lit("owner:"), F.col("table_owner")), F.col("table_owner")),
    nodes(col_info, "Column", col_id, F.col("column_path"),
          data_type=F.col("data_type"), status=F.col("classification_status"), confidence=F.round("confidence", 2),
          candidate=F.col("candidate_class_id"), rule_id=F.col("rule_id")),
    nodes(master, "Classification", F.concat(F.lit("class:"), F.col("class_id")), F.col("class_name"), sensitivity=F.col("sensitivity")),
    nodes(policy, "Policy", F.concat(F.lit("policy:"), F.col("policy_id")), F.col("description"),
          action=F.col("action"), allowed_group=F.col("allowed_group")),
    nodes(entity, "BusinessEntity", F.concat(F.lit("entity:"), F.col("entity_id")), F.col("entity_name"), domain=F.col("domain")),
    nodes(attr, "BusinessAttribute", F.concat(F.lit("attr:"), F.col("attribute_id")), F.col("attribute_name"),
          description=F.col("description")),
]).dropDuplicates(["node_id"])

# COMMAND ----------

# MAGIC %md ## Lineage edges (with fallback)
# MAGIC Unity Catalog lineage can take a while to appear, and system tables must be enabled.
# MAGIC With `lineage_fallback = yes`, known lineage of `clinical.subject_age` is added when none is found.

# COMMAND ----------

def strip_catalog(c):
    return F.regexp_replace(c, f"^{catalog}\\.", "")

lineage = spark.createDataFrame([], "src_path string, dst_path string, lineage_source string")
try:
    lineage = (spark.table("system.access.column_lineage")
               .where(F.col("source_table_full_name").startswith(f"{catalog}.") &
                      F.col("target_table_full_name").startswith(f"{catalog}."))
               .select(F.concat_ws(".", strip_catalog(F.col("source_table_full_name")), "source_column_name").alias("src_path"),
                       F.concat_ws(".", strip_catalog(F.col("target_table_full_name")), "target_column_name").alias("dst_path"),
                       F.lit("unity_catalog").alias("lineage_source"))
               .distinct())
    # keep only columns that exist now
    paths = inv.select(F.col("column_path"))
    lineage = (lineage.join(paths.withColumnRenamed("column_path", "src_path"), "src_path")
                      .join(paths.withColumnRenamed("column_path", "dst_path"), "dst_path"))
    print("Lineage edges from Unity Catalog:", lineage.count())
except Exception as e:
    print("Could not read system.access.column_lineage:", str(e)[:200])
    lineage = spark.createDataFrame([], "src_path string, dst_path string, lineage_source string")

if lineage.count() == 0 and lineage_fallback:
    lineage = spark.createDataFrame([
        ("clinical.dm.usubjid", "clinical.subject_age.usubjid", "declared_fallback"),
        ("clinical.dm.brthdtc", "clinical.subject_age.age_years", "declared_fallback"),
        ("clinical.dm.site_country", "clinical.subject_age.site_country", "declared_fallback"),
    ], "src_path string, dst_path string, lineage_source string")
    print("Using fallback lineage (3 edges)")

# COMMAND ----------

# MAGIC %md ## Edges

# COMMAND ----------

decided = res.where("classification_status IN ('AUTO_APPLIED', 'STEWARD_APPROVED')")
implemented = (attr.alias("a").join(inv.alias("i"),
               (F.col("a.schema_name").isNull() | (F.col("a.schema_name") == F.col("i.schema_name"))) &
               F.expr("i.column_name rlike a.column_name_pattern"))
               .select("a.attribute_id", "i.column_path"))

all_edges = reduce(DataFrame.unionByName, [
    edges(inv, col_id, "BELONGS_TO", tbl_id),
    edges(tables, tbl_id, "IN_DOMAIN", F.concat(F.lit("domain:"), F.col("schema_name"))),
    edges(tables, tbl_id, "OWNED_BY", F.concat(F.lit("owner:"), F.col("table_owner"))),
    edges(decided, col_id, "CLASSIFIED_AS", F.concat(F.lit("class:"), F.col("class_id")),
          confidence=F.round("confidence", 2), status=F.col("classification_status"), rule_id=F.col("rule_id")),
    edges(master.where("parent_class IS NOT NULL"), F.concat(F.lit("class:"), F.col("class_id")), "SUBCLASS_OF",
          F.concat(F.lit("class:"), F.col("parent_class"))),
    edges(policy, F.concat(F.lit("class:"), F.col("class_id")), "GOVERNED_BY", F.concat(F.lit("policy:"), F.col("policy_id"))),
    edges(attr, F.concat(F.lit("entity:"), F.col("entity_id")), "HAS_ATTRIBUTE", F.concat(F.lit("attr:"), F.col("attribute_id"))),
    edges(attr, F.concat(F.lit("attr:"), F.col("attribute_id")), "EXPECTS_CLASSIFICATION",
          F.concat(F.lit("class:"), F.col("expected_class_id"))),
    edges(implemented, F.concat(F.lit("attr:"), F.col("attribute_id")), "IMPLEMENTED_BY",
          F.concat(F.lit("column:"), F.col("column_path"))),
    edges(lineage, F.concat(F.lit("column:"), F.col("dst_path")), "DERIVED_FROM",
          F.concat(F.lit("column:"), F.col("src_path")), lineage_source=F.col("lineage_source")),
]).dropDuplicates(["src_id", "relation", "dst_id"])

# COMMAND ----------

all_nodes.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{kg}.kg_nodes")
all_edges.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{kg}.kg_edges")

display(spark.sql(f"SELECT node_type, count(*) AS nodes FROM {kg}.kg_nodes GROUP BY ALL ORDER BY ALL"))
display(spark.sql(f"SELECT relation, count(*) AS edges FROM {kg}.kg_edges GROUP BY ALL ORDER BY ALL"))

# COMMAND ----------

# MAGIC %md ## Everything the graph knows about one column

# COMMAND ----------

display(spark.sql(f"""
SELECT e.src_id, e.relation, e.dst_id, n.node_type AS dst_type, e.properties
FROM {kg}.kg_edges e JOIN {kg}.kg_nodes n ON e.dst_id = n.node_id
WHERE e.src_id = 'column:clinical.dm.brthdtc' OR e.dst_id = 'column:clinical.dm.brthdtc'
"""))
