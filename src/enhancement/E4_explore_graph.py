# Databricks notebook source
# MAGIC %md
# MAGIC # E4 - Explore: governance questions answered by the graph
# MAGIC
# MAGIC > **Enhancement layer (optional).** Reads the core outputs (`gov.*`) and writes only to the `kg` schema.
# MAGIC > The core classification never depends on it. Its suggestions reach the core only through the steward review queue.
# MAGIC
# MAGIC Queries that would need many joins across separate systems become a few hops in the graph.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
catalog = dbutils.widgets.get("catalog")
gov, kg = f"{catalog}.gov", f"{catalog}.kg"

# COMMAND ----------

# MAGIC %md ## 1. Where is PHI, what does it mean, and who owns it?

# COMMAND ----------

display(spark.sql(f"""
SELECT replace(c.src_id, 'column:', '') AS column_path,
       en.name AS business_entity, a.name AS business_attribute,
       replace(o.dst_id, 'owner:', '') AS owner,
       replace(dm.dst_id, 'domain:', '') AS domain,
       c.properties['confidence'] AS confidence, c.properties['rule_id'] AS rule_id
FROM {kg}.kg_edges c
JOIN {kg}.kg_edges b  ON b.src_id = c.src_id AND b.relation = 'BELONGS_TO'
JOIN {kg}.kg_edges o  ON o.src_id = b.dst_id AND o.relation = 'OWNED_BY'
JOIN {kg}.kg_edges dm ON dm.src_id = b.dst_id AND dm.relation = 'IN_DOMAIN'
LEFT JOIN {kg}.kg_edges i  ON i.dst_id = c.src_id AND i.relation = 'IMPLEMENTED_BY'
LEFT JOIN {kg}.kg_nodes a  ON a.node_id = i.src_id
LEFT JOIN {kg}.kg_edges h  ON h.dst_id = i.src_id AND h.relation = 'HAS_ATTRIBUTE'
LEFT JOIN {kg}.kg_nodes en ON en.node_id = h.src_id
WHERE c.relation = 'CLASSIFIED_AS' AND c.dst_id = 'class:PHI'
ORDER BY column_path
"""))

# COMMAND ----------

# MAGIC %md ## 2. Entity 360: every physical column that holds Patient data

# COMMAND ----------

display(spark.sql(f"""
SELECT a.name AS attribute, replace(i.dst_id, 'column:', '') AS column_path,
       coalesce(replace(c.dst_id, 'class:', ''), '(not labelled)') AS label
FROM {kg}.kg_edges h
JOIN {kg}.kg_nodes a ON a.node_id = h.dst_id
JOIN {kg}.kg_edges i ON i.src_id = h.dst_id AND i.relation = 'IMPLEMENTED_BY'
LEFT JOIN {kg}.kg_edges c ON c.src_id = i.dst_id AND c.relation = 'CLASSIFIED_AS'
WHERE h.relation = 'HAS_ATTRIBUTE' AND h.src_id = 'entity:ENT_PATIENT'
ORDER BY attribute, column_path
"""))

# COMMAND ----------

# MAGIC %md ## 3. Impact analysis: what is derived from Restricted columns?

# COMMAND ----------

display(spark.sql(f"""
SELECT replace(l.dst_id, 'column:', '') AS restricted_source,
       replace(c.dst_id, 'class:', '')  AS source_label,
       replace(l.src_id, 'column:', '') AS derived_column,
       coalesce(replace(t.dst_id, 'class:', ''), '(not labelled)') AS derived_label,
       l.properties['lineage_source'] AS lineage_source
FROM {kg}.kg_edges l
JOIN {kg}.kg_edges c ON c.src_id = l.dst_id AND c.relation = 'CLASSIFIED_AS'
JOIN {gov}.classification_master m ON concat('class:', m.class_id) = c.dst_id AND m.sensitivity = 'Restricted'
LEFT JOIN {kg}.kg_edges t ON t.src_id = l.src_id AND t.relation = 'CLASSIFIED_AS'
WHERE l.relation = 'DERIVED_FROM'
"""))

# COMMAND ----------

# MAGIC %md ## 4. Sensitive data map: labelled columns per domain and sensitivity

# COMMAND ----------

display(spark.sql(f"""
SELECT replace(dm.dst_id, 'domain:', '') AS domain, cls.properties['sensitivity'] AS sensitivity, count(*) AS columns
FROM {kg}.kg_edges c
JOIN {kg}.kg_nodes cls ON cls.node_id = c.dst_id
JOIN {kg}.kg_edges b  ON b.src_id = c.src_id AND b.relation = 'BELONGS_TO'
JOIN {kg}.kg_edges dm ON dm.src_id = b.dst_id AND dm.relation = 'IN_DOMAIN'
WHERE c.relation = 'CLASSIFIED_AS'
GROUP BY ALL ORDER BY ALL
"""))

# COMMAND ----------

# MAGIC %md ## 5. Governance scorecard

# COMMAND ----------

display(spark.sql(f"""
SELECT
  (SELECT count(*) FROM {gov}.classification_result)                                    AS columns_in_scope,
  (SELECT count(*) FROM {gov}.classification_result WHERE classification_status IN ('AUTO_APPLIED','STEWARD_APPROVED')) AS labelled,
  (SELECT count(*) FROM {gov}.classification_result WHERE classification_status = 'PENDING_REVIEW') AS in_review,
  (SELECT count(*) FROM {gov}.classification_result WHERE classification_status = 'UNCLASSIFIED') AS unclassified,
  (SELECT count(*) FROM {kg}.classification_suggestion)                                AS graph_suggestions,
  (SELECT count(*) FROM {gov}.contract_validation)                                      AS contract_issues,
  (SELECT count(*) FROM {kg}.validation_issue)                                          AS ontology_issues
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: export for a graph database (Neo4j)
# MAGIC Write nodes and edges as CSV to a Unity Catalog volume, then load them with Neo4j's `LOAD CSV` or the admin import tool.
# MAGIC
# MAGIC ```python
# MAGIC spark.sql(f"CREATE VOLUME IF NOT EXISTS {kg}.export")
# MAGIC from pyspark.sql import functions as F
# MAGIC (spark.table(f"{kg}.kg_nodes").withColumn("properties", F.to_json("properties"))
# MAGIC      .coalesce(1).write.mode("overwrite").option("header", True).csv(f"/Volumes/{catalog}/kg/export/nodes"))
# MAGIC (spark.table(f"{kg}.kg_edges").withColumn("properties", F.to_json("properties"))
# MAGIC      .coalesce(1).write.mode("overwrite").option("header", True).csv(f"/Volumes/{catalog}/kg/export/edges"))
# MAGIC ```
