# Databricks notebook source
# MAGIC %md
# MAGIC # E3 - Validate the graph against the ontology, and infer classifications
# MAGIC
# MAGIC > **Enhancement layer (optional).** Reads the core outputs (`gov.*`) and writes only to the `kg` schema.
# MAGIC > The core classification never depends on it. Its suggestions reach the core only through the steward review queue.
# MAGIC
# MAGIC This is where the knowledge graph **improves classification**, beyond what regex rules can do.
# MAGIC
# MAGIC **A. Ontology validation** -> `kg.validation_issue`
# MAGIC - every edge must be allowed by `kg.ontology_relation` (right relation between the right node types)
# MAGIC - `N:1` relations: a source node may have only one such edge (e.g. a column has one label)
# MAGIC
# MAGIC **B. Inference** -> `kg.classification_suggestion`
# MAGIC - **Ontology rule**: a column `IMPLEMENTED_BY` a business attribute that `EXPECTS_CLASSIFICATION` X,
# MAGIC   but the column is not labelled X -> suggest X (catches `sex` and `age_years`, which no regex rule covers)
# MAGIC - **Lineage rule**: a column `DERIVED_FROM` a Restricted column inherits its label unless it already has it
# MAGIC
# MAGIC **C. Taxonomy reasoning** -> `kg.column_effective_label`: a PHI column is also SENSITIVE (via `SUBCLASS_OF`)
# MAGIC
# MAGIC Suggestions are **not** applied automatically. The last cell submits them to the core review queue
# MAGIC (`gov.classification_review`, source `KG_SUGGESTION`); a steward decides in core Step 6. Human in the loop, as GxP expects.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
catalog = dbutils.widgets.get("catalog")
gov, kg = f"{catalog}.gov", f"{catalog}.kg"

# COMMAND ----------

# MAGIC %md ## A. Ontology validation

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {kg}.validation_issue AS
-- 1. edge type not allowed between these node types
SELECT 'EDGE_NOT_IN_ONTOLOGY' AS issue_type, e.src_id, e.relation, e.dst_id,
       concat(s.node_type, ' -', e.relation, '-> ', d.node_type, ' is not defined in kg.ontology_relation') AS detail
FROM {kg}.kg_edges e
JOIN {kg}.kg_nodes s ON e.src_id = s.node_id
JOIN {kg}.kg_nodes d ON e.dst_id = d.node_id
LEFT JOIN {kg}.ontology_relation o
  ON o.relation = e.relation AND o.from_class = s.node_type AND o.to_class = d.node_type
WHERE o.relation IS NULL
UNION ALL
-- 2. edge points to a node that does not exist
SELECT 'DANGLING_EDGE', e.src_id, e.relation, e.dst_id, 'Source or target node missing'
FROM {kg}.kg_edges e
LEFT JOIN {kg}.kg_nodes s ON e.src_id = s.node_id
LEFT JOIN {kg}.kg_nodes d ON e.dst_id = d.node_id
WHERE s.node_id IS NULL OR d.node_id IS NULL
UNION ALL
-- 3. cardinality: N:1 relations allow one target per source
SELECT 'CARDINALITY_VIOLATION', e.src_id, e.relation, CAST(NULL AS STRING),
       concat(count(*), ' targets for an N:1 relation')
FROM {kg}.kg_edges e
JOIN {kg}.ontology_relation o ON o.relation = e.relation AND o.cardinality = 'N:1'
GROUP BY e.src_id, e.relation
HAVING count(*) > 1
""")
display(spark.table(f"{kg}.validation_issue"))

# COMMAND ----------

# MAGIC %md ## B. Inference: classification suggestions

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {kg}.classification_suggestion AS
WITH cur_result AS (
  SELECT column_path, class_id AS current_class, classification_status AS current_status
  FROM {gov}.classification_result
),
decided AS (   -- decided labels from the graph
  SELECT src_id AS column_id, replace(dst_id, 'class:', '') AS class_id
  FROM {kg}.kg_edges WHERE relation = 'CLASSIFIED_AS'
),
ontology_rule AS (
  SELECT replace(impl.dst_id, 'column:', '') AS column_path,
         replace(ex.dst_id, 'class:', '')   AS suggested_class_id,
         'ONTOLOGY' AS source,
         concat('Column implements "', a.name, '" of "', en.name, '", which should be ',
                replace(ex.dst_id, 'class:', '')) AS reason
  FROM {kg}.kg_edges impl
  JOIN {kg}.kg_edges ex ON ex.src_id = impl.src_id AND ex.relation = 'EXPECTS_CLASSIFICATION'
  JOIN {kg}.kg_nodes a   ON a.node_id = impl.src_id
  JOIN {kg}.kg_edges ha  ON ha.dst_id = impl.src_id AND ha.relation = 'HAS_ATTRIBUTE'
  JOIN {kg}.kg_nodes en  ON en.node_id = ha.src_id
  LEFT JOIN decided d    ON d.column_id = impl.dst_id AND d.class_id = replace(ex.dst_id, 'class:', '')
  WHERE impl.relation = 'IMPLEMENTED_BY' AND d.column_id IS NULL
),
lineage_rule AS (
  SELECT replace(l.src_id, 'column:', '') AS column_path,
         src.class_id AS suggested_class_id,
         'LINEAGE' AS source,
         concat('Derived from ', replace(l.dst_id, 'column:', ''), ' which is ', src.class_id) AS reason
  FROM {kg}.kg_edges l
  JOIN decided src ON src.column_id = l.dst_id
  JOIN {gov}.classification_master m ON m.class_id = src.class_id AND m.sensitivity = 'Restricted'
  LEFT JOIN decided tgt ON tgt.column_id = l.src_id AND tgt.class_id = src.class_id
  WHERE l.relation = 'DERIVED_FROM' AND tgt.column_id IS NULL
)
SELECT s.column_path, s.suggested_class_id, s.source, s.reason, c.current_class, c.current_status,
       current_timestamp() AS suggested_at
FROM (SELECT * FROM ontology_rule UNION ALL SELECT * FROM lineage_rule) s
LEFT JOIN cur_result c USING (column_path)
""")
display(spark.table(f"{kg}.classification_suggestion").orderBy("column_path"))

# COMMAND ----------

# MAGIC %md ## C. Taxonomy reasoning: effective labels

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {kg}.column_effective_label AS
SELECT replace(c.src_id, 'column:', '') AS column_path, replace(c.dst_id, 'class:', '') AS label, 'direct' AS how
FROM {kg}.kg_edges c WHERE c.relation = 'CLASSIFIED_AS'
UNION ALL
SELECT replace(c.src_id, 'column:', ''), replace(p.dst_id, 'class:', ''), concat('inherited via ', replace(c.dst_id, 'class:', ''))
FROM {kg}.kg_edges c
JOIN {kg}.kg_edges p ON p.src_id = c.dst_id AND p.relation = 'SUBCLASS_OF'
WHERE c.relation = 'CLASSIFIED_AS'
""")
display(spark.sql(f"SELECT * FROM {kg}.column_effective_label WHERE label = 'SENSITIVE' ORDER BY column_path"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Submit suggestions to the core review queue
# MAGIC Adds one `PENDING` row per column (source `KG_SUGGESTION`) unless the column already has a review row.
# MAGIC The steward approves or rejects it in core **Step 6**; the core engine then applies the decision.

# COMMAND ----------

from datetime import datetime
review_tbl = f"{gov}.classification_review"
existing = spark.table(review_tbl).collect()
has_row = {x.column_path for x in existing}
sugg = {}
for s_ in spark.table(f"{kg}.classification_suggestion").collect():
    if s_.column_path not in has_row:
        prev = sugg.get(s_.column_path)
        sugg[s_.column_path] = s_ if prev is None else prev   # one request per column
new_rows = [dict(column_path=p, proposed_class_id=s_.suggested_class_id, proposed_rule_id=f"KG_{s_.source}",
                 confidence=None, explanation=s_.reason, reason_for_review=f"Knowledge graph {s_.source.lower()} inference",
                 source="KG_SUGGESTION", review_status="PENDING", decided_class_id=None, reviewer=None, review_comment=None,
                 created_run_id="kg", created_at=datetime.now(), reviewed_at=None) for p, s_ in sugg.items()]
rows = [x.asDict() for x in existing] + new_rows
spark.createDataFrame(rows, spark.table(review_tbl).schema).write.mode("overwrite").saveAsTable(review_tbl)
print(f"Submitted {len(new_rows)} suggestion(s) to {review_tbl}:", sorted(sugg))
