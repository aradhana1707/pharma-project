# Databricks notebook source
# MAGIC %md
# MAGIC # Step 1 - Generate synthetic source data
# MAGIC
# MAGIC Creates small pharma-style tables with **no real data**. They are designed to test the classifier:
# MAGIC
# MAGIC | Table | Interesting columns |
# MAGIC |---|---|
# MAGIC | `clinical.dm` | `usubjid` (PHI), `brthdtc` (birth date, CDISC name), `investigator_email` (PII) |
# MAGIC | `clinical.ae` | `aeterm` (PHI), `ae_comment` (free text), `aesev` (recognisable only from its column **comment**) |
# MAGIC | `crm.customer` | `full_name`, `contact_email`, `phone_number` (PII), **`col_17`** (emails hidden behind a meaningless name), **`email_opt_in`** (name says email, values are booleans) |
# MAGIC | `manufacturing.batch` | `compound_code` (confidential IP), `yield_pct` (internal) |
# MAGIC | `clinical.subject_age` | derived from `clinical.dm` to create **lineage** |
# MAGIC
# MAGIC Pure PySpark, no extra libraries.

# COMMAND ----------

dbutils.widgets.text("catalog", "bms_gov_poc")
dbutils.widgets.text("rows", "1000")
catalog = dbutils.widgets.get("catalog")
n = int(dbutils.widgets.get("rows"))

# COMMAND ----------

from pyspark.sql import functions as F

first_names = ["Aarav", "Priya", "Rahul", "Ananya", "John", "Maria", "Chen", "Fatima", "Lukas", "Yuki"]
last_names = ["Sharma", "Verma", "Smith", "Garcia", "Wang", "Khan", "Muller", "Sato", "Brown", "Iyer"]
countries = ["IN", "US", "DE", "JP", "GB"]
ae_terms = ["Headache", "Nausea", "Fatigue", "Rash", "Colitis", "Pyrexia", "Diarrhoea", "Pneumonitis"]
severities = ["MILD", "MODERATE", "SEVERE"]
cities = ["Lucknow", "Mumbai", "Boston", "Princeton", "Berlin", "Tokyo"]


def pick(values, seed):
    """Pick a random element from a Python list as a Spark column."""
    arr = F.array(*[F.lit(v) for v in values])
    return F.element_at(arr, (F.floor(F.rand(seed) * len(values)) + 1).cast("int"))


def tbl(schema, name):
    return f"{catalog}.{schema}.{name}"


# Drop first so a re-run starts clean (also removes tags and masks from earlier runs)
for s, t in [("clinical", "subject_age"), ("clinical", "dm"), ("clinical", "ae"), ("crm", "customer"), ("manufacturing", "batch")]:
    spark.sql(f"DROP TABLE IF EXISTS {tbl(s, t)}")

# COMMAND ----------

# MAGIC %md ## clinical.dm - trial subject demographics (CDISC SDTM style)

# COMMAND ----------

dm = (
    spark.range(1, n + 1)
    .withColumn("usubjid", F.format_string("CA209-%03d-%05d", (F.col("id") % 40 + 1).cast("int"), F.col("id").cast("int")))
    .withColumn("subjid", F.format_string("%05d", F.col("id").cast("int")))
    .withColumn("sex", pick(["M", "F"], 1))
    .withColumn("brthdtc", F.date_sub(F.lit("2005-01-01").cast("date"), (F.rand(2) * 20000).cast("int")))
    .withColumn("siteid", F.format_string("SITE-%03d", (F.col("id") % 40 + 1).cast("int")))
    .withColumn("site_country", pick(countries, 3))
    .withColumn("investigator_email",
                F.concat(F.lower(pick(first_names, 4)), F.lit("."), F.lower(pick(last_names, 5)), F.lit("@hospital.example.org")))
    .withColumn("armcd", pick(["NIVO", "PBO"], 6))
    .drop("id")
)
dm.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl("clinical", "dm"))

# COMMAND ----------

# MAGIC %md ## clinical.ae - adverse events

# COMMAND ----------

ae = (
    spark.range(1, n * 2 + 1)
    .withColumn("ae_id", F.format_string("AE-%06d", F.col("id").cast("int")))
    .withColumn("usubjid", F.format_string("CA209-%03d-%05d",
                                           ((F.col("id") % n + 1) % 40 + 1).cast("int"), (F.col("id") % n + 1).cast("int")))
    .withColumn("aeterm", pick(ae_terms, 7))
    .withColumn("aesev", pick(severities, 8))
    .withColumn("aestdtc", F.date_sub(F.current_date(), (F.rand(9) * 700).cast("int")))
    .withColumn("ae_comment", F.concat(F.lit("Subject reported "), F.lower(F.col("aeterm")), F.lit(" after dose "),
                                       (F.rand(10) * 10 + 1).cast("int").cast("string")))
    .drop("id")
)
ae.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl("clinical", "ae"))

# Column comments are metadata the engine reads: `aesev` has no telling name, but its comment says what it is
spark.sql(f"ALTER TABLE {tbl('clinical', 'ae')} ALTER COLUMN aesev COMMENT 'Severity grade of the adverse event'")
spark.sql(f"ALTER TABLE {tbl('clinical', 'ae')} ALTER COLUMN ae_id COMMENT 'Technical key of the AE record'")

# COMMAND ----------

# MAGIC %md ## crm.customer - healthcare professionals (HCP) master

# COMMAND ----------

customer = (
    spark.range(1, n + 1)
    .withColumn("customer_id", F.col("id") + 100000)
    .withColumn("fn", pick(first_names, 11))
    .withColumn("ln", pick(last_names, 12))
    .withColumn("full_name", F.concat_ws(" ", "fn", "ln"))
    .withColumn("contact_email", F.concat(F.lower("fn"), F.lit("."), F.lower("ln"), F.col("id").cast("string"), F.lit("@mail.example.com")))
    .withColumn("phone_number", F.concat(F.lit("+91"), (F.lit(6000000000) + (F.rand(13) * 3999999999).cast("long")).cast("string")))
    .withColumn("city", pick(cities, 14))
    # A badly named column that actually holds emails -> only VALUE rules can catch it
    .withColumn("col_17", F.concat(F.lower("ln"), F.col("id").cast("string"), F.lit("@corp.example.net")))
    # A column whose NAME says email but whose values are booleans -> must NOT be tagged PII
    .withColumn("email_opt_in", F.rand(15) > 0.5)
    .withColumn("specialty", pick(["Oncology", "Cardiology", "Haematology", "Immunology"], 16))
    .drop("id", "fn", "ln")
)
customer.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl("crm", "customer"))

# COMMAND ----------

# MAGIC %md ## manufacturing.batch - batch records

# COMMAND ----------

batch = (
    spark.range(1, n // 2 + 1)
    .withColumn("batch_id", F.format_string("B%07d", F.col("id").cast("int")))
    .withColumn("compound_code", F.format_string("BMS-%06d", (F.rand(17) * 999999).cast("int")))
    .withColumn("batch_date", F.date_sub(F.current_date(), (F.rand(18) * 1000).cast("int")))
    .withColumn("yield_pct", F.round(F.rand(19) * 15 + 85, 2))
    .withColumn("site_code", pick(["MFG-NJ", "MFG-IE", "MFG-PR"], 20))
    .drop("id")
)
batch.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl("manufacturing", "batch"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## clinical.subject_age - a DERIVED table
# MAGIC Created with SQL so Unity Catalog records column lineage `dm.brthdtc -> subject_age.age_years`.
# MAGIC Lineage is later used to propagate classifications in the knowledge graph.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {tbl('clinical', 'subject_age')} AS
SELECT usubjid,
       CAST(floor(datediff(current_date(), brthdtc) / 365.25) AS INT) AS age_years,
       site_country
FROM {tbl('clinical', 'dm')}
""")

# COMMAND ----------

for s, t in [("clinical", "dm"), ("clinical", "ae"), ("crm", "customer"), ("manufacturing", "batch"), ("clinical", "subject_age")]:
    print(f"{s}.{t}: {spark.table(tbl(s, t)).count()} rows")
display(spark.table(tbl("crm", "customer")).limit(5))
