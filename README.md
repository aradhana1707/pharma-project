# BMS-style data governance POC on Databricks

Configurable, attribute-level, explainable data classification on Unity Catalog, with steward review,
tag-driven ABAC protection and automated validation. An ontology / knowledge-graph layer sits on top as an
optional enhancement.

```
                  CORE (src/core, job: bms-governance-core)
 Metadata (UC information_schema) ─┐
 Data contracts (contracts/*.yml) ─┼─► Attribute rules (gov.attribute_rule) ─► Evidence (per check)
 Selected sample values ───────────┘              │                                 │
                                                  ▼                                 ▼
                         Result per column: label, rule_id, confidence, explanation, status
                                                  │
                     PENDING_REVIEW ─► Steward review queue ─► APPROVED / REJECTED ─┐
                                                  │                                 │ (applied on next run)
                         AUTO_APPLIED / STEWARD_APPROVED ─► UC tags ─► ABAC policies
                                                  │
                                          Validation report

                  ENHANCEMENT (src/enhancement, job: bms-governance-kg-enhancement, optional)
 Ontology + knowledge graph (kg schema) ─► ontology / lineage suggestions ─► same review queue
```

## Design principles

1. **Attribute rules are the primary mechanism.** `gov.attribute_rule` holds one configurable row per attribute
   (Email address, Trial subject identifier, Date of birth...): patterns, allowed types, sampling scope, weights, label.
   Behaviour changes by editing rows, not code. Rules are versioned (`rule_version`).
2. **Metadata, contracts and selected samples are real inputs.** Each rule runs checks on all three, and every check
   is stored as evidence:

   | Check | Input |
   |---|---|
   | `METADATA_NAME`, `METADATA_COMMENT`, `METADATA_TYPE` | Unity Catalog column name, comment, data type |
   | `CONTRACT` | classification declared in the data contract (agreement adds weight; disagreement forces review; contract alone proposes a label via `SYS_CONTRACT_ONLY`) |
   | `SAMPLE_VALUE` | only columns selected by the rule's `sample_scope` (`NONE`, `NAME_MATCH` to confirm, `ALL_COLUMNS` to discover); counts only, no raw values stored |

3. **Every decision is explainable.** `gov.classification_result` gives each column its `rule_id`, `rule_version`,
   `confidence`, `classification_status`, `review_status`, `decision_reason` and a readable `explanation`, for example:

   > AR_SITE v1 'Trial or manufacturing site' -> INTERNAL, confidence 0.85. Evidence: METADATA_NAME PASS (+0.8): site_code vs ...;
   > METADATA_TYPE PASS (+0.05): STRING vs one of STRING; CONTRACT FAIL (+0.0): declares CONF_IP vs declares INTERNAL.
   > Decision: Contract manufacturing_batch_v1 declares CONF_IP but rule proposes INTERNAL

   | classification_status | review_status | Labelled and protected? |
   |---|---|---|
   | `AUTO_APPLIED` | `NOT_REQUIRED` | yes |
   | `PENDING_REVIEW` | `PENDING` | no, waits for a steward |
   | `STEWARD_APPROVED` | `APPROVED` | yes |
   | `STEWARD_REJECTED` | `REJECTED` | no |
   | `UNCLASSIFIED` | `NOT_REQUIRED` | no |

4. **Ontology and knowledge graph are a separate layer.** They live in `src/enhancement`, write only to the `kg` schema,
   run as their own job, and influence the core only by submitting suggestions to the review queue.
5. **Validated.** `09_validate.py` runs 30+ checks and fails the job on any error.

## Layout

| Path | Purpose |
|---|---|
| `src/core/00_setup.py` | Catalog and schemas `clinical`, `crm`, `manufacturing`, `gov` |
| `src/core/01_generate_source_data.py` | Synthetic pharma tables with deliberate edge cases |
| `src/core/02_config_tables.py` | **Attribute rules**, labels, config, review queue, security policies |
| `src/core/03_data_contracts.py` | Loads `contracts/*.yml` (engine input) and validates tables against them |
| `src/core/04_extract_metadata.py` | Column inventory from Unity Catalog (engine input) |
| `src/core/05_classification_engine.py` | Checks, evidence, confidence, decision, explanation, review queue |
| `src/core/06_steward_review.py` | `approve()` / `reject()` the review queue (interactive, not in the job) |
| `src/core/07_apply_tags_and_masks.py` | Tags (label, sensitivity, rule ID, status); per-column masks in `column_masks` mode |
| `src/core/08_apply_abac_policies.py` | Tag-driven ABAC column masks and row filter (default `masking_mode = abac`) |
| `src/core/09_validate.py` | Automated validation, `gov.validation_report` |
| `src/enhancement/E1..E4` | Ontology, knowledge graph, ontology/lineage inference, graph queries |
| `contracts/` | Data contracts (YAML) |
| `databricks.yml`, `resources/` | Bundle with two jobs: `governance_core`, `governance_kg_enhancement` |

## Run it

**Step by step (to learn):** import the repo as a Git folder, then run `src/core` notebooks 00 to 05 in order with the same
`catalog` widget, look at the review queue in 06, then run 07, 08 and 09. Optionally run E1 to E4, approve suggestions in 06,
and re-run 05, 07, 08, 09.

**As jobs:**
```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev            # add --var="catalog=my_catalog" --var="create_catalog=no" for an existing catalog
databricks bundle run governance_core --target dev
databricks bundle run governance_kg_enhancement --target dev    # optional
```

## Prerequisites

- Unity Catalog workspace, serverless compute (or DBR 16.4+), permission to create a catalog or schemas in an existing one.
- For ABAC (Step 8): ABAC enabled, governed tags `classification` and `row_filter_key` created by an account admin
  (Step 8 prints the allowed values), `MANAGE` on the catalog and `ASSIGN` on those tags.
  Without them Step 8 records the error and validation shows a `WARN`; or set `masking_mode` to `column_masks` / `none`.
- For real lineage in the KG layer: `system.access` system tables (a declared fallback is used otherwise).

## Expected results on the synthetic data (before any steward decision)

| Column | Status | Rule | Why |
|---|---|---|---|
| `clinical.dm.usubjid` | AUTO_APPLIED PHI | AR_SUBJECT_ID | metadata + contract + sample agree (1.00) |
| `clinical.ae.aesev` | AUTO_APPLIED PHI | AR_HEALTH_EVENT | recognised from its column **comment** |
| `crm.customer.contact_email` | AUTO_APPLIED PII | AR_EMAIL | name + type + sample (0.90) |
| `crm.customer.col_17` | PENDING_REVIEW | AR_EMAIL | found by **sample values only** (0.55) |
| `crm.customer.email_opt_in` | UNCLASSIFIED | AR_EMAIL | name matched, **type BOOLEAN failed** (0.35) |
| `clinical.dm.subjid` | PENDING_REVIEW | AR_SUBJECT_ID | name matched, sample did not confirm (0.65) |
| `manufacturing.batch.site_code` | PENDING_REVIEW | AR_SITE | **contract conflict**: contract says CONF_IP |
| `manufacturing.batch.batch_date` | PENDING_REVIEW | SYS_CONTRACT_ONLY | label from the **contract alone** |
| `clinical.dm.sex` | UNCLASSIFIED | - | no rule; the KG layer suggests PHI (ontology) |

Totals: 30 columns, 21 auto-applied, 5 pending review, 4 unclassified.

## Validation status

The code was run end to end on local Apache Spark 3.5 (core 00-06 and 09, the full KG layer, steward approve/reject loops,
and a tampered-results negative test that the validator caught). Unity Catalog-only features (tags, masks, ABAC policies,
`information_schema`, system lineage) can only be proven in a workspace: run the core job and check `gov.validation_report`.

## Extend

- **New attribute**: insert a row into `gov.attribute_rule`; re-run 05.
- **Change a rule**: update it and bump `rule_version`; history tables keep old decisions and evidence.
- **New dataset**: add its schema to `in_scope_schemas` and a contract YAML.
- **New access rule**: insert a row into `gov.abac_policy`; re-run 08.
