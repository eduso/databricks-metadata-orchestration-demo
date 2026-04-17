# ADF vs Databricks — a five-dimension comparison

Honest comparison for teams evaluating a migration from Azure Data Factory metadata-driven frameworks to Databricks.

> Numbers based on public pricing (April 2026). Always recalibrate with your own volume.

## TL;DR

| | Azure Data Factory | Databricks Jobs / Lakeflow |
|---|---|---|
| **Monthly cost (typical banking malla, 200 pipelines)** | **USD 6,000 – 12,000** | **USD 1,500 – 3,800** |
| **Observability** | Build + maintain | Native (`system.lakeflow.*`) |
| **Lineage** | Purview add-on | Automatic (Unity Catalog) |
| **Governance** | RBAC on pipelines ≠ RBAC on data | UC unifies both |
| **Dev experience** | UI-first + ARM templates | Code-first + Git + DABs |

Typical savings: **50–70% on direct cost**, plus 2–3× on dev velocity.

---

## Dimension 1 — Cost

### Assumptions (adjust for your workload)

| Parameter | Value |
|---|---|
| Pipelines orchestrated | 200 |
| Runs per pipeline per day | 4 |
| Activities per pipeline (avg) | 15 |
| Activity runs per month | ~360,000 |
| Data flow compute hours per month | ~800 vCore-hours |

### Azure Data Factory (pay-as-you-go)

| Item | Unit price | Monthly |
|---|---|---|
| Activity runs | $0.005 / run | ~$1,800 |
| Data Flow General Purpose | $0.274 / vCore-hour | ~$6,576 (24K vCore-hours) |
| Copy activity DIU-hours | ~$0.25 / DIU-hour | ~$750 |
| Monitoring operations | $0.25 / 50K | ~$150 |
| Read/Write operations | $0.50 / 50K | ~$200 |
| **Total ADF** | | **~$9,500** |

### Databricks Jobs Serverless (Azure)

| Item | Unit price | Monthly |
|---|---|---|
| Jobs Serverless compute | ~$0.70 / DBU | ~$1,900 |
| Idle cost | 0 | $0 |
| Monitoring | 0 | $0 (native) |
| Lineage | 0 | $0 (native) |
| **Total Databricks** | | **~$1,900** |

**Delta: ~$7,600/month → ~$91K/year.** Scales linearly as the malla grows.

---

## Dimension 2 — Observability

| Feature | ADF | Databricks |
|---|---|---|
| Execution dashboard | ADF Monitor UI | Jobs UI + custom Lakeview |
| Centralized logs | Log Analytics (manual config + extra cost) | Native in `system.lakeflow.job_run_timeline` |
| Per-job cost metrics | Offline estimation | `system.billing.usage` join on `job_id` |
| Alerting | Azure Monitor rules (separate) | SQL Alerts on system tables |
| End-to-end traceability | Partial | Run URL → Query Profile → Spark UI |

---

## Dimension 3 — Lineage

| Feature | ADF | Databricks |
|---|---|---|
| Table-level lineage | Requires Purview (+~$0.14/GB + runtime) | Unity Catalog (included) |
| Column-level lineage | Purview Premium | UC (native) |
| Freshness | Batch (Purview scans) | Real-time (each run) |
| Cross-region / cross-cloud | Complex | Unified via UC |

---

## Dimension 4 — Governance

| Feature | ADF | Databricks + UC |
|---|---|---|
| Pipeline permissions | ADF RBAC | Job ACLs |
| Data permissions | Different (Azure SQL / ADLS RBAC) | **Same model** in UC |
| Row-level security | N/A in ADF | UC row filters |
| Column masking | N/A | UC column masks |
| Data classification | Purview | UC tags + lineage |
| Audit | Log Analytics | `system.access.audit` |

For regulated environments (banking, healthcare), **one plane vs two** materially reduces compliance overhead.

---

## Dimension 5 — Dev experience

| Aspect | ADF | Databricks |
|---|---|---|
| Pipeline definition | UI drag-and-drop → JSON | Python/SQL + YAML (DABs) |
| Version control | ADF-git-integration (optional, flaky) | Native Git, Repos |
| CI/CD | ARM templates export → Azure DevOps | Databricks Asset Bundles |
| Local testing | ❌ (cloud only) | Unit tests + Connect + Dev Mode |
| Pipeline PR diff | Opaque JSON | Standard Python/SQL diff |
| Multi-env (dev/stg/prod) | Publish + param templates | `bundle deploy --target <env>` |

---

## When ADF still makes sense

Honest caveats — ADF is a fine fit when:

- You only need point-to-point data movement (simple copy activities)
- Pipelines run very infrequently (monthly or less)
- You are deeply integrated with legacy Azure services (Synapse Dedicated Pools, classic Power BI datasets)

For anything resembling a **malla metadata-driven with prerequisites, conditions and regulatory SLAs**, Databricks wins on all five axes.

---

## References

- [ADF Pricing — Microsoft](https://azure.microsoft.com/en-us/pricing/details/data-factory/data-pipeline/)
- [Azure Databricks Pricing — Microsoft](https://azure.microsoft.com/en-us/pricing/details/databricks/)
- [ADF pricing concepts — MS Learn](https://learn.microsoft.com/en-us/azure/data-factory/pricing-concepts)
- [Databricks DBU guide — Flexera 2026](https://www.flexera.com/blog/finops/databricks-pricing-guide/)
- [`system.lakeflow.*` tables — MS Learn](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/jobs)
