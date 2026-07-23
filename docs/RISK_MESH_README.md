# Risk Mesh POC — Fraud domain (event-driven, ML-scored, observable)

An event-driven **Financial Risk Mesh** in Microsoft Fabric. This first vertical
slice is the **Fraud** domain, built end-to-end; Credit Risk and Market Risk
replicate the same pattern afterwards.

```
generator ─► bronze (contract-validated + quarantine) ─► silver (features)
   │                                                          │
   ├─ hot path ─► Eventhouse KQL raw_transactions ─► alert_candidates ─► Data Activator
   │                                                          ▼
   └─ cold path ────────────────────────────────►  train (GBT, MLflow) ─► score ─► gold_fraud_scores
                                                              │
                              data-quality observability (rm_obs_lh.dq_metrics)
                                                              ▼
                                    Direct Lake semantic model ─► Power BI report
```

## Workspace & items
Workspace: **DataEngineeringFabricPOC** `43b0f67c-7504-4496-8660-6f88f8bbaf95`

Already created (via API — data containers):
| Item | Type | ID |
|---|---|---|
| `rm_fraud_lh` | Lakehouse | `ec400986-05d0-4c98-ab2d-1c5aedc64698` |
| `rm_fraud_eh` | Eventhouse | `f5ac4a04-c535-4998-b646-d49d92708f8c` |
| `rm_obs_lh` | Lakehouse | `bb073d47-01ed-456e-9006-e7a73c13dc7a` |

Delivered as Git source in `fabric_workspace/` (sync to create):
`rm_fraud_00_generator`, `rm_fraud_01_bronze`, `rm_fraud_02_silver`,
`rm_fraud_03_train`, `rm_fraud_04_score`, `rm_fraud_05_dq`,
`rm_fraud_06_orchestrator` (all Notebooks).

Staged (added after first sync validates): `fabric_staging/rm_fraud_stream.Eventstream`,
plus `rm_fraud_pipeline` (DataPipeline — authored once notebook IDs exist).

## Data contract
`schemas/rm_fraud_contract.json` — required fields, allowed values, freshness
SLAs, quality gates. Enforced by `rm_fraud_01_bronze` (violations → quarantine).

---

## Deploy — Fabric Git integration

**One-time connect**
1. Push this repo to `origin` (GitHub `jeel-vanani-simform/FabricPOC`).
2. In Fabric: **DataEngineeringFabricPOC → Workspace settings → Git integration**.
3. Connect to the repo, branch `main`, **Git folder = `fabric_workspace`**.
   (Only validated Notebook items live there, so the first sync is low-risk.)
4. **Source control → Update all** → the 7 notebooks appear in the workspace.

**Per-change** thereafter: commit + push, then **Update all** in the Git panel.

---

## Run order (after first sync)
1. Open **rm_fraud_06_orchestrator** → **Run all**. It executes generator →
   bronze → silver → train → score → dq by name. Produces:
   - `rm_fraud_lh`: `bronze_transactions`, `bronze_transactions_valid`,
     `bronze_transactions_quarantine`, `silver_transactions_enriched`, `gold_fraud_scores`
   - `rm_obs_lh`: `dq_metrics`
   - MLflow: registered model `rm_fraud_model`
2. For incremental runs, set `RUN_TRAINING = False` in the orchestrator.

## Hot path + alerting  (`fabric/kql/rm_fraud_hotpath.kql`)
1. In `rm_fraud_00_generator`, set `KQL_URI` to the Eventhouse Query URI
   (portal → rm_fraud_eh) to enable the hot-path write.
2. Run `rm_fraud_hotpath.kql` in the Eventhouse queryset → creates
   `raw_transactions`, `alert_candidates`, and the update policy.
3. Data Activator: one-time alert on `alert_candidates` (steps in the .kql file).

## BI  (`docs/rm_fraud_bi_guide.md`)
Build the `rm_fraud_sm` Direct Lake model + report using the DAX provided
(~5 clicks; hand-authored TMDL is intentionally avoided as it breaks Git sync).

---

## What is automated vs. your residual actions
**Automated (code / API):** all item creation for lakehouses/eventhouse, all
notebook logic, contract enforcement, ML train+score, DQ observability, KQL
hot-path script, orchestration by name. Pipeline ID-wiring will be done from the
read APIs after the first sync (you don't wire IDs).

**Yours (irreducible / small):**
1. Confirm a live **capacity** on the workspace (nothing runs without it).
2. Connect Git + click **Update all** (one-time + per change).
3. Paste the Eventhouse **Query URI** into the generator (one value) to light up the hot path.
4. Build the semantic model/report (~5 clicks) and the Data Activator alert (one rule).
5. Eyeball the dashboard/alert once live.

## Verification checklist
1. **Flow** — bronze + (if KQL_URI set) raw_transactions populated.
2. **Integrity** — row counts reconcile bronze→silver→gold; quarantine catches bad rows.
3. **Contract** — a deliberately bad batch lands in `bronze_transactions_quarantine`.
4. **ML** — `rm_fraud_03_train` prints AUC/precision/recall; targets AUC>0.90, precision>0.85, recall>0.80.
5. **Hot path** — a large/nocturnal-risky txn appears in `alert_candidates`; Activator fires.
6. **BI** — `Fraud Rate %` card matches the SQL cross-check.
7. **DQ** — `dq_metrics` has rows per layer; `alert_triggered` behaves on induced breach.
