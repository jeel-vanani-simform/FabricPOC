# Fraud domain — semantic model + Power BI report

The medallion + ML + DQ layers are fully code-driven. The semantic model and
report are the one place a hand-authored definition is fragile (Direct Lake
TMDL/PBIR metadata breaks Git sync easily), so this is a **~5-click build**
using the DAX below. Everything it depends on (`gold_fraud_scores`,
`dq_metrics`) is produced by the notebooks.

## 1. Create the Direct Lake semantic model
1. Open **rm_fraud_lh** → SQL analytics endpoint → **New semantic model**.
2. Name it `rm_fraud_sm`. Include tables: `gold_fraud_scores`,
   `silver_transactions_enriched`. From **rm_obs_lh** add `dq_metrics`.
3. (Optional) mark `event_time` as the date column for time intelligence.

## 2. Add these DAX measures (New measure on `gold_fraud_scores`)

```dax
Total Transactions = DISTINCTCOUNT ( gold_fraud_scores[transaction_id] )

Flagged Count = CALCULATE ( [Total Transactions], gold_fraud_scores[fraud_flag] = 1 )

Fraud Rate % = DIVIDE ( [Flagged Count], [Total Transactions] ) * 100

Flagged $ Exposure = CALCULATE ( SUM ( gold_fraud_scores[amount] ), gold_fraud_scores[fraud_flag] = 1 )

Avg Fraud Score = AVERAGE ( gold_fraud_scores[fraud_score] )

-- Model quality (uses the injected ground-truth label is_fraud)
True Positives  = CALCULATE ( [Total Transactions], gold_fraud_scores[fraud_flag] = 1, gold_fraud_scores[is_fraud] = 1 )
False Positives = CALCULATE ( [Total Transactions], gold_fraud_scores[fraud_flag] = 1, gold_fraud_scores[is_fraud] = 0 )
False Negatives = CALCULATE ( [Total Transactions], gold_fraud_scores[fraud_flag] = 0, gold_fraud_scores[is_fraud] = 1 )
Precision = DIVIDE ( [True Positives], [True Positives] + [False Positives] )
Recall    = DIVIDE ( [True Positives], [True Positives] + [False Negatives] )
```

DQ scorecard measure on `dq_metrics`:
```dax
Active DQ Alerts = CALCULATE ( COUNTROWS ( dq_metrics ), dq_metrics[alert_triggered] = TRUE() )
```

## 3. Report pages (New report on rm_fraud_sm)
**Page 1 — Fraud Operations**
- Cards: `Fraud Rate %`, `Flagged Count`, `Flagged $ Exposure`, `Avg Fraud Score`
- Column chart: `Flagged Count` by `merchant_category`
- Line chart: `Flagged Count` by `event_time` (hour)
- Table: top flagged transactions (`transaction_id`, `amount`, `risk_reason`, `fraud_score`)

**Page 2 — Model & Data Quality**
- Cards: `Precision`, `Recall`, `Active DQ Alerts`
- Matrix: `dq_metrics` by `table_name` / `metric_name` / `status`

## 4. Verify against source
Cross-check a couple of tiles with direct SQL on the endpoint, e.g.:
```sql
SELECT CAST(SUM(fraud_flag) AS float)/COUNT(*)*100 AS fraud_rate_pct FROM gold_fraud_scores;
```
The card `Fraud Rate %` should match.
