-- =============================================================================
-- Project 3 — Query 2: Finance Time Travel Audit (Snapshot v1 vs. Current v2+)
-- =============================================================================
-- Business Question Answered:
--   "What did our Enterprise VIP SLA revenue-at-risk look like BEFORE Supply
--    Chain fixed the `BATCH-2026-Q3-C` carrier telemetry glitch in Managed Spark,
--    and what is the exact dollar delta today?"
--
-- Instructions:
--   Replace `SNAPSHOT_V1_TIMESTAMP` below with the exact UTC `committed_at`
--   timestamp, including milliseconds (BigQuery supports only
--   `FOR SYSTEM_TIME AS OF`), printed by `spark/02_acid_update_and_schema_evolve.py`
--   or `scripts/01_pyiceberg_vended_reader.py`.
-- =============================================================================

-- BigQuery rejects a query that references the same table both with and
-- without `FOR SYSTEM_TIME AS OF`, so Snapshot v1 is captured in a temp table first.
CREATE TEMP TABLE shipments_v1 AS
SELECT order_id, carrier_id, sla_breached
FROM `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.partner_shipments`
  FOR SYSTEM_TIME AS OF TIMESTAMP 'SNAPSHOT_V1_TIMESTAMP';

WITH before_fix_v1 AS (
  SELECT
    '1_BEFORE_SPARK_FIX_V1' AS audit_snapshot,
    s.carrier_id,
    COUNTIF(s.sla_breached) AS vip_sla_breached_orders,
    ROUND(SUM(CASE WHEN s.sla_breached THEN o.net_amount_usd ELSE 0 END), 2) AS vip_revenue_at_risk_usd
  FROM shipments_v1 AS s
  INNER JOIN `YOUR_PROJECT_ID.auraretail_ds.orders` AS o
    ON s.order_id = o.order_id
  INNER JOIN `YOUR_PROJECT_ID.auraretail_ds.customers` AS c
    ON o.customer_id = c.customer_id
  WHERE c.cust_tier_cd = 1
    AND o.rev_adj_flg = 'N'
    AND o.net_amount_usd > 0
  GROUP BY s.carrier_id
),
after_fix_current AS (
  SELECT
    '2_AFTER_SPARK_FIX_CURRENT' AS audit_snapshot,
    s.carrier_id,
    COUNTIF(s.sla_breached) AS vip_sla_breached_orders,
    ROUND(SUM(CASE WHEN s.sla_breached THEN o.net_amount_usd ELSE 0 END), 2) AS vip_revenue_at_risk_usd
  FROM `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.partner_shipments` AS s
  INNER JOIN `YOUR_PROJECT_ID.auraretail_ds.orders` AS o
    ON s.order_id = o.order_id
  INNER JOIN `YOUR_PROJECT_ID.auraretail_ds.customers` AS c
    ON o.customer_id = c.customer_id
  WHERE c.cust_tier_cd = 1
    AND o.rev_adj_flg = 'N'
    AND o.net_amount_usd > 0
  GROUP BY s.carrier_id
)
SELECT
  COALESCE(b.carrier_id, a.carrier_id) AS carrier_id,
  b.vip_sla_breached_orders AS v1_breached_orders,
  a.vip_sla_breached_orders AS current_breached_orders,
  (a.vip_sla_breached_orders - b.vip_sla_breached_orders) AS breached_orders_delta,
  b.vip_revenue_at_risk_usd AS v1_revenue_at_risk_usd,
  a.vip_revenue_at_risk_usd AS current_revenue_at_risk_usd,
  ROUND(a.vip_revenue_at_risk_usd - b.vip_revenue_at_risk_usd, 2) AS revenue_at_risk_delta_usd
FROM before_fix_v1 AS b
FULL OUTER JOIN after_fix_current AS a
  ON b.carrier_id = a.carrier_id
ORDER BY ABS(revenue_at_risk_delta_usd) DESC;
