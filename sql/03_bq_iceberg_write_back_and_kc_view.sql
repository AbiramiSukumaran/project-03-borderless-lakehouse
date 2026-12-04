-- =============================================================================
-- Project 3 — Query 3: Governed Cross-Engine Executive View & Part 4 Handoff
-- =============================================================================
-- Creates a reusable, governed BigQuery view `auraretail_ds.v_vip_fulfillment_risk`
-- combining native `auraretail_ds` VIP/churn context with the live BigLake
-- Apache Iceberg tables (`warehouse_inventory`, `partner_shipments`,
-- `carrier_sla_metrics`) — including the newly evolved columns
-- (`priority_reroute_eligible`, `restock_eta_days`) written by Managed Spark.
--
-- Also feeds:
--   * Knowledge Catalog Context Sets (Part 2 semantic extension)
--   * Part 4 (AlloyDB Lakehouse Federation & Sync): AlloyDB reads the exact
--     same BigLake Iceberg tables via `USING iceberg` + BigQuery Federation
--     to trigger real-time VIP priority shipping in AuraRetail's storefront!
-- =============================================================================

CREATE OR REPLACE VIEW `YOUR_PROJECT_ID.auraretail_ds.v_vip_fulfillment_risk`
OPTIONS (
  description = "Governed zero-copy executive view joining AuraRetail Enterprise VIP orders (`cust_tier_cd=1`, `rev_adj_flg='N'`) with live BigLake Apache Iceberg fulfillment & stockout telemetry."
) AS
SELECT
  o.order_id,
  o.customer_id,
  o.order_date,
  o.region,
  o.product_category,
  o.net_amount_usd,
  c.tenure_days,
  c.churned,
  s.shipment_id,
  s.warehouse_id,
  w.warehouse_name,
  s.carrier_id,
  m.carrier_name,
  m.penalty_tier,
  s.delivery_status,
  s.sla_breached,
  s.delay_hours,
  s.priority_reroute_eligible,
  s.restock_eta_days,
  w.available_units,
  w.reorder_threshold,
  w.stockout_risk_flag,
  CASE
    WHEN s.priority_reroute_eligible AND w.stockout_risk_flag THEN 'CRITICAL_REROUTE_AND_RESTOCK'
    WHEN s.sla_breached AND c.churned = 1 THEN 'HIGH_CHURN_SLA_RECOVERY'
    WHEN s.sla_breached THEN 'ELEVATED_SLA_MONITOR'
    ELSE 'HEALTHY'
  END AS fulfillment_action_tier
FROM `YOUR_PROJECT_ID.auraretail_ds.orders` AS o
INNER JOIN `YOUR_PROJECT_ID.auraretail_ds.customers` AS c
  ON o.customer_id = c.customer_id
INNER JOIN `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.partner_shipments` AS s
  ON o.order_id = s.order_id
INNER JOIN `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.warehouse_inventory` AS w
  ON s.warehouse_id = w.warehouse_id
 AND o.product_category = w.product_category
LEFT JOIN `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.carrier_sla_metrics` AS m
  ON s.carrier_id = m.carrier_id
 AND o.region = m.region
WHERE c.cust_tier_cd = 1
  AND o.rev_adj_flg = 'N'
  AND o.net_amount_usd > 0;

-- Verify the governed view immediately
SELECT
  fulfillment_action_tier,
  COUNT(DISTINCT order_id) AS vip_order_count,
  COUNT(DISTINCT customer_id) AS affected_vip_customers,
  ROUND(SUM(net_amount_usd), 2) AS net_revenue_usd
FROM `YOUR_PROJECT_ID.auraretail_ds.v_vip_fulfillment_risk`
GROUP BY fulfillment_action_tier
ORDER BY net_revenue_usd DESC;
