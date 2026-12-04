-- =============================================================================
-- Project 3 — Query 1: Zero-Copy Borderless Lakehouse Join (BigQuery 4-Part P.C.N.T.)
-- =============================================================================
-- Business Question Answered:
--   "Which warehouses and carriers are causing Enterprise VIP delivery delays
--    and stockouts, and how much clean Net Revenue & churn risk is tied to them?"
--
-- How it works:
--   Joins Part 1/2 native BigQuery tables (`auraretail_ds`) LIVE against Part 3
--   open Apache Iceberg tables managed by BigLake Metastore (`auraretail_lakehouse`)
--   using 4-part P.C.N.T. naming (`project.catalog.namespace.table`) — ZERO ETL!
--
-- Applies Part 2's Knowledge Catalog governed semantics:
--   * Enterprise VIP = `cust_tier_cd = 1`
--   * Clean Net Revenue = `rev_adj_flg = 'N' AND net_amount_usd > 0`
--   * Delivery friction = `Delivery_Lost` or `Damaged_Item` support tickets
-- =============================================================================

WITH vip_delivery_tickets AS (
  SELECT
    customer_id,
    COUNT(*) AS delivery_ticket_count,
    SUM(is_escalated) AS escalated_delivery_tickets
  FROM `YOUR_PROJECT_ID.auraretail_ds.support_tickets`
  WHERE issue_category IN ('Delivery_Lost', 'Damaged_Item')
  GROUP BY customer_id
),
vip_fulfillment_joined AS (
  SELECT
    o.order_id,
    o.customer_id,
    o.order_date,
    o.region,
    o.product_category,
    o.net_amount_usd,
    c.churned,
    COALESCE(vt.delivery_ticket_count, 0) AS delivery_ticket_count,
    s.warehouse_id,
    s.carrier_id,
    s.delivery_status,
    s.sla_breached,
    s.delay_hours,
    s.priority_reroute_eligible,
    s.restock_eta_days,
    w.warehouse_name,
    w.available_units,
    w.reorder_threshold,
    w.stockout_risk_flag,
    m.carrier_name,
    m.penalty_tier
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
  LEFT JOIN vip_delivery_tickets AS vt
    ON o.customer_id = vt.customer_id
  WHERE c.cust_tier_cd = 1                 -- Part 2 governed Enterprise VIP tier
    AND o.rev_adj_flg = 'N'                -- Part 2 governed Net Revenue exclusion
    AND o.net_amount_usd > 0               -- Excludes legacy negative POS glitches
)
SELECT
  warehouse_id,
  warehouse_name,
  carrier_id,
  carrier_name,
  penalty_tier,
  COUNT(DISTINCT order_id) AS vip_clean_orders,
  COUNTIF(sla_breached) AS sla_breached_vip_orders,
  COUNTIF(delivery_status IN ('LOST_IN_TRANSIT', 'DAMAGED_IN_TRANSIT')) AS lost_or_damaged_orders,
  COUNTIF(stockout_risk_flag) AS orders_in_stockout_categories,
  COUNTIF(priority_reroute_eligible) AS reroute_eligible_orders,
  ROUND(SUM(CASE WHEN sla_breached THEN net_amount_usd ELSE 0 END), 2) AS vip_revenue_at_risk_usd,
  ROUND(AVG(CASE WHEN sla_breached THEN delay_hours END), 1) AS avg_breach_delay_hours,
  ROUND(100.0 * AVG(CAST(churned AS FLOAT64)), 1) AS cohort_churn_rate_pct
FROM vip_fulfillment_joined
GROUP BY
  warehouse_id,
  warehouse_name,
  carrier_id,
  carrier_name,
  penalty_tier
ORDER BY vip_revenue_at_risk_usd DESC
LIMIT 12;
