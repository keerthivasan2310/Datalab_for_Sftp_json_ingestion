-- hhf pipeline — post-run validation & reconciliation (Databricks SQL).
-- READ-ONLY: SELECTs over the pipeline's tables. Run after each pipeline update
-- (SQL editor or `databricks experimental aitools tools query`). Every query
-- returns a `status` column: PASS / FAIL (or INFO where there is nothing to assert).
--
-- Change the catalog for stage/prod (hhf_stage / hhf_prod).
USE CATALOG hhf;

-- 1. Primary-key NULL validation (silver must have none) ---------------------
SELECT 'silver_customers' AS table_name, COUNT_IF(customer_id IS NULL) AS null_keys,
       IF(COUNT_IF(customer_id IS NULL) = 0, 'PASS', 'FAIL') AS status FROM silver.silver_customers
UNION ALL
SELECT 'silver_products', COUNT_IF(product_id IS NULL),
       IF(COUNT_IF(product_id IS NULL) = 0, 'PASS', 'FAIL') FROM silver.silver_products
UNION ALL
SELECT 'silver_chat_messages', COUNT_IF(message_id IS NULL OR conversation_id IS NULL),
       IF(COUNT_IF(message_id IS NULL OR conversation_id IS NULL) = 0, 'PASS', 'FAIL')
FROM silver.silver_chat_messages;

-- 2. Duplicate / primary-key uniqueness validation ---------------------------
SELECT 'silver_customers' AS table_name, COUNT(*) - COUNT(DISTINCT customer_id) AS duplicate_keys,
       IF(COUNT(*) = COUNT(DISTINCT customer_id), 'PASS', 'FAIL') AS status FROM silver.silver_customers
UNION ALL
SELECT 'silver_products', COUNT(*) - COUNT(DISTINCT product_id),
       IF(COUNT(*) = COUNT(DISTINCT product_id), 'PASS', 'FAIL') FROM silver.silver_products
UNION ALL
SELECT 'silver_chat_messages', COUNT(*) - COUNT(DISTINCT message_id),
       IF(COUNT(*) = COUNT(DISTINCT message_id), 'PASS', 'FAIL') FROM silver.silver_chat_messages;

-- 3. Allowed values / required columns / types in silver ----------------------
SELECT 'chat role in (user, assistant)' AS check_name,
       COUNT_IF(role NOT IN ('user', 'assistant')) AS violations,
       IF(COUNT_IF(role NOT IN ('user', 'assistant')) = 0, 'PASS', 'FAIL') AS status
FROM silver.silver_chat_messages
UNION ALL
SELECT 'chat message_timestamp not null', COUNT_IF(message_timestamp IS NULL),
       IF(COUNT_IF(message_timestamp IS NULL) = 0, 'PASS', 'FAIL') FROM silver.silver_chat_messages
UNION ALL
SELECT 'product price > 0', COUNT_IF(price IS NULL OR price <= 0),
       IF(COUNT_IF(price IS NULL OR price <= 0) = 0, 'PASS', 'FAIL') FROM silver.silver_products
UNION ALL
SELECT 'customer email lower-case + trimmed', COUNT_IF(email <> lower(trim(email))),
       IF(COUNT_IF(email <> lower(trim(email))) = 0, 'PASS', 'FAIL') FROM silver.silver_customers
UNION ALL
SELECT 'customer_name required', COUNT_IF(customer_name IS NULL),
       IF(COUNT_IF(customer_name IS NULL) = 0, 'PASS', 'FAIL') FROM silver.silver_customers;

SELECT table_name, column_name, data_type          -- data-type validation (INFO)
FROM information_schema.columns
WHERE table_schema = 'silver'
  AND table_name IN ('silver_customers', 'silver_products', 'silver_chat_messages')
  AND column_name IN ('created_at', 'updated_at', 'price', 'message_timestamp', 'user_id')
ORDER BY table_name, column_name;

-- 4. Bronze → Silver reconciliation ------------------------------------------
-- Streaming datasets: every bronze row is either quarantined or merged into
-- silver by AUTO CDC, which collapses re-deliveries/updates of the same key:
--   bronze_rows = quarantine_rows + silver_rows + collapsed_rows  (collapsed ≥ 0)
-- Products (full load, batch): bronze = silver + quarantine + de-duplicated.
WITH c AS (
  SELECT 'customers' AS dataset,
         (SELECT COUNT(*) FROM bronze.bronze_customers)     AS bronze_rows,
         (SELECT COUNT(*) FROM silver.silver_customers)     AS silver_rows,
         (SELECT COUNT(*) FROM silver.quarantine_customers) AS quarantine_rows
  UNION ALL
  SELECT 'chat',
         (SELECT COUNT(*) FROM bronze.bronze_chat_messages),
         (SELECT COUNT(*) FROM silver.silver_chat_messages),
         (SELECT COUNT(*) FROM silver.quarantine_chat_messages)
  UNION ALL
  SELECT 'products',
         (SELECT COUNT(*) FROM bronze.bronze_products),
         (SELECT COUNT(*) FROM silver.silver_products),
         (SELECT COUNT(*) FROM silver.quarantine_products)
)
SELECT *, bronze_rows - silver_rows - quarantine_rows AS collapsed_or_deduplicated_rows,
       IF(bronze_rows - silver_rows - quarantine_rows >= 0, 'PASS', 'FAIL') AS status
FROM c;

-- 5. Quarantine validation: counts per rule (a row can fail several rules) ----
SELECT 'quarantine_customers' AS quarantine_table, r.name AS rule, COUNT(*) AS failures
FROM silver.quarantine_customers LATERAL VIEW explode(rejection_reason) x AS r GROUP BY r.name
UNION ALL
SELECT 'quarantine_products', r.name, COUNT(*)
FROM silver.quarantine_products LATERAL VIEW explode(rejection_reason) x AS r GROUP BY r.name
UNION ALL
SELECT 'quarantine_chat_messages', r.name, COUNT(*)
FROM silver.quarantine_chat_messages LATERAL VIEW explode(rejection_reason) x AS r GROUP BY r.name
ORDER BY 1, 2;

-- Every quarantined row carries a reason + lineage (no silent / untraceable rejects)
SELECT 'quarantine rows without reason or lineage' AS check_name, SUM(n) AS violations,
       IF(SUM(n) = 0, 'PASS', 'FAIL') AS status
FROM (
  SELECT COUNT_IF(size(rejection_reason) = 0 OR source_file IS NULL) AS n FROM silver.quarantine_customers
  UNION ALL SELECT COUNT_IF(size(rejection_reason) = 0 OR source_file IS NULL) FROM silver.quarantine_products
  UNION ALL SELECT COUNT_IF(size(rejection_reason) = 0 OR source_file IS NULL) FROM silver.quarantine_chat_messages
);

-- 6. Silver → Gold aggregation validation ------------------------------------
SELECT *, IF(gold_value = silver_value, 'PASS', 'FAIL') AS status FROM (
SELECT 'customer overall = silver count' AS check_name,
       (SELECT customer_count FROM gold.gold_customer_summary WHERE summary_level = 'overall') AS gold_value,
       (SELECT COUNT(*) FROM silver.silver_customers) AS silver_value
UNION ALL
SELECT 'customer per-city sum = silver count',
       (SELECT SUM(customer_count) FROM gold.gold_customer_summary WHERE summary_level = 'city'),
       (SELECT COUNT(*) FROM silver.silver_customers)
UNION ALL
SELECT 'product per-category sum = silver count',
       (SELECT SUM(product_count) FROM gold.gold_product_summary WHERE summary_level = 'category'),
       (SELECT COUNT(*) FROM silver.silver_products)
UNION ALL
SELECT 'chat total_messages = silver count',
       (SELECT CAST(metric_value AS BIGINT) FROM gold.gold_chat_analytics WHERE metric_name = 'total_messages'),
       (SELECT COUNT(*) FROM silver.silver_chat_messages)
UNION ALL
SELECT 'chat messages_by_role sum = silver count',
       (SELECT CAST(SUM(metric_value) AS BIGINT) FROM gold.gold_chat_analytics WHERE metric_name = 'messages_by_role'),
       (SELECT COUNT(*) FROM silver.silver_chat_messages)
UNION ALL
SELECT 'chat distinct_conversations = silver distinct',
       (SELECT CAST(metric_value AS BIGINT) FROM gold.gold_chat_analytics WHERE metric_name = 'distinct_conversations'),
       (SELECT COUNT(DISTINCT conversation_id) FROM silver.silver_chat_messages)
);

-- 7. dqx execution summary for the batch products dataset (INFO) --------------
SELECT * FROM silver.silver_products_dq_summary;
