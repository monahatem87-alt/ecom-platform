-- =====================================================================
-- explain_partition_pruning.sql   (HIV-5)
-- fact_sales is partitioned by order_date. When the WHERE clause filters
-- on order_date, Hive reads ONLY that partition folder (partition pruning).
-- =====================================================================

-- 1) The plan: the filter on order_date is applied on the partition,
--    and the TableScan reads 1 partition, not all of them.
EXPLAIN EXTENDED
SELECT COUNT(*), SUM(line_amount)
FROM ecom_gold.fact_sales
WHERE order_date = '2017-03-03';

-- 2) The input list: shows exactly which partitions are read.
--    With the filter  -> 1 partition.
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM ecom_gold.fact_sales WHERE order_date = '2017-03-03';

--    Without the filter -> all partitions (for comparison).
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM ecom_gold.fact_sales;
