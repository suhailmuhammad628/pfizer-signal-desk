-- Purpose: Verify the local database, product master and reviewer seeds.
-- Input: Schema and seed scripts. Output: Counts and relationships.
-- Run: After ops_schema.sql, seed_products.sql and seed_reviewers.sql.

USE pfizer_safety;
SHOW TABLES;

SELECT 'manufacturer' AS table_name, COUNT(*) AS actual_count, 9 AS expected_count FROM manufacturer
UNION ALL SELECT 'drug_class', COUNT(*), 5 FROM drug_class
UNION ALL SELECT 'product', COUNT(*), 15 FROM product
UNION ALL SELECT 'active_ingredient', COUNT(*), 16 FROM active_ingredient
UNION ALL SELECT 'product_ingredient', COUNT(*), 16 FROM product_ingredient
UNION ALL SELECT 'reviewer', COUNT(*), 6 FROM reviewer;

SELECT is_pfizer, COUNT(*) AS product_count
FROM product GROUP BY is_pfizer ORDER BY is_pfizer DESC;

SELECT p.brand_name, p.generic_name, m.manufacturer_name, c.class_name,
       a.ingredient_name
FROM product p
JOIN manufacturer m ON p.manufacturer_id = m.manufacturer_id
JOIN drug_class c ON p.class_id = c.class_id
JOIN product_ingredient pi ON p.product_id = pi.product_id
JOIN active_ingredient a ON pi.ingredient_id = a.ingredient_id
ORDER BY p.brand_name, a.ingredient_name;

-- Existing tables are not migrated by CREATE TABLE IF NOT EXISTS.
-- Inspect the schema and foreign keys before production deployment.
SELECT TABLE_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME
FROM information_schema.KEY_COLUMN_USAGE
WHERE TABLE_SCHEMA = 'pfizer_safety' AND REFERENCED_TABLE_NAME IS NOT NULL
ORDER BY TABLE_NAME, COLUMN_NAME;

-- These tables should be empty on a fresh local setup until real data arrives.
SELECT 'label_version' AS table_name, COUNT(*) AS row_count FROM label_version
UNION ALL SELECT 'signal', COUNT(*) FROM `signal`
UNION ALL SELECT 'review_case', COUNT(*) FROM review_case
UNION ALL SELECT 'review_decision', COUNT(*) FROM review_decision
UNION ALL SELECT 'case_status_history', COUNT(*) FROM case_status_history;
