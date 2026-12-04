-- Local setup: schema, product data, fictional reviewers, validation.

-- Execute as a SQL script, not as a single statement.

-- No tables or databases are dropped. Do not run seed_cases until real signals arrive.


-- ===== ops_schema.sql =====
-- Purpose: Create the Pfizer Signal Desk operational database (11 tables).
-- Input: None. Output: pfizer_safety schema.
-- Run: Execute this entire file in MySQL Workbench.
-- Existing tables and data are retained.

CREATE DATABASE IF NOT EXISTS pfizer_safety;
USE pfizer_safety;

CREATE TABLE IF NOT EXISTS manufacturer (
    manufacturer_id INT AUTO_INCREMENT PRIMARY KEY,
    manufacturer_name VARCHAR(150) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS drug_class (
    class_id INT AUTO_INCREMENT PRIMARY KEY,
    class_name VARCHAR(150) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS product (
    product_id INT AUTO_INCREMENT PRIMARY KEY,
    manufacturer_id INT NOT NULL,
    class_id INT NOT NULL,
    brand_name VARCHAR(100) NOT NULL,
    generic_name VARCHAR(150) NOT NULL,
    is_pfizer BOOLEAN NOT NULL,
    UNIQUE (brand_name),
    UNIQUE (generic_name),
    FOREIGN KEY (manufacturer_id) REFERENCES manufacturer(manufacturer_id),
    FOREIGN KEY (class_id) REFERENCES drug_class(class_id)
);

CREATE TABLE IF NOT EXISTS active_ingredient (
    ingredient_id INT AUTO_INCREMENT PRIMARY KEY,
    ingredient_name VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS product_ingredient (
    product_id INT NOT NULL,
    ingredient_id INT NOT NULL,
    PRIMARY KEY (product_id, ingredient_id),
    FOREIGN KEY (product_id) REFERENCES product(product_id),
    FOREIGN KEY (ingredient_id) REFERENCES active_ingredient(ingredient_id)
);

CREATE TABLE IF NOT EXISTS label_version (
    label_id INT AUTO_INCREMENT PRIMARY KEY,
    product_id INT NOT NULL,
    set_id VARCHAR(100) NOT NULL,
    effective_date DATE NOT NULL,
    source_url VARCHAR(500),
    UNIQUE (product_id, set_id, effective_date),
    FOREIGN KEY (product_id) REFERENCES product(product_id)
);

-- SIGNAL is a reserved MySQL keyword; use backticks everywhere.
CREATE TABLE IF NOT EXISTS `signal` (
    signal_id INT AUTO_INCREMENT PRIMARY KEY,
    product_id INT NOT NULL,
    reaction_pt VARCHAR(255) NOT NULL,
    `year` INT NOT NULL,
    `quarter` VARCHAR(2) NOT NULL,
    a BIGINT,
    b BIGINT,
    c BIGINT,
    d BIGINT,
    prr DOUBLE,
    ror DOUBLE,
    ror_ci_lower DOUBLE,
    ror_ci_upper DOUBLE,
    chi_square DOUBLE,
    signal_flag BOOLEAN,
    label_status VARCHAR(30) DEFAULT 'pending',
    label_citation TEXT,
    label_id INT,
    UNIQUE (product_id, reaction_pt, `year`, `quarter`),
    FOREIGN KEY (product_id) REFERENCES product(product_id),
    FOREIGN KEY (label_id) REFERENCES label_version(label_id)
);

CREATE TABLE IF NOT EXISTS reviewer (
    reviewer_id INT AUTO_INCREMENT PRIMARY KEY,
    reviewer_name VARCHAR(100) NOT NULL,
    email VARCHAR(150) NOT NULL UNIQUE,
    `role` VARCHAR(50)
);

CREATE TABLE IF NOT EXISTS review_case (
    case_id INT AUTO_INCREMENT PRIMARY KEY,
    signal_id INT NOT NULL,
    reviewer_id INT,
    priority VARCHAR(20) DEFAULT 'Medium',
    status VARCHAR(30) DEFAULT 'Open',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    closed_at DATETIME,
    FOREIGN KEY (signal_id) REFERENCES `signal`(signal_id),
    FOREIGN KEY (reviewer_id) REFERENCES reviewer(reviewer_id)
);

CREATE TABLE IF NOT EXISTS review_decision (
    decision_id INT AUTO_INCREMENT PRIMARY KEY,
    case_id INT NOT NULL,
    reviewer_id INT NOT NULL,
    decision VARCHAR(50) NOT NULL,
    comments TEXT,
    decision_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (case_id) REFERENCES review_case(case_id),
    FOREIGN KEY (reviewer_id) REFERENCES reviewer(reviewer_id)
);

CREATE TABLE IF NOT EXISTS case_status_history (
    history_id INT AUTO_INCREMENT PRIMARY KEY,
    case_id INT NOT NULL,
    reviewer_id INT NOT NULL,
    old_status VARCHAR(30),
    new_status VARCHAR(30) NOT NULL,
    changed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (case_id) REFERENCES review_case(case_id),
    FOREIGN KEY (reviewer_id) REFERENCES reviewer(reviewer_id)
);


-- ===== seed_products.sql =====
-- Purpose: Populate the 15-product master and ingredient bridge.
-- Input: Suhail's scope_drugs.csv (as provided in team chat), blueprint.
-- Output: Products, drug classes, companies and ingredient mappings.
-- Run: After ops_schema.sql, in MySQL Workbench.
-- Company names are provisional project groupings, not verified NDC labelers.
-- Jointly marketed products use one primary company for this draft.

USE pfizer_safety;
DROP TEMPORARY TABLE IF EXISTS scope_drugs;
CREATE TEMPORARY TABLE scope_drugs (
    generic_name VARCHAR(150) NOT NULL,
    brand_name VARCHAR(100) NOT NULL,
    class_name VARCHAR(150) NOT NULL,
    manufacturer_name VARCHAR(150) NOT NULL,
    is_pfizer BOOLEAN NOT NULL
);

INSERT INTO scope_drugs VALUES
('apixaban', 'Eliquis', 'Anticoagulant (DOAC)', 'Pfizer', 1),
('rivaroxaban', 'Xarelto', 'Anticoagulant (DOAC)', 'Johnson & Johnson', 0),
('dabigatran', 'Pradaxa', 'Anticoagulant (DOAC)', 'Boehringer Ingelheim', 0),
('edoxaban', 'Savaysa', 'Anticoagulant (DOAC)', 'Daiichi Sankyo', 0),
('palbociclib', 'Ibrance', 'CDK4/6 inhibitor', 'Pfizer', 1),
('ribociclib', 'Kisqali', 'CDK4/6 inhibitor', 'Novartis', 0),
('abemaciclib', 'Verzenio', 'CDK4/6 inhibitor', 'Eli Lilly', 0),
('tofacitinib', 'Xeljanz', 'JAK inhibitor', 'Pfizer', 1),
('upadacitinib', 'Rinvoq', 'JAK inhibitor', 'AbbVie', 0),
('baricitinib', 'Olumiant', 'JAK inhibitor', 'Eli Lilly', 0),
('enzalutamide', 'Xtandi', 'Androgen receptor inhibitor', 'Pfizer', 1),
('apalutamide', 'Erleada', 'Androgen receptor inhibitor', 'Johnson & Johnson', 0),
('darolutamide', 'Nubeqa', 'Androgen receptor inhibitor', 'Bayer', 0),
('nirmatrelvir/ritonavir', 'Paxlovid', 'COVID-19 oral antiviral', 'Pfizer', 1),
('molnupiravir', 'Lagevrio', 'COVID-19 oral antiviral', 'Merck', 0);

START TRANSACTION;

INSERT INTO manufacturer (manufacturer_name)
SELECT DISTINCT s.manufacturer_name
FROM scope_drugs s
WHERE NOT EXISTS (
    SELECT 1 FROM manufacturer m
    WHERE m.manufacturer_name = s.manufacturer_name
);

INSERT INTO drug_class (class_name)
SELECT DISTINCT s.class_name
FROM scope_drugs s
WHERE NOT EXISTS (
    SELECT 1 FROM drug_class c WHERE c.class_name = s.class_name
);

INSERT INTO product (manufacturer_id, class_id, brand_name, generic_name, is_pfizer)
SELECT m.manufacturer_id, c.class_id, s.brand_name, s.generic_name, s.is_pfizer
FROM scope_drugs s
JOIN manufacturer m ON s.manufacturer_name = m.manufacturer_name
JOIN drug_class c ON s.class_name = c.class_name
WHERE NOT EXISTS (
    SELECT 1 FROM product p WHERE p.brand_name = s.brand_name
);

INSERT INTO active_ingredient (ingredient_name)
SELECT DISTINCT SUBSTRING_INDEX(s.generic_name, '/', 1)
FROM scope_drugs s
WHERE NOT EXISTS (
    SELECT 1 FROM active_ingredient a
    WHERE a.ingredient_name = SUBSTRING_INDEX(s.generic_name, '/', 1)
);

INSERT INTO active_ingredient (ingredient_name)
SELECT 'ritonavir'
WHERE NOT EXISTS (
    SELECT 1 FROM active_ingredient WHERE ingredient_name = 'ritonavir'
);

INSERT INTO product_ingredient (product_id, ingredient_id)
SELECT p.product_id, a.ingredient_id
FROM product p
JOIN scope_drugs s ON s.brand_name = p.brand_name
JOIN active_ingredient a
    ON a.ingredient_name = SUBSTRING_INDEX(s.generic_name, '/', 1)
    OR a.ingredient_name = SUBSTRING_INDEX(s.generic_name, '/', -1)
WHERE NOT EXISTS (
    SELECT 1 FROM product_ingredient pi
    WHERE pi.product_id = p.product_id AND pi.ingredient_id = a.ingredient_id
);

COMMIT;
DROP TEMPORARY TABLE scope_drugs;


-- ===== seed_reviewers.sql =====
-- Purpose: Insert six fictional reviewers for workflow testing.
-- Input: reviewer table. Output: Six synthetic reviewers.
-- Run: After ops_schema.sql. SQL alternative to seed_reviewers.py.

USE pfizer_safety;

INSERT INTO reviewer (reviewer_name, email, `role`) VALUES
('James Wilson', 'james@example.com', 'Safety Analyst'),
('Emily Davis', 'emily@example.com', 'Safety Analyst'),
('Michael Brown', 'michael@example.com', 'Medical Reviewer'),
('Sarah Miller', 'sarah@example.com', 'Medical Reviewer'),
('David Lee', 'david@example.com', 'Senior Reviewer'),
('Jessica Taylor', 'jessica@example.com', 'Safety Manager')
ON DUPLICATE KEY UPDATE reviewer_id = reviewer.reviewer_id;


-- ===== verify_setup.sql =====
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

