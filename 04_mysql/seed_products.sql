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
