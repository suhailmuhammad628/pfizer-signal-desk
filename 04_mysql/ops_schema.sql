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
