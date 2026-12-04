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
