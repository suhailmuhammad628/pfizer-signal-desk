# Purpose: Insert six fictional reviewers for workflow testing.
# Input: MYSQL_HOST, MYSQL_USER, MYSQL_PASSWORD environment variables.
# Output: Six synthetic reviewers in pfizer_safety.
# Run: pip install mysql-connector-python; python 04_mysql/seed_reviewers.py
# Alternative to seed_reviewers.sql; no need to run both.

import os
import mysql.connector

conn = mysql.connector.connect(
    host=os.environ["MYSQL_HOST"],
    port=int(os.environ.get("MYSQL_PORT", "3306")),
    user=os.environ["MYSQL_USER"],
    password=os.environ["MYSQL_PASSWORD"],
    database="pfizer_safety"
)
cursor = conn.cursor()

reviewers = [
    ("James Wilson", "james@example.com", "Safety Analyst"),
    ("Emily Davis", "emily@example.com", "Safety Analyst"),
    ("Michael Brown", "michael@example.com", "Medical Reviewer"),
    ("Sarah Miller", "sarah@example.com", "Medical Reviewer"),
    ("David Lee", "david@example.com", "Senior Reviewer"),
    ("Jessica Taylor", "jessica@example.com", "Safety Manager")
]

sql = """
INSERT INTO reviewer (reviewer_name, email, `role`)
VALUES (%s, %s, %s)
ON DUPLICATE KEY UPDATE reviewer_id = reviewer.reviewer_id
"""
cursor.executemany(sql, reviewers)
conn.commit()
cursor.execute("SELECT reviewer_id, reviewer_name, email, `role` FROM reviewer")
for row in cursor.fetchall():
    print(row)
cursor.close()
conn.close()
