# test_review_db.py
# Tests review_db.py against a local copy of the pfizer_safety schema (04_mysql/setup_local.sql).
# It only uses its own test rows: signals with year 2099 and reactions starting "TEST - ",
# and removes them again at the end. Do not run it against the production database.
#
# Run:  python test_review_db.py                    (uses pymysql, like the app)
#       python test_review_db.py mysql-connector    (optional second check)
# Needs: pip install pymysql cryptography   (cryptography is needed for MySQL 8 logins)
# Connection: MYSQL_HOST / MYSQL_PORT / MYSQL_USER / MYSQL_DATABASE, password from
# MYSQL_PASSWORD or typed in when asked.

import logging
import os
import sys
from getpass import getpass

import review_db

LIB = sys.argv[1] if len(sys.argv) > 1 else "pymysql"
HOST = os.getenv("MYSQL_HOST", "localhost")
PORT = int(os.getenv("MYSQL_PORT", "3306"))
USER = os.getenv("MYSQL_USER", "root")
DATABASE = os.getenv("MYSQL_DATABASE", "pfizer_safety")
PASSWORD = os.getenv("MYSQL_PASSWORD") or getpass("MySQL password for %s: " % USER)


# technical details from review_db go to this file, as they would on the EC2
logging.basicConfig(filename="test_review_db.log", level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")


def connect():
    # autocommit off, like the page will do on the EC2
    if LIB == "pymysql":
        import pymysql
        return pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, database=DATABASE,
                               autocommit=False)
    import mysql.connector
    return mysql.connector.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, database=DATABASE,
                                   autocommit=False)


conn = connect()
print("[INFO] connected with", LIB, "to", DATABASE, "on", HOST)
passed = 0
failed = 0


def check(name, condition):
    global passed, failed
    if condition:
        passed += 1
        print("[PASS]", name)
    else:
        failed += 1
        print("[FAIL]", name)


def query(sql, params=()):
    cur = conn.cursor()
    cur.execute(sql, params)
    rows = [tuple(r) for r in cur.fetchall()]   # same shape for both libraries
    cur.close()
    conn.commit()
    return rows


def run(sql, params=()):
    cur = conn.cursor()
    cur.execute(sql, params)
    cur.close()
    conn.commit()


def cleanup():
    test = "SELECT signal_id FROM `signal` WHERE `year` = 2099 AND reaction_pt LIKE 'TEST - %%'"
    cases = "SELECT case_id FROM review_case WHERE signal_id IN (%s)" % test
    run("DELETE FROM case_status_history WHERE case_id IN (SELECT case_id FROM (%s) x)" % cases)
    run("DELETE FROM review_decision WHERE case_id IN (SELECT case_id FROM (%s) x)" % cases)
    run("DELETE FROM review_case WHERE signal_id IN (SELECT signal_id FROM (%s) x)" % test)
    run("DELETE FROM `signal` WHERE `year` = 2099 AND reaction_pt LIKE 'TEST - %%'")


def counts(signal_id):
    c = query("SELECT COUNT(*) FROM review_case WHERE signal_id = %s", (signal_id,))[0][0]
    d = query("""SELECT COUNT(*) FROM review_decision WHERE case_id IN
                 (SELECT case_id FROM review_case WHERE signal_id = %s)""", (signal_id,))[0][0]
    h = query("""SELECT COUNT(*) FROM case_status_history WHERE case_id IN
                 (SELECT case_id FROM review_case WHERE signal_id = %s)""", (signal_id,))[0][0]
    return (c, d, h)


# ---- test data -------------------------------------------------------------
cleanup()   # in case an earlier run stopped half-way
product_id = query("SELECT product_id FROM product WHERE brand_name = 'Xeljanz'")[0][0]
reviewer_1 = query("SELECT reviewer_id FROM reviewer ORDER BY reviewer_id LIMIT 1")[0][0]
reviewer_2 = query("SELECT reviewer_id FROM reviewer ORDER BY reviewer_id LIMIT 1 OFFSET 1")[0][0]
for name, prr in [("TEST - A new signal", 6.0), ("TEST - B existing case", 3.5), ("TEST - C rollback", 1.2)]:
    run("""INSERT INTO `signal` (product_id, reaction_pt, `year`, `quarter`, prr, signal_flag, label_status)
           VALUES (%s, %s, 2099, 'Q4', %s, 1, 'uncertain')""", (product_id, name, prr))
sig_a = query("SELECT signal_id FROM `signal` WHERE reaction_pt = 'TEST - A new signal'")[0][0]
sig_b = query("SELECT signal_id FROM `signal` WHERE reaction_pt = 'TEST - B existing case'")[0][0]
sig_c = query("SELECT signal_id FROM `signal` WHERE reaction_pt = 'TEST - C rollback'")[0][0]
run("INSERT INTO review_case (signal_id, reviewer_id, priority, status) VALUES (%s, NULL, 'Medium', 'Open')",
    (sig_b,))
print("[INFO] test signals:", sig_a, sig_b, sig_c, "| reviewers:", reviewer_1, reviewer_2)

# ---- 1. no case yet: the first decision creates the case ----------------------
r = review_db.get_case_status(conn, sig_a)
check("no case before the first decision", r["ok"] and r["case_id"] is None and r["decisions"] == [])

r = review_db.save_decision(conn, sig_a, reviewer_1, "Further Investigation", "TEST - first look")
check("first decision saved and case created", r["ok"] and r["case_created"] and r["new_status"] == "In Review")
case_a = r["case_id"]
row = query("SELECT priority, status, reviewer_id, closed_at FROM review_case WHERE case_id = %s", (case_a,))[0]
check("new case: priority High (PRR 6), In Review, reviewer filled, not closed",
      row[0] == "High" and row[1] == "In Review" and row[2] == reviewer_1 and row[3] is None)
check("history row Open -> In Review",
      query("SELECT old_status, new_status FROM case_status_history WHERE case_id = %s", (case_a,))
      == [("Open", "In Review")])

# ---- 2. same status again: decision added, no new history row ------------------
r = review_db.save_decision(conn, sig_a, reviewer_2, "Further Investigation", "TEST - second look")
check("second Further Investigation saved, status unchanged", r["ok"] and r["new_status"] == "In Review"
      and not r["case_created"] and r["case_id"] == case_a)
check("still one case, two decisions, one history row", counts(sig_a) == (1, 2, 1))
check("case reviewer not overwritten by the second reviewer",
      query("SELECT reviewer_id FROM review_case WHERE case_id = %s", (case_a,))[0][0] == reviewer_1)

# ---- 3. closing decision ---------------------------------------------------
r = review_db.save_decision(conn, sig_a, reviewer_2, "Recommend label update", "TEST - close it")
check("closing decision saved, case Closed", r["ok"] and r["new_status"] == "Closed")
row = query("SELECT status, closed_at FROM review_case WHERE case_id = %s", (case_a,))[0]
check("closed_at is set", row[0] == "Closed" and row[1] is not None)
check("history now Open -> In Review -> Closed",
      query("SELECT old_status, new_status FROM case_status_history WHERE case_id = %s ORDER BY history_id",
            (case_a,)) == [("Open", "In Review"), ("In Review", "Closed")])

# ---- 4. closed case refuses new decisions, nothing is written ---------------------
before = counts(sig_a)
r = review_db.save_decision(conn, sig_a, reviewer_1, "Further Investigation", "TEST - should fail")
check("decision on a Closed case is refused with the page message", (not r["ok"]) and r["error"] == review_db.MSG_CLOSED)
check("nothing written for the refused decision", counts(sig_a) == before)

# ---- 5. existing Open case closed directly ------------------------------------
r = review_db.save_decision(conn, sig_b, reviewer_2, "Already on label - no action", "TEST - on label")
case_b = query("SELECT case_id FROM review_case WHERE signal_id = %s", (sig_b,))[0][0]
check("existing case used (not a new one) and closed", r["ok"] and not r["case_created"]
      and r["case_id"] == case_b and r["new_status"] == "Closed")
check("history Open -> Closed",
      query("SELECT old_status, new_status FROM case_status_history WHERE case_id = %s", (case_b,))
      == [("Open", "Closed")])
check("empty case reviewer filled in",
      query("SELECT reviewer_id FROM review_case WHERE case_id = %s", (case_b,))[0][0] == reviewer_2)

# ---- 6. bad input is refused before anything is written --------------------------
r = review_db.save_decision(conn, sig_c, reviewer_1, "Ship it", "TEST")
check("unknown decision refused", (not r["ok"]) and r["error"] == review_db.MSG_UNKNOWN_DECISION)
r = review_db.save_decision(conn, sig_c, 999999, "Further Investigation", "TEST")
check("unknown reviewer refused", (not r["ok"]) and r["error"] == review_db.MSG_NO_REVIEWER)
r = review_db.save_decision(conn, 999999999, reviewer_1, "Further Investigation", "TEST")
check("unknown signal refused", (not r["ok"]) and r["error"] == review_db.MSG_NO_SIGNAL)
check("signal C still has no case", counts(sig_c) == (0, 0, 0))

# ---- 7. rollback: an error after the case was created leaves nothing behind -----------
too_long = "TEST - " + "x" * 70000          # longer than a TEXT column can hold
r = review_db.save_decision(conn, sig_c, reviewer_1, "Further Investigation", too_long)
check("database error returns the general message, no technical text",
      (not r["ok"]) and r["error"] == review_db.MSG_SAVE_FAILED)
check("rollback: no case, decision or history left for signal C", counts(sig_c) == (0, 0, 0))

# ---- 8. read back for the page -------------------------------------------------
r = review_db.get_case_status(conn, sig_a)
check("get_case_status: Closed with 3 decisions, newest first",
      r["ok"] and r["status"] == "Closed" and len(r["decisions"]) == 3
      and r["decisions"][0]["decision"] == "Recommend label update")

# ---- 9. label_status untouched -------------------------------------------------
check("signal.label_status not changed",
      [x[0] for x in query("SELECT label_status FROM `signal` WHERE signal_id IN (%s, %s, %s)",
                           (sig_a, sig_b, sig_c))] == ["uncertain"] * 3)

cleanup()
check("test rows removed", query("SELECT COUNT(*) FROM `signal` WHERE `year` = 2099")[0][0] == 0)
conn.close()

# ---- 10. broken connection: the page gets a message, nothing is raised ----------------
r1 = review_db.save_decision(conn, sig_a, reviewer_1, "Further Investigation", "TEST")
r2 = review_db.get_case_status(conn, sig_a)
check("closed connection: both functions return the general message",
      r1 == {"ok": False, "error": review_db.MSG_SAVE_FAILED} and r2 == {"ok": False, "error": review_db.MSG_READ_FAILED})
print("[INFO] %d passed, %d failed" % (passed, failed))
