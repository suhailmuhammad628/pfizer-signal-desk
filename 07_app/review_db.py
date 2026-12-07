# review_db.py
# Saves a reviewer's decision on a signal into the MySQL review workflow (pfizer_safety)
# and reads back the current status, for the Label Review page.
#
# Rules (agreed in the team chat on 6 Dec):
#   case status:  Open -> In Review -> Closed, no reopening
#   decisions:    "Further Investigation" keeps the case In Review;
#                 "Already on label - no action", "Not a valid signal" and
#                 "Recommend label update" close the case
#   everything for one decision happens in one transaction (rollback on any error),
#   the case row is locked with SELECT ... FOR UPDATE, and signal.label_status is not changed
#
# The page passes in an open pymysql connection with autocommit off; these functions commit
# or roll back themselves. No passwords or connection settings are kept in this file.
# Both functions always return a dict and never raise: {"ok": True, ...} or
# {"ok": False, "error": <short message the page can show>}. Technical details go to the log.

import logging

log = logging.getLogger("review_db")

# ---- values agreed by the team: change them here only ----
OPEN = "Open"
IN_REVIEW = "In Review"
CLOSED = "Closed"

FURTHER_INVESTIGATION = "Further Investigation"
ALREADY_ON_LABEL = "Already on label - no action"
NOT_A_VALID_SIGNAL = "Not a valid signal"
RECOMMEND_LABEL_UPDATE = "Recommend label update"

KEEP_OPEN = [FURTHER_INVESTIGATION]                                          # case stays In Review
CLOSING = [ALREADY_ON_LABEL, NOT_A_VALID_SIGNAL, RECOMMEND_LABEL_UPDATE]     # case is Closed
DECISIONS = KEEP_OPEN + CLOSING

# ---- messages shown on the page ----
MSG_UNKNOWN_DECISION = "Please choose one of the listed decisions."
MSG_NO_SIGNAL = "This signal was not found in the database."
MSG_NO_REVIEWER = "This reviewer was not found in the database."
MSG_CLOSED = "This case is already closed."
MSG_SAVE_FAILED = "The decision could not be saved. Please try again."
MSG_READ_FAILED = "The review history could not be loaded. Please try again."


class ReviewProblem(Exception):
    # an expected problem with a message that can be shown on the page as it is
    pass


def rollback_quietly(conn):
    try:
        conn.rollback()
    except Exception:
        log.exception("rollback failed")


def priority_for(prr):
    # same demonstration rule as 04_mysql/seed_cases.sql
    if prr is not None and prr >= 5:
        return "High"
    if prr is not None and prr >= 3:
        return "Medium"
    return "Low"


def save_decision(conn, signal_id, reviewer_id, decision, comments):
    """Save one decision. Returns {"ok": True, "case_id", "new_status", ...} or {"ok": False, "error"}."""
    if decision not in DECISIONS:
        return {"ok": False, "error": MSG_UNKNOWN_DECISION}
    comments = (comments or "").strip() or None

    cur = None
    try:
        cur = conn.cursor()
        cur.execute("START TRANSACTION")

        # lock the signal row first, so two people can't create two cases for the same signal
        cur.execute("SELECT signal_id, prr FROM `signal` WHERE signal_id = %s FOR UPDATE", (signal_id,))
        row = cur.fetchone()
        if row is None:
            raise ReviewProblem(MSG_NO_SIGNAL)
        prr = row[1]

        cur.execute("SELECT reviewer_id FROM reviewer WHERE reviewer_id = %s", (reviewer_id,))
        if cur.fetchone() is None:
            raise ReviewProblem(MSG_NO_REVIEWER)

        # the case for this signal (the newest one if there were ever more than one)
        cur.execute("""SELECT case_id, status FROM review_case
                       WHERE signal_id = %s ORDER BY case_id DESC LIMIT 1 FOR UPDATE""", (signal_id,))
        row = cur.fetchone()
        case_created = False
        if row is None:
            cur.execute("""INSERT INTO review_case (signal_id, reviewer_id, priority, status)
                           VALUES (%s, %s, %s, %s)""",
                        (signal_id, reviewer_id, priority_for(prr), OPEN))
            case_id = cur.lastrowid
            old_status = OPEN
            case_created = True
        else:
            case_id, old_status = row[0], row[1]

        if old_status == CLOSED:
            raise ReviewProblem(MSG_CLOSED)

        if decision in CLOSING:
            new_status = CLOSED
        else:
            new_status = IN_REVIEW

        cur.execute("""INSERT INTO review_decision (case_id, reviewer_id, decision, comments)
                       VALUES (%s, %s, %s, %s)""", (case_id, reviewer_id, decision, comments))
        decision_id = cur.lastrowid

        if new_status != old_status:
            if new_status == CLOSED:
                cur.execute("""UPDATE review_case
                               SET status = %s, reviewer_id = COALESCE(reviewer_id, %s), closed_at = NOW()
                               WHERE case_id = %s""", (new_status, reviewer_id, case_id))
            else:
                cur.execute("""UPDATE review_case
                               SET status = %s, reviewer_id = COALESCE(reviewer_id, %s)
                               WHERE case_id = %s""", (new_status, reviewer_id, case_id))
            cur.execute("""INSERT INTO case_status_history (case_id, reviewer_id, old_status, new_status)
                           VALUES (%s, %s, %s, %s)""", (case_id, reviewer_id, old_status, new_status))
        else:
            # same status (e.g. a second "Further Investigation"): only fill an empty reviewer
            cur.execute("UPDATE review_case SET reviewer_id = COALESCE(reviewer_id, %s) WHERE case_id = %s",
                        (reviewer_id, case_id))

        conn.commit()
        return {"ok": True, "case_id": case_id, "new_status": new_status, "old_status": old_status,
                "decision_id": decision_id, "case_created": case_created}

    except ReviewProblem as e:
        rollback_quietly(conn)
        log.info("decision not saved for signal %s: %s", signal_id, e)
        return {"ok": False, "error": str(e)}
    except Exception:
        rollback_quietly(conn)
        log.exception("save_decision failed for signal %s, reviewer %s", signal_id, reviewer_id)
        return {"ok": False, "error": MSG_SAVE_FAILED}
    finally:
        if cur is not None:
            cur.close()


def get_case_status(conn, signal_id):
    """Current case and past decisions for one signal, newest decision first."""
    cur = None
    try:
        cur = conn.cursor()
        cur.execute("""SELECT c.case_id, c.status, c.priority, r.reviewer_name, c.created_at, c.closed_at
                       FROM review_case c LEFT JOIN reviewer r ON c.reviewer_id = r.reviewer_id
                       WHERE c.signal_id = %s ORDER BY c.case_id DESC LIMIT 1""", (signal_id,))
        row = cur.fetchone()
        if row is None:
            result = {"ok": True, "signal_id": signal_id, "case_id": None, "status": "No case yet",
                      "priority": None, "reviewer": None, "created_at": None, "closed_at": None,
                      "decisions": []}
        else:
            result = {"ok": True, "signal_id": signal_id, "case_id": row[0], "status": row[1],
                      "priority": row[2], "reviewer": row[3], "created_at": row[4], "closed_at": row[5],
                      "decisions": []}
            cur.execute("""SELECT d.decision_id, d.decision, d.comments, r.reviewer_name, d.decision_at
                           FROM review_decision d JOIN reviewer r ON d.reviewer_id = r.reviewer_id
                           WHERE d.case_id = %s ORDER BY d.decision_at DESC, d.decision_id DESC""", (row[0],))
            for d in cur.fetchall():
                result["decisions"].append({"decision_id": d[0], "decision": d[1], "comments": d[2],
                                            "reviewer": d[3], "decision_at": d[4]})
        # end the read so the next call sees new decisions (autocommit is off by default)
        conn.commit()
        return result
    except Exception:
        rollback_quietly(conn)
        log.exception("get_case_status failed for signal %s", signal_id)
        return {"ok": False, "error": MSG_READ_FAILED}
    finally:
        if cur is not None:
            cur.close()
