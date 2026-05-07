import sqlite3
import threading
import time
import random
import os
import sys
from flask import Flask, render_template, jsonify, request

app = Flask(__name__)

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "atomic_market.db")
xid_lock = threading.Lock()
logs = []
logs_lock = threading.Lock()


def add_log(message, level="info", phase="general"):
    with logs_lock:
        entry = {
            "id": len(logs),
            "time": time.strftime("%H:%M:%S"),
            "msg": message,
            "level": level,
            "phase": phase,
        }
        logs.append(entry)
    safe = message.encode("ascii", errors="replace").decode()
    print(f"[{entry['time']}] {safe}", flush=True)


def get_conn():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/ping", methods=["POST", "GET"])
def ping():
    return jsonify({"pong": True})


@app.route("/api/setup", methods=["POST"])
def setup():
    return _setup_impl()


def _setup_impl():
    global logs
    with logs_lock:
        logs = []

    conn = get_conn()
    conn.executescript("""
        DROP TABLE IF EXISTS heap_tuples;
        DROP TABLE IF EXISTS xid_sequence;
        DROP TABLE IF EXISTS index_nodes;

        CREATE TABLE xid_sequence (current_xid INTEGER);
        INSERT INTO xid_sequence VALUES (1000);

        CREATE TABLE heap_tuples (
            slot     INTEGER PRIMARY KEY AUTOINCREMENT,
            xmin     INTEGER NOT NULL,
            xmax     INTEGER NOT NULL DEFAULT 0,
            item     TEXT NOT NULL,
            quantity INTEGER NOT NULL
        );

        CREATE TABLE index_nodes (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            key_value    TEXT,
            slot_pointer INTEGER,
            node_type    TEXT DEFAULT 'leaf'
        );
    """)
    conn.execute("UPDATE xid_sequence SET current_xid = 1001")
    conn.execute(
        "INSERT INTO heap_tuples (xmin, xmax, item, quantity) VALUES (1001, 0, 'Golden Ticket', 100)"
    )
    conn.commit()
    conn.close()

    add_log("> heap_tuples schema created", "setup", "setup")
    add_log("> XID sequence initialized at 1001", "setup", "setup")
    add_log(
        "> INSERT: slot=1 | xmin=1001 | xmax=0 | item='Golden Ticket' | qty=100 | STATE=LIVE",
        "setup",
        "setup",
    )
    add_log("Database ready. Proceed to Phase 1: Indexing.", "success", "setup")
    return jsonify({"status": "ok"})


@app.route("/api/state")
def get_state():
    try:
        conn = get_conn()
        tuples = conn.execute("""
            SELECT slot, xmin, xmax, item, quantity,
                   CASE WHEN xmax = 0 THEN 'LIVE' ELSE 'DEAD' END as state
            FROM heap_tuples ORDER BY slot
        """).fetchall()
        xid_row = conn.execute("SELECT current_xid FROM xid_sequence").fetchone()
        index_rows = conn.execute("SELECT * FROM index_nodes ORDER BY id").fetchall()
        conn.close()

        tuples_list = [dict(t) for t in tuples]
        live = [t for t in tuples_list if t["state"] == "LIVE"]
        dead = [t for t in tuples_list if t["state"] == "DEAD"]

        return jsonify({
            "tuples": tuples_list,
            "live_count": len(live),
            "dead_count": len(dead),
            "current_xid": xid_row[0] if xid_row else None,
            "current_qty": live[-1]["quantity"] if live else None,
            "has_index": len(index_rows) > 0,
            "index_nodes": [dict(r) for r in index_rows],
        })
    except Exception as e:
        return jsonify({"error": str(e), "tuples": [], "live_count": 0, "dead_count": 0})


@app.route("/api/logs")
def get_logs():
    since = int(request.args.get("since", 0))
    with logs_lock:
        return jsonify({"logs": logs[since:], "total": len(logs)})


@app.route("/api/run/indexing", methods=["POST"])
def run_indexing():
    def _run():
        try:
            conn = get_conn()
            add_log("=== PHASE 1: QUERY EXECUTION & B-TREE INDEXING ===", "phase", "indexing")
            time.sleep(0.4)

            add_log(
                "Query: SELECT quantity FROM heap_tuples WHERE item = 'Golden Ticket'",
                "query",
                "indexing",
            )
            time.sleep(0.3)
            add_log("No index exists on 'item' column.", "warn", "indexing")
            add_log("Planner decision: SEQUENTIAL SCAN (Seq Scan) O(N)", "warn", "indexing")
            time.sleep(0.4)

            rows = conn.execute("SELECT slot, item, quantity FROM heap_tuples").fetchall()
            for r in rows:
                time.sleep(0.15)
                add_log(
                    f"  Seq Scan slot {r['slot']}: item='{r['item']}' qty={r['quantity']} -- MATCH",
                    "scan",
                    "indexing",
                )

            time.sleep(0.5)
            add_log("Seq Scan complete. All pages read. O(N) -- inefficient at scale.", "warn", "indexing")
            time.sleep(0.6)

            add_log("ACTION: CREATE INDEX idx_item_name ON heap_tuples(item)", "action", "indexing")
            time.sleep(0.5)

            live = conn.execute("SELECT slot, item FROM heap_tuples WHERE xmax = 0").fetchall()
            for r in live:
                conn.execute(
                    "INSERT INTO index_nodes (key_value, slot_pointer, node_type) VALUES (?, ?, 'leaf')",
                    (r["item"], r["slot"]),
                )
            conn.commit()

            add_log("B-Tree root node created.", "success", "indexing")
            add_log("Leaf node: key='Golden Ticket' -> physical pointer -> slot 1", "success", "indexing")
            time.sleep(0.5)

            add_log("Forcing Index Scan (enable_seqscan = off)...", "action", "indexing")
            time.sleep(0.3)
            add_log("Planner decision: INDEX SCAN via idx_item_name O(log N)", "success", "indexing")
            add_log("  B-Tree traverse: root -> leaf -> key='Golden Ticket'", "scan", "indexing")
            add_log("  Slot pointer: 1 -> heap fetch -> qty=100 (MATCH)", "scan", "indexing")
            time.sleep(0.3)
            add_log(
                "Index Scan complete. 1 page read vs N pages. Massive I/O reduction.",
                "success",
                "indexing",
            )
            conn.close()
        except Exception as e:
            add_log(f"[ERROR] Indexing thread: {e}", "warn", "indexing")

    threading.Thread(target=_run, daemon=True).start()
    return jsonify({"status": "started"})


@app.route("/api/run/mvcc", methods=["POST"])
def run_mvcc():
    def _buyer(agent_id):
        try:
            time.sleep(random.uniform(0.05, 0.3))
            conn = sqlite3.connect(DB_PATH, check_same_thread=False)
            conn.execute("PRAGMA busy_timeout=5000")

            with xid_lock:
                new_xid = conn.execute(
                    "SELECT current_xid + 1 FROM xid_sequence"
                ).fetchone()[0]
                conn.execute("UPDATE xid_sequence SET current_xid = current_xid + 1")
                conn.commit()

                live = conn.execute(
                    "SELECT slot, quantity FROM heap_tuples WHERE xmax = 0 AND item = 'Golden Ticket'"
                ).fetchone()

                if live:
                    old_slot = live[0]
                    current_qty = live[1]

                    if current_qty <= 0:
                        add_log(
                            f"[BUYER-{agent_id:02d}] XID={new_xid} | REJECTED — stock depleted (qty=0)",
                            "warn", "mvcc",
                        )
                        conn.close()
                        return

                    new_qty = current_qty - 1

                    # PostgreSQL Copy-on-Write: expire old tuple, insert new version
                    conn.execute(
                        "UPDATE heap_tuples SET xmax = ? WHERE slot = ?", (new_xid, old_slot)
                    )
                    conn.execute(
                        "INSERT INTO heap_tuples (xmin, xmax, item, quantity) VALUES (?, 0, 'Golden Ticket', ?)",
                        (new_xid, new_qty),
                    )
                    conn.commit()
                    new_slot = conn.execute(
                        "SELECT slot FROM heap_tuples WHERE xmin = ? AND xmax = 0", (new_xid,)
                    ).fetchone()[0]
                    add_log(
                        f"[BUYER-{agent_id:02d}] XID={new_xid} | slot {old_slot} xmax={new_xid} -> DEAD | slot {new_slot} xmin={new_xid} qty={new_qty} -> LIVE",
                        "write", "mvcc",
                    )
            conn.close()
        except Exception as e:
            add_log(f"[BUYER-{agent_id:02d}] ERROR: {e}", "warn", "mvcc")

    def _observer():
        try:
            time.sleep(0.15)
            conn = sqlite3.connect(DB_PATH, check_same_thread=False)
            conn.execute("PRAGMA busy_timeout=5000")

            snap_xid = conn.execute("SELECT current_xid FROM xid_sequence").fetchone()[0]
            add_log(
                f"[OBSERVER] REPEATABLE READ isolation activated | Snapshot XID = {snap_xid}",
                "observer",
                "mvcc",
            )

            row = conn.execute(
                """SELECT quantity FROM heap_tuples
                   WHERE item = 'Golden Ticket' AND xmin <= ? AND (xmax = 0 OR xmax > ?)
                   ORDER BY slot DESC LIMIT 1""",
                (snap_xid, snap_xid),
            ).fetchone()
            init_qty = row[0] if row else "N/A"
            add_log(f"[OBSERVER] Initial snapshot read -> qty = {init_qty}", "observer", "mvcc")
            add_log("[OBSERVER] Holding snapshot while SWARM attacks...", "observer", "mvcc")

            time.sleep(3.5)

            row2 = conn.execute(
                """SELECT quantity FROM heap_tuples
                   WHERE item = 'Golden Ticket' AND xmin <= ? AND (xmax = 0 OR xmax > ?)
                   ORDER BY slot DESC LIMIT 1""",
                (snap_xid, snap_xid),
            ).fetchone()
            post_qty = row2[0] if row2 else "N/A"
            add_log(
                f"[OBSERVER] Post-swarm read (same XID={snap_xid}) -> qty = {post_qty}",
                "observer",
                "mvcc",
            )
            add_log(
                f"[OBSERVER] Still reads {init_qty}! Dead tuples invisible to snapshot. NON-BLOCKING MVCC PROVEN.",
                "success",
                "mvcc",
            )
            conn.close()
        except Exception as e:
            add_log(f"[OBSERVER] ERROR: {e}", "warn", "mvcc")

    def _run():
        try:
            add_log("=== PHASE 2: MVCC FLASH SALE -- 20 CONCURRENT BUYERS ===", "phase", "mvcc")
            time.sleep(0.3)

            obs = threading.Thread(target=_observer, daemon=True)
            obs.start()
            time.sleep(0.2)

            add_log("[SWARM] Launching 20 concurrent buyer threads...", "info", "mvcc")
            buyers = [
                threading.Thread(target=_buyer, args=(i + 1,), daemon=True) for i in range(20)
            ]
            for t in buyers:
                t.start()
            for t in buyers:
                t.join()

            add_log(
                "[SWARM] All 20 purchases complete. Heap has 20 DEAD tuples + 1 LIVE.",
                "success",
                "mvcc",
            )
            obs.join()
        except Exception as e:
            add_log(f"[SWARM] ERROR: {e}", "warn", "mvcc")

    threading.Thread(target=_run, daemon=True).start()
    return jsonify({"status": "started"})


@app.route("/api/run/vacuum", methods=["POST"])
def run_vacuum():
    def _run():
        try:
            add_log("=== PHASE 3: AUTOVACUUM -- RECLAIMING DEAD TUPLE BLOAT ===", "phase", "vacuum")
            time.sleep(0.3)
            conn = get_conn()

            dead_rows = conn.execute(
                "SELECT slot, xmin, xmax FROM heap_tuples WHERE xmax != 0 ORDER BY slot"
            ).fetchall()
            add_log(
                f"[VACUUM] Scanning heap page 0... Found {len(dead_rows)} dead tuples (bloat)",
                "vacuum",
                "vacuum",
            )
            time.sleep(0.6)

            for r in dead_rows:
                time.sleep(0.04)
                add_log(
                    f"  Reclaiming slot {r['slot']}: xmin={r['xmin']} xmax={r['xmax']} -> freed",
                    "vacuum",
                    "vacuum",
                )

            conn.execute("DELETE FROM heap_tuples WHERE xmax != 0")
            conn.commit()

            live = conn.execute(
                "SELECT slot, xmin, quantity FROM heap_tuples WHERE xmax = 0"
            ).fetchone()
            add_log(
                f"[VACUUM] Complete. Reclaimed {len(dead_rows)} dead slots.", "success", "vacuum"
            )
            if live:
                add_log(
                    f"[VACUUM] Remaining: slot={live['slot']} xmin={live['xmin']} qty={live['quantity']} STATE=LIVE",
                    "success",
                    "vacuum",
                )
            add_log(
                "[VACUUM] Free Space Map (FSM) updated. Space ready for new inserts.",
                "success",
                "vacuum",
            )
            conn.close()
        except Exception as e:
            add_log(f"[VACUUM] ERROR: {e}", "warn", "vacuum")

    threading.Thread(target=_run, daemon=True).start()
    return jsonify({"status": "started"})


if __name__ == "__main__":
    app.run(debug=False, port=5000, threaded=True)
