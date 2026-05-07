# Atomic-Market: PostgreSQL MVCC Visualizer

**DSCI 551 Course Project — Spring 2026**  
**Student:** Ketan Totlani | USC ID: 7386085062  
**Title:** Concurrency Under Pressure: Analyzing PostgreSQL MVCC in High-Throughput Inventory Systems

---

## Project Overview

This project empirically demonstrates how PostgreSQL's **Multi-Version Concurrency Control (MVCC)** handles high-throughput concurrent writes without blocking reads. It simulates PostgreSQL's internal heap storage engine — including Copy-on-Write tuple versioning (`xmin`/`xmax`), B-Tree indexing, snapshot isolation, and VACUUM garbage collection — using a file-based SQLite backend. No external database server is required.

There are two runnable components:

| File | What it is |
|------|-----------|
| `app.py` | **Flask web app** — interactive visual dashboard showing the heap page, B-tree, observer snapshot, and live logs in real time |
| `test.py` | **CLI script** — terminal-based simulation matching the `pageinspect` output from the final report |

---

## Environment Setup

### Requirements
- Python 3.8 or higher
- No PostgreSQL installation needed

### Install dependencies

```bash
pip install flask
```

SQLite is part of Python's standard library — no separate install needed.

---

## Running the Web Application (app.py)

```bash
python app.py
```

Then open **http://localhost:5000** in your browser.

### Demo walkthrough (run in order):

1. **Initialize Database** — creates the heap with 100 Golden Tickets (XID=1001)
2. **Run Indexing Demo** — shows Sequential Scan (yellow slot pulses) vs Index Scan (blue glow), builds B-Tree
3. **Launch Flash Sale** — 20 concurrent buyers trigger Copy-on-Write; Observer panel proves snapshot isolation
4. **Run VACUUM** — dead slots are reclaimed one by one; heap compacts to 1 live tuple
5. Toggle **Disk Dump** view to see the raw SLOT | XMIN | XMAX | STATE table matching `pageinspect` output

Click **Initialize Database** at any time to reset to a clean state.

---

## Running the CLI Script (test.py)

```bash
python test.py
```

Produces terminal output including:
- Simulated `EXPLAIN ANALYZE` plans (Seq Scan vs Index Scan)
- Three disk memory dumps: INITIAL STATE, AFTER SWARM (BLOAT), AFTER VACUUM
- Observer snapshot isolation proof

Output format matches the `pageinspect` output shown in the final report.

---

## Dataset

Data is **synthetically generated** at runtime. When you run either script, it creates a fresh SQLite database file (`atomic_market.db` for the web app, `test_output.db` for the CLI) and seeds it with a single `Golden Ticket` item at quantity=100. No external dataset is needed.

---

## File Structure

```
Final/
├── app.py                  # Flask web application (main demo)
├── test.py                 # CLI simulation script
├── templates/
│   └── index.html          # Web UI (dark-themed MVCC visualizer)
├── requirements.txt        # Python dependencies (flask)
├── .gitignore              # Excludes .db files, __pycache__, logs
└── README.md               # This file
```

---

## No Secret Keys Required

This project has no API keys, credentials, or environment variables. It runs entirely locally.

---

## How It Simulates PostgreSQL Internals

| PostgreSQL Concept | How it is simulated |
|-------------------|-------------------|
| Heap storage | `heap_tuples` table with `slot`, `xmin`, `xmax`, `item`, `quantity` columns |
| Copy-on-Write UPDATE | Marks old tuple `xmax = new_xid`, inserts new tuple with `xmin = new_xid` |
| Snapshot isolation | `WHERE xmin <= snap_xid AND (xmax = 0 OR xmax > snap_xid)` |
| `pageinspect` disk dump | `SELECT slot, xmin, xmax, CASE WHEN xmax=0 THEN 'LIVE' ELSE 'DEAD' END FROM heap_tuples` |
| VACUUM | `DELETE FROM heap_tuples WHERE xmax != 0` |
| B-Tree index | `index_nodes` table storing `key_value → slot_pointer` mappings |
| XID counter | `xid_sequence` table with atomic increment via threading lock |
