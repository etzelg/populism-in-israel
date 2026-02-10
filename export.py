"""
Export Knesset statements data for analysis in pandas / Jupyter / R.

Usage:
    # Export all statements to CSV
    python export.py --format csv --output statements.csv

    # Export specific committee
    python export.py --format csv --committee "ועדת הכלכלה" --output economy.csv

    # Export to JSON (one record per line, good for NLP pipelines)
    python export.py --format jsonl --output statements.jsonl

    # Export session-level summary (one row per session)
    python export.py --format csv --level session --output sessions.csv

    # Export speaker-level summary
    python export.py --format csv --level speaker --output speakers.csv
"""
import argparse
import csv
import json
import sqlite3
import sys
from pathlib import Path


def get_conn(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    return conn


def export_statements(conn: sqlite3.Connection, args) -> list[dict]:
    """Export individual statements with all metadata."""
    conditions = []
    params = []

    if args.committee:
        conditions.append("c.name LIKE ?")
        params.append(f"%{args.committee}%")
    if args.speaker:
        conditions.append("sp.name LIKE ?")
        params.append(f"%{args.speaker}%")
    if args.party:
        conditions.append("p.name LIKE ?")
        params.append(f"%{args.party}%")
    if args.knesset:
        conditions.append("se.knesset_num = ?")
        params.append(args.knesset)
    if args.date_from:
        conditions.append("se.date >= ?")
        params.append(args.date_from)
    if args.date_to:
        conditions.append("se.date <= ?")
        params.append(args.date_to)

    where = " AND ".join(conditions) if conditions else "1=1"

    rows = conn.execute(f"""
        SELECT
            st.id AS statement_id,
            se.date,
            se.knesset_num,
            c.name AS committee,
            se.title AS session_title,
            se.protocol_name,
            ch.name AS chairman,
            sp.name AS speaker,
            sp.gender AS speaker_gender,
            p.name AS party,
            st.word_count,
            st.sentence_count,
            st.is_chairman,
            st.ordinal,
            st.text
        FROM statements st
        JOIN sessions se ON st.session_id = se.id
        JOIN committees c ON se.committee_id = c.id
        JOIN speakers sp ON st.speaker_id = sp.id
        LEFT JOIN parties p ON st.party_id = p.id
        LEFT JOIN speakers ch ON se.chairman_id = ch.id
        WHERE {where}
        ORDER BY se.date, se.id, st.ordinal
    """, params).fetchall()

    return [dict(r) for r in rows]


def export_sessions(conn: sqlite3.Connection, args) -> list[dict]:
    """Export session-level summaries."""
    conditions = []
    params = []

    if args.committee:
        conditions.append("c.name LIKE ?")
        params.append(f"%{args.committee}%")
    if args.knesset:
        conditions.append("se.knesset_num = ?")
        params.append(args.knesset)
    if args.date_from:
        conditions.append("se.date >= ?")
        params.append(args.date_from)
    if args.date_to:
        conditions.append("se.date <= ?")
        params.append(args.date_to)

    where = " AND ".join(conditions) if conditions else "1=1"

    rows = conn.execute(f"""
        SELECT
            se.id AS session_id,
            se.date,
            se.knesset_num,
            c.name AS committee,
            se.title AS session_title,
            se.protocol_name,
            ch.name AS chairman,
            COUNT(st.id) AS total_statements,
            COUNT(DISTINCT st.speaker_id) AS unique_speakers,
            SUM(st.word_count) AS total_words,
            SUM(st.sentence_count) AS total_sentences,
            MIN(st.word_count) AS min_statement_words,
            MAX(st.word_count) AS max_statement_words,
            ROUND(AVG(st.word_count), 1) AS avg_statement_words
        FROM sessions se
        JOIN committees c ON se.committee_id = c.id
        LEFT JOIN speakers ch ON se.chairman_id = ch.id
        LEFT JOIN statements st ON st.session_id = se.id
        WHERE {where}
        GROUP BY se.id
        ORDER BY se.date
    """, params).fetchall()

    return [dict(r) for r in rows]


def export_speakers(conn: sqlite3.Connection, args) -> list[dict]:
    """Export speaker-level summaries."""
    rows = conn.execute("""
        SELECT
            sp.name AS speaker,
            sp.gender,
            COUNT(DISTINCT p.name) AS parties_count,
            GROUP_CONCAT(DISTINCT p.name) AS parties,
            COUNT(st.id) AS total_statements,
            SUM(st.word_count) AS total_words,
            ROUND(AVG(st.word_count), 1) AS avg_words_per_statement,
            COUNT(DISTINCT se.id) AS sessions_attended,
            COUNT(DISTINCT c.id) AS committees_count,
            MIN(se.date) AS first_appearance,
            MAX(se.date) AS last_appearance,
            SUM(st.is_chairman) AS times_as_chairman
        FROM speakers sp
        JOIN statements st ON st.speaker_id = sp.id
        JOIN sessions se ON st.session_id = se.id
        JOIN committees c ON se.committee_id = c.id
        LEFT JOIN parties p ON st.party_id = p.id
        GROUP BY sp.id
        ORDER BY total_words DESC
    """).fetchall()

    return [dict(r) for r in rows]


def write_csv(rows: list[dict], output: str):
    if not rows:
        print("No data to export.")
        return
    with open(output, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"Exported {len(rows):,} rows to {output}")


def write_jsonl(rows: list[dict], output: str):
    with open(output, "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"Exported {len(rows):,} records to {output}")


def main():
    parser = argparse.ArgumentParser(description="Export Knesset statements for analysis")
    parser.add_argument("--db", default="knesset.db", help="Path to SQLite database")
    parser.add_argument("--format", choices=["csv", "jsonl"], default="csv")
    parser.add_argument("--output", "-o", required=True, help="Output file path")
    parser.add_argument(
        "--level",
        choices=["statement", "session", "speaker"],
        default="statement",
        help="Export granularity",
    )
    parser.add_argument("--committee", help="Filter by committee name (partial match)")
    parser.add_argument("--speaker", help="Filter by speaker name (partial match)")
    parser.add_argument("--party", help="Filter by party name (partial match)")
    parser.add_argument("--knesset", type=int, help="Filter by Knesset number")
    parser.add_argument("--date-from", help="Filter from date (YYYY-MM-DD)")
    parser.add_argument("--date-to", help="Filter to date (YYYY-MM-DD)")
    args = parser.parse_args()

    if not Path(args.db).exists():
        print(f"Database {args.db} not found. Run setup_db.py and ingest.py first.")
        sys.exit(1)

    conn = get_conn(args.db)

    if args.level == "statement":
        rows = export_statements(conn, args)
    elif args.level == "session":
        rows = export_sessions(conn, args)
    elif args.level == "speaker":
        rows = export_speakers(conn, args)

    if args.format == "csv":
        write_csv(rows, args.output)
    elif args.format == "jsonl":
        write_jsonl(rows, args.output)

    conn.close()


if __name__ == "__main__":
    main()
