"""
FastAPI web application for browsing and searching Knesset committee statements.

Usage:
    uvicorn app:app --reload --port 8000
"""
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from fastapi import FastAPI, Query, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.templating import Jinja2Templates

DB_PATH = "knesset.db"

app = FastAPI(title="Knesset Committee Statements")
templates = Jinja2Templates(directory="templates")


@contextmanager
def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Web pages
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    with get_db() as conn:
        stats = {
            "statements": conn.execute("SELECT COUNT(*) FROM statements").fetchone()[0],
            "sessions": conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0],
            "speakers": conn.execute("SELECT COUNT(*) FROM speakers").fetchone()[0],
            "committees": conn.execute("SELECT COUNT(*) FROM committees").fetchone()[0],
            "parties": conn.execute("SELECT COUNT(*) FROM parties").fetchone()[0],
        }
        committees = conn.execute(
            "SELECT id, name FROM committees ORDER BY name"
        ).fetchall()
        parties = conn.execute(
            "SELECT DISTINCT name FROM parties ORDER BY name"
        ).fetchall()
    return templates.TemplateResponse("index.html", {
        "request": request,
        "stats": stats,
        "committees": committees,
        "parties": parties,
    })


# ---------------------------------------------------------------------------
# API endpoints
# ---------------------------------------------------------------------------

@app.get("/api/statements")
async def api_statements(
    q: str | None = Query(None, description="Full-text search query"),
    committee: str | None = Query(None),
    speaker: str | None = Query(None),
    party: str | None = Query(None),
    knesset: int | None = Query(None),
    date_from: str | None = Query(None, description="YYYY-MM-DD"),
    date_to: str | None = Query(None, description="YYYY-MM-DD"),
    chairman_only: bool = Query(False),
    min_words: int | None = Query(None),
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=500),
):
    """Search and filter statements with pagination."""
    with get_db() as conn:
        conditions = []
        params = []

        # Full-text search
        if q:
            conditions.append(
                "st.id IN (SELECT rowid FROM statements_fts WHERE statements_fts MATCH ?)"
            )
            params.append(q)

        if committee:
            conditions.append("c.name = ?")
            params.append(committee)

        if speaker:
            conditions.append("sp.name LIKE ?")
            params.append(f"%{speaker}%")

        if party:
            conditions.append("p.name = ?")
            params.append(party)

        if knesset:
            conditions.append("se.knesset_num = ?")
            params.append(knesset)

        if date_from:
            conditions.append("se.date >= ?")
            params.append(date_from)

        if date_to:
            conditions.append("se.date <= ?")
            params.append(date_to)

        if chairman_only:
            conditions.append("st.is_chairman = 1")

        if min_words:
            conditions.append("st.word_count >= ?")
            params.append(min_words)

        where = " AND ".join(conditions) if conditions else "1=1"
        offset = (page - 1) * per_page

        # Count total results
        count_sql = f"""
            SELECT COUNT(*)
            FROM statements st
            JOIN sessions se ON st.session_id = se.id
            JOIN committees c ON se.committee_id = c.id
            JOIN speakers sp ON st.speaker_id = sp.id
            LEFT JOIN parties p ON st.party_id = p.id
            WHERE {where}
        """
        total = conn.execute(count_sql, params).fetchone()[0]

        # Fetch page of results
        query_sql = f"""
            SELECT
                st.id,
                st.text,
                st.word_count,
                st.sentence_count,
                st.ordinal,
                st.is_chairman,
                se.date,
                se.knesset_num,
                se.title AS session_title,
                c.name AS committee_name,
                sp.name AS speaker_name,
                p.name AS party_name,
                ch.name AS chairman_name
            FROM statements st
            JOIN sessions se ON st.session_id = se.id
            JOIN committees c ON se.committee_id = c.id
            JOIN speakers sp ON st.speaker_id = sp.id
            LEFT JOIN parties p ON st.party_id = p.id
            LEFT JOIN speakers ch ON se.chairman_id = ch.id
            WHERE {where}
            ORDER BY se.date DESC, st.ordinal ASC
            LIMIT ? OFFSET ?
        """
        params.extend([per_page, offset])
        rows = conn.execute(query_sql, params).fetchall()

        return {
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": (total + per_page - 1) // per_page if total > 0 else 0,
            "results": [dict(r) for r in rows],
        }


@app.get("/api/stats")
async def api_stats():
    """Database-wide statistics for the dashboard."""
    with get_db() as conn:
        stats = {}

        stats["total_statements"] = conn.execute(
            "SELECT COUNT(*) FROM statements"
        ).fetchone()[0]
        stats["total_sessions"] = conn.execute(
            "SELECT COUNT(*) FROM sessions"
        ).fetchone()[0]
        stats["total_words"] = conn.execute(
            "SELECT COALESCE(SUM(word_count), 0) FROM statements"
        ).fetchone()[0]
        stats["date_range"] = dict(conn.execute(
            "SELECT MIN(date) AS earliest, MAX(date) AS latest FROM sessions"
        ).fetchone())

        # Top speakers by word count
        stats["top_speakers"] = [dict(r) for r in conn.execute("""
            SELECT sp.name, SUM(st.word_count) AS total_words,
                   COUNT(*) AS statement_count
            FROM statements st
            JOIN speakers sp ON st.speaker_id = sp.id
            GROUP BY sp.id
            ORDER BY total_words DESC
            LIMIT 20
        """).fetchall()]

        # Statements per committee
        stats["committees"] = [dict(r) for r in conn.execute("""
            SELECT c.name, COUNT(*) AS statement_count,
                   SUM(st.word_count) AS total_words
            FROM statements st
            JOIN sessions se ON st.session_id = se.id
            JOIN committees c ON se.committee_id = c.id
            GROUP BY c.id
            ORDER BY statement_count DESC
        """).fetchall()]

        # Statements per party
        stats["parties"] = [dict(r) for r in conn.execute("""
            SELECT p.name, SUM(st.word_count) AS total_words,
                   COUNT(*) AS statement_count
            FROM statements st
            JOIN parties p ON st.party_id = p.id
            GROUP BY p.name
            ORDER BY total_words DESC
        """).fetchall()]

        # Activity over time (monthly)
        stats["monthly_activity"] = [dict(r) for r in conn.execute("""
            SELECT substr(se.date, 1, 7) AS month,
                   COUNT(*) AS statement_count,
                   SUM(st.word_count) AS total_words
            FROM statements st
            JOIN sessions se ON st.session_id = se.id
            WHERE se.date != 'unknown'
            GROUP BY month
            ORDER BY month
        """).fetchall()]

        return stats


@app.get("/api/speakers")
async def api_speakers(q: str | None = Query(None)):
    """List speakers, optionally filtered by name."""
    with get_db() as conn:
        if q:
            rows = conn.execute(
                """SELECT sp.id, sp.name, sp.gender,
                          COUNT(st.id) AS statement_count,
                          SUM(st.word_count) AS total_words
                   FROM speakers sp
                   LEFT JOIN statements st ON st.speaker_id = sp.id
                   WHERE sp.name LIKE ?
                   GROUP BY sp.id
                   ORDER BY total_words DESC
                   LIMIT 100""",
                (f"%{q}%",),
            ).fetchall()
        else:
            rows = conn.execute(
                """SELECT sp.id, sp.name, sp.gender,
                          COUNT(st.id) AS statement_count,
                          SUM(st.word_count) AS total_words
                   FROM speakers sp
                   LEFT JOIN statements st ON st.speaker_id = sp.id
                   GROUP BY sp.id
                   ORDER BY total_words DESC
                   LIMIT 100"""
            ).fetchall()
        return [dict(r) for r in rows]


@app.get("/api/sessions/{session_id}")
async def api_session_detail(session_id: int):
    """Full transcript of a single session with all statements."""
    with get_db() as conn:
        session = conn.execute("""
            SELECT se.*, c.name AS committee_name, ch.name AS chairman_name
            FROM sessions se
            JOIN committees c ON se.committee_id = c.id
            LEFT JOIN speakers ch ON se.chairman_id = ch.id
            WHERE se.id = ?
        """, (session_id,)).fetchone()

        if not session:
            return {"error": "Session not found"}

        statements = conn.execute("""
            SELECT st.*, sp.name AS speaker_name, p.name AS party_name
            FROM statements st
            JOIN speakers sp ON st.speaker_id = sp.id
            LEFT JOIN parties p ON st.party_id = p.id
            WHERE st.session_id = ?
            ORDER BY st.ordinal
        """, (session_id,)).fetchall()

        return {
            "session": dict(session),
            "statements": [dict(s) for s in statements],
        }


@app.get("/api/export/csv")
async def api_export_csv(
    committee: str | None = Query(None),
    speaker: str | None = Query(None),
    party: str | None = Query(None),
    knesset: int | None = Query(None),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
):
    """Export filtered statements as CSV for analysis."""
    import csv
    import io

    def generate():
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow([
            "statement_id", "date", "knesset_num", "committee", "session_title",
            "chairman", "speaker", "party", "word_count", "sentence_count",
            "is_chairman", "text",
        ])
        yield output.getvalue()
        output.seek(0)
        output.truncate(0)

        with get_db() as conn:
            conditions = []
            params = []

            if committee:
                conditions.append("c.name = ?")
                params.append(committee)
            if speaker:
                conditions.append("sp.name LIKE ?")
                params.append(f"%{speaker}%")
            if party:
                conditions.append("p.name = ?")
                params.append(party)
            if knesset:
                conditions.append("se.knesset_num = ?")
                params.append(knesset)
            if date_from:
                conditions.append("se.date >= ?")
                params.append(date_from)
            if date_to:
                conditions.append("se.date <= ?")
                params.append(date_to)

            where = " AND ".join(conditions) if conditions else "1=1"

            cur = conn.execute(f"""
                SELECT
                    st.id, se.date, se.knesset_num, c.name, se.title,
                    ch.name, sp.name, p.name, st.word_count,
                    st.sentence_count, st.is_chairman, st.text
                FROM statements st
                JOIN sessions se ON st.session_id = se.id
                JOIN committees c ON se.committee_id = c.id
                JOIN speakers sp ON st.speaker_id = sp.id
                LEFT JOIN parties p ON st.party_id = p.id
                LEFT JOIN speakers ch ON se.chairman_id = ch.id
                WHERE {where}
                ORDER BY se.date, st.ordinal
            """, params)

            while True:
                rows = cur.fetchmany(1000)
                if not rows:
                    break
                for row in rows:
                    writer.writerow(row)
                yield output.getvalue()
                output.seek(0)
                output.truncate(0)

    return StreamingResponse(
        generate(),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=knesset_statements.csv"},
    )
