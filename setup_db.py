"""
Create the SQLite database schema for Knesset committee statements.

Usage:
    python setup_db.py [--db knesset.db]
"""
import argparse
import sqlite3
from pathlib import Path

SCHEMA = """
-- Reference tables
CREATE TABLE IF NOT EXISTS committees (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS parties (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    knesset_num INTEGER,
    UNIQUE(name, knesset_num)
);

CREATE TABLE IF NOT EXISTS speakers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT UNIQUE NOT NULL,
    person_id INTEGER,
    gender TEXT
);

-- Session-level data (one per committee meeting)
CREATE TABLE IF NOT EXISTS sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    protocol_name TEXT UNIQUE,
    committee_id INTEGER NOT NULL REFERENCES committees(id),
    date TEXT NOT NULL,
    knesset_num INTEGER NOT NULL,
    title TEXT,
    chairman_id INTEGER REFERENCES speakers(id),
    url TEXT
);

-- Individual statements (contiguous speech by one speaker in a session)
CREATE TABLE IF NOT EXISTS statements (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id INTEGER NOT NULL REFERENCES sessions(id),
    speaker_id INTEGER NOT NULL REFERENCES speakers(id),
    party_id INTEGER REFERENCES parties(id),
    text TEXT NOT NULL,
    word_count INTEGER NOT NULL,
    sentence_count INTEGER NOT NULL DEFAULT 1,
    ordinal INTEGER NOT NULL,
    is_chairman INTEGER DEFAULT 0
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_statements_session ON statements(session_id);
CREATE INDEX IF NOT EXISTS idx_statements_speaker ON statements(speaker_id);
CREATE INDEX IF NOT EXISTS idx_statements_party ON statements(party_id);
CREATE INDEX IF NOT EXISTS idx_sessions_date ON sessions(date);
CREATE INDEX IF NOT EXISTS idx_sessions_committee ON sessions(committee_id);
CREATE INDEX IF NOT EXISTS idx_sessions_knesset ON sessions(knesset_num);

-- Full-text search on statement text
CREATE VIRTUAL TABLE IF NOT EXISTS statements_fts USING fts5(
    text,
    content='statements',
    content_rowid='id'
);

-- Keep FTS index in sync with statements table
CREATE TRIGGER IF NOT EXISTS statements_fts_insert
    AFTER INSERT ON statements
BEGIN
    INSERT INTO statements_fts(rowid, text) VALUES (new.id, new.text);
END;

CREATE TRIGGER IF NOT EXISTS statements_fts_delete
    AFTER DELETE ON statements
BEGIN
    INSERT INTO statements_fts(statements_fts, rowid, text)
        VALUES('delete', old.id, old.text);
END;

CREATE TRIGGER IF NOT EXISTS statements_fts_update
    AFTER UPDATE ON statements
BEGIN
    INSERT INTO statements_fts(statements_fts, rowid, text)
        VALUES('delete', old.id, old.text);
    INSERT INTO statements_fts(rowid, text) VALUES (new.id, new.text);
END;
"""


def create_database(db_path: str) -> None:
    """Create the database and all tables."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.commit()
    conn.close()
    print(f"Database created at {path.resolve()}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create the Knesset statements database")
    parser.add_argument("--db", default="knesset.db", help="Path to SQLite database file")
    args = parser.parse_args()
    create_database(args.db)
