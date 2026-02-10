"""
Ingest Knesset committee protocol data into the SQLite database.

Supports two data sources:
  1. HuggingFace Knesset Corpus (HaifaCLGroup/KnessetCorpus) — pre-parsed sentences
  2. Knesset OData API — session metadata + downloadable .docx protocols

Usage:
    # Inspect the HuggingFace dataset schema (dry run)
    python ingest.py --inspect

    # Ingest from HuggingFace corpus (2015-2024, committees only)
    python ingest.py --source corpus --db knesset.db

    # Ingest from OData API (for specific date range)
    python ingest.py --source odata --db knesset.db --from-date 2024-01-01
"""
import argparse
import json
import sqlite3
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

# ---------------------------------------------------------------------------
# Lookup caches (name -> row id) to avoid repeated queries
# ---------------------------------------------------------------------------
_committee_cache: dict[str, int] = {}
_speaker_cache: dict[str, int] = {}
_party_cache: dict[tuple[str, int], int] = {}
_session_cache: dict[str, int] = {}


def get_or_create_committee(cur: sqlite3.Cursor, name: str) -> int:
    if name in _committee_cache:
        return _committee_cache[name]
    cur.execute("SELECT id FROM committees WHERE name = ?", (name,))
    row = cur.fetchone()
    if row:
        _committee_cache[name] = row[0]
        return row[0]
    cur.execute("INSERT INTO committees (name) VALUES (?)", (name,))
    _committee_cache[name] = cur.lastrowid
    return cur.lastrowid


def get_or_create_speaker(cur: sqlite3.Cursor, name: str,
                          person_id: int | None = None,
                          gender: str | None = None) -> int:
    if name in _speaker_cache:
        return _speaker_cache[name]
    cur.execute("SELECT id FROM speakers WHERE name = ?", (name,))
    row = cur.fetchone()
    if row:
        _speaker_cache[name] = row[0]
        return row[0]
    cur.execute(
        "INSERT INTO speakers (name, person_id, gender) VALUES (?, ?, ?)",
        (name, person_id, gender),
    )
    _speaker_cache[name] = cur.lastrowid
    return cur.lastrowid


def get_or_create_party(cur: sqlite3.Cursor, name: str,
                        knesset_num: int) -> int:
    key = (name, knesset_num)
    if key in _party_cache:
        return _party_cache[key]
    cur.execute(
        "SELECT id FROM parties WHERE name = ? AND knesset_num = ?",
        (name, knesset_num),
    )
    row = cur.fetchone()
    if row:
        _party_cache[key] = row[0]
        return row[0]
    cur.execute(
        "INSERT INTO parties (name, knesset_num) VALUES (?, ?)",
        (name, knesset_num),
    )
    _party_cache[key] = cur.lastrowid
    return cur.lastrowid


def get_or_create_session(
    cur: sqlite3.Cursor,
    protocol_name: str,
    committee_id: int,
    date: str,
    knesset_num: int,
    title: str | None = None,
    chairman_id: int | None = None,
    url: str | None = None,
) -> int:
    if protocol_name in _session_cache:
        return _session_cache[protocol_name]
    cur.execute("SELECT id FROM sessions WHERE protocol_name = ?", (protocol_name,))
    row = cur.fetchone()
    if row:
        _session_cache[protocol_name] = row[0]
        return row[0]
    cur.execute(
        """INSERT INTO sessions
           (protocol_name, committee_id, date, knesset_num, title, chairman_id, url)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (protocol_name, committee_id, date, knesset_num, title, chairman_id, url),
    )
    _session_cache[protocol_name] = cur.lastrowid
    return cur.lastrowid


# ---------------------------------------------------------------------------
# HuggingFace Knesset Corpus ingestion
# ---------------------------------------------------------------------------

# Knesset 20 started 2015-03-31. We want 2015-2024 data.
MIN_KNESSET = 20
MIN_DATE = "2015-01-01"
MAX_DATE = "2024-12-31"


def resolve_field(record: dict, candidates: list[str], default=None):
    """Try multiple possible field names and return the first match."""
    for c in candidates:
        if c in record and record[c] is not None:
            return record[c]
    return default


def inspect_corpus():
    """Load a small sample and print the schema for inspection."""
    try:
        from datasets import load_dataset
    except ImportError:
        print("Install the 'datasets' library: pip install datasets")
        sys.exit(1)

    print("Loading dataset sample (streaming)...")
    ds = load_dataset(
        "HaifaCLGroup/KnessetCorpus",
        split="train",
        streaming=True,
        trust_remote_code=True,
    )

    print("\n=== First 3 records ===\n")
    for i, record in enumerate(ds):
        if i >= 3:
            break
        print(json.dumps(record, ensure_ascii=False, indent=2, default=str))
        print("---")

    print("\n=== Field names ===")
    # Use the last record to list all fields
    for key, val in record.items():
        print(f"  {key}: {type(val).__name__} = {repr(val)[:120]}")


def count_words_hebrew(text: str) -> int:
    """Count words in Hebrew/mixed text."""
    return len(text.split())


def ingest_corpus(db_path: str, batch_size: int = 5000, limit: int | None = None):
    """
    Stream the HuggingFace Knesset Corpus and ingest committee data.

    Sentences from the same speaker in the same protocol that are consecutive
    are merged into a single 'statement'.
    """
    try:
        from datasets import load_dataset
    except ImportError:
        print("Install the 'datasets' library: pip install datasets")
        sys.exit(1)

    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA synchronous=NORMAL")
    cur = conn.cursor()

    print("Loading Knesset Corpus from HuggingFace (streaming)...")
    ds = load_dataset(
        "HaifaCLGroup/KnessetCorpus",
        split="train",
        streaming=True,
        trust_remote_code=True,
    )

    # We group consecutive sentences by (protocol, speaker) into statements.
    # Track current statement being built.
    current_protocol = None
    current_speaker = None
    current_sentences: list[str] = []
    current_meta: dict = {}
    ordinal_counter = 0

    total_records = 0
    total_statements = 0
    total_skipped = 0
    start_time = time.time()

    def flush_statement():
        """Write the accumulated sentences as one statement to the DB."""
        nonlocal total_statements
        if not current_sentences or not current_meta:
            return

        text = " ".join(current_sentences)
        word_count = count_words_hebrew(text)

        session_id = current_meta["session_id"]
        speaker_id = current_meta["speaker_id"]
        party_id = current_meta.get("party_id")
        is_chair = current_meta.get("is_chairman", 0)
        ordinal = current_meta["ordinal"]

        cur.execute(
            """INSERT INTO statements
               (session_id, speaker_id, party_id, text, word_count,
                sentence_count, ordinal, is_chairman)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (session_id, speaker_id, party_id, text, word_count,
             len(current_sentences), ordinal, is_chair),
        )
        total_statements += 1

    for record in ds:
        total_records += 1

        if limit and total_records > limit:
            break

        # --- Resolve field names (handle variations) ---
        protocol_type = resolve_field(
            record,
            ["protocol_type", "type", "session_type", "ProtocolType"],
            "",
        )
        # Skip plenary sessions — we only want committees
        if isinstance(protocol_type, str) and "plenary" in protocol_type.lower():
            total_skipped += 1
            continue
        # Also accept numeric type IDs (committee vs plenary varies by dataset version)
        if isinstance(protocol_type, int) and protocol_type == 1:
            # type 1 is typically plenary
            total_skipped += 1
            continue

        knesset_num = resolve_field(
            record,
            ["knesset_number", "KnessetNum", "knesset_num", "kneset_number"],
        )
        if knesset_num is not None and int(knesset_num) < MIN_KNESSET:
            total_skipped += 1
            continue

        session_date = resolve_field(
            record,
            ["protocol_date", "session_date", "date", "Date", "StartDate"],
        )
        if session_date is not None:
            date_str = str(session_date)[:10]  # "YYYY-MM-DD"
            if date_str < MIN_DATE or date_str > MAX_DATE:
                total_skipped += 1
                continue
        else:
            date_str = "unknown"

        protocol_name = resolve_field(
            record,
            ["protocol_name", "ProtocolName", "protocol_id", "meeting_id"],
            f"unknown_{total_records}",
        )
        committee_name = resolve_field(
            record,
            ["committee_name", "CommitteeName", "committee"],
            "Unknown Committee",
        )
        speaker_name = resolve_field(
            record,
            ["speaker_name", "SpeakerName", "speaker", "name"],
        )
        if not speaker_name:
            total_skipped += 1
            continue

        sentence_text = resolve_field(
            record,
            ["sentence_text", "text", "Text", "sentence", "content"],
        )
        if not sentence_text or not sentence_text.strip():
            total_skipped += 1
            continue

        faction_name = resolve_field(
            record,
            ["faction_name", "FactionName", "faction", "party", "political_group"],
        )
        is_chair = resolve_field(
            record,
            ["is_chair", "is_chairman", "IsChair", "chair"],
            False,
        )
        person_id = resolve_field(record, ["person_id", "PersonID", "mk_id"])
        gender = resolve_field(record, ["gender", "Gender"])
        topic = resolve_field(
            record,
            ["topic", "session_topic", "agenda", "Title", "title", "topic_title"],
        )

        # --- Ensure reference rows exist ---
        committee_id = get_or_create_committee(cur, committee_name)
        speaker_id = get_or_create_speaker(cur, speaker_name, person_id, gender)
        party_id = None
        if faction_name and knesset_num:
            party_id = get_or_create_party(cur, faction_name, int(knesset_num))

        # Chairman handling: first chair speaker in a protocol becomes session chairman
        chairman_id = None
        if is_chair:
            chairman_id = speaker_id

        session_id = get_or_create_session(
            cur, protocol_name, committee_id, date_str,
            int(knesset_num) if knesset_num else 0,
            title=topic, chairman_id=chairman_id,
        )

        # Update session chairman if we found a chair speaker and session has none
        if is_chair:
            cur.execute(
                "UPDATE sessions SET chairman_id = ? WHERE id = ? AND chairman_id IS NULL",
                (speaker_id, session_id),
            )
        # Update session title if we found one and session has none
        if topic:
            cur.execute(
                "UPDATE sessions SET title = ? WHERE id = ? AND title IS NULL",
                (topic, session_id),
            )

        # --- Merge consecutive sentences by same speaker in same protocol ---
        same_protocol = (protocol_name == current_protocol)
        same_speaker = (speaker_name == current_speaker)

        if same_protocol and same_speaker:
            current_sentences.append(sentence_text.strip())
        else:
            # Flush previous statement
            flush_statement()

            # Start new statement
            if not same_protocol:
                ordinal_counter = 0
            ordinal_counter += 1

            current_protocol = protocol_name
            current_speaker = speaker_name
            current_sentences = [sentence_text.strip()]
            current_meta = {
                "session_id": session_id,
                "speaker_id": speaker_id,
                "party_id": party_id,
                "is_chairman": 1 if is_chair else 0,
                "ordinal": ordinal_counter,
            }

        # Periodic commit and progress report
        if total_records % batch_size == 0:
            flush_statement()
            conn.commit()
            elapsed = time.time() - start_time
            rate = total_records / elapsed if elapsed > 0 else 0
            print(
                f"  Processed {total_records:,} sentences → "
                f"{total_statements:,} statements "
                f"(skipped {total_skipped:,}) "
                f"[{rate:,.0f} rec/s]"
            )
            # Re-start accumulation for current sentence
            current_sentences = [sentence_text.strip()]
            current_meta = {
                "session_id": session_id,
                "speaker_id": speaker_id,
                "party_id": party_id,
                "is_chairman": 1 if is_chair else 0,
                "ordinal": ordinal_counter,
            }

    # Flush last statement
    flush_statement()
    conn.commit()

    elapsed = time.time() - start_time
    print(f"\nDone in {elapsed:.1f}s")
    print(f"  Total sentences processed: {total_records:,}")
    print(f"  Total sentences skipped:   {total_skipped:,}")
    print(f"  Total statements stored:   {total_statements:,}")

    # Print summary stats
    cur.execute("SELECT COUNT(*) FROM sessions")
    print(f"  Sessions in DB: {cur.fetchone()[0]:,}")
    cur.execute("SELECT COUNT(*) FROM speakers")
    print(f"  Speakers in DB: {cur.fetchone()[0]:,}")
    cur.execute("SELECT COUNT(*) FROM committees")
    print(f"  Committees in DB: {cur.fetchone()[0]:,}")
    cur.execute("SELECT COUNT(*) FROM parties")
    print(f"  Parties in DB: {cur.fetchone()[0]:,}")

    conn.close()


# ---------------------------------------------------------------------------
# OData API ingestion (for fresh/current data)
# ---------------------------------------------------------------------------

ODATA_BASE = "https://knesset.gov.il/Odata/ParliamentInfo.svc"


def ingest_odata(db_path: str, from_date: str | None = None):
    """
    Fetch committee session metadata from Knesset OData API.
    Downloads and parses .docx protocol files for speaker statements.
    """
    import requests

    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    cur = conn.cursor()

    # Fetch committee sessions
    url = f"{ODATA_BASE}/KNS_CommitteeSession"
    params = {"$orderby": "StartDate desc", "$top": "100"}
    if from_date:
        params["$filter"] = f"StartDate ge datetime'{from_date}T00:00:00'"

    print(f"Fetching committee sessions from OData API...")
    print(f"  URL: {url}")
    print(f"  Params: {params}")

    try:
        resp = requests.get(url, params=params, timeout=30)
        resp.raise_for_status()
    except requests.RequestException as e:
        print(f"Error fetching from OData API: {e}")
        print("The Knesset API may be blocked or rate-limited. Try again later.")
        return

    # OData returns XML — parse it
    import xml.etree.ElementTree as ET

    root = ET.fromstring(resp.content)
    ns = {
        "atom": "http://www.w3.org/2005/Atom",
        "d": "http://schemas.microsoft.com/ado/2007/08/dataservices",
        "m": "http://schemas.microsoft.com/ado/2007/08/dataservices/metadata",
    }

    entries = root.findall(".//atom:entry", ns)
    print(f"  Found {len(entries)} committee sessions")

    for entry in entries:
        props = entry.find(".//m:properties", ns)
        if props is None:
            continue

        session_id_el = props.find("d:CommitteeSessionID", ns)
        committee_id_el = props.find("d:CommitteeID", ns)
        start_date_el = props.find("d:StartDate", ns)
        knesset_el = props.find("d:KnessetNum", ns)
        url_el = props.find("d:SessionUrl", ns)

        if session_id_el is None or start_date_el is None:
            continue

        date_str = str(start_date_el.text)[:10] if start_date_el.text else "unknown"
        knesset_num = int(knesset_el.text) if knesset_el is not None and knesset_el.text else 0

        print(f"  Session {session_id_el.text} on {date_str} (Knesset {knesset_num})")

    conn.commit()
    conn.close()
    print("\nOData ingestion complete (metadata only — protocol parsing not yet implemented).")
    print("Use --source corpus for full text ingestion from HuggingFace.")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Ingest Knesset committee data into the database"
    )
    parser.add_argument(
        "--source",
        choices=["corpus", "odata"],
        default="corpus",
        help="Data source: 'corpus' (HuggingFace) or 'odata' (Knesset API)",
    )
    parser.add_argument("--db", default="knesset.db", help="Path to SQLite database")
    parser.add_argument("--inspect", action="store_true", help="Inspect dataset schema and exit")
    parser.add_argument("--limit", type=int, help="Limit number of records to process")
    parser.add_argument("--batch-size", type=int, default=5000, help="Commit batch size")
    parser.add_argument("--from-date", help="Start date for OData ingestion (YYYY-MM-DD)")
    args = parser.parse_args()

    if args.inspect:
        inspect_corpus()
        return

    # Ensure database exists
    if not Path(args.db).exists():
        print(f"Database {args.db} not found. Creating it first...")
        from setup_db import create_database
        create_database(args.db)

    if args.source == "corpus":
        ingest_corpus(args.db, batch_size=args.batch_size, limit=args.limit)
    elif args.source == "odata":
        ingest_odata(args.db, from_date=args.from_date)


if __name__ == "__main__":
    main()
