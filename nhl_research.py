#!/usr/bin/env python3
"""
NHL Research MVP — сборщик данных NHL.
Собирает расписание, Play-by-Play и результаты периодов.
Не размещает ставки и не изменяет NHL Monitor.
"""
from __future__ import annotations

import csv
import json
import logging
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

DB_PATH = Path(os.getenv("DB_PATH", "data/nhl_research.sqlite3"))
SIGNALS_CSV = Path(os.getenv("SIGNALS_CSV", "nhl_v72_melbet_log.csv"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "20"))
NHL_BASE = "https://api-web.nhle.com/v1"

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "NHL-Research/0.1"})

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("nhl_research")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def db_connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


SCHEMA = """
CREATE TABLE IF NOT EXISTS games (
    game_id INTEGER PRIMARY KEY,
    game_date TEXT,
    season INTEGER,
    game_type INTEGER,
    home_team TEXT,
    away_team TEXT,
    game_state TEXT,
    start_time_utc TEXT,
    last_seen_utc TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS game_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    game_id INTEGER NOT NULL,
    captured_at_utc TEXT NOT NULL,
    game_state TEXT,
    period INTEGER,
    clock TEXT,
    home_score INTEGER,
    away_score INTEGER,
    raw_json TEXT,
    FOREIGN KEY(game_id) REFERENCES games(game_id),
    UNIQUE(game_id, captured_at_utc)
);
CREATE TABLE IF NOT EXISTS plays (
    play_id TEXT PRIMARY KEY,
    game_id INTEGER NOT NULL,
    period INTEGER,
    time_in_period TEXT,
    event_type TEXT,
    description TEXT,
    team_abbrev TEXT,
    home_score INTEGER,
    away_score INTEGER,
    event_time_utc TEXT,
    raw_json TEXT,
    first_seen_utc TEXT NOT NULL,
    FOREIGN KEY(game_id) REFERENCES games(game_id)
);
CREATE TABLE IF NOT EXISTS period_outcomes (
    game_id INTEGER NOT NULL,
    period INTEGER NOT NULL,
    home_goals INTEGER NOT NULL,
    away_goals INTEGER NOT NULL,
    total_goals INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    calculated_at_utc TEXT NOT NULL,
    PRIMARY KEY(game_id, period),
    FOREIGN KEY(game_id) REFERENCES games(game_id)
);
CREATE TABLE IF NOT EXISTS imported_signals (
    signal_key TEXT PRIMARY KEY,
    imported_at_utc TEXT NOT NULL,
    source_file TEXT NOT NULL,
    raw_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS data_quality (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    checked_at_utc TEXT NOT NULL,
    game_id INTEGER,
    check_name TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_plays_game_period ON plays(game_id, period);
CREATE INDEX IF NOT EXISTS idx_snapshots_game_time ON game_snapshots(game_id, captured_at_utc);
"""


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    conn.commit()


def get_json(url: str) -> dict[str, Any]:
    response = SESSION.get(url, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()


def get_schedule() -> list[dict[str, Any]]:
    data = get_json(f"{NHL_BASE}/schedule/now")
    games: list[dict[str, Any]] = []
    for day in data.get("gameWeek", []):
        games.extend(day.get("games", []))
    if not games and isinstance(data.get("games"), list):
        games = data["games"]
    return games


def team_abbrev(team_obj: Any) -> str | None:
    if not isinstance(team_obj, dict):
        return None
    return team_obj.get("abbrev")


def game_id_of(game: dict[str, Any]) -> int | None:
    try:
        return int(game.get("id") or game.get("gameId"))
    except (TypeError, ValueError):
        return None


def upsert_game(conn: sqlite3.Connection, game: dict[str, Any]) -> int | None:
    gid = game_id_of(game)
    if gid is None:
        return None

    home = game.get("homeTeam", {})
    away = game.get("awayTeam", {})

    conn.execute(
        """
        INSERT INTO games(
            game_id, game_date, season, game_type,
            home_team, away_team, game_state,
            start_time_utc, last_seen_utc
        ) VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT(game_id) DO UPDATE SET
            game_date=excluded.game_date,
            season=excluded.season,
            game_type=excluded.game_type,
            home_team=excluded.home_team,
            away_team=excluded.away_team,
            game_state=excluded.game_state,
            start_time_utc=excluded.start_time_utc,
            last_seen_utc=excluded.last_seen_utc
        """,
        (
            gid,
            game.get("gameDate"),
            game.get("season"),
            game.get("gameType"),
            team_abbrev(home),
            team_abbrev(away),
            game.get("gameState") or game.get("gameScheduleState"),
            game.get("startTimeUTC"),
            utc_now(),
        ),
    )
    return gid


def extract_period_clock(pbp: dict[str, Any]):
    descriptor = pbp.get("periodDescriptor") or {}
    clock_obj = pbp.get("clock") or {}

    try:
        period = int(descriptor.get("number"))
    except (TypeError, ValueError):
        period = None

    clock = (
        clock_obj.get("timeRemaining")
        or clock_obj.get("timeInPeriod")
    )
    return period, clock


def extract_plays(pbp: dict[str, Any]) -> list[dict[str, Any]]:
    for key in ("plays", "allPlays", "playByPlay"):
        value = pbp.get(key)
        if isinstance(value, list):
            return value
    return []


def play_identity(game_id: int, play: dict[str, Any], index: int) -> str:
    event_id = play.get("eventId") or play.get("id")
    if event_id is not None:
        return f"{game_id}:{event_id}"
    return f"{game_id}:idx:{index}"


def save_pbp(conn, game_id: int, pbp: dict[str, Any]) -> None:
    plays = extract_plays(pbp)

    if not plays:
        conn.execute(
            """
            INSERT INTO data_quality(
                checked_at_utc, game_id, check_name, status, detail
            ) VALUES(?,?,?,?,?)
            """,
            (
                utc_now(),
                game_id,
                "pbp_events_present",
                "WARN",
                "No recognized plays array in PBP response",
            ),
        )
        return

    for idx, play in enumerate(plays):
        period_desc = play.get("periodDescriptor") or {}
        details = play.get("details") or {}

        event_type = (
            play.get("typeDescKey")
            or play.get("type")
            or play.get("eventType")
        )

        description = (
            play.get("description")
            or details.get("description")
            or play.get("typeDescKey")
            or ""
        )

        team = details.get("eventOwnerTeamId") or details.get("eventOwnerTeam")
        if isinstance(team, dict):
            team = team.get("abbrev")

        period = period_desc.get("number") or play.get("period")
        time_in_period = play.get("timeInPeriod")
        home_score = play.get("homeScore")
        away_score = play.get("awayScore")
        event_time = play.get("time") or play.get("timestamp")

        key = play_identity(game_id, play, idx)

        conn.execute(
            """
            INSERT INTO plays(
                play_id, game_id, period, time_in_period,
                event_type, description, team_abbrev,
                home_score, away_score, event_time_utc,
                raw_json, first_seen_utc
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(play_id) DO UPDATE SET
                period=excluded.period,
                time_in_period=excluded.time_in_period,
                event_type=excluded.event_type,
                description=excluded.description,
                team_abbrev=excluded.team_abbrev,
                home_score=excluded.home_score,
                away_score=excluded.away_score,
                event_time_utc=excluded.event_time_utc,
                raw_json=excluded.raw_json
            """,
            (
                key,
                game_id,
                period,
                time_in_period,
                str(event_type or ""),
                str(description),
                str(team) if team is not None else None,
                home_score,
                away_score,
                str(event_time) if event_time else None,
                json.dumps(play, ensure_ascii=False),
                utc_now(),
            ),
        )

    conn.execute(
        """
        INSERT INTO data_quality(
            checked_at_utc, game_id, check_name, status, detail
        ) VALUES(?,?,?,?,?)
        """,
        (
            utc_now(),
            game_id,
            "pbp_events_present",
            "OK",
            f"{len(plays)} plays received",
        ),
    )


def save_snapshot(conn, game_id: int, game: dict[str, Any], pbp: dict[str, Any]):
    period, clock = extract_period_clock(pbp)

    home_score = (game.get("homeTeam") or {}).get("score")
    away_score = (game.get("awayTeam") or {}).get("score")

    conn.execute(
        """
        INSERT OR IGNORE INTO game_snapshots(
            game_id, captured_at_utc, game_state,
            period, clock, home_score, away_score, raw_json
        ) VALUES(?,?,?,?,?,?,?,?)
        """,
        (
            game_id,
            utc_now(),
            game.get("gameState"),
            period,
            clock,
            home_score,
            away_score,
            json.dumps(
                {"game": game, "pbp_meta": {"period": period, "clock": clock}},
                ensure_ascii=False,
            ),
        ),
    )


def calculate_period_outcomes(conn, game_id: int) -> None:
    rows = conn.execute(
        """
        SELECT period, event_type, description, raw_json
        FROM plays WHERE game_id=?
        """,
        (game_id,),
    ).fetchall()

    goals_by_period: dict[int, int] = {}

    for row in rows:
        try:
            period = int(row["period"])
        except (TypeError, ValueError):
            continue

        event_type = (row["event_type"] or "").lower()
        raw = json.loads(row["raw_json"] or "{}")
        details = raw.get("details") or {}

        is_goal = (
            event_type == "goal"
            or event_type.endswith("_goal")
            or details.get("eventType") == "goal"
        )

        if is_goal:
            goals_by_period[period] = goals_by_period.get(period, 0) + 1

    for period, total in goals_by_period.items():
        conn.execute(
            """
            INSERT INTO period_outcomes(
                game_id, period, home_goals, away_goals,
                total_goals, outcome, calculated_at_utc
            ) VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(game_id, period) DO UPDATE SET
                total_goals=excluded.total_goals,
                outcome=excluded.outcome,
                calculated_at_utc=excluded.calculated_at_utc
            """,
            (
                game_id,
                period,
                0,
                0,
                total,
                "RECORDED_GOALS_ONLY",
                utc_now(),
            ),
        )


def import_monitor_csv(conn) -> int:
    if not SIGNALS_CSV.exists():
        log.info("Signal CSV not found; skipping import")
        return 0

    imported = 0

    with SIGNALS_CSV.open(
        "r", encoding="utf-8-sig", newline=""
    ) as file:
        reader = csv.DictReader(file)

        for index, row in enumerate(reader):
            raw = json.dumps(row, ensure_ascii=False, sort_keys=True)
            key = f"{SIGNALS_CSV.name}:{index}:{raw}"

            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO imported_signals(
                    signal_key, imported_at_utc, source_file, raw_json
                ) VALUES(?,?,?,?)
                """,
                (key, utc_now(), SIGNALS_CSV.name, raw),
            )

            imported += cursor.rowcount

    return imported


def collect_once() -> None:
    conn = db_connect()

    try:
        init_db(conn)

        schedule = get_schedule()
        log.info("Schedule returned %d games", len(schedule))

        collected = 0

        for game in schedule:
            game_id = upsert_game(conn, game)

            if game_id is None:
                continue

            collected += 1
            state = str(game.get("gameState") or "").upper()

            if state in {"LIVE", "CRIT", "FINAL", "OFF"}:
                try:
                    pbp = get_json(
                        f"{NHL_BASE}/gamecenter/{game_id}/play-by-play"
                        if __name__ == "__main__":
    main()
