from jobs.utils.player_snapshot import player_row, read_snapshot
from storage import Storage


def load_players(bucket, snapshot_date):
    snapshot = read_snapshot(bucket, f"raw/players/date={snapshot_date}/snapshot.json")
    rows = [
        {**player_row(entry["profile"]), "team_id": int(entry["team_id"])}
        for entry in snapshot
    ]

    player_ids = {row["id"] for row in rows}
    if len(player_ids) != len(rows) or len({row["team_id"] for row in rows}) != 30:
        raise ValueError(f"Incomplete or duplicated player snapshot for {snapshot_date}")

    with Storage.rds() as conn:
        with conn.cursor() as cursor:
            cursor.executemany("""
                INSERT INTO nba.players AS player (id, display_name, position, team_id)
                VALUES (%(id)s, %(display_name)s, %(position)s, %(team_id)s)
                ON CONFLICT (id) DO UPDATE SET
                    display_name = EXCLUDED.display_name,
                    position = EXCLUDED.position,
                    team_id = EXCLUDED.team_id
                WHERE (player.display_name, player.position, player.team_id)
                    IS DISTINCT FROM
                    (EXCLUDED.display_name, EXCLUDED.position, EXCLUDED.team_id)
                """, rows)
            changed = cursor.rowcount
            cursor.execute("""
                UPDATE nba.players
                SET team_id = NULL
                WHERE team_id IS NOT NULL AND id <> ALL(%s)
                """, (sorted(player_ids),))
            cleared = cursor.rowcount

    print(f"Refreshed {len(rows)} players for {snapshot_date}: {changed} inserted or updated, "
          f"{cleared} team assignments cleared")
