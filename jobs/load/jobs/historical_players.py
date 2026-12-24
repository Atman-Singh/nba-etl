from jobs.utils.player_snapshot import player_row, read_snapshot
from storage import Storage


def load_historical_players(bucket, start_date, end_date):
    key = f"raw/players/history/{start_date}-{end_date}/snapshot.json"
    rows = [player_row(profile) for profile in read_snapshot(bucket, key)]
    inserted = 0
    if rows:
        with Storage.rds() as conn:
            with conn.cursor() as cursor:
                cursor.executemany(
                    """
                    INSERT INTO nba.players (id, display_name, position)
                    VALUES (%(id)s, %(display_name)s, %(position)s)
                    ON CONFLICT (id) DO NOTHING
                    """,
                    rows,
                )
                inserted = cursor.rowcount

    print(f"Inserted {inserted} of {len(rows)} historical players for {start_date} through {end_date}")
