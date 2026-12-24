from datetime import date, timedelta

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as fs
from psycopg import sql

from storage import Storage


def load_box_scores(bucket: str, start: date, end: date, batch_size: int):
    s3 = fs.S3FileSystem(region="us-east-1")

    dataset: ds.FileSystemDataset = ds.dataset(
        f"{bucket}/transformed/box_scores",
        filesystem=s3,
        format="parquet",
        partitioning=ds.partitioning(
            pa.schema([("game_date", pa.date32())]),
            flavor="hive"
        )
    )

    exclude = ["player_name"]
    columns = [name for name in dataset.schema.names if name not in exclude]
    query = sql.SQL("""
        INSERT INTO nba.box_scores ({})
        VALUES ({})
        ON CONFLICT DO NOTHING
        """).format(
            sql.SQL(", ").join(sql.Identifier(col) for col in columns),
            sql.SQL(", ").join(sql.Placeholder(col) for col in columns),
        )

    with Storage.rds() as conn:
        with conn.cursor() as cursor:
            current = start
            while current <= end:
                end_bound = min(end, current + timedelta(days=batch_size - 1))
                table = dataset.to_table(
                    columns=columns,
                    filter=(
                        (ds.field('game_date') >= current) &
                        (ds.field('game_date') <= end_bound)
                    )
                )

                rows = table.to_pylist()

                if rows:
                    cursor.executemany(query, rows)
                    conn.commit()

                    print(f"Inserted {cursor.rowcount} records for date range {current}-{end_bound}")

                current = end_bound + timedelta(days=1)
