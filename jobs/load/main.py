import pyarrow.dataset as ds
import pyarrow.fs as fs
import os
from dotenv import load_dotenv
from psycopg import sql
import argparse
from datetime import datetime, timedelta
from storage import Storage
import pyarrow as pa

def main():
    load_dotenv()

    parser = argparse.ArgumentParser()
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date")

    args = parser.parse_args()

    date_format = os.environ["DATE_FORMAT"]
    start = datetime.strptime(args.start_date, date_format).date()

    if not args.end_date:
        end = start
    else:
        end = datetime.strptime(args.end_date , date_format).date()
        if end < start:
            parser.error("End date cannot precede start date.")

    s3 = fs.S3FileSystem(region="us-east-1")

    dataset: ds.FileSystemDataset = ds.dataset(
        f"{os.environ["S3_BUCKET"]}/transformed/box_scores",
        filesystem=s3,
        format="parquet",
        partitioning= ds.partitioning(
            pa.schema([("game_date", pa.date32())]),
            flavor="hive"
        )
    )

    batch_size = int(os.environ["BATCH_SIZE"])
    if batch_size <= 0:
        parser.error("Batch size must be positive.")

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
                end_bound = min(end, current + timedelta(days=batch_size-1))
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

if __name__ == "__main__":
    main()