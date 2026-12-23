import asyncio
from endpoints import Endpoints
from client import Client
import argparse
from datetime import datetime
from zoneinfo import ZoneInfo

from jobs.daily import extract_daily
from jobs.historical import extract_historical

from storage import Storage

import os
from dotenv import load_dotenv

async def main():
    print('Starting extraction job...')
    load_dotenv()
    parser = argparse.ArgumentParser()

    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date")

    args = parser.parse_args()

    try:
        start = datetime.strptime(
            args.start_date, os.environ["DATE_FORMAT"]
        )

        if args.end_date:
            end = datetime.strptime(
                args.end_date, os.environ["DATE_FORMAT"]
            )

            if end < start:
                parser.error("End date cannot precede start date")
    except ValueError as e:
        parser.error(f"Invalid date: {e}")

    box_scores = []
    
    if not args.end_date:
        box_scores = await extract_daily(args.start_date)
    else:
        box_scores = await extract_historical(args.start_date, args.end_date)

    storage = Storage(os.environ["S3_BUCKET"])
    for box_score in box_scores:
        game_id = box_score["header"]["id"]

        game_datetime = box_score["header"]["competitions"][0]["date"]
        game_date = datetime.fromisoformat(
            game_datetime.replace("Z", "+00:00")
        ).astimezone(
            ZoneInfo("America/New_York")
        ).strftime(os.environ["DATE_FORMAT"])

        storage.upload_json_to_s3(
            f"raw/box_scores/date={game_date}/{game_id}.json",
            box_score
        )

if __name__ == "__main__":
    asyncio.run(main())