import asyncio
import argparse
from datetime import datetime
from zoneinfo import ZoneInfo

from jobs.daily_box_scores import extract_daily_box_scores
from jobs.daily_players import extract_players
from jobs.historical_box_scores import extract_historical_box_scores
from jobs.historical_players import extract_historical_players

from storage import Storage

import os
from dotenv import load_dotenv

async def main():
    print('Starting extraction job...')
    load_dotenv()
    parser = argparse.ArgumentParser()

    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date")
    parser.add_argument("--players", action="store_true")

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

    if args.players:
        if args.end_date:
            players = await extract_historical_players(args.start_date, args.end_date)
            Storage(os.environ["S3_BUCKET"]).upload_json_to_s3(
                f"raw/players/history/{args.start_date}-{args.end_date}/snapshot.json",
                players,
            )
            print(f"Extracted {len(players)} historical player profiles")
            return

        today = datetime.now(ZoneInfo("America/New_York")).strftime(os.environ["DATE_FORMAT"])
        if args.start_date != today:
            parser.error("Player extraction without an end date requires today's Eastern date.")

        players = await extract_players()
        Storage(os.environ["S3_BUCKET"]).upload_json_to_s3(
            f"raw/players/date={today}/snapshot.json",
            players,
        )
        print(f"Extracted {len(players)} player profiles for {today}")
        return

    box_scores = []
    
    if not args.end_date:
        box_scores = await extract_daily_box_scores(args.start_date)
    else:
        box_scores = await extract_historical_box_scores(args.start_date, args.end_date)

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
