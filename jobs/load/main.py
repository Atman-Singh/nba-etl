import argparse
import os
from datetime import datetime
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

from jobs.box_scores import load_box_scores
from jobs.daily_players import load_players
from jobs.historical_players import load_historical_players


def main():
    load_dotenv()

    parser = argparse.ArgumentParser()
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date")
    parser.add_argument("--players", action="store_true")

    args = parser.parse_args()

    date_format = os.environ["DATE_FORMAT"]
    if args.players:
        if args.end_date:
            try:
                start = datetime.strptime(args.start_date, date_format).date()
                end = datetime.strptime(args.end_date, date_format).date()
            except ValueError as error:
                parser.error(f"Invalid date: {error}")
            if end < start:
                parser.error("End date cannot precede start date.")
            load_historical_players(os.environ["S3_BUCKET"], args.start_date, args.end_date)
            return

        today = datetime.now(ZoneInfo("America/New_York")).strftime(date_format)
        if args.start_date != today:
            parser.error("Player loading without an end date requires today's Eastern date.")
        load_players(os.environ["S3_BUCKET"], today)
        return

    start = datetime.strptime(args.start_date, date_format).date()

    if not args.end_date:
        end = start
    else:
        end = datetime.strptime(args.end_date, date_format).date()
        if end < start:
            parser.error("End date cannot precede start date.")

    batch_size = int(os.environ["BATCH_SIZE"])
    if batch_size <= 0:
        parser.error("Batch size must be positive.")

    load_box_scores(os.environ["S3_BUCKET"], start, end, batch_size)


if __name__ == "__main__":
    main()
