import argparse
import os
from datetime import datetime

from dotenv import load_dotenv

from jobs.box_scores import transform_box_scores


def main():
    load_dotenv()

    parser = argparse.ArgumentParser(description="Transform NBA box scores")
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
    except ValueError:
        parser.error("Dates must use YYYYMMDD format")

    return transform_box_scores(os.environ["S3_BUCKET"], args.start_date, args.end_date)


if __name__ == "__main__":
    main()
