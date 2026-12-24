import os
from datetime import datetime, timedelta


def get_dates(start_date: str, end_date: str) -> list[str]:
    date_format = os.environ["DATE_FORMAT"]

    current = datetime.strptime(start_date, date_format)
    end = datetime.strptime(end_date, date_format)

    dates = []

    while current <= end:
        dates.append(current.strftime(date_format))
        current += timedelta(days=1)

    return dates
