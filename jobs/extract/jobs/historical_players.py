import asyncio

from client import Client
from endpoints import Endpoints
from jobs.utils.date_range import get_dates


async def extract_historical_players(start_date, end_date):
    client = Client()
    players = {}
    seen_games = set()
    try:
        for date in get_dates(start_date, end_date):
            scoreboard = await client.fetch(Endpoints.games(date))
            game_ids = {
                event["id"]
                for event in scoreboard["events"]
                if event["status"]["type"]["completed"]
            } - seen_games

            async with asyncio.TaskGroup() as tasks:
                summaries = [
                    tasks.create_task(client.fetch(Endpoints.box_scores(game_id)))
                    for game_id in sorted(game_ids)
                ]

            for summary in summaries:
                for team in summary.result()["boxscore"]["players"]:
                    for statistics in team["statistics"]:
                        for entry in statistics["athletes"]:
                            profile = entry["athlete"]
                            player_id = int(profile["id"])
                            previous = players.get(player_id)
                            if previous is None or (
                                (profile.get("position") or {}).get("abbreviation")
                                and not (previous.get("position") or {}).get("abbreviation")
                            ):
                                players[player_id] = profile
            seen_games.update(game_ids)
    finally:
        await client.close()

    return [players[player_id] for player_id in sorted(players)]
