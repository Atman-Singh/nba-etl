import asyncio

from client import Client
from endpoints import Endpoints


async def extract_players():
    client = Client()
    try:
        league = await client.fetch(Endpoints.teams())
        teams = league["sports"][0]["leagues"][0]["teams"]
        team_ids = {int(entry["team"]["id"]) for entry in teams}
        if len(team_ids) != 30:
            raise ValueError(f"Expected 30 NBA teams, received {len(team_ids)}")

        team_ids = sorted(team_ids)
        async with asyncio.TaskGroup() as tasks:
            rosters = [
                tasks.create_task(client.fetch(Endpoints.roster(team_id)))
                for team_id in team_ids
            ]

        players = {}
        for team_id, task in zip(team_ids, rosters):
            athletes = task.result()["athletes"]
            if not athletes:
                raise ValueError(f"Empty roster for team {team_id}")
            for athlete in athletes:
                player_id = int(athlete["id"])
                if player_id in players:
                    raise ValueError(f"Player {player_id} appeared more than once")
                players[player_id] = {"team_id": team_id, "profile": athlete}
        return list(players.values())
    finally:
        await client.close()
