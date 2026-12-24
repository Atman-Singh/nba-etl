from client import Client
from endpoints import Endpoints
from datetime import date
import asyncio

# returns raw json from ESPN API representing every game played today and their box scores
async def extract_daily_box_scores(start_date: str):

    try:
        client = Client()
        response = await client.fetch(
            Endpoints.games(start_date)
        )

        game_ids = [game["id"] for game in response["events"] if game["status"]["type"]["completed"]]
        
        tasks = [client.fetch(Endpoints.box_scores(game_id)) for game_id in game_ids]

        results = await asyncio.gather(*tasks, return_exceptions=True)

        box_scores = []
        for game_id, result in zip(game_ids, results):
            if isinstance(result, BaseException):
                print(f"Failed to extract {game_id}: {result}")
            else:
                print(f"Successfully extracted {game_id}")
                box_scores.append(result)

        return box_scores
    finally:
        await client.close()
