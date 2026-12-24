from endpoints import Endpoints
from client import Client
from jobs.utils.date_range import get_dates
from dotenv import load_dotenv
import asyncio

async def extract_historical_box_scores(start_date:str, end_date:str):

    load_dotenv()

    try:
        client = Client()
        dates = get_dates(start_date, end_date)

        tasks = [
            client.fetch(Endpoints.games(date))
            for date in dates
        ]

        responses = await asyncio.gather(
            *tasks,
            return_exceptions=True
        )
        successes = [response for response in responses if not isinstance(response, BaseException)]

        game_ids = [game["id"] 
                    for response in successes
                    for game in response["events"]
                    if game["status"]["type"]["completed"]]

        tasks = [client.fetch(Endpoints.box_scores(game_id)) for game_id in game_ids]
        responses = await asyncio.gather(*tasks, return_exceptions=True)

        box_scores = []
        for game_id, response in zip(game_ids, responses):
            if isinstance(response, BaseException):
                print(f"Failed to extract {game_id}: {response}")
            else:
                print(f"Successfully extracted {game_id}")
                box_scores.append(response)
        if len(box_scores) == 0:
            print(f"No games found between {start_date} and {end_date}")
        
        return box_scores
    finally:
        await client.close()
