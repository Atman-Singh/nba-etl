class Endpoints:

    BASE_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba"
    CORE_BASE_URL = "https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba"
    GAME_LIMIT = 2000

    @classmethod
    def games(cls, date: str):
        return (
            f"{cls.BASE_URL}/scoreboard"
            f"?dates={date}&limit={cls.GAME_LIMIT}"
        )

    @classmethod
    def box_scores(cls, game_id:str):
        return f"{cls.BASE_URL}/summary?event={game_id}"

    @classmethod
    def player(cls, player_id:str):
        return f"{cls.CORE_BASE_URL}/athletes/{player_id}"

    @classmethod
    def teams(cls):
        return f"{cls.BASE_URL}/teams"

    @classmethod
    def roster(cls, team_id: str):
        return f"{cls.BASE_URL}/teams/{team_id}/roster"
