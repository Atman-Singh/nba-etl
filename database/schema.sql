CREATE SCHEMA if not exists nba;

SET search_path TO nba;

CREATE TABLE players (
    id INTEGER PRIMARY KEY,
    display_name VARCHAR(100),
    position VARCHAR(5),
    team_id INTEGER
);  

CREATE TABLE box_scores (
    player_id INTEGER REFERENCES players(id)    ,
    game_id INTEGER NOT NULL,
    game_date DATE NOT NULL,
    team_id INTEGER NOT NULL,
    PRIMARY KEY (player_id, game_id),
    
    starter BOOLEAN,
    active BOOLEAN,
    did_not_play BOOLEAN,
    ejected BOOLEAN,
    dnp_reason TEXT,

    minutes_played INTEGER,
    points INTEGER,

    field_goals_made INTEGER,
    field_goals_attempted INTEGER,

    three_pointers_made INTEGER,
    three_pointers_attempted INTEGER,

    free_throws_made INTEGER,
    free_throws_attempted INTEGER,

    rebounds INTEGER,
    offensive_rebounds INTEGER,
    defensive_rebounds INTEGER,

    assists INTEGER,
    steals INTEGER,
    blocks INTEGER,
    turnovers INTEGER,
    personal_fouls INTEGER,
    plus_minus INTEGER
);


