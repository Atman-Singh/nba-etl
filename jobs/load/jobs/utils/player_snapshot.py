import json
from contextlib import closing

import boto3


def read_snapshot(bucket, key):
    response = boto3.client("s3").get_object(Bucket=bucket, Key=key)
    with closing(response["Body"]) as body:
        return json.load(body)


def player_row(profile):
    display_name = profile["displayName"]
    if not isinstance(display_name, str) or not display_name.strip():
        raise ValueError(f"Missing display name for player {profile['id']}")
    return {
        "id": int(profile["id"]),
        "display_name": display_name,
        "position": (profile.get("position") or {}).get("abbreviation"),
    }
