import argparse
from pyspark.sql import SparkSession
from datetime import datetime, timedelta
import os
from dotenv import load_dotenv
import boto3
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F
from time import perf_counter

def main(): 

    load_dotenv()

    parser = argparse.ArgumentParser()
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

    spark = SparkSession.builder \
        .appName("NBA transformation") \
        .master("local[*]") \
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider"
        ) \
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("INFO")
    
    s3_bucket = os.environ["S3_BUCKET"]
    df = None
    if not args.end_date:
        try:
            df = spark.read.json(
                            f"s3a://{s3_bucket}/raw/box_scores/date={args.start_date}/"
                        )
        except AnalysisException as e:
            if e.getCondition() == "PATH_NOT_FOUND":
                print(f"No games found for {args.start_date}")
                return
            raise
    else:
        s3 = boto3.client("s3")
        paginator = s3.get_paginator("list_objects_v2")
        paths = []

        for page in paginator.paginate(
            Bucket=s3_bucket,
            Prefix="raw/box_scores/",
            Delimiter="/"
        ):
            for item in page.get("CommonPrefixes", []):
                prefix = item["Prefix"]
                game_date = prefix.rstrip("/").split("=")[-1]

                if args.start_date <= game_date <= args.end_date:
                    paths.append(f"s3a://{s3_bucket}/{prefix}")

        if not paths:
            print("No games found in the specified date range")
            return None
        df = spark.read.json(paths)

    df = df.select(
        "header.id",
        "header.competitions",
        "boxscore.players"
    )

    df = (
        df.withColumn(
            "team",
            F.explode("players")
        ).withColumn(
            "player",
            F.explode(F.col("team.statistics")[0]["athletes"])
        )
    )

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    df = df.select(
        F.col("id").try_cast("int").alias("game_id"),
        F.to_date(
            F.from_utc_timestamp(
                F.to_timestamp(F.col("competitions")[0]["date"], os.environ["DATE_FORMAT_SPARK"]),
                "America/New_York"
            )
        ).alias("game_date"),
        F.col("team.team.id").try_cast("int").alias("team_id"),
        F.col("player.athlete.id").try_cast("int").alias("player_id"),
        F.col("player.athlete.displayName").alias("player_name"),
        F.col("player.starter").alias("starter"),
        F.col("player.active").alias("active"),
        F.col("player.didNotPlay").alias("did_not_play"),
        F.col("player.ejected").alias("ejected"),
        F.col("player.reason").alias("dnp_reason"),
        F.col("team.statistics")[0]["labels"].alias("labels"),
        F.col("player.stats").alias("stats")
    )

    # [[metadata], labels: arr, stats: arr]

    df = df.withColumn(
        "stats_map",
        F.when(
            F.size(F.col("labels")) == F.size(F.col("stats")),
            F.map_from_arrays(
                        F.col("labels"),
                        F.col("stats")
            )
        )
    )
    df.select(
        F.col("labels")
    ).distinct().show(truncate=False)

    # [[metadata], labels: arr, stats: arr, stats_map: [labels: stats]]

    fg = F.split(F.col("stats_map")["FG"], "-")
    three_pt = F.split(F.col("stats_map")["3PT"], "-")
    ft = F.split(F.col("stats_map")["FT"], "-")

    df = df.select(
        "*",
        F.col("stats_map")["MIN"].try_cast("int").alias("minutes_played"),
        F.col("stats_map")["PTS"].try_cast("int").alias("points"),
        F.get(fg, 0).try_cast("int").alias("field_goals_made"),
        F.get(fg, 1).try_cast("int").alias("field_goals_attempted"),
        F.get(three_pt, 0).try_cast("int").alias("three_pointers_made"),
        F.get(three_pt, 1).try_cast("int").alias("three_pointers_attempted"),
        F.get(ft, 0).try_cast("int").alias("free_throws_made"),
        F.get(ft, 1).try_cast("int").alias("free_throws_attempted"),
        F.col("stats_map")["REB"].try_cast("int").alias("rebounds"),
        F.col("stats_map")["AST"].try_cast("int").alias("assists"),
        F.col("stats_map")["TO"].try_cast("int").alias("turnovers"),
        F.col("stats_map")["STL"].try_cast("int").alias("steals"),
        F.col("stats_map")["BLK"].try_cast("int").alias("blocks"),
        F.col("stats_map")["OREB"].try_cast("int").alias("offensive_rebounds"),
        F.col("stats_map")["DREB"].try_cast("int").alias("defensive_rebounds"),
        F.col("stats_map")["PF"].try_cast("int").alias("personal_fouls"),
        F.col("stats_map")["+/-"].try_cast("int").alias("plus_minus"),
    )
    df = df.drop("stats_map", "stats", "labels")

    # [[metadata], [stats (type casted)]]
     
    df.printSchema()
    df.show(1)

    start = perf_counter()

    print("Starting parquet write")

    df.repartition("game_date") \
        .write \
        .mode("overwrite") \
        .option("partitionOverwriteMode", "dynamic") \
        .partitionBy("game_date") \
        .parquet(f"s3a://{s3_bucket}/transformed/box_scores/")

    print(f"Finished parquet write in {perf_counter() - start:.2f}s")
    
    return df
        
if __name__ == "__main__":
    main()
    