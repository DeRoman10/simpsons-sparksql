import os
from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder \
        .appName("SimpsonsSparkSQL") \
        .master("local[*]") \
        .getOrCreate()

    base_dir = os.path.dirname(os.path.abspath(__file__))
    data_dir = os.path.join(base_dir, "simpsons-files").replace("\\", "/")

    # Load CSV files and register temporary SQL views
    tables = {
        "lines_table": "simpsons_script_lines.csv",
        "locations_table": "simpsons_locations.csv",
        "episodes_table": "simpsons_episodes.csv",
        "characters_table": "simpsons_characters.csv",
    }

    dfs = {}
    for view_name, filename in tables.items():
        df = spark.read.format("csv") \
            .options(header="true", escape='"') \
            .load(f"{data_dir}/{filename}")
        df.createOrReplaceTempView(view_name)
        dfs[view_name] = df

    # --- Starter Queries ---
    print("=== lines_table Schema ===")
    dfs["lines_table"].printSchema()

    print("=== First 5 Rows ===")
    spark.sql("SELECT * FROM lines_table").show(5)

    print("=== Shortest 10 Script Lines ===")
    spark.sql("""
        SELECT try_cast(word_count AS INT) AS wc, raw_text
        FROM lines_table
        WHERE try_cast(word_count AS INT) > 0
        ORDER BY wc
    """).show(10, False)

    print("=== Lines Past 10 Minutes ===")
    spark.sql("""
        SELECT count(*)
        FROM lines_table
        WHERE try_cast(timestamp_in_ms AS INT) > (10 * 60 * 1000)
    """).show()

    # --- Q1: First 50 locations containing "Springfield" (case-insensitive) ---
    print("=== Q1: First 50 Locations Containing 'Springfield' ===")
    spark.sql("""
        SELECT ROW_NUMBER() OVER (ORDER BY try_cast(id AS INT)) AS idx,
               id,
               name
        FROM locations_table
        WHERE LOWER(name) LIKE '%springfield%'
        ORDER BY idx
        LIMIT 50
    """).show(50, False)

    # --- Q2: 20 quotes from locations containing "Jerusalem" (using JOIN) ---
    print("=== Q2: 20 Quotes from Locations Containing 'Jerusalem' ===")
    spark.sql("""
        SELECT ROW_NUMBER() OVER (ORDER BY try_cast(l.id AS INT)) AS idx,
               loc.name AS location_name,
               l.raw_character_text AS character_name,
               l.spoken_words AS quote
        FROM lines_table l
        JOIN locations_table loc
          ON try_cast(l.location_id AS INT) = try_cast(loc.id AS INT)
        WHERE LOWER(loc.name) LIKE '%jerusalem%'
          AND LOWER(l.speaking_line) = 'true'
          AND l.spoken_words IS NOT NULL
        ORDER BY idx
        LIMIT 20
    """).show(20, False)

    # --- Q3: Top 20 most used locations with spoken line counts (using GROUP BY) ---
    print("=== Q3: Top 20 Most Used Locations ===")
    spark.sql("""
        SELECT ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC) AS rank,
               loc.name AS location_name,
               COUNT(*) AS line_count
        FROM lines_table l
        JOIN locations_table loc
          ON try_cast(l.location_id AS INT) = try_cast(loc.id AS INT)
        WHERE LOWER(l.speaking_line) = 'true'
        GROUP BY loc.id, loc.name
        ORDER BY rank
        LIMIT 20
    """).show(20, False)

    # --- Q4: Seasons ranked by highest average IMDb rating ---
    print("=== Q4: Seasons Ranked by Highest Average IMDb Rating ===")
    spark.sql("""
        SELECT ROW_NUMBER() OVER (ORDER BY AVG(try_cast(imdb_rating AS DOUBLE)) DESC) AS rank,
               try_cast(season AS INT) AS season,
               COUNT(*) AS episode_count,
               ROUND(AVG(try_cast(imdb_rating AS DOUBLE)), 3) AS avg_imdb_rating
        FROM episodes_table
        WHERE try_cast(season AS INT) IS NOT NULL
        GROUP BY try_cast(season AS INT)
        ORDER BY rank
    """).show(50, False)

    # --- Q5 (Custom): Top 10 characters by total words spoken ---
    print("=== Q5 (Custom): Top 10 Characters by Total Words Spoken ===")
    spark.sql("""
        SELECT ROW_NUMBER() OVER (ORDER BY SUM(try_cast(l.word_count AS INT)) DESC) AS rank,
               c.name AS character_name,
               COUNT(*) AS total_lines,
               SUM(try_cast(l.word_count AS INT)) AS total_words,
               ROUND(AVG(try_cast(l.word_count AS DOUBLE)), 2) AS avg_words_per_line
        FROM lines_table l
        JOIN characters_table c
          ON try_cast(l.character_id AS INT) = try_cast(c.id AS INT)
        WHERE LOWER(l.speaking_line) = 'true'
          AND try_cast(l.word_count AS INT) > 0
        GROUP BY c.id, c.name
        ORDER BY rank
        LIMIT 10
    """).show(10, False)

    spark.stop()


if __name__ == "__main__":
    main()