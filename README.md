# SparkSQL Training — The Simpsons Dataset

## Table Creation Code

```python
import os
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("SimpsonsSparkSQL") \
    .master("local[*]") \
    .getOrCreate()

DATA_DIR = os.path.join(os.path.expanduser("~"), "pyspark", "simpsons").replace("\\", "/")

df_lines = spark.read.format("csv").options(header="true", escape='"').load(f"{DATA_DIR}/simpsons_script_lines.csv")
df_lines.createOrReplaceTempView("lines_table")

df_locations = spark.read.format("csv").options(header="true", escape='"').load(f"{DATA_DIR}/simpsons_locations.csv")
df_locations.createOrReplaceTempView("locations_table")

df_episodes = spark.read.format("csv").options(header="true", escape='"').load(f"{DATA_DIR}/simpsons_episodes.csv")
df_episodes.createOrReplaceTempView("episodes_table")

df_characters = spark.read.format("csv").options(header="true", escape='"').load(f"{DATA_DIR}/simpsons_characters.csv")
df_characters.createOrReplaceTempView("characters_table")
```

![Table Schemas](images/setup_tables.png)

---

## Question 1: First 50 Locations Containing "Springfield" (Case-Insensitive)

```python
spark.sql("""
    SELECT ROW_NUMBER() OVER (ORDER BY try_cast(id AS INT)) AS idx,
           id,
           name
    FROM locations_table
    WHERE LOWER(name) LIKE '%springfield%'
    ORDER BY idx
    LIMIT 50
""").show(50, False)
```

![Q1 Result](images/q1_springfield.png)

---

## Question 2: 20 Quotes from Locations Containing "Jerusalem" (Using JOIN)

```python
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
```

![Q2 Result](images/q2_jerusalem.png)

---

## Question 3: Top 20 Most Used Locations with Spoken Line Counts (Using GROUP BY)

```python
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
```

![Q3 Result](images/q3_top_locations.png)

---

## Question 4: Seasons Ranked by Highest Average IMDb Rating

```python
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
```

![Q4 Result](images/q4_top_seasons.png)

---

## Question 5 (Custom Question): Top 10 Characters by Total Words Spoken

**Question:** Which 10 characters spoke the most total words across the series, and how many speaking lines and average words per line did each have?

```python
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
```

![Q5 Result](images/q5_custom_characters.png)