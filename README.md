# Big Data Course - ex04 - SparkSQL and Jupyter training

## Environment & Execution
* Local execution in Jupyter Notebook (Windows) with `PySpark` and `SparkSession` (`SimpsonsSparkSQL`).
* Dataset files are located at: `C:\Users\Lenovo\Desktop\Big Data\ex04\pyspark\simpsons\`.

--------------------------------------------------------------------------------------------------

## Question 1: First 50 locations containing `"Springfield"` (case-insensitive)

```python
spark.sql("""
    SELECT raw_location_text
    FROM lines_table
    WHERE raw_location_text IS NOT NULL
      AND LOWER(raw_location_text) LIKE '%springfield%'
    LIMIT 50
""").show(50, False)
```

**Output :**
```text
+-----------------------------+
|raw_location_text            |
+-----------------------------+
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|Springfield Elementary School|
|First Church of Springfield  |
|First Church of Springfield  |
|First Church of Springfield  |
|First Church of Springfield  |
|First Church of Springfield  |
|First Church of Springfield  |
|First Church of Springfield  |
|First Church of Springfield  |
|First Church of Springfield  |
|First Church of Springfield  |
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
|Springfield Convention Center|
+-----------------------------+
```


---

## Question 2: 20 quotes from locations containing `"Jerusalem"` (using `JOIN`)

```python
df_locations = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load(r"C:\Users\Lenovo\Desktop\Big Data\ex04\pyspark\simpsons\simpsons_locations.csv")

df_locations.createOrReplaceTempView("locations_table")

spark.sql("""
    SELECT l.raw_text, loc.name
    FROM lines_table l
    JOIN locations_table loc
      ON try_cast(l.location_id AS INT) = try_cast(loc.id AS INT)
    WHERE LOWER(loc.name) LIKE '%jerusalem%'
      AND l.raw_text IS NOT NULL
    LIMIT 20
""").show(20, False)
```

**Output:**
```text
+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+----------------------+
|raw_text                                                                                                                                                                                  |name                  |
+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+----------------------+
|(JERUSALEM ROYAL PALACE: ext. jerusalem royal palace - plaza - day)                                                                                                                       |JERUSALEM ROYAL PALACE|
|Bart Simpson: I'm bored. Send in my jester.                                                                                                                                               |JERUSALEM ROYAL PALACE|
|Krusty the Clown: Hey, hey, King David! (GOES INTO ROUTINE) Ha, ha, how ya doin'? Now I'm not saying Jezebel's easy, but before she moved to Sodom, it was known for its pottery. (LAUGHS)|JERUSALEM ROYAL PALACE|
|Bart Simpson: What else you got?                                                                                                                                                          |JERUSALEM ROYAL PALACE|
|Krusty the Clown: Ahh... yeah... well, wait a minute, I got somethin' on the Canaanites. (MOAN) They are so stupid.                                                                       |JERUSALEM ROYAL PALACE|
|Methuselah Grampa: (PAINED SOUNDS)                                                                                                                                                        |JERUSALEM ROYAL PALACE|
|Bart Simpson: Methuselah, my oldest friend. Who did this to you?                                                                                                                          |JERUSALEM ROYAL PALACE|
|Methuselah Grampa: (WEAK, PAINED GROAN) It was... Goliath.                                                                                                                                |JERUSALEM ROYAL PALACE|
|Bart Simpson: (PUZZLED) But Goliath is dead. I smote him myself. I smoted him good.                                                                                                       |JERUSALEM ROYAL PALACE|
|Methuselah Grampa: No, it was his son, Goliath Two.                                                                                                                                       |JERUSALEM ROYAL PALACE|
|Bart Simpson: (MELODRAMATIC) Nooo... (THEN, STEELY) Goliath Two is gonna pay. And this time it's biblical.                                                                                |JERUSALEM ROYAL PALACE|
|(Jerusalem: EXT. JERUSALEM - FIELD OF BATTLE)                                                                                                                                             |Jerusalem             |
|Bart Simpson: (ANNOYED) Quiet, you.                                                                                                                                                       |Jerusalem             |
|Santa's Little Helper: Oh, you've gotten pretty fat, Davey...                                                                                                                             |Jerusalem             |
|Goliath/nelson: (OMINOUS) Let's get it on...                                                                                                                                              |Jerusalem             |
|Santa's Little Helper: See ya later, Davey.                                                                                                                                               |Jerusalem             |
|Bart Simpson: You killed my best friend.                                                                                                                                                  |Jerusalem             |
|"Crowd: (EXCITED ""WOOO"")"                                                                                                                                                               |Jerusalem             |
|Goliath/nelson: You killed my father. Who was like a best friend.                                                                                                                         |Jerusalem             |
|"Crowd: (BIGGER, MORE EXCITED ""WOOOOOO..."")"                                                                                                                                            |Jerusalem             |
+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+----------------------+
```


---

## Question 3: Top 20 most-used locations by line count (`GROUP BY`)

```python
spark.sql("""
    SELECT raw_location_text, COUNT(*) AS line_count
    FROM lines_table
    WHERE raw_location_text IS NOT NULL
    GROUP BY raw_location_text
    ORDER BY line_count DESC
    LIMIT 20
""").show(20, False)
```

**Output:**
```text
+-------------------------------+----------+
|raw_location_text              |line_count|
+-------------------------------+----------+
|Simpson Home                   |34568     |
|Springfield Elementary School  |6996      |
|Moe's Tavern                   |4567      |
|Springfield Nuclear Power Plant|3552      |
|Kwik-E-Mart                    |1452      |
|First Church of Springfield    |1397      |
|Simpson Living Room            |1354      |
|Springfield Street             |1326      |
|Springfield                    |1299      |
|Simpson Car                    |1223      |
|Flanders Home                  |1151      |
|Street                         |1119      |
|Springfield Town Hall          |1094      |
|Springfield Retirement Castle  |1043      |
|Burns Manor                    |982       |
|Springfield Mall               |827       |
|Simpson Kitchen                |806       |
|Courtroom                      |800       |
|Bart's Bedroom                 |757       |
|Bart's Treehouse               |755       |
+-------------------------------+----------+
```
---

## Question 4: Seasons by highest average IMDb rating (descending)

```python
df_episodes = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load(r"C:\Users\Lenovo\Desktop\Big Data\ex04\pyspark\simpsons\simpsons_episodes.csv")

df_episodes.createOrReplaceTempView("episodes_table")

spark.sql("""
    SELECT
        try_cast(season AS INT) AS season,
        COUNT(*) AS num_episodes,
        AVG(try_cast(imdb_rating AS DOUBLE)) AS avg_rating
    FROM episodes_table
    WHERE try_cast(season AS INT) IS NOT NULL
      AND try_cast(imdb_rating AS DOUBLE) IS NOT NULL
    GROUP BY try_cast(season AS INT)
    ORDER BY avg_rating DESC
""").show(50, False)
```

**Output:**
```text
+------+------------+------------------+
|season|num_episodes|avg_rating        |
+------+------------+------------------+
|5     |22          |8.336363636363636 |
|7     |25          |8.324             |
|6     |25          |8.312             |
|4     |22          |8.268181818181818 |
|8     |25          |8.219999999999999 |
|3     |24          |8.154166666666665 |
|2     |22          |8.04090909090909  |
|9     |25          |7.8439999999999985|
|1     |13          |7.807692307692307 |
|10    |23          |7.569565217391306 |
|12    |21          |7.361904761904761 |
|11    |22          |7.290909090909093 |
|13    |22          |7.140909090909091 |
|14    |22          |7.077272727272727 |
|15    |22          |7.045454545454546 |
|16    |21          |7.042857142857143 |
|18    |22          |7.0               |
|19    |20          |6.935             |
|20    |21          |6.895238095238096 |
|17    |22          |6.863636363636362 |
|25    |22          |6.831818181818181 |
|21    |23          |6.821739130434783 |
|23    |22          |6.813636363636365 |
|22    |22          |6.804545454545456 |
|27    |22          |6.786363636363635 |
|24    |22          |6.777272727272727 |
|26    |22          |6.704545454545454 |
|28    |1           |6.6               |
+------+------------+------------------+
```

---


## Question 5 (Custom Query): The "Yelling Index" - Who yells the most in ALL CAPS?

To find out which characters (or groups) are the most "chaotic" in the script, this query calculates the percentage of speaking lines written entirely in uppercase letters (`ALL CAPS`), filtering to characters with at least 100 speaking lines.

```python
spark.sql("""
    SELECT
        raw_character_text,
        COUNT(*) AS total_lines,
        SUM(CASE WHEN spoken_words = UPPER(spoken_words) AND spoken_words RLIKE '[A-Z]' THEN 1 ELSE 0 END) AS yelling_lines,
        ROUND(
            100.0 * SUM(CASE WHEN spoken_words = UPPER(spoken_words) AND spoken_words RLIKE '[A-Z]' THEN 1 ELSE 0 END) / COUNT(*),
            2
        ) AS yell_percentage
    FROM lines_table
    WHERE speaking_line = 'true'
      AND raw_character_text IS NOT NULL
      AND spoken_words IS NOT NULL
    GROUP BY raw_character_text
    HAVING COUNT(*) >= 100
    ORDER BY yell_percentage DESC
    LIMIT 15
""").show(15, False)
```

**Output:**
```text
+---------------------------+-----------+-------------+---------------+
|raw_character_text         |total_lines|yelling_lines|yell_percentage|
+---------------------------+-----------+-------------+---------------+
|Kids                       |146        |17           |11.64          |
|Crowd                      |198        |12           |6.06           |
|Miss Hoover                |152        |7            |4.61           |
|Todd Flanders              |175        |7            |4.00           |
|Snake Jailbird             |230        |9            |3.91           |
|Apu Nahasapeemapetilon     |972        |37           |3.81           |
|Sideshow Bob               |513        |19           |3.70           |
|Mona Simpson               |118        |4            |3.39           |
|Gil Gunderson              |153        |5            |3.27           |
|Groundskeeper Willie       |495        |16           |3.23           |
|Barney Gumble              |553        |16           |2.89           |
|Martin Prince              |382        |11           |2.88           |
|Captain Horatio McCallister|140        |4            |2.86           |
|Kearney Zzyzwicz           |257        |7            |2.72           |
|Ralph Wiggum               |465        |12           |2.58           |
+---------------------------+-----------+-------------+---------------+
```

