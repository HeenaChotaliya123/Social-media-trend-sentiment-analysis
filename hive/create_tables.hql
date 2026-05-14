-- =========================================================================
--   Project: Large-Scale Social Media Trend & Sentiment Analysis
--   Module:  Hive Table Definitions (DDL)
--   Desc:    Create Hive tables for querying aggregated results.
--            Assumes data is stored in HDFS-compatible file system.
-- =========================================================================

-- ─────────────────────────────────────────────────────────────────────
-- TABLE 1: Raw Tweets (External Table)
-- ─────────────────────────────────────────────────────────────────────
-- External table: Hive reads data from its existing HDFS location
-- without moving or copying. Dropping the table does NOT delete data.

CREATE EXTERNAL TABLE IF NOT EXISTS raw_tweets (
    tweet_id    STRING      COMMENT 'Unique tweet identifier (e.g., TW0000000001)',
    timestamp   STRING      COMMENT 'Tweet creation time (yyyy-MM-dd HH:mm:ss)',
    text        STRING      COMMENT 'Raw tweet text content',
    location    STRING      COMMENT 'Geolocation of the tweet author'
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY ','
    LINES TERMINATED BY '\n'
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/social_media/raw_tweets/'
TBLPROPERTIES (
    'skip.header.line.count' = '1',
    'serialization.encoding' = 'UTF-8'
);

-- Verify raw data loaded correctly
-- SELECT COUNT(*) AS total_tweets FROM raw_tweets;
-- SELECT * FROM raw_tweets LIMIT 10;


-- ─────────────────────────────────────────────────────────────────────
-- TABLE 2: Daily Sentiment Aggregation (Managed, Partitioned)
-- ─────────────────────────────────────────────────────────────────────
-- Managed table: Hive controls both metadata and data.
-- Partitioned by tweet_date for efficient date-range queries.

CREATE TABLE IF NOT EXISTS daily_sentiment (
    positive_count      INT     COMMENT 'Count of positive tweets',
    negative_count      INT     COMMENT 'Count of negative tweets',
    neutral_count       INT     COMMENT 'Count of neutral tweets',
    total_count         INT     COMMENT 'Total tweets for the day',
    positive_pct        DOUBLE  COMMENT 'Percentage of positive tweets',
    negative_pct        DOUBLE  COMMENT 'Percentage of negative tweets',
    neutral_pct         DOUBLE  COMMENT 'Percentage of neutral tweets'
)
PARTITIONED BY (tweet_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

-- Insert aggregated data (would be run after Spark processing)
-- INSERT OVERWRITE TABLE daily_sentiment PARTITION (tweet_date = '2025-10-15')
-- SELECT 3500, 1200, 5300, 10000, 35.0, 12.0, 53.0;


-- ─────────────────────────────────────────────────────────────────────
-- TABLE 3: Trending Hashtags (Partitioned by Date)
-- ─────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS trending_hashtags (
    hashtag         STRING      COMMENT 'Hashtag text (without #)',
    mention_count   INT         COMMENT 'Number of times the hashtag appeared',
    rank            INT         COMMENT 'Rank within the day (1 = most popular)'
)
PARTITIONED BY (tweet_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');


-- ─────────────────────────────────────────────────────────────────────
-- TABLE 4: Location Sentiment Summary
-- ─────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS location_sentiment (
    location            STRING  COMMENT 'City or region name',
    positive_count      INT     COMMENT 'Positive tweet count from this location',
    negative_count      INT     COMMENT 'Negative tweet count from this location',
    neutral_count       INT     COMMENT 'Neutral tweet count from this location',
    total_count         INT     COMMENT 'Total tweets from this location',
    dominant_sentiment  STRING  COMMENT 'Most common sentiment label'
)
STORED AS PARQUET;


-- ─────────────────────────────────────────────────────────────────────
-- TABLE 5: Keyword Trends
-- ─────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS keyword_trends (
    keyword     STRING  COMMENT 'Keyword text',
    frequency   INT     COMMENT 'Total occurrences across all tweets'
)
STORED AS PARQUET;


-- ─────────────────────────────────────────────────────────────────────
-- SAMPLE ANALYTICAL QUERIES
-- ─────────────────────────────────────────────────────────────────────

-- Query 1: Top 5 most positive days
-- SELECT tweet_date, positive_pct, total_count
-- FROM daily_sentiment
-- ORDER BY positive_pct DESC
-- LIMIT 5;

-- Query 2: Trending hashtags for a specific date
-- SELECT hashtag, mention_count, rank
-- FROM trending_hashtags
-- WHERE tweet_date = '2025-11-15'
-- ORDER BY rank ASC;

-- Query 3: Cities with most negative sentiment
-- SELECT location, negative_count, total_count,
--        ROUND(negative_count * 100.0 / total_count, 2) AS neg_pct
-- FROM location_sentiment
-- WHERE total_count > 100
-- ORDER BY neg_pct DESC
-- LIMIT 10;

-- Query 4: Sentiment trend over the last 30 days
-- SELECT tweet_date, positive_pct, negative_pct, neutral_pct
-- FROM daily_sentiment
-- WHERE tweet_date >= DATE_SUB(CURRENT_DATE, 30)
-- ORDER BY tweet_date ASC;

-- Query 5: Cross-reference hashtags and locations
-- SELECT t.hashtag, l.location, l.dominant_sentiment
-- FROM trending_hashtags t
-- JOIN location_sentiment l ON l.total_count > 500
-- WHERE t.rank = 1
-- GROUP BY t.hashtag, l.location, l.dominant_sentiment;
