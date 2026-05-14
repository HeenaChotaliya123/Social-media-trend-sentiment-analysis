"""
=========================================================================
  Project: Large-Scale Social Media Trend & Sentiment Analysis
  Module:  Trend Detection
  Desc:    Detect trending hashtags, keywords, and temporal patterns
           using Spark's groupBy, window functions, and explode.
=========================================================================
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def get_top_hashtags_per_day(df: DataFrame, top_n: int = 10) -> DataFrame:
    """
    Find the top N trending hashtags for each day.
    
    Algorithm:
    1. Explode the hashtags array → one row per hashtag per tweet
    2. Group by (date, hashtag) → count occurrences
    3. Apply DENSE_RANK window function partitioned by date
    4. Filter to keep only top N per day
    
    Uses Spark's Window functions for efficient within-group ranking,
    which is far more scalable than collect_list + slice approaches.
    
    Args:
        df: DataFrame with 'hashtags' array and 'tweet_date' columns
        top_n: Number of top hashtags to return per day (default: 10)
        
    Returns:
        DataFrame: tweet_date, hashtag, count, rank
    """
    # Step 1: Explode hashtags array into individual rows
    # Each tweet can have multiple hashtags → one row per hashtag
    df_exploded = df.select("tweet_date", F.explode("hashtags").alias("hashtag"))
    
    # Step 2: Count hashtag frequency per day
    hashtag_counts = df_exploded.groupBy("tweet_date", "hashtag") \
        .agg(F.count(F.lit(1)).alias("count"))
    
    # Step 3: Rank hashtags within each day using window function
    # DENSE_RANK handles ties properly (e.g., two hashtags with same count)
    window_spec = Window.partitionBy("tweet_date").orderBy(F.desc("count"))
    
    ranked = hashtag_counts.withColumn(
        "rank",
        F.dense_rank().over(window_spec)
    )
    
    # Step 4: Keep only top N per day
    top_hashtags = ranked.filter(F.col("rank") <= top_n) \
        .orderBy("tweet_date", "rank")
    
    return top_hashtags


def get_overall_trending_hashtags(df: DataFrame, top_n: int = 20) -> DataFrame:
    """
    Find the globally most popular hashtags across the entire dataset.
    
    Returns:
        DataFrame: hashtag, total_count, unique_days (spread metric)
    """
    df_exploded = df.select("tweet_date", F.explode("hashtags").alias("hashtag"))
    
    trending = df_exploded.groupBy("hashtag") \
        .agg(
            F.count(F.lit(1)).alias("total_count"),
            F.countDistinct("tweet_date").alias("unique_days")
        ) \
        .orderBy(F.desc("total_count")) \
        .limit(top_n)
    
    return trending


def get_most_frequent_keywords(df: DataFrame, top_n: int = 20) -> DataFrame:
    """
    Find the most frequent meaningful keywords across the dataset.
    
    Uses the filtered_tokens column (stopwords already removed) to identify
    the most commonly used terms in tweets.
    
    Algorithm:
    1. Explode filtered_tokens → one row per word
    2. Filter out very short words (< 3 chars) and hashtag words
    3. Group by word → count
    4. Return top N
    
    Returns:
        DataFrame: keyword, count
    """
    # Explode tokens and filter noise
    df_words = df.select(
        "tweet_date",
        F.explode("filtered_tokens").alias("keyword")
    ).filter(
        (F.length("keyword") >= 3) &       # Remove very short words
        (~F.col("keyword").startswith("#")) # Remove hashtag tokens  
    )
    
    # Count keyword frequency
    keyword_counts = df_words.groupBy("keyword") \
        .agg(F.count(F.lit(1)).alias("count")) \
        .orderBy(F.desc("count")) \
        .limit(top_n)
    
    return keyword_counts


def get_daily_keyword_trends(df: DataFrame, top_n: int = 10) -> DataFrame:
    """
    Find top keywords per day (similar to hashtag trends).
    
    Uses the same Window + DENSE_RANK pattern as hashtag trends
    for consistent ranking methodology.
    
    Returns:
        DataFrame: tweet_date, keyword, count, rank
    """
    df_words = df.select(
        "tweet_date",
        F.explode("filtered_tokens").alias("keyword")
    ).filter(
        (F.length("keyword") >= 3) &
        (~F.col("keyword").startswith("#"))
    )
    
    word_counts = df_words.groupBy("tweet_date", "keyword") \
        .agg(F.count(F.lit(1)).alias("count"))
    
    window_spec = Window.partitionBy("tweet_date").orderBy(F.desc("count"))
    
    ranked = word_counts.withColumn(
        "rank", F.dense_rank().over(window_spec)
    )
    
    top_keywords = ranked.filter(F.col("rank") <= top_n) \
        .orderBy("tweet_date", "rank")
    
    return top_keywords


def get_sentiment_distribution_per_day(df: DataFrame) -> DataFrame:
    """
    Compute daily sentiment breakdown.
    
    Uses pivot() to create one column per sentiment label,
    producing a wide-format DataFrame ideal for visualization.
    
    Result columns: tweet_date, Positive, Negative, Neutral, total,
                    positive_pct, negative_pct, neutral_pct
    """
    daily_sentiment = df.groupBy("tweet_date") \
        .pivot("sentiment_label", ["Positive", "Negative", "Neutral"]) \
        .agg(F.count(F.lit(1))) \
        .fillna(0) \
        .withColumn(
            "total",
            F.col("Positive") + F.col("Negative") + F.col("Neutral")
        ) \
        .withColumn(
            "positive_pct",
            F.round(F.col("Positive") / F.col("total") * 100, 2)
        ) \
        .withColumn(
            "negative_pct", 
            F.round(F.col("Negative") / F.col("total") * 100, 2)
        ) \
        .withColumn(
            "neutral_pct",
            F.round(F.col("Neutral") / F.col("total") * 100, 2)
        ) \
        .orderBy("tweet_date")
    
    return daily_sentiment


def get_hourly_activity(df: DataFrame) -> DataFrame:
    """
    Compute tweet volume by hour of day (aggregated across all dates).
    Useful for understanding peak activity times.
    
    Returns:
        DataFrame: tweet_hour (0-23), count
    """
    hourly = df.groupBy("tweet_hour") \
        .agg(F.count(F.lit(1)).alias("count")) \
        .orderBy("tweet_hour")
    
    return hourly


def run_trend_detection(df: DataFrame) -> dict:
    """
    Execute the full trend detection pipeline.
    
    Computes:
    1. Top 10 trending hashtags per day
    2. Overall trending hashtags (global)
    3. Most frequent keywords (global)
    4. Daily keyword trends (top 10/day)
    5. Daily sentiment distribution
    6. Hourly activity pattern
    
    Args:
        df: Sentiment-enriched DataFrame
        
    Returns:
        Dictionary of result DataFrames for downstream saving/analysis
    """
    print("\n" + "=" * 65)
    print("  STAGE 3: TREND DETECTION")
    print("=" * 65)
    
    results = {}
    
    print("\n  [1/6] Computing top 10 hashtags per day...")
    results["daily_hashtags"] = get_top_hashtags_per_day(df, top_n=10)
    
    print("  [2/6] Computing overall trending hashtags...")
    results["overall_hashtags"] = get_overall_trending_hashtags(df, top_n=20)
    
    print("  [3/6] Computing most frequent keywords...")
    results["top_keywords"] = get_most_frequent_keywords(df, top_n=20)
    
    print("  [4/6] Computing daily keyword trends...")
    results["daily_keywords"] = get_daily_keyword_trends(df, top_n=10)
    
    print("  [5/6] Computing daily sentiment distribution...")
    results["daily_sentiment"] = get_sentiment_distribution_per_day(df)
    
    print("  [6/6] Computing hourly activity pattern...")
    results["hourly_activity"] = get_hourly_activity(df)
    
    # ── Print sample results ──
    print("\n  ┌─────────────────────────────────────────┐")
    print("  │  TOP 20 TRENDING HASHTAGS (OVERALL)      │")
    print("  ├─────────────────────────────────────────┤")
    results["overall_hashtags"].show(20, truncate=False)
    
    print("  ┌─────────────────────────────────────────┐")
    print("  │  TOP 20 KEYWORDS (OVERALL)               │")
    print("  ├─────────────────────────────────────────┤")
    results["top_keywords"].show(20, truncate=False)
    
    print("\n  [OK] Trend detection complete.")
    
    return results
