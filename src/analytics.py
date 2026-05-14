"""
=========================================================================
  Project: Large-Scale Social Media Trend & Sentiment Analysis
  Module:  Advanced Analytics
  Desc:    Additional analytical features — sentiment shift detection,
           hashtag vs keyword comparison, influential words analysis,
           and visualization-ready output generation.
=========================================================================
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def detect_sentiment_shifts(daily_sentiment_df: DataFrame) -> DataFrame:
    """
    Detect significant sentiment shifts (spikes or drops) over time.
    
    Algorithm:
    1. Compute day-over-day change in positive_pct and negative_pct
    2. Calculate rolling 7-day average for baseline comparison
    3. Flag days where sentiment deviates significantly from baseline
    
    Uses Spark Window functions with:
    - lag() for day-over-day change
    - avg() with rangeBetween for rolling averages
    
    A "spike" is defined as a day where positive or negative percentage
    exceeds the rolling average by more than 1 standard deviation.
    
    Returns:
        DataFrame with daily sentiment + shift indicators
    """
    # Window ordered by date for lag computation
    date_window = Window.orderBy("tweet_date")
    
    # 7-day rolling window for baseline average
    # rowsBetween(-6, 0) = current row + 6 preceding rows = 7-day window
    rolling_window = Window.orderBy("tweet_date").rowsBetween(-6, 0)
    
    shifts = daily_sentiment_df \
        .withColumn(
            # Day-over-day change in positive percentage
            "pos_pct_change",
            F.round(
                F.col("positive_pct") - F.lag("positive_pct", 1).over(date_window),
                2
            )
        ) \
        .withColumn(
            # Day-over-day change in negative percentage
            "neg_pct_change",
            F.round(
                F.col("negative_pct") - F.lag("negative_pct", 1).over(date_window),
                2
            )
        ) \
        .withColumn(
            # 7-day rolling average of positive percentage
            "pos_rolling_avg",
            F.round(F.avg("positive_pct").over(rolling_window), 2)
        ) \
        .withColumn(
            # 7-day rolling average of negative percentage
            "neg_rolling_avg",
            F.round(F.avg("negative_pct").over(rolling_window), 2)
        ) \
        .withColumn(
            # Rolling std dev for threshold computation
            "pos_rolling_std",
            F.round(F.stddev("positive_pct").over(rolling_window), 2)
        ) \
        .withColumn(
            "neg_rolling_std",
            F.round(F.stddev("negative_pct").over(rolling_window), 2)
        ) \
        .withColumn(
            # Flag: Positive spike (pos_pct significantly above rolling avg)
            "positive_spike",
            F.when(
                F.col("positive_pct") > (
                    F.col("pos_rolling_avg") + F.coalesce(F.col("pos_rolling_std"), F.lit(0))
                ),
                True
            ).otherwise(False)
        ) \
        .withColumn(
            # Flag: Negative spike (neg_pct significantly above rolling avg)
            "negative_spike",
            F.when(
                F.col("negative_pct") > (
                    F.col("neg_rolling_avg") + F.coalesce(F.col("neg_rolling_std"), F.lit(0))
                ),
                True
            ).otherwise(False)
        ) \
        .withColumn(
            # Overall shift classification
            "shift_type",
            F.when(F.col("positive_spike") & F.col("negative_spike"), "High Volatility")
             .when(F.col("positive_spike"), "Positive Spike")
             .when(F.col("negative_spike"), "Negative Spike")
             .otherwise("Normal")
        ) \
        .fillna(0)
    
    return shifts


def compare_hashtag_vs_keyword_trends(daily_hashtags: DataFrame,
                                       daily_keywords: DataFrame) -> DataFrame:
    """
    Compare trending hashtags with trending keywords on a daily basis.
    
    This analysis reveals whether hashtag trends align with keyword trends,
    helping identify:
    - Topics that are explicitly tagged (#AI) vs organically discussed
    - Hashtag campaigns that don't match actual conversation content
    - Emerging topics not yet captured by popular hashtags
    
    Algorithm:
    1. Aggregate top hashtags per day (concatenated)  
    2. Aggregate top keywords per day (concatenated)
    3. Join on date for side-by-side comparison
    
    Returns:
        DataFrame: tweet_date, top_hashtags_list, top_keywords_list,
                   hashtag_count, keyword_count
    """
    # Get top 5 hashtags per day as a concatenated string
    top_hash = daily_hashtags.filter(F.col("rank") <= 5) \
        .groupBy("tweet_date") \
        .agg(
            F.concat_ws(", ", F.collect_list("hashtag")).alias("top_hashtags"),
            F.sum("count").alias("hashtag_mentions")
        )
    
    # Get top 5 keywords per day as a concatenated string
    top_keys = daily_keywords.filter(F.col("rank") <= 5) \
        .groupBy("tweet_date") \
        .agg(
            F.concat_ws(", ", F.collect_list("keyword")).alias("top_keywords"),
            F.sum("count").alias("keyword_mentions")
        )
    
    # Join for comparison
    comparison = top_hash.join(top_keys, on="tweet_date", how="outer") \
        .orderBy("tweet_date") \
        .fillna("N/A")
    
    return comparison


def get_influential_words(df: DataFrame, positive_words: list,
                          negative_words: list, top_n: int = 15) -> dict:
    """
    Identify the most influential words in positive and negative tweets.
    
    "Influential" = most frequently occurring sentiment words within
    tweets of each label. This reveals which specific words drive
    the overall sentiment scores.
    
    Algorithm:
    1. Filter to positive tweets → explode tokens → intersect with pos words
    2. Filter to negative tweets → explode tokens → intersect with neg words
    3. Count frequency of each matched word
    
    Returns:
        Dictionary with 'positive_influencers' and 'negative_influencers' DataFrames
    """
    result = {}
    
    # ── Most influential positive words ──
    pos_tweets = df.filter(F.col("sentiment_label") == "Positive")
    pos_words_df = pos_tweets.select(
        F.explode("filtered_tokens").alias("word")
    ).filter(
        F.col("word").isin(positive_words)
    ).groupBy("word") \
        .agg(F.count(F.lit(1)).alias("frequency")) \
        .orderBy(F.desc("frequency")) \
        .limit(top_n)
    
    result["positive_influencers"] = pos_words_df
    
    # ── Most influential negative words ──  
    neg_tweets = df.filter(F.col("sentiment_label") == "Negative")
    neg_words_df = neg_tweets.select(
        F.explode("filtered_tokens").alias("word")
    ).filter(
        F.col("word").isin(negative_words)
    ).groupBy("word") \
        .agg(F.count(F.lit(1)).alias("frequency")) \
        .orderBy(F.desc("frequency")) \
        .limit(top_n)
    
    result["negative_influencers"] = neg_words_df
    
    return result


def get_location_sentiment(df: DataFrame) -> DataFrame:
    """
    Analyze sentiment distribution by location.
    
    Shows which cities/regions have the most positive or negative
    tweet sentiment — useful for geographic trend analysis.
    
    Returns:
        DataFrame: location, Positive, Negative, Neutral, total,
                   dominant_sentiment
    """
    # Filter out null/empty locations
    df_with_loc = df.filter(
        (F.col("location").isNotNull()) & (F.col("location") != "")
    )
    
    location_sentiment = df_with_loc.groupBy("location") \
        .pivot("sentiment_label", ["Positive", "Negative", "Neutral"]) \
        .agg(F.count(F.lit(1))) \
        .fillna(0) \
        .withColumn(
            "total",
            F.col("Positive") + F.col("Negative") + F.col("Neutral")
        ) \
        .withColumn(
            # Identify dominant sentiment per location
            "dominant_sentiment",
            F.when(
                (F.col("Positive") >= F.col("Negative")) & 
                (F.col("Positive") >= F.col("Neutral")),
                "Positive"
            ).when(
                F.col("Negative") >= F.col("Neutral"),
                "Negative"
            ).otherwise("Neutral")
        ) \
        .orderBy(F.desc("total"))
    
    return location_sentiment


def run_advanced_analytics(df: DataFrame, trend_results: dict,
                           positive_words: list, 
                           negative_words: list) -> dict:
    """
    Execute the full advanced analytics pipeline.
    
    Produces:
    1. Sentiment shift detection with spike classification
    2. Hashtag vs keyword trend comparison
    3. Most influential positive and negative words
    4. Location-based sentiment analysis
    
    All outputs are visualization-ready DataFrames (CSV-exportable).
    
    Args:
        df: Sentiment-enriched DataFrame
        trend_results: Dictionary of DataFrames from trend detection
        positive_words: Positive word list for influential word analysis
        negative_words: Negative word list for influential word analysis
        
    Returns:
        Dictionary of result DataFrames
    """
    print("\n" + "=" * 65)
    print("  STAGE 4: ADVANCED ANALYTICS")
    print("=" * 65)
    
    results = {}
    
    # ── 1. Sentiment Shift Detection ──
    print("\n  [1/4] Detecting sentiment shifts over time...")
    results["sentiment_shifts"] = detect_sentiment_shifts(
        trend_results["daily_sentiment"]
    )
    
    # Count and report spikes
    spike_count = results["sentiment_shifts"] \
        .filter(F.col("shift_type") != "Normal").count()
    print(f"        → Detected {spike_count} days with significant sentiment shifts")
    
    # ── 2. Hashtag vs Keyword Comparison ──
    print("  [2/4] Comparing hashtag trends vs keyword trends...")
    results["hashtag_vs_keyword"] = compare_hashtag_vs_keyword_trends(
        trend_results["daily_hashtags"],
        trend_results["daily_keywords"]
    )
    
    # ── 3. Influential Words ──
    print("  [3/4] Identifying most influential sentiment words...")
    influential = get_influential_words(df, positive_words, negative_words)
    results["positive_influencers"] = influential["positive_influencers"]
    results["negative_influencers"] = influential["negative_influencers"]
    
    print("\n  ┌─────────────────────────────────────────┐")
    print("  │  TOP POSITIVE INFLUENCER WORDS           │")
    print("  ├─────────────────────────────────────────┤")
    results["positive_influencers"].show(15, truncate=False)
    
    print("  ┌─────────────────────────────────────────┐")
    print("  │  TOP NEGATIVE INFLUENCER WORDS           │")
    print("  ├─────────────────────────────────────────┤")
    results["negative_influencers"].show(15, truncate=False)
    
    # ── 4. Location Sentiment ──
    print("  [4/4] Analyzing sentiment by location...")
    results["location_sentiment"] = get_location_sentiment(df)
    
    print("\n  ┌─────────────────────────────────────────┐")
    print("  │  SENTIMENT BY LOCATION (Top 10)          │")
    print("  ├─────────────────────────────────────────┤")
    results["location_sentiment"].show(10, truncate=False)
    
    # ── Report sentiment shift details ──
    print("  ┌─────────────────────────────────────────┐")
    print("  │  SENTIMENT SHIFT EVENTS                  │")
    print("  ├─────────────────────────────────────────┤")
    results["sentiment_shifts"] \
        .filter(F.col("shift_type") != "Normal") \
        .select("tweet_date", "positive_pct", "negative_pct", 
                "pos_pct_change", "neg_pct_change", "shift_type") \
        .show(20, truncate=False)
    
    print("\n  [OK] Advanced analytics complete.")
    
    return results
