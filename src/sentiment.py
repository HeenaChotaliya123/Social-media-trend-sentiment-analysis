"""
=========================================================================
  Project: Large-Scale Social Media Trend & Sentiment Analysis
  Module:  Rule-Based Sentiment Analysis
  Desc:    Fast sentiment scoring using positive/negative word lists.
           Avoids heavy ML model training — uses broadcast variables
           and Spark SQL for efficient, scalable scoring.
=========================================================================
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType


def compute_sentiment_scores(df: DataFrame, positive_words: list, 
                              negative_words: list) -> DataFrame:
    """
    Score each tweet using rule-based sentiment analysis.
    
    Algorithm:
    1. For each tweet's filtered tokens, count matches against
       the positive word list → positive_score
    2. Count matches against the negative word list → negative_score  
    3. sentiment_score = positive_score - negative_score
    4. Classify based on score:
         score > 0  → "Positive"
         score < 0  → "Negative"
         score == 0 → "Neutral"
    
    Why rule-based over ML:
    - Executes in seconds vs. hours for model training
    - No external dependencies (scikit-learn, TensorFlow, etc.)
    - Deterministic and interpretable results
    - Scales linearly with data size via Spark's parallelism
    - Sufficient accuracy for trend detection use cases
    
    Implementation uses array_intersect + size() which runs entirely
    in Spark's JVM — no Python UDF overhead.
    
    Args:
        df: Preprocessed DataFrame with 'filtered_tokens' column
        positive_words: List of positive sentiment words
        negative_words: List of negative sentiment words
        
    Returns:
        DataFrame with sentiment_score and sentiment_label columns
    """
    # ── Create literal arrays for Spark-native comparison ──
    # These are broadcast automatically by Spark's Catalyst optimizer
    pos_array = F.array([F.lit(w) for w in positive_words])
    neg_array = F.array([F.lit(w) for w in negative_words])
    
    # ── Count positive word matches ──
    # array_intersect finds common elements between tokens and word list
    # size() counts the number of matches
    df_scored = df.withColumn(
        "positive_score",
        F.size(F.array_intersect(F.col("filtered_tokens"), pos_array))
    )
    
    # ── Count negative word matches ──
    df_scored = df_scored.withColumn(
        "negative_score",
        F.size(F.array_intersect(F.col("filtered_tokens"), neg_array))
    )
    
    # ── Compute net sentiment score ──
    # Positive words add, negative words subtract
    df_scored = df_scored.withColumn(
        "sentiment_score",
        F.col("positive_score") - F.col("negative_score")
    )
    
    # ── Classify sentiment label ──
    df_scored = df_scored.withColumn(
        "sentiment_label",
        F.when(F.col("sentiment_score") > 0, "Positive")
         .when(F.col("sentiment_score") < 0, "Negative")
         .otherwise("Neutral")
    )
    
    return df_scored


def get_sentiment_distribution(df: DataFrame) -> DataFrame:
    """
    Compute overall sentiment distribution (count and percentage).
    
    Returns a summary DataFrame with columns:
    - sentiment_label: Positive / Negative / Neutral
    - count: Number of tweets
    - percentage: Percentage of total tweets
    """
    total = df.count()
    
    distribution = df.groupBy("sentiment_label") \
        .agg(F.count(F.lit(1)).alias("count")) \
        .withColumn(
            "percentage",
            F.round(F.col("count") / F.lit(total) * 100, 2)
        ) \
        .orderBy(F.desc("count"))
    
    return distribution


def get_daily_sentiment(df: DataFrame) -> DataFrame:
    """
    Compute sentiment distribution per day.
    
    Uses pivot to create columns for each sentiment label,
    making the output directly suitable for time-series plotting.
    
    Returns:
        DataFrame with columns: tweet_date, Positive, Negative, Neutral, total
    """
    daily = df.groupBy("tweet_date") \
        .pivot("sentiment_label", ["Positive", "Negative", "Neutral"]) \
        .agg(F.count(F.lit(1))) \
        .fillna(0) \
        .withColumn(
            "total",
            F.col("Positive") + F.col("Negative") + F.col("Neutral")
        ) \
        .orderBy("tweet_date")
    
    return daily


def run_sentiment_analysis(df: DataFrame, positive_words: list,
                           negative_words: list) -> DataFrame:
    """
    Execute the full sentiment analysis pipeline.
    
    Pipeline:
    1. Score each tweet using word list matching
    2. Log overall sentiment distribution
    3. Return enriched DataFrame
    
    Args:
        df: Preprocessed DataFrame with 'filtered_tokens'
        positive_words: Positive sentiment word list
        negative_words: Negative sentiment word list
        
    Returns:
        DataFrame with sentiment columns added
    """
    print("\n" + "=" * 65)
    print("  STAGE 2: SENTIMENT ANALYSIS (Rule-Based)")
    print("=" * 65)
    
    print("\n  [1/2] Computing sentiment scores...")
    df_scored = compute_sentiment_scores(df, positive_words, negative_words)
    
    print("  [2/2] Generating sentiment distribution...")
    distribution = get_sentiment_distribution(df_scored)
    
    print("\n  ┌─────────────────────────────────────────┐")
    print("  │  OVERALL SENTIMENT DISTRIBUTION          │")
    print("  ├─────────────────────────────────────────┤")
    distribution.show(truncate=False)
    
    return df_scored
