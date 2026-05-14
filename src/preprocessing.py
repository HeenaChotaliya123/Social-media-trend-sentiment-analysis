"""
=========================================================================
  Project: Large-Scale Social Media Trend & Sentiment Analysis
  Module:  Data Preprocessing
  Desc:    Clean raw tweet data using Spark DataFrame API only.
           No Python loops or UDFs — all operations are Spark-native
           for optimal distributed execution.
=========================================================================
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType


def remove_duplicates(df: DataFrame) -> DataFrame:
    """
    Remove exact duplicate records.
    
    Deduplication is based on tweet_id. If two records share the same
    tweet_id, only the first occurrence is kept (arbitrary ordering).
    
    Why: Real-world tweet data often contains duplicates from retweets,
    API pagination overlap, or ingestion retries.
    """
    before_count = df.count()
    df_deduped = df.dropDuplicates(["tweet_id"])
    after_count = df_deduped.count()
    
    print(f"  [Dedup] Removed {before_count - after_count:,} "
          f"duplicate records ({before_count:,} → {after_count:,})")
    
    return df_deduped


def drop_null_records(df: DataFrame) -> DataFrame:
    """
    Remove records with null or empty critical fields.
    
    Critical fields: tweet_id, text, timestamp.
    Location is allowed to be null (many tweets lack geolocation).
    
    Uses Spark's dropna() for null handling and a filter for empty strings.
    """
    # Drop rows where critical columns are null
    df_no_null = df.dropna(subset=["tweet_id", "text", "timestamp"])
    
    # Also filter out empty strings in text (our null proxy in CSV)
    df_clean = df_no_null.filter(
        (F.col("text") != "") & (F.length(F.trim(F.col("text"))) > 0)
    )
    
    return df_clean


def clean_text(df: DataFrame) -> DataFrame:
    """
    Clean tweet text using Spark SQL functions.
    
    Steps:
    1. Remove URLs (http/https links)
    2. Remove mentions (@username)
    3. Remove special characters (keep letters, numbers, spaces, #)
    4. Convert to lowercase
    5. Remove extra whitespace
    
    All operations use regexp_replace() which runs natively in Spark's
    Catalyst optimizer — no data serialization overhead.
    """
    df_cleaned = df.withColumn(
        "clean_text",
        # Step 1: Remove URLs (http:// and https:// links)
        F.regexp_replace(F.col("text"), r"https?://\S+", "")
    ).withColumn(
        "clean_text",
        # Step 2: Remove @mentions
        F.regexp_replace(F.col("clean_text"), r"@\w+", "")
    ).withColumn(
        "clean_text",
        # Step 3: Remove special characters except # (needed for hashtags)
        F.regexp_replace(F.col("clean_text"), r"[^a-zA-Z0-9\s#]", "")
    ).withColumn(
        "clean_text",
        # Step 4: Convert to lowercase
        F.lower(F.col("clean_text"))
    ).withColumn(
        "clean_text",
        # Step 5: Trim and collapse multiple spaces into one
        F.trim(F.regexp_replace(F.col("clean_text"), r"\s+", " "))
    )
    
    return df_cleaned


def extract_hashtags(df: DataFrame) -> DataFrame:
    """
    Extract hashtags from the original tweet text into a separate array column.
    
    Uses regexp_extract_all (Spark 3.1+) to find all #word patterns.
    Each hashtag is lowercased for consistent aggregation.
    
    Result: New column 'hashtags' of type Array[String]
    """
    # Extract all hashtags as an array column
    # Pattern: # followed by one or more word characters
    df_with_hashtags = df.withColumn(
        "hashtags",
        F.expr("transform(regexp_extract_all(lower(text), '#(\\\\w+)', 1), x -> lower(x))")
    )
    
    return df_with_hashtags


def tokenize_text(df: DataFrame) -> DataFrame:
    """
    Tokenize cleaned text into an array of individual words.
    
    Uses Spark's split() function — runs entirely in JVM,
    no Python serialization needed.
    
    Result: New column 'tokens' of type Array[String]  
    """
    df_tokenized = df.withColumn(
        "tokens",
        F.split(F.col("clean_text"), "\\s+")
    )
    
    return df_tokenized


def remove_stopwords(df: DataFrame, stopwords_list: list) -> DataFrame:
    """
    Remove stopwords from the tokenized text array.
    
    Strategy: Use array_except() with a broadcast list of stopwords.
    This is far more efficient than UDF-based filtering because:
    - array_except runs natively in Spark's JVM
    - The stopwords list is broadcast to all executors once
    - No row-by-row Python function calls
    
    Args:
        df: DataFrame with 'tokens' column
        stopwords_list: List of stopwords to remove
        
    Result: Column 'filtered_tokens' with stopwords removed
    """
    # Create a literal array of stopwords for array_except
    stopwords_array = F.array([F.lit(w) for w in stopwords_list])
    
    df_filtered = df.withColumn(
        "filtered_tokens",
        F.array_except(F.col("tokens"), stopwords_array)
    )
    
    return df_filtered


def add_date_column(df: DataFrame) -> DataFrame:
    """
    Extract date from timestamp for daily aggregation.
    
    Converts string timestamp to date type and adds 'tweet_date' column.
    Also extracts hour for potential hourly analysis.
    """
    df_with_date = df.withColumn(
        "tweet_date",
        F.to_date(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss")
    ).withColumn(
        "tweet_hour",
        F.hour(F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
    )
    
    return df_with_date


def run_preprocessing(df: DataFrame, stopwords_list: list) -> DataFrame:
    """
    Execute the full preprocessing pipeline.
    
    Pipeline order (each step builds on the previous):
    1. Remove duplicates     → Unique records only
    2. Drop null records     → No missing critical data
    3. Clean text            → Remove URLs, mentions, special chars, lowercase
    4. Extract hashtags      → Separate hashtag array from raw text
    5. Tokenize              → Split clean text into word array
    6. Remove stopwords      → Filter out common non-informative words
    7. Add date columns      → Extract date/hour for time-based analysis
    
    Args:
        df: Raw tweet DataFrame
        stopwords_list: List of stopwords to filter
        
    Returns:
        Fully preprocessed DataFrame ready for sentiment analysis
    """
    print("\n" + "=" * 65)
    print("  STAGE 1: DATA PREPROCESSING")
    print("=" * 65)
    
    print("\n  [1/7] Removing duplicate records...")
    df = remove_duplicates(df)
    
    print("  [2/7] Dropping null/empty records...")
    df = drop_null_records(df)
    
    print("  [3/7] Cleaning text (URLs, mentions, special chars)...")
    df = clean_text(df)
    
    print("  [4/7] Extracting hashtags...")
    df = extract_hashtags(df)
    
    print("  [5/7] Tokenizing text...")
    df = tokenize_text(df)
    
    print("  [6/7] Removing stopwords...")
    df = remove_stopwords(df, stopwords_list)
    
    print("  [7/7] Adding date columns...")
    df = add_date_column(df)
    
    # Select final columns in clean order
    df_final = df.select(
        "tweet_id", "timestamp", "tweet_date", "tweet_hour",
        "text", "clean_text", "hashtags",
        "tokens", "filtered_tokens", "location"
    )
    
    final_count = df_final.count()
    print(f"\n  [OK] Preprocessing complete. Clean records: {final_count:,}")
    
    return df_final
