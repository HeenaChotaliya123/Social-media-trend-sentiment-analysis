"""
=========================================================================
  Project: Large-Scale Social Media Trend & Sentiment Analysis
  Module:  Main Pipeline Orchestrator
  Desc:    Entry point that runs the complete analysis pipeline:
           Read → Preprocess → Sentiment → Trends → Analytics → Save
           
  Usage:   spark-submit src/pipeline.py [--sample N]
           python -m src.pipeline [--sample N]
           
  The --sample flag limits input to N records for quick testing.
=========================================================================
"""

import os
import sys
import time
import io

# ── Fix Windows terminal encoding (cp1252 → UTF-8) ──────────────────────
# Prevents UnicodeEncodeError when printing box-drawing chars / checkmarks
if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
if sys.stderr.encoding and sys.stderr.encoding.lower() != "utf-8":
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")

# Add project root to Python path
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

import glob
import shutil

from config.settings import (
    SPARK_APP_NAME, SPARK_MASTER, SPARK_DRIVER_MEMORY,
    SPARK_SHUFFLE_PARTITIONS, SPARK_LOG_LEVEL,
    DATASET_PATH, OUTPUT_DIR, FRONTEND_DATA_DIR, NUM_OUTPUT_PARTITIONS,
    STOPWORDS, POSITIVE_WORDS, NEGATIVE_WORDS,
    SENTIMENT_OUTPUT, TRENDS_OUTPUT, KEYWORDS_OUTPUT,
    ANALYTICS_OUTPUT, DAILY_SENTIMENT_OUTPUT,
)
from src.preprocessing import run_preprocessing
from src.sentiment import run_sentiment_analysis, get_daily_sentiment
from src.trends import run_trend_detection
from src.analytics import run_advanced_analytics


def create_spark_session() -> SparkSession:
    """
    Initialize the SparkSession with optimized local configuration.
    
    Configuration notes:
    - local[*] uses all available CPU cores
    - Driver memory set to 4g (adjust for your machine's RAM)
    - Shuffle partitions reduced from default 200 to 8 for local mode
      (200 partitions is optimal for clusters, not single machines)
    - Adaptive query execution enabled for runtime optimization
    
    In a cluster deployment, you would change:
    - master → "yarn" or "spark://master:7077"
    - Add executor memory/cores configuration
    - Increase shuffle partitions to match cluster size
    """
    spark = SparkSession.builder \
        .appName(SPARK_APP_NAME) \
        .master(SPARK_MASTER) \
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY) \
        .config("spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()
    
    # Reduce log verbosity (default is INFO which is very noisy)
    spark.sparkContext.setLogLevel(SPARK_LOG_LEVEL)
    
    return spark


def read_dataset(spark: SparkSession, path: str, sample_size: int = None):
    """
    Read the tweet dataset from CSV with explicit schema.
    
    Why explicit schema?
    - inferSchema=True requires an extra pass over the entire file
    - For 1M+ records, this adds significant I/O time
    - Defining schema upfront skips the inference pass entirely
    
    Partitioning note:
    After reading, we repartition to NUM_OUTPUT_PARTITIONS to ensure
    parallel processing across all available cores. The default partition
    count from CSV read depends on file size and HDFS block size.
    
    In HDFS context:
    - Data would be stored in HDFS blocks (default 128MB)
    - Spark creates one partition per HDFS block automatically
    - For our local setup, we simulate this with repartition()
    
    Args:
        spark: Active SparkSession
        path: Path to CSV file
        sample_size: If specified, limit to this many records (for testing)
    """
    # ── Define explicit schema (avoids schema inference overhead) ──
    schema = StructType([
        StructField("tweet_id", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField("text", StringType(), nullable=True),
        StructField("location", StringType(), nullable=True),
    ])
    
    print(f"\n  Reading dataset from: {path}")
    
    # ── Read CSV with schema ──
    # header=True: first row is column names
    # multiLine=True: handles tweets with newlines (edge case)
    df = spark.read.csv(
        path,
        header=True,
        schema=schema,
        multiLine=True,
        escape='"'
    )
    
    # ── Optionally sample for quick testing ──
    if sample_size:
        df = df.limit(sample_size)
        print(f"  [SAMPLE] Sample mode: limited to {sample_size:,} records")
    
    # ── Repartition for parallel processing ──
    # This ensures even distribution across all executor cores
    # Critical for performance: too few partitions = underutilization
    #                          too many partitions = scheduling overhead
    num_partitions = NUM_OUTPUT_PARTITIONS
    df = df.repartition(num_partitions)
    print(f"  Repartitioned into {num_partitions} partitions")
    
    # ── Cache the dataframe since it's used in multiple stages ──
    # persist() stores in memory + disk, avoiding re-reading CSV
    df.cache()
    
    record_count = df.count()  # Triggers the actual read (lazy evaluation)
    print(f"  Total records loaded: {record_count:,}")
    
    return df


def save_results(results: dict, output_dir: str):
    """
    Save all analysis results as CSV files for downstream use.
    
    Uses toPandas() to convert small result DataFrames to pandas,
    then saves as clean single-file CSVs. This approach:
    - Avoids Hadoop/winutils.exe dependency on Windows
    - Produces clean single CSV files (not Spark part-* directories)
    - Is efficient because result DataFrames are small summaries
    
    In production/cluster mode, you would instead:
    - Save as Parquet (columnar, compressed, schema-preserving)
    - Write to HDFS or cloud storage (S3, GCS) using Spark's writer
    - Use partitionBy() for large time-series data
    """
    os.makedirs(output_dir, exist_ok=True)
    
    print("\n" + "=" * 65)
    print("  STAGE 5: SAVING RESULTS")
    print("=" * 65)
    
    for name, df in results.items():
        output_path = os.path.join(output_dir, f"{name}.csv")
        print(f"\n  Saving {name}...")
        
        # Convert Spark DataFrame → Pandas → CSV
        # Safe for summary DataFrames (small row counts)
        pdf = df.toPandas()
        pdf.to_csv(output_path, index=False)
        
        print(f"  [OK] Saved to {output_path} ({len(pdf)} rows)")
    
    print(f"\n  [OK] All results saved to {output_dir}/")


def export_to_frontend(output_dir: str, frontend_dir: str):
    """
    Auto-export pipeline results to the frontend/data/ folder.
    
    Copies the clean CSV files from output/ to frontend/data/ with
    renamed filenames that match what the dashboard JavaScript expects.
    
    Mapping:
        output/daily_sentiment.csv       → frontend/data/sentiment_over_time.csv
        output/trending_hashtags_overall.csv → frontend/data/hashtag_trends.csv
        output/top_keywords.csv          → frontend/data/keyword_trends.csv
        output/positive_influencers.csv  → frontend/data/positive_influencers.csv
        output/negative_influencers.csv  → frontend/data/negative_influencers.csv
        output/location_sentiment.csv    → frontend/data/location_sentiment.csv
        output/hourly_activity.csv       → frontend/data/hourly_activity.csv
    """
    print("\n" + "=" * 65)
    print("  STAGE 6: EXPORTING TO FRONTEND DASHBOARD")
    print("=" * 65)
    
    os.makedirs(frontend_dir, exist_ok=True)
    
    # Map output CSV filenames → frontend CSV filenames
    mapping = {
        "daily_sentiment.csv": "sentiment_over_time.csv",
        "trending_hashtags_overall.csv": "hashtag_trends.csv",
        "top_keywords.csv": "keyword_trends.csv",
        "positive_influencers.csv": "positive_influencers.csv",
        "negative_influencers.csv": "negative_influencers.csv",
        "location_sentiment.csv": "location_sentiment.csv",
        "hourly_activity.csv": "hourly_activity.csv",
    }
    
    exported = 0
    for output_filename, frontend_filename in mapping.items():
        src = os.path.join(output_dir, output_filename)
        
        if not os.path.isfile(src):
            print(f"  [SKIP] Skipped {output_filename} (not found)")
            continue
        
        dst = os.path.join(frontend_dir, frontend_filename)
        shutil.copy2(src, dst)
        exported += 1
        print(f"  [OK] {output_filename} -> {frontend_filename}")
    
    # Generate sentiment_distribution.csv from sentiment_over_time data
    sentiment_time_path = os.path.join(frontend_dir, "sentiment_over_time.csv")
    if os.path.exists(sentiment_time_path):
        _generate_sentiment_distribution(sentiment_time_path, frontend_dir)
        exported += 1
    
    print(f"\n  [OK] Exported {exported} files to {frontend_dir}/")
    print("  Dashboard will show latest results on next page load.")


def _generate_sentiment_distribution(sentiment_time_csv: str, frontend_dir: str):
    """
    Aggregate the daily sentiment data into an overall distribution summary.
    Creates sentiment_distribution.csv for the pie/doughnut chart.
    """
    import csv
    
    totals = {"Positive": 0, "Negative": 0, "Neutral": 0}
    
    with open(sentiment_time_csv, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            totals["Positive"] += int(row.get("Positive", 0))
            totals["Negative"] += int(row.get("Negative", 0))
            totals["Neutral"] += int(row.get("Neutral", 0))
    
    grand_total = sum(totals.values())
    if grand_total == 0:
        return
    
    dist_path = os.path.join(frontend_dir, "sentiment_distribution.csv")
    with open(dist_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["sentiment_label", "count", "percentage"])
        for label, count in totals.items():
            pct = round(count / grand_total * 100, 2)
            writer.writerow([label, count, pct])
    
    print("  [OK] Generated sentiment_distribution.csv (aggregated)")


def run_pipeline(sample_size: int = None):
    """
    Main pipeline orchestrator.
    
    Execution Flow (demonstrating Spark's lazy evaluation):
    
    ┌──────────────────────────────────────────────────────────┐
    │  LAZY EVALUATION IN ACTION                                │
    │                                                          │
    │  Transformations (lazy - builds DAG, no execution):      │
    │    read_csv → repartition → clean → tokenize →           │
    │    sentiment_score → groupBy → window_rank               │
    │                                                          │
    │  Actions (trigger execution):                            │
    │    .count() → .show() → .write.csv()                     │
    │                                                          │
    │  Spark builds an optimized execution plan (DAG) from     │
    │  all transformations, then executes only when an         │
    │  action is called. This enables whole-pipeline           │
    │  optimization (predicate pushdown, column pruning, etc.) │
    └──────────────────────────────────────────────────────────┘
    """
    total_start = time.time()
    
    print("\n" + "═" * 65)
    print("  ╔═══════════════════════════════════════════════════════╗")
    print("  ║  SOCIAL MEDIA TREND & SENTIMENT ANALYSIS PIPELINE    ║")
    print("  ║  Apache Spark — Large-Scale Data Processing          ║")
    print("  ╚═══════════════════════════════════════════════════════╝")
    print("═" * 65)
    
    # ═══════════════════════════════════════════════════════════════
    # STEP 0: Initialize Spark
    # ═══════════════════════════════════════════════════════════════
    print("\n  [INIT] Creating Spark session...")
    spark = create_spark_session()
    print(f"  Spark version: {spark.version}")
    print(f"  Master: {spark.sparkContext.master}")
    print(f"  App name: {spark.sparkContext.appName}")
    
    # ═══════════════════════════════════════════════════════════════
    # STEP 1: Read Dataset
    # ═══════════════════════════════════════════════════════════════
    print("\n" + "─" * 65)
    print("  READING DATASET")
    print("─" * 65)
    df_raw = read_dataset(spark, DATASET_PATH, sample_size)
    
    # Show schema and sample data
    print("\n  Schema:")
    df_raw.printSchema()
    print("  Sample records:")
    df_raw.show(5, truncate=60)
    
    # ═══════════════════════════════════════════════════════════════
    # STEP 2: Preprocessing
    # ═══════════════════════════════════════════════════════════════
    df_clean = run_preprocessing(df_raw, STOPWORDS)
    
    # Show sample of cleaned data
    print("\n  Sample cleaned records:")
    df_clean.select("tweet_id", "clean_text", "hashtags", "filtered_tokens") \
        .show(5, truncate=50)
    
    # ═══════════════════════════════════════════════════════════════
    # STEP 3: Sentiment Analysis
    # ═══════════════════════════════════════════════════════════════
    df_scored = run_sentiment_analysis(df_clean, POSITIVE_WORDS, NEGATIVE_WORDS)
    
    # Cache scored DataFrame — it's used by both trends and analytics
    df_scored.cache()
    
    # Show sample sentiment results
    print("\n  Sample sentiment scores:")
    df_scored.select(
        "tweet_id", "clean_text", "positive_score", 
        "negative_score", "sentiment_score", "sentiment_label"
    ).show(5, truncate=40)
    
    # ═══════════════════════════════════════════════════════════════
    # STEP 4: Trend Detection
    # ═══════════════════════════════════════════════════════════════
    trend_results = run_trend_detection(df_scored)
    
    # ═══════════════════════════════════════════════════════════════
    # STEP 5: Advanced Analytics
    # ═══════════════════════════════════════════════════════════════
    analytics_results = run_advanced_analytics(
        df_scored, trend_results, POSITIVE_WORDS, NEGATIVE_WORDS
    )
    
    # ═══════════════════════════════════════════════════════════════
    # STEP 6: Save All Results
    # ═══════════════════════════════════════════════════════════════
    all_results = {
        # Trend results
        "trending_hashtags_daily": trend_results["daily_hashtags"],
        "trending_hashtags_overall": trend_results["overall_hashtags"],
        "top_keywords": trend_results["top_keywords"],
        "keyword_trends_daily": trend_results["daily_keywords"],
        "daily_sentiment": trend_results["daily_sentiment"],
        "hourly_activity": trend_results["hourly_activity"],
        # Analytics results
        "sentiment_shifts": analytics_results["sentiment_shifts"],
        "hashtag_vs_keyword": analytics_results["hashtag_vs_keyword"],
        "positive_influencers": analytics_results["positive_influencers"],
        "negative_influencers": analytics_results["negative_influencers"],
        "location_sentiment": analytics_results["location_sentiment"],
    }
    
    save_results(all_results, OUTPUT_DIR)
    
    # ═══════════════════════════════════════════════════════════════
    # STEP 7: Auto-export to Frontend Dashboard
    # ═══════════════════════════════════════════════════════════════
    export_to_frontend(OUTPUT_DIR, FRONTEND_DATA_DIR)
    
    # ═══════════════════════════════════════════════════════════════
    # SUMMARY
    # ═══════════════════════════════════════════════════════════════
    total_time = time.time() - total_start
    
    print("\n" + "═" * 65)
    print("  ╔═══════════════════════════════════════════════════════╗")
    print("  ║  PIPELINE COMPLETE                                   ║")
    print("  ╚═══════════════════════════════════════════════════════╝")
    print(f"  Total execution time : {total_time:.1f} seconds")
    print(f"  Output directory     : {OUTPUT_DIR}")
    print(f"  Results saved        : {len(all_results)} datasets")
    print("═" * 65)
    
    # ── Cleanup ──
    spark.catalog.clearCache()
    spark.stop()
    print("\n  Spark session stopped. Done.")


if __name__ == "__main__":
    # Parse optional --sample argument
    sample = None
    args = sys.argv[1:]
    
    if "--sample" in args:
        idx = args.index("--sample")
        if idx + 1 < len(args):
            sample = int(args[idx + 1])
            print(f"\n  [SAMPLE] Running in SAMPLE mode with {sample:,} records")
    
    run_pipeline(sample_size=sample)
