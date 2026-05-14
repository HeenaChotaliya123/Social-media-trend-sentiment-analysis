"""
=========================================================================
  Project: Large-Scale Social Media Trend & Sentiment Analysis
  Module:  Synthetic Dataset Generator
  Desc:    Generates 1M+ realistic tweet records as CSV for Spark processing
  
  Usage:   python data/generate_dataset.py [--count 1000000]
  Output:  data/tweets_1m.csv
=========================================================================
"""

import csv
import random
import sys
import os
import time
from datetime import datetime, timedelta

# Add project root to path for config import
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import (
    LOCATIONS, SAMPLE_HASHTAGS, POSITIVE_WORDS, NEGATIVE_WORDS,
    NUM_RECORDS, NULL_RATIO, DUPLICATE_RATIO, DATA_DIR
)

# ─── Tweet Templates ──────────────────────────────────────────────────
# Realistic tweet templates with placeholders for hashtags and topics
TWEET_TEMPLATES = [
    # Positive sentiment tweets
    "Just had an amazing experience with {topic}! {hashtag} {hashtag2}",
    "So excited about the new developments in {topic}. The future looks great! {hashtag}",
    "Love how {topic} is changing the world. Truly inspiring work! {hashtag} {hashtag2}",
    "Great news today! {topic} is making incredible progress. {hashtag}",
    "Can't believe how awesome {topic} has become. Best time to be alive! {hashtag}",
    "Wonderful to see {topic} getting the recognition it deserves. {hashtag} {hashtag2}",
    "Happy to share that {topic} achieved a new milestone today! {hashtag}",
    "This is brilliant! {topic} exceeded all expectations. Proud of the team. {hashtag}",
    "Feeling grateful for the progress in {topic}. Hope continues! {hashtag} {hashtag2}",
    "{topic} is a game changer. Highly recommend checking it out. {hashtag}",
    
    # Negative sentiment tweets  
    "Terrible experience with {topic} today. Completely disappointed. {hashtag}",
    "Why is {topic} getting worse every day? This is a disaster. {hashtag} {hashtag2}",
    "Frustrated with the lack of progress in {topic}. So much wasted potential. {hashtag}",
    "Bad news: {topic} is failing to deliver on its promises. {hashtag}",
    "Honestly hate how {topic} is being handled. What a failure. {hashtag} {hashtag2}",
    "Another crisis in {topic}. When will things improve? {hashtag}",
    "Disappointed by the latest updates on {topic}. Expected much better. {hashtag}",
    "The situation with {topic} is alarming. We need urgent action. {hashtag} {hashtag2}",
    "Sad to see {topic} going downhill. This is pathetic. {hashtag}",
    "Warning: {topic} is becoming a major concern for everyone. {hashtag}",
    
    # Neutral tweets
    "Here's the latest update on {topic}: still developing. Check back soon. {hashtag}",
    "Reading about {topic} today. Interesting perspectives from both sides. {hashtag}",
    "New report published on {topic}. Link in bio. {hashtag} {hashtag2}",
    "Research shows {topic} trends are shifting this quarter. {hashtag}",
    "Following the developments in {topic}. Time will tell the outcome. {hashtag}",
    "Conference on {topic} happening next week. Who's attending? {hashtag} {hashtag2}",
    "Survey results on {topic} are out. Mixed reactions so far. {hashtag}",
    "Today's discussion: How is {topic} evolving? Share your thoughts. {hashtag}",
    "Breaking: Major announcement about {topic} expected tomorrow. {hashtag} {hashtag2}",
    "Data on {topic} from last month is now available for review. {hashtag}",
    
    # Tweets with URLs (to test URL removal in preprocessing)
    "Check out this article on {topic}: https://example.com/article/{rand} {hashtag}",
    "Wow! Look at this: http://news.example.org/{rand} {topic} update! {hashtag}",
    "Full report here: https://www.report-site.com/{rand} about {topic} {hashtag} {hashtag2}",
    "{topic} analysis https://t.co/{rand} worth reading {hashtag}",
    
    # Short tweets
    "{topic} is the future! {hashtag}",
    "Not a fan of {topic} anymore. {hashtag}",
    "Thoughts on {topic}? {hashtag} {hashtag2}",
    "{hashtag} {hashtag2} Big day for {topic}!",
    "RIP {topic}. What went wrong? {hashtag}",
]

# Topics that get inserted into templates
TOPICS = [
    "artificial intelligence", "machine learning", "blockchain technology",
    "cloud computing", "data science", "cybersecurity", "5G networks",
    "quantum computing", "renewable energy", "electric vehicles",
    "climate change", "sustainable development", "remote work",
    "digital healthcare", "online education", "cryptocurrency",
    "autonomous vehicles", "space exploration", "smart cities",
    "social media regulation", "privacy laws", "open source software",
    "global economy", "inflation rates", "job market",
    "mental health awareness", "fitness technology", "food tech",
    "democratic reforms", "international trade", "vaccine development",
]


def generate_timestamp(start_date, end_date):
    """Generate a random timestamp between start_date and end_date."""
    delta = end_date - start_date
    random_seconds = random.randint(0, int(delta.total_seconds()))
    return start_date + timedelta(seconds=random_seconds)


def generate_tweet(tweet_id, start_date, end_date):
    """
    Generate a single realistic tweet record.
    
    Returns:
        dict with keys: tweet_id, timestamp, text, location
    """
    template = random.choice(TWEET_TEMPLATES)
    topic = random.choice(TOPICS)
    hashtag = random.choice(SAMPLE_HASHTAGS)
    hashtag2 = random.choice(SAMPLE_HASHTAGS)
    rand = random.randint(10000, 99999)
    
    text = template.format(
        topic=topic,
        hashtag=hashtag,
        hashtag2=hashtag2,
        rand=rand
    )
    
    timestamp = generate_timestamp(start_date, end_date)
    location = random.choice(LOCATIONS)
    
    return {
        "tweet_id": tweet_id,
        "timestamp": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
        "text": text,
        "location": location,
    }


def inject_nulls_and_duplicates(records, null_ratio, duplicate_ratio):
    """
    Inject null values and duplicate records for realistic preprocessing demo.
    
    Args:
        records: List of tweet dictionaries
        null_ratio: Fraction of records to have null values  
        duplicate_ratio: Fraction of records to duplicate
        
    Returns:
        Modified list of records with nulls and duplicates
    """
    total = len(records)
    
    # ── Inject nulls ──
    null_count = int(total * null_ratio)
    null_indices = random.sample(range(total), null_count)
    null_fields = ["text", "location"]  # Only null-ify text and location
    
    for idx in null_indices:
        field = random.choice(null_fields)
        records[idx][field] = ""  # Empty string represents null in CSV
    
    # ── Inject duplicates by appending copies ──
    dup_count = int(total * duplicate_ratio)
    dup_indices = random.sample(range(total), dup_count)
    duplicates = [records[idx].copy() for idx in dup_indices]
    records.extend(duplicates)
    
    # Shuffle to mix duplicates into main data
    random.shuffle(records)
    
    return records


def generate_dataset(num_records=NUM_RECORDS, output_path=None):
    """
    Generate the full synthetic tweet dataset.
    
    Creates a CSV file with 1M+ tweet records spanning 90 days.
    Injects null values (~3%) and duplicates (~2%) for preprocessing demo.
    
    Args:
        num_records: Number of base tweets to generate (default: 1M)
        output_path: Custom output path (default: data/tweets_1m.csv)
    """
    if output_path is None:
        os.makedirs(DATA_DIR, exist_ok=True)
        output_path = os.path.join(DATA_DIR, "tweets_1m.csv")
    
    # Date range: 90 days of tweets
    end_date = datetime(2025, 12, 31, 23, 59, 59)
    start_date = end_date - timedelta(days=90)
    
    print("=" * 65)
    print("  SYNTHETIC TWEET DATASET GENERATOR")
    print("=" * 65)
    print(f"  Records to generate : {num_records:,}")
    print(f"  Date range          : {start_date.date()} to {end_date.date()}")
    print(f"  Null injection      : {NULL_RATIO * 100:.0f}%")
    print(f"  Duplicate injection : {DUPLICATE_RATIO * 100:.0f}%")
    print(f"  Output path         : {output_path}")
    print("=" * 65)
    
    start_time = time.time()
    
    # ── Step 1: Generate base records ──
    print("\n[1/3] Generating base tweet records...")
    records = []
    for i in range(1, num_records + 1):
        tweet = generate_tweet(
            tweet_id=f"TW{i:010d}",
            start_date=start_date,
            end_date=end_date
        )
        records.append(tweet)
        
        # Progress indicator every 100K records
        if i % 100_000 == 0:
            elapsed = time.time() - start_time
            print(f"       Generated {i:>10,} / {num_records:,} "
                  f"({i/num_records*100:.0f}%) [{elapsed:.1f}s]")
    
    # ── Step 2: Inject nulls and duplicates ──
    print("\n[2/3] Injecting nulls and duplicates...")
    records = inject_nulls_and_duplicates(records, NULL_RATIO, DUPLICATE_RATIO)
    final_count = len(records)
    print(f"       Final record count: {final_count:,} "
          f"(+{final_count - num_records:,} from duplicates)")
    
    # ── Step 3: Write to CSV ──
    print(f"\n[3/3] Writing CSV to {output_path}...")
    fieldnames = ["tweet_id", "timestamp", "text", "location"]
    
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)
    
    elapsed_total = time.time() - start_time
    file_size_mb = os.path.getsize(output_path) / (1024 * 1024)
    
    print("\n" + "=" * 65)
    print(f"  [OK] Dataset generation complete!")
    print(f"  Total records  : {final_count:,}")
    print(f"  File size      : {file_size_mb:.1f} MB")
    print(f"  Time elapsed   : {elapsed_total:.1f} seconds")
    print("=" * 65)
    
    return output_path


if __name__ == "__main__":
    # Support optional --count argument for smaller test runs
    count = NUM_RECORDS
    if len(sys.argv) > 1:
        if sys.argv[1] == "--count" and len(sys.argv) > 2:
            count = int(sys.argv[2])
        elif sys.argv[1].isdigit():
            count = int(sys.argv[1])
    
    generate_dataset(num_records=count)
