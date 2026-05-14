"""
=========================================================================
  Project: Large-Scale Social Media Trend & Sentiment Analysis
  Module:  Configuration Settings
  Desc:    Centralized configuration for paths, word lists, Spark config
=========================================================================
"""

import os

# ─── Project Paths ─────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
OUTPUT_DIR = os.path.join(BASE_DIR, "output")
FRONTEND_DATA_DIR = os.path.join(BASE_DIR, "frontend", "data")

# Input dataset path
DATASET_PATH = os.path.join(DATA_DIR, "tweets_1m.csv")

# Output sub-directories
SENTIMENT_OUTPUT = os.path.join(OUTPUT_DIR, "sentiment_results")
TRENDS_OUTPUT = os.path.join(OUTPUT_DIR, "trending_hashtags")
KEYWORDS_OUTPUT = os.path.join(OUTPUT_DIR, "keyword_trends")
ANALYTICS_OUTPUT = os.path.join(OUTPUT_DIR, "analytics")
DAILY_SENTIMENT_OUTPUT = os.path.join(OUTPUT_DIR, "daily_sentiment")

# ─── Spark Configuration ──────────────────────────────────────────────
SPARK_APP_NAME = "SocialMediaSentimentAnalysis"
SPARK_MASTER = "local[*]"          # Use all available cores
SPARK_DRIVER_MEMORY = "4g"         # Adjust based on available RAM
SPARK_SHUFFLE_PARTITIONS = 8       # Good for single-machine setup
SPARK_LOG_LEVEL = "WARN"           # Reduce console noise

# ─── Dataset Generation ───────────────────────────────────────────────
NUM_RECORDS = 1_000_000            # 1 million tweets
NULL_RATIO = 0.03                  # 3% null injection
DUPLICATE_RATIO = 0.02             # 2% duplicate injection
NUM_OUTPUT_PARTITIONS = 4          # Partitions for final output

# ─── Stopwords List ───────────────────────────────────────────────────
# Common English stopwords (used for filtering in preprocessing)
STOPWORDS = [
    "i", "me", "my", "myself", "we", "our", "ours", "ourselves",
    "you", "your", "yours", "yourself", "yourselves",
    "he", "him", "his", "himself", "she", "her", "hers", "herself",
    "it", "its", "itself", "they", "them", "their", "theirs", "themselves",
    "what", "which", "who", "whom", "this", "that", "these", "those",
    "am", "is", "are", "was", "were", "be", "been", "being",
    "have", "has", "had", "having", "do", "does", "did", "doing",
    "a", "an", "the", "and", "but", "if", "or", "because", "as",
    "until", "while", "of", "at", "by", "for", "with", "about",
    "against", "between", "through", "during", "before", "after",
    "above", "below", "to", "from", "up", "down", "in", "out",
    "on", "off", "over", "under", "again", "further", "then", "once",
    "here", "there", "when", "where", "why", "how", "all", "both",
    "each", "few", "more", "most", "other", "some", "such", "no",
    "nor", "not", "only", "own", "same", "so", "than", "too",
    "very", "s", "t", "can", "will", "just", "don", "should", "now",
    "rt", "amp", "via", "would", "could", "also", "get", "got",
    "like", "one", "even", "new", "want", "use", "way", "go",
]

# ─── Sentiment Word Lists ─────────────────────────────────────────────
# Curated positive words for rule-based sentiment scoring
POSITIVE_WORDS = [
    "good", "great", "awesome", "amazing", "excellent", "fantastic",
    "wonderful", "brilliant", "outstanding", "superb", "love", "loved",
    "loving", "happy", "happier", "happiest", "joy", "joyful",
    "beautiful", "perfect", "best", "better", "exciting", "excited",
    "incredible", "impressive", "inspiring", "inspired", "positive",
    "success", "successful", "win", "winning", "winner", "celebrate",
    "proud", "gratitude", "grateful", "thankful", "thanks", "thank",
    "blessed", "blessing", "hope", "hopeful", "optimistic",
    "delightful", "pleasant", "remarkable", "magnificent", "triumph",
    "victory", "congratulations", "congrats", "bravo", "cheers",
    "smile", "laugh", "fun", "enjoy", "enjoyable", "favorite",
    "recommend", "recommended", "helpful", "innovative", "creative",
    "progress", "achieve", "achievement", "accomplished", "hero",
    "support", "supportive", "kind", "kindness", "generous",
    "friendly", "warm", "peaceful", "calm", "comfort", "comfortable",
    "safe", "secure", "strong", "strength", "empower", "empowering",
    "brilliant", "genius", "talent", "talented", "skill", "skilled",
    "growth", "improve", "improved", "improvement", "upgrade",
    "freedom", "free", "opportunity", "opportunities", "solution",
    "solved", "resolved", "relief", "relieved", "satisfied",
]

# Curated negative words for rule-based sentiment scoring
NEGATIVE_WORDS = [
    "bad", "terrible", "awful", "horrible", "worst", "worse",
    "hate", "hated", "hating", "angry", "anger", "furious",
    "disgusting", "pathetic", "ugly", "stupid", "dumb", "idiot",
    "fail", "failed", "failure", "failing", "disaster", "tragic",
    "sad", "sadness", "depressed", "depressing", "depression",
    "disappointed", "disappointing", "disappointment", "frustrating",
    "frustrated", "frustration", "annoying", "annoyed", "irritating",
    "boring", "bored", "useless", "worthless", "waste", "wasted",
    "broken", "damage", "damaged", "destroy", "destroyed", "ruin",
    "ruined", "crisis", "crash", "crashed", "corrupt", "corruption",
    "scam", "fraud", "fake", "lie", "lies", "liar", "cheat",
    "fear", "scared", "afraid", "terrified", "panic", "threat",
    "violence", "violent", "abuse", "abusive", "toxic", "poison",
    "sick", "illness", "pain", "painful", "suffer", "suffering",
    "poor", "poverty", "shortage", "inflation", "recession",
    "unemployment", "homeless", "pollution", "contaminated",
    "dangerous", "risk", "risky", "warning", "alarming", "concern",
    "worried", "worry", "stress", "stressed", "stressful",
    "reject", "rejected", "rejection", "deny", "denied", "ban",
    "banned", "restrict", "restricted", "unfair", "injustice",
    "protest", "outrage", "scandal", "controversy", "controversial",
    "victim", "victims", "tragedy", "loss", "lost", "missing",
    "dead", "death", "killed", "murder", "crime", "criminal",
]

# ─── Locations for Dataset Generation ─────────────────────────────────
LOCATIONS = [
    "New York", "Los Angeles", "Chicago", "Houston", "Phoenix",
    "San Francisco", "Seattle", "Boston", "Miami", "Denver",
    "London", "Paris", "Berlin", "Tokyo", "Mumbai",
    "Sydney", "Toronto", "Dubai", "Singapore", "São Paulo",
    "Delhi", "Bangalore", "Lagos", "Nairobi", "Cape Town",
    "Mexico City", "Buenos Aires", "Seoul", "Shanghai", "Bangkok",
]

# ─── Hashtags for Dataset Generation ──────────────────────────────────
SAMPLE_HASHTAGS = [
    "#AI", "#MachineLearning", "#DataScience", "#BigData", "#IoT",
    "#Python", "#CloudComputing", "#Blockchain", "#CyberSecurity",
    "#DeepLearning", "#NLP", "#TechNews", "#Innovation", "#Startup",
    "#5G", "#DigitalTransformation", "#OpenSource", "#DevOps",
    "#Climate", "#ClimateChange", "#Sustainability", "#GreenEnergy",
    "#Renewable", "#NetZero", "#Environment", "#EcoFriendly",
    "#Sports", "#Football", "#Cricket", "#Olympics", "#NBA", "#FIFA",
    "#Election", "#Democracy", "#Politics", "#Policy", "#Reform",
    "#Health", "#Wellness", "#Fitness", "#MentalHealth", "#COVID",
    "#Education", "#EdTech", "#OnlineLearning", "#Students",
    "#Music", "#Movies", "#Entertainment", "#Gaming", "#Trending",
    "#BreakingNews", "#WorldNews", "#Business", "#Finance", "#Crypto",
]
