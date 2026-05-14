# 📊 Social Media Trend & Sentiment Analysis

> **Large-Scale Big Data Analytics Pipeline powered by Apache Spark**  
> Processing 1M+ synthetic tweets using rule-based NLP, real-time trend detection, and an interactive web dashboard.

---

## 🚀 Project Overview

This project demonstrates a complete **Big Data Analytics Pipeline** that:
- Generates a **1 Million+ synthetic tweet dataset** with realistic noise (nulls & duplicates)
- Processes it using **Apache Spark (PySpark)** for distributed, large-scale computation
- Computes **Sentiment Analysis**, **Trending Hashtags**, **Keyword Extraction**, and **Geographic Analytics**
- Visualizes the results in an **interactive web dashboard** built with HTML, CSS, and Chart.js

---

## 🏗️ System Architecture

```
┌─────────────────────────────────────────────────────────┐
│              SOCIAL MEDIA ANALYTICS PIPELINE            │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  [1] DATA GENERATION                                    │
│      data/generate_dataset.py                           │
│      → 1,020,000 synthetic tweets (CSV, ~118 MB)        │
│                                                         │
│  [2] SPARK PIPELINE  (src/pipeline.py)                  │
│      ├─ Stage 1: Read CSV with PySpark                  │
│      ├─ Stage 2: Preprocessing (nulls, dedup, clean)    │
│      ├─ Stage 3: Rule-Based Sentiment Scoring           │
│      ├─ Stage 4: Trend & Hashtag Detection              │
│      ├─ Stage 5: Advanced Analytics                     │
│      └─ Stage 6: Export CSVs → frontend/data/           │
│                                                         │
│  [3] FRONTEND DASHBOARD  (frontend/)                    │
│      ├─ index.html  → Layout & structure                │
│      ├─ style.css   → Dark-mode premium UI              │
│      └─ script.js   → Chart.js visualizations           │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

---

## 🛠️ Technology Stack

| Layer | Technology | Version |
|-------|-----------|---------|
| **Big Data Engine** | Apache Spark (PySpark) | 4.1.1 |
| **Language** | Python | 3.10 |
| **Java Runtime** | OpenJDK (Temurin) | 17 |
| **Data Processing** | Pandas | 2.3.3 |
| **Frontend** | HTML5, CSS3, JavaScript | — |
| **Charts** | Chart.js | 4.4.1 |
| **Fonts** | Google Fonts (Inter) | — |

---

## ✨ Key Features

### 🔥 Big Data Processing
- Processes **1,020,000 tweet records** in under **2 minutes** on a standard laptop
- Uses **Spark DataFrames** with distributed partitioning (`local[*]` — all CPU cores)
- Automatic deduplication and null handling in the preprocessing stage

### 💬 Sentiment Analysis
- **Rule-based lexicon matching** using curated lists of positive/negative keywords
- Classifies each tweet as **Positive**, **Negative**, or **Neutral**
- Tracks daily sentiment percentages and detects **sentiment spikes**

### 📈 Trend Detection
- Identifies **Top 20 trending hashtags** overall and daily
- Extracts **Top 20 keywords** from tweet content
- Compares hashtag mentions vs keyword frequency

### 🌍 Geographic Analytics
- Sentiment breakdown across **30 global cities**
- Hourly tweet activity patterns
- Location-wise positive/negative influencer identification

### 🎨 Interactive Dashboard
- Dark-mode premium UI with smooth animations
- 4 tabs: Sentiment, Trending Hashtags, Keywords, Advanced Analytics
- Fully responsive, no frameworks — pure HTML/CSS/JS

---

## 📁 Project Structure

```
IDA/
├── config/
│   └── settings.py             # Centralized config (paths, Spark settings, word lists)
├── data/
│   ├── generate_dataset.py     # Synthetic tweet dataset generator
│   └── tweets_1m.csv           # Generated dataset (NOT committed to Git — too large)
├── frontend/
│   ├── data/                   # Output CSVs consumed by the dashboard (auto-generated)
│   ├── index.html              # Dashboard HTML
│   ├── style.css               # Dashboard CSS (dark mode)
│   └── script.js               # Chart.js visualizations & data loading
├── output/                     # Raw Spark output CSVs (auto-generated)
├── src/
│   ├── __init__.py
│   ├── pipeline.py             # Main Spark pipeline orchestrator
│   ├── preprocessing.py        # Data cleaning & deduplication
│   ├── sentiment.py            # Rule-based sentiment scoring
│   ├── trends.py               # Hashtag & keyword trend extraction
│   └── analytics.py            # Advanced analytics (spikes, locations, influencers)
├── .gitignore
├── requirements.txt
└── README.md
```

---

## ⚙️ Prerequisites

Before running the project, ensure you have the following installed:

1. **Python 3.10** (64-bit)  
   👉 https://www.python.org/downloads/release/python-31011/

2. **Java 17 (JDK)** — Required by Apache Spark  
   👉 https://adoptium.net/temurin/releases/?version=17&os=windows&arch=x64&package=jdk

3. **Git**  
   👉 https://git-scm.com/downloads

---

## 🏃 How to Run

### Step 1: Clone the repository

```bash
git clone https://github.com/<your-username>/social-media-sentiment-analysis.git
cd social-media-sentiment-analysis
```

### Step 2: Install Python dependencies

```bash
pip install -r requirements.txt
```

### Step 3: Set environment variables (Windows PowerShell)

```powershell
# Set your Java 17 path (adjust if installed elsewhere)
$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-17.0.18-hotspot'
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"

# Tell PySpark which Python interpreter to use
$env:PYSPARK_PYTHON = 'C:\Users\<your-username>\AppData\Local\Programs\Python\Python310\python.exe'
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
```

### Step 4: Generate the dataset

```bash
# Generates ~118 MB CSV with 1,020,000 synthetic tweets
py -3.10 data/generate_dataset.py
```

### Step 5: Run the Spark pipeline

```bash
# Quick test with 10,000 records (~15 seconds)
py -3.10 -m src.pipeline --sample 10000

# Full run with 1,020,000 records (~90-120 seconds)
py -3.10 -m src.pipeline
```

### Step 6: Start the dashboard

Open a **second terminal** and run:

```bash
cd frontend
py -3.10 -m http.server 8080
```

Then open your browser at: **http://localhost:8080**

> 💡 After switching between sample and full runs, press **Ctrl+Shift+R** in the browser to hard-refresh and reload the new CSV data.

---

## 📊 Dashboard Preview

| Section | What it shows |
|---------|--------------|
| **Sentiment Dashboard** | Daily sentiment trends (Positive/Negative/Neutral %), hourly activity, overall distribution pie |
| **Trending Hashtags** | Top 20 hashtags by mention count, ranked table with mini-bars |
| **Keyword Analysis** | Top 20 keywords, positive & negative word frequency tags |
| **Advanced Analytics** | Sentiment spike detection, hashtag vs keyword comparison, geographic sentiment breakdown |

---

## 🔧 Configuration

All project settings are centralized in `config/settings.py`:

| Setting | Default | Description |
|---------|---------|-------------|
| `NUM_RECORDS` | `1,000,000` | Number of base tweets to generate |
| `NULL_RATIO` | `0.03` | Fraction of rows with injected nulls (3%) |
| `DUPLICATE_RATIO` | `0.02` | Fraction of duplicate rows injected (2%) |
| `SPARK_DRIVER_MEMORY` | `4g` | Spark driver memory allocation |
| `SPARK_SHUFFLE_PARTITIONS` | `8` | Number of shuffle partitions |

---

## 📝 Notes

- The `data/tweets_1m.csv` file (~118 MB) and `output/` directory are excluded from Git via `.gitignore`. Run the generator to recreate them locally.
- The `jdk17.zip` portable JDK file is also excluded (191 MB).
- The `HADOOP_HOME` warning on Windows is harmless — Spark runs correctly without it.

---

## 👩‍💻 Author

**Heena**  
IoT Data Analytics Lab Project  
Powered by Apache Spark & Chart.js
