# Viva Questions & Answers

## 10 Important Questions for IoT Data Analytics Lab

---

### Q1: Explain the architecture of your project. How does data flow from source to output?

**Answer:**

Our architecture follows a **batch processing pipeline** pattern:

1. **Data Source**: 1 million+ tweet records stored as CSV (simulating HDFS storage)
2. **Processing Engine**: Apache Spark (PySpark) reads the CSV with an explicit schema, avoiding schema inference overhead
4. **Output & Export Layer**:
   - **Automated Export**: Final results are converted to **single-file CSVs** using a Pandas bridge.
   - **Zero-Backend Frontend**: The clean CSVs are moved to `frontend/data/` for immediate consumption by the dashboard.

**Key design choice**: We switched from a traditional database (MongoDB/Hive) to a **"Zero-Backend" CSV architecture**. This eliminates the need for an API server, reduces RAM usage by 4GB+, and allows the dashboard to render at blazing speed using local data.

---

### Q2: Why did you choose Apache PySpark for this project?

**Answer:**

Even for 1 million records on a single laptop, PySpark is superior to standard Python libraries (like Pandas/Native Lists) for several reasons:

1.  **Parallelism**: PySpark automatically distributes the workload across **all CPU cores**. Standard Python libraries typically use only one core (Single-Threaded).
2.  **In-Memory Processing (DAG)**: Spark builds a "Directed Acyclic Graph" (DAG) of the entire pipeline. It keeps data in RAM between stages (Cleaning -> Scoring -> Trends), making it much faster than systems that write intermediate data to disk.
3.  **Lazy Evaluation**: Spark doesn't process data until an "Action" (like saving) is called. Its **Catalyst Optimizer** looks at the entire plan and removes redundant steps to improve performance.
4.  **Industry Standard**: Spark is the de-facto standard for Big Data. Proving the logic works in Spark means it can scale to **Billions of rows** on a cloud cluster (AWS/GCP) with zero code changes.

---

### Q3: What is lazy evaluation in Spark? How does it improve performance?

**Answer:**

**Lazy evaluation** means Spark does not execute transformations immediately. Instead, it builds a **Directed Acyclic Graph (DAG)** of all transformation steps. Execution only occurs when an **action** (like `count()`, `show()`, `write()`) is called.

**Performance benefits:**
- **Optimization**: Spark's Catalyst optimizer can analyze the entire DAG and apply optimizations like predicate pushdown, column pruning, and constant folding
- **Reduced I/O**: Multiple transformations are fused into a single data scan instead of writing intermediate results to disk
- **Efficient Memory Use**: Only data needed for the final result is materialized

**Example from our project:**
```python
df = spark.read.csv("tweets.csv")              # Lazy: builds read plan
df = df.filter(df.text.isNotNull())             # Lazy: adds filter node
df = df.withColumn("clean", lower(col("text"))) # Lazy: adds transform
df.count()                                      # ACTION: now executes all above
```

Without lazy evaluation, each line would trigger a full data scan — 4 scans total. With it, Spark executes everything in 1 optimized scan.

---

### Q3: Why did you use rule-based sentiment analysis instead of machine learning?

**Answer:**

We chose rule-based sentiment for several practical reasons:

1. **Execution Speed**: Word list matching via `array_intersect` processes 1M tweets in seconds. ML model training (e.g., Naive Bayes, LSTM) would take minutes to hours.

2. **No Training Data Required**: Supervised ML needs labeled training data (thousands of manually labeled tweets). Rule-based needs only curated word lists.

3. **Deterministic Results**: Same input always produces same output — important for reproducibility in academic settings.

4. **Interpretability**: We can explain exactly why a tweet is "Positive" (contains words "great", "amazing") vs. ML black-box models.

5. **Sufficient for Trend Detection**: Our goal is aggregate trend analysis (daily sentiment distribution), not individual tweet classification. Rule-based accuracy (~70-75%) is adequate for macro-level patterns.

**Trade-offs**: Rule-based misses sarcasm, context, and domain-specific language. For production sentiment analysis, we would use a pre-trained transformer model (BERT/RoBERTa) or fine-tuned model.

---

### Q4: How does Spark handle partitioning? How does it affect performance?

**Answer:**

**Partitioning** divides a dataset into smaller, independent chunks that are processed in parallel.

**How Spark partitions data:**
- **Input**: When reading CSV, Spark creates one partition per ~128 MB block (matching HDFS block size)
- **Explicit**: `repartition(N)` redistributes data into N partitions (involves a shuffle)
- **Output**: `partitionBy("column")` writes output organized by column values

**In our project:**
```python
df = spark.read.csv("tweets.csv")  # Auto-partitioned by file size
df = df.repartition(8)             # Force 8 partitions for 8 CPU cores
```

**Performance impact:**
- **Too few partitions**: Cores sit idle (underutilization)
- **Too many partitions**: Excessive scheduling overhead per small task
- **Optimal**: 1 partition per CPU core, each 64-128 MB in size

For 1M records (~300 MB), 4-8 partitions is optimal on a single machine with 4-8 cores.

---

### Q5: How does your project handle duplicate and missing data?

**Answer:**

We handle both explicitly in the preprocessing stage:

**Duplicate Handling:**
```python
df.dropDuplicates(["tweet_id"])  # Keeps first occurrence per tweet_id
```
- Deduplication is based on `tweet_id` as the unique identifier
- Our synthetic dataset injects ~2% duplicates to demonstrate this

**Missing Data Handling:**
```python
df.dropna(subset=["tweet_id", "text", "timestamp"])  # Drop rows with null critical fields
df.filter(length(trim(col("text"))) > 0)             # Filter empty strings
```
- Critical fields (tweet_id, text, timestamp): rows with nulls are dropped
- Non-critical fields (location): nulls are preserved (many tweets lack geolocation)
- Our dataset injects ~3% null values for realistic testing

Both operations use Spark's built-in functions (`dropDuplicates`, `dropna`, `filter`) — no Python loops.

---

### Q6: Explain the window functions used in your trend detection.

**Answer:**

We use Spark **window functions** for within-group ranking — specifically to find "Top 10 hashtags per day."

```python
from pyspark.sql.window import Window

# Define window: partition by date, order by count descending
window_spec = Window.partitionBy("tweet_date").orderBy(desc("count"))

# Apply dense_rank within each day's window
ranked = hashtag_counts.withColumn("rank", dense_rank().over(window_spec))

# Keep only top 10 per day
top_10 = ranked.filter(col("rank") <= 10)
```

**Why window functions over alternatives:**
- `collect_list + slice`: Forces all data into a single partition, causes memory issues at scale
- `ORDER BY + LIMIT` per group: Requires separate queries per day
- `dense_rank + Window`: Scales linearly, handles ties properly, runs in parallel across partitions

We also use `lag()` window function for sentiment shift detection:
```python
# Compare today's sentiment to yesterday's
lag("positive_pct", 1).over(Window.orderBy("tweet_date"))
```

---

### Q7: Why did you skip a traditional Database (Hive/MongoDB) in the final implementation?

**Answer:**

While Hive and MongoDB are excellent for multi-petabyte datasets shared by thousands of users, they were bypassed in our final **Production-Ready Dashboard** for strategic reasons:

1.  **Zero-Backend Architecture**: We implemented a "Zero-Backend" pattern where Spark writes **Static CSV Snapshots**. This allows the dashboard to work without a running Database Server, making it portable and incredibly fast.
2.  **RAM & Latency Optimization**: Running Hive/Mongo locally consumes **4GB - 8GB of RAM** just to idle. By using optimized CSVs, we save those resources for Spark's computation.
3.  **No API Middleman**: Standard DBs require a backend API (like Flask or Node.js) to send data to the browser. Our approach allows the browser to read the "Gold-Layer" data directly via **PapaParse**, reducing system complexity.
4.  **Logical vs. Physical**: Our code is written so that we *could* swap the CSV writer for a `.write.format("mongodb")` call in 1 line of code. We essentially simulated the **"Data Lakehouse"** pattern where storage is separate from compute.

---

### Q8: How would you scale this project to handle 100 million records?

**Answer:**

Scaling requires changes only to **infrastructure configuration**, not code:

1. **Deploy Spark on a Cluster** (YARN/Kubernetes):
   ```python
   SparkSession.builder.master("yarn")
       .config("spark.executor.instances", 20)
       .config("spark.executor.memory", "8g")
       .config("spark.executor.cores", 4)
   ```

2. **Store Data in HDFS/S3**: Distribute the 30+ GB dataset across cluster nodes

3. **Increase Partitions**: Set `repartition(200-400)` to match cluster capacity

4. **Switch to Parquet Format**: 2-10x faster reads due to columnar storage and compression

5. **Use Broadcast Variables**: Explicitly broadcast sentiment word lists to avoid shipping them with every task:
   ```python
   broadcast_pos = spark.sparkContext.broadcast(POSITIVE_WORDS)
   ```

6. **Enable Dynamic Allocation**: Let Spark auto-scale executors based on workload

The **PySpark code itself requires zero changes** — Spark's distributed execution engine handles data distribution, fault tolerance, and parallel processing automatically.

---

### Q9: What is the difference between Spark transformations and actions? Give examples from your project.

**Answer:**

| Type | Behavior | Examples from Our Project |
|------|----------|--------------------------|
| **Transformation** | Lazy — builds DAG, no execution | `filter()`, `withColumn()`, `groupBy()`, `repartition()` |
| **Action** | Triggers execution of all pending transformations | `count()`, `show()`, `write.csv()`, `collect()` |

**Transformations in our pipeline:**
- `df.filter(col("text").isNotNull())` — builds filter node
- `df.withColumn("clean_text", lower(regexp_replace(...)))` — builds transform node
- `df.groupBy("tweet_date").agg(count("*"))` — builds aggregation node

**Actions in our pipeline:**
- `df.count()` — triggers execution, returns a number
- `df.show(5)` — triggers execution, prints 5 rows
- `df.write.csv("output/")` — triggers execution, writes files

**Key implication**: You can chain 100 transformations and they execute as one optimized plan when an action is called. This is why we avoid calling `.count()` or `.show()` unnecessarily in production — each action triggers a potentially expensive execution.

---

### Q10: What preprocessing steps did you implement and why is each one important?

**Answer:**

| Step | Spark Function | Why It's Important |
|------|---------------|-------------------|
| **1. Remove Duplicates** | `dropDuplicates(["tweet_id"])` | Prevents inflated counts and biased sentiment scores |
| **2. Drop Nulls** | `dropna(subset=[...])` + `filter(length > 0)` | Null text can't be analyzed; prevents NullPointerExceptions |
| **3. Remove URLs** | `regexp_replace(text, "https?://\\S+", "")` | URLs are noise — don't contribute to sentiment or keywords |
| **4. Lowercase** | `lower(col("clean_text"))` | Ensures "Good", "GOOD", "good" are treated as the same word |
| **5. Remove Special Chars** | `regexp_replace(text, "[^a-zA-Z0-9\\s#]", "")` | Punctuation and emojis add noise to word-level analysis |
| **6. Tokenize** | `split(col("clean_text"), "\\s+")` | Converts string to word array for individual word analysis |
| **7. Remove Stopwords** | `array_except(tokens, stopwords_array)` | "the", "is", "and" are too common to be informative |
| **8. Extract Hashtags** | `regexp_extract_all(text, "#(\\w+)", 1)` | Hashtags are explicit topic signals, separate from content words |

**Critical design decision**: All operations use Spark's built-in SQL functions. We also avoided Python UDFs to keep the data within the optimized JVM environment.

---

### Q11: What challenges did you face with Spark 4.0 and how did you solve them?

**Answer:**

Working with the latest **Spark 4.1.x** release presented two specific challenges:

1.  **Pivot/Aggregate Error**: In Spark 4.0+, the common `F.count("*")` inside a `pivot()` or `agg()` function can cause an `AnalysisException`. We solved this by replacing all occurrences with `F.count(F.lit(1))`, which is safer across all Spark versions.
2.  **Java Compatibility**: Spark 4.x requires **Java 17 (LTS)**. We ensured the environment was updated to OpenJDK 17 to support the new features and performance improvements.

---

### Q12: Why did you use Pandas for the final "Save" stage instead of Spark's native writer?

**Answer:**

This was a critical fix for **Windows Local Environments**:

1.  **Hadoop Dependency**: Spark's native `.write.csv()` depends on Hadoop's `winutils.exe` and specific filesystem permissions which are often restricted on Windows. 
2.  **Single-File Requirement**: Spark normally writes data in many small "part-files" inside a folder (e.g., `part-00000.csv`). Our dashboard expects **one clean file** per metric.
3.  **The Bridge**: Since our final analytics are small summaries (not the full 1M rows), converting to Pandas to write the final CSV is the **safest and cleanest** way to ensure a seamless "click-and-run" experience on Windows.

---

### Q13: Why did you NOT use MongoDB, Hive, or HDFS/Hadoop for this implementation?

**Answer:**

While those are traditional "Big Data" stacks, we chose an optimized **"Local Data Lakehouse"** pattern for these reasons:

1.  **Over-Engineering**: Running a full HDFS, Hive, and MongoDB cluster on a local laptop requires **8GB+ of RAM** just for the background services. It is significantly faster to process 1M rows using Spark directly on local files.
2.  **Windows Compatibility**: HDFS/Hive are notoriously difficult to set up on Windows without WSL2 or complex permission fixes. Our project is **Plug-and-Play** on any OS.
3.  **Zero-Backend Architecture**: Standard DBs (Hive/Mongo) require a separate API server (like Flask or Node.js) to send data to the browser. Our **Zero-Backend** design allows the dashboard to read summarized "Gold-Layer" CSVs directly, which is faster and easier to deploy.
4.  **Modern Standard**: Our approach mimics **modern cloud architectures** (like AWS S3 + Spark) where storage is separate from compute, rather than the older on-premise Hadoop model.
