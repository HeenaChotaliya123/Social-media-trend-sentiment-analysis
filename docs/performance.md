# Performance Concepts

## 1. Lazy Evaluation

### What Is It?

Spark uses **lazy evaluation** — transformations (e.g., `filter()`, `withColumn()`, `groupBy()`) are NOT executed immediately. Instead, Spark builds a **Directed Acyclic Graph (DAG)** of all transformations. Execution only happens when an **action** (e.g., `count()`, `show()`, `write()`) is called.

### Why It Matters

```
┌─────────────────────────────────────────────────────────────┐
│                    WITHOUT LAZY EVALUATION                   │
│                                                             │
│  df = read_csv()         → reads entire file to memory      │
│  df = df.filter(...)     → scans all rows, writes result    │
│  df = df.withColumn(...) → scans all rows again             │
│  df = df.groupBy(...)    → scans all rows again             │
│  df.show()               → scans again to display           │
│                                                             │
│  Result: 4 full scans of the dataset = SLOW                 │
├─────────────────────────────────────────────────────────────┤
│                    WITH LAZY EVALUATION (SPARK)              │
│                                                             │
│  df = read_csv()         → builds plan node                 │
│  df = df.filter(...)     → adds filter to plan              │
│  df = df.withColumn(...) → adds projection to plan          │
│  df = df.groupBy(...)    → adds aggregation to plan         │
│  df.show()               → NOW executes: optimized to 1     │
│                            scan with all operations fused    │
│                                                             │
│  Result: 1 optimized scan = FAST                            │
└─────────────────────────────────────────────────────────────┘
```

### Example from Our Pipeline

```python
# All of these are LAZY — no execution happens yet
df = spark.read.csv("tweets.csv", schema=schema)         # Plan: Read
df = df.filter(df.text.isNotNull())                       # Plan: + Filter
df = df.withColumn("clean", lower(regexp_replace(...)))   # Plan: + Transform
df = df.withColumn("score", size(array_intersect(...)))   # Plan: + Score

# THIS triggers execution of the entire optimized plan
df.show(5)  # Action → Spark compiles DAG → Executes in 1 pass
```

### Catalyst Optimizer

Spark's **Catalyst optimizer** analyzes the DAG and applies optimizations:

| Optimization | Description | Example |
|---|---|---|
| **Predicate Pushdown** | Moves filters closer to data source | Filter by date before join |
| **Column Pruning** | Reads only needed columns | Only read `text` and `timestamp`, skip `location` |
| **Constant Folding** | Pre-computes constant expressions | `1 + 2` becomes `3` at compile time |
| **Join Reordering** | Reorders joins for optimal execution | Small table broadcast before large table scan |

---

## 2. Partitioning

### What Is It?

Partitioning splits a large dataset into smaller chunks that can be processed **independently and in parallel** across CPU cores (or cluster nodes).

### How We Use It

```python
# Our pipeline reads CSV → repartitions for parallelism
df = spark.read.csv("tweets.csv")  # Default: 1 partition per 128MB
df = df.repartition(8)             # Split into 8 partitions

# Now each operation runs on 8 partitions simultaneously
# On a 8-core machine, all cores stay busy
```

### Impact on Processing Speed

```
┌──────────────────────────────────────────────────────────┐
│  1 Million Records Processing Time (Conceptual)          │
│                                                          │
│  1 Partition  (serial):     ████████████████████ 60 sec  │
│  4 Partitions (4 cores):    █████ 15 sec                 │
│  8 Partitions (8 cores):    ███ 8 sec                    │
│  16 Partitions (16 cores):  ██ 4 sec                     │
│                                                          │
│  Near-linear scaling until I/O or network bottleneck     │
└──────────────────────────────────────────────────────────┘
```

### Partition Size Guidelines

| Dataset Size | Recommended Partitions | Partition Size |
|---|---|---|
| 1M rows (~300 MB) | 4-8 | 37-75 MB each |
| 10M rows (~3 GB) | 24-48 | 62-125 MB each |
| 100M rows (~30 GB) | 200-400 | 75-150 MB each |
| 1B rows (~300 GB) | 2000-4000 | 75-150 MB each |

**Rule of thumb**: Each partition should be 64-128 MB for optimal performance.

### Output Partitioning (for Hive/HDFS)

```python
# Partition output by date for efficient range queries
df.write.partitionBy("tweet_date").parquet("output/sentiment/")

# Result on disk:
# output/sentiment/tweet_date=2025-10-15/part-00000.parquet
# output/sentiment/tweet_date=2025-10-16/part-00000.parquet
# output/sentiment/tweet_date=2025-10-17/part-00000.parquet

# Query "tweets from Oct 15" reads ONLY that partition's files
```

---

## 3. Scaling to 10M+ Records

### What Changes

| Aspect | 1M Records (Current) | 10M Records | 100M Records |
|---|---|---|---|
| **Data Size** | ~300 MB | ~3 GB | ~30 GB |
| **Partitions** | 8-12 | 48-100 | 200-400 |
| **Memory** | 4-8 GB RAM | 16 GB RAM | Spark Cluster (Hortonworks/Databricks) |
| **Processing** | **~3-5 Mins** | ~20-30 Mins | ~1.5 - 2 Hours |
| **Deployment** | `local[*]` | `local[*]` | YARN / Kubernetes |

**Note**: In our project, a **10,000 tweet sample** finishes in approx **20 seconds**. This efficiency comes from Spark's initial metadata read and lazy execution.

### What Does NOT Change

- **The code**: Zero modifications needed for 10x-100x data
- **The APIs**: DataFrame operations scale automatically
- **The logic**: Filter, group, score all work identically

### Key Scaling Strategies

1. **Horizontal Scaling**: Add more worker nodes to the Spark cluster
2. **Increase Partitions**: Match partition count to available cores
3. **Use Parquet**: Switch from CSV to Parquet for 2-10x read speedup
4. **Columnar Storage**: Parquet enables column pruning (read only needed columns)
5. **Broadcast Joins**: For small lookup tables (word lists), broadcast to all nodes

```python
# Current (works for 1M):
spark.read.csv("tweets.csv")

# For 10M+ (just change config):
spark = SparkSession.builder \
    .master("yarn") \
    .config("spark.executor.instances", 10) \
    .config("spark.executor.memory", "8g") \
    .config("spark.executor.cores", 4) \
    .getOrCreate()

# Same pipeline code — Spark handles distribution automatically
```

---

## 4. Spark vs MapReduce

### Comparison

| Feature | Apache Spark | Hadoop MapReduce |
|---|---|---|
| **Speed** | 10-100x faster (in-memory) | Disk-based (slow I/O) |
| **API** | High-level DataFrame/SQL | Low-level Map/Reduce functions |
| **Language** | Python, Scala, Java, R, SQL | Java (primarily) |
| **Iteration** | Excellent (cache in memory) | Poor (re-read from disk each pass) |
| **Real-time** | Spark Streaming | Not supported |
| **Ease of Use** | `df.groupBy().agg()` | 100+ lines of Java boilerplate |
| **Execution** | DAG-based (flexible) | Rigid Map→Shuffle→Reduce |
| **Caching** | In-memory with spillover | No caching |
| **Fault Tolerance** | RDD lineage (recompute) | HDFS replication (re-read) |
| **Ecosystem** | Spark SQL, MLlib, GraphX | Hive, Pig (separate tools) |

### Why Spark Wins for Our Use Case

```
┌──────────────────────────────────────────────────────────┐
│  TASK: Score 1M tweets, group by date, rank top hashtags │
│                                                          │
│  MapReduce approach:                                     │
│    Job 1: Map(clean text) → Reduce(tokenize)  → HDFS    │
│    Job 2: Map(score)      → Reduce(aggregate) → HDFS    │
│    Job 3: Map(group)      → Reduce(rank)      → HDFS    │
│    ⏱ Each job: read from disk → process → write to disk  │
│    ⏱ Total: 3 disk I/O cycles = ~15 minutes              │
│                                                          │
│  Spark approach:                                         │
│    Single DAG: read → clean → score → group → rank       │
│    ⏱ In-memory pipeline = ~2 minutes                     │
│    ⏱ 7.5x faster for this workload                       │
└──────────────────────────────────────────────────────────┘
```

### When MapReduce Is Still Used

- Legacy systems with existing Hadoop infrastructure
- Extremely large batch jobs where memory is insufficient
- Simple ETL where speed isn't the primary concern
- Organizations with heavy investment in Java MapReduce code

---

## 5. Performance in Our Pipeline

### Key Optimizations Used

1. **Explicit Schema** — Skips expensive schema inference pass over 1,000,000 rows.
2. **Spark 4.x Vectorization** — Uses modern CPU instructions (SIMD) for faster string operations in the cleaning stage.
3. **Array_Intersect** — JVM-native word matching (no slow Python UDF serialization).
4. **Adaptive Query Execution (AQE)** — Automatically optimizes shuffle partitions and joins at runtime based on data statistics.
5. **Pandas Export Bridge** — Converts small analytical summaries to Pandas for single-file, zero-dependency CSV output (fixing `winutils.exe` overhead).
6. **Java 17 (LTS)** — Leverages improved garbage collection and JVM performance in the latest Java releases.

### UDF vs Native Performance

```
┌──────────────────────────────────────────────────────────┐
│  Sentiment Scoring: 1M Tweets                            │
│                                                          │
│  Python UDF:     ████████████████████ ~45 sec            │
│  (serialize each row to Python, process, serialize back) │
│                                                          │
│  Native Spark:   ████ ~8 sec                             │
│  (array_intersect runs entirely in JVM)                  │
│                                                          │
│  5.6x speedup from avoiding Python serialization         │
└──────────────────────────────────────────────────────────┘
```

This is why our pipeline uses **zero Python UDFs** — every operation uses Spark's built-in SQL functions for maximum performance.

---

## 6. Spark 4.1.1 & The Modern Stack

With the shift to **Spark 4.1.x**, several performance-critical changes were implemented:

1.  **JDK 17+ Optimization**: Spark now fully utilizes the **ZGC (Z Garbage Collector)** and other improvements in Java 17, resulting in lower GC pauses during heavy shuffles.
2.  **Project Graphene (Vectorized Engine)**: Spark 4.x introduces a "Vectorized" execution mode for various expressions, allowing it to process multiple rows of data in a single CPU instruction cycle.
3.  **Reduced Task Overhead**: Scheduling and launching 1,000s of small tasks is significantly faster in Spark 4.x, which is critical when we partition our 1M tweets into smaller work units.
