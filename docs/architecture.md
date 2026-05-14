# System Architecture

## Overview

This project implements a **high-performance batch-processing pipeline** for social media trend and sentiment analysis. While the architecture is designed to scale to multi-petabyte clusters, our implementation is optimized for **Zero-Backend** local execution, ensuring maximum speed, portability, and zero-latency dashboard rendering.

## Architecture Diagram

| **Use Case** | Serve pre-computed results to dashboards/APIs |
| **Format** | JSON documents with flexible schema |
| **Indexing** | Date-based and compound indexes for fast queries |

**Why MongoDB?** Aggregated results need fast random-access reads for dashboards, not distributed computation. MongoDB's document model maps naturally to nested analytics output.

## Data Flow Summary

```
Raw CSV (1M+ tweets)
    │
    ▼
Spark reads with explicit schema (bypass inference)
    │
    ▼
Repartition into N partitions (parallel processing)
    │
    ▼
Clean: URLs → lowercase → stopwords → tokenize
    │
    ▼
Score: word list matching → +/- scores → labels
    │
    ▼
Aggregate: groupBy date × window rank → trends
    │
    ▼
Analyze: shifts, comparisons, location breakdown
    │
    ├──▶ CSV files (visualization-ready)
    ├──▶ Hive tables (SQL analytics)
    └──▶ MongoDB docs (dashboard API)
```

## Local vs Cluster Deployment

| Aspect | Local (This Project) | Cluster (Production) |
|--------|---------------------|---------------------|
| Master | `local[*]` | `yarn` or `spark://` |
| Storage | Local filesystem | HDFS / S3 / GCS |
| Memory | 4 GB driver | 64+ GB across executors |
| Partitions | 4-8 | 100-1000+ |
| Data size | 1-2 million rows | 100M+ rows |
| Fault tolerance | None (single point) | Automatic via RDD lineage |

The code requires **zero changes** to run on a cluster — only Spark configuration parameters change.
