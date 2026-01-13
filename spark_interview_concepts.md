# PySpark & Spark Interview Questions

A comprehensive collection of Spark interview questions with detailed explanations and examples.

---

## Table of Contents

1. [Catalyst Optimizer](#1-catalyst-optimizer)
2. [DataFilters vs PushedFilters](#2-datafilters-vs-pushedfilters)
3. [Row Groups in Parquet](#3-row-groups-in-parquet)
4. [Join Strategy Selection (SortMergeJoin vs BroadcastJoin)](#4-join-strategy-selection)
5. [Wide vs Narrow Transformations](#5-wide-vs-narrow-transformations)
6. [Optimizing PySpark with Limited Executors](#6-optimizing-pyspark-with-limited-executors)
7. [Tungsten Engine](#7-tungsten-engine)
8. [Detecting and Eliminating Shuffles (STAR)](#8-detecting-and-eliminating-shuffles-star-format)
9. [Schema Evolution (STAR)](#9-schema-evolution-star-format)
10. [GroupBy and Aggregation Internals (STAR)](#10-groupby-and-aggregation-internals-star-format)
11. [Handling Corrupt or Malformed Records (STAR)](#11-handling-corrupt-or-malformed-records-star-format)
12. [Handling Exploding Nested Arrays (STAR)](#12-handling-exploding-nested-arrays-with-millions-of-entries-star-format)
13. [Delta Lake ACID Guarantees (STAR)](#13-enforcing-acid-guarantees-with-delta-lake-star-format)
14. [Tuning Shuffle Partitions (STAR)](#14-tuning-shuffle-partitions-for-different-workloads-star-format)
15. [Window Functions Performance (STAR)](#15-window-functions-performance-and-optimization-star-format)
16. [CDC (Change Data Capture) Patterns (STAR)](#16-implementing-cdc-change-data-capture-patterns-in-pyspark-star-format)
17. [Watermarking in Structured Streaming (STAR)](#17-watermarking-in-structured-streaming-star-format)
18. [Checkpoint Corruption Recovery (STAR)](#18-recovering-from-checkpoint-corruption-in-streaming-pipelines-star-format)
19. [Serialization Debugging (STAR)](#19-debugging-serialization-issues-in-pyspark-star-format)
20. [map() vs mapPartitions() (STAR)](#20-when-to-use-mappartitions-instead-of-map-star-format)
21. [Near-Real-Time Ingestion Pipeline (STAR)](#21-designing-a-pyspark-pipeline-for-near-real-time-ingestion-star-format)
22. [Measuring Job Performance with Metrics and Listeners (STAR)](#22-measuring-job-performance-using-spark-metrics-and-listeners-star-format)

---

## 1. Catalyst Optimizer

### Question: Explain the Catalyst Optimizer and how it improves PySpark performance.

### Answer:

**The Catalyst Optimizer is Spark SQL's query optimization engine that transforms DataFrame/SQL code into an optimized physical execution plan through 4 phases: Analysis, Logical Optimization, Physical Planning, and Code Generation.**

### The 4 Phases of Catalyst:

```
Your Code → [Analysis] → [Logical Optimization] → [Physical Planning] → [Code Generation] → Execution
```

| Phase | What It Does |
|-------|-------------|
| **Analysis** | Resolves column names, table references, validates data types |
| **Logical Optimization** | Applies rule-based optimizations (predicate pushdown, constant folding) |
| **Physical Planning** | Converts to physical operators, selects join strategies using cost-based optimization |
| **Code Generation (Tungsten)** | Generates optimized Java bytecode for execution |

### Key Optimizations:

| Optimization | Example | Impact |
|-------------|---------|--------|
| **Predicate Pushdown** | `df.filter(fare > 50)` → pushed to Parquet reader | Skips entire row groups |
| **Column Pruning** | `df.select("fare", "tip")` → only reads 2 columns | Reduces I/O by ~90% |
| **Constant Folding** | `60 * 60 * 24` computed once as `86400` | No per-row computation |
| **Broadcast Join** | Small table sent to all executors | Avoids shuffle of large table |

### How to Verify Optimizations:

```python
df.explain()           # Physical plan
df.explain(True)       # All 4 plans (parsed, analyzed, optimized, physical)
df.explain("formatted") # Formatted output
df.explain("cost")     # With cost estimates
```

### Important Note on Predicate Pushdown and Caching:

**Predicate pushdown only works when reading directly from data sources (Parquet, JDBC, etc.), NOT from cached data!**

```python
# To see predicate pushdown, clear cache first
spark.catalog.clearCache()

# Read fresh from Parquet
fresh_df = spark.read.parquet("/data/file.parquet")
fresh_df.filter(col("fare_amount") > 50).explain()
# Shows: PushedFilters: [IsNotNull(fare_amount), GreaterThan(fare_amount,50.0)]

# With cached data - no pushdown
df.cache()
df.filter(col("fare_amount") > 50).explain()
# Shows: InMemoryTableScan, PushedFilters: [] (empty!)
```

### Interview Answer:

> "The Catalyst Optimizer is Spark SQL's extensible query optimizer that transforms DataFrame/SQL operations into efficient physical execution plans. It works in 4 phases: Analysis (resolves references), Logical Optimization (applies rules like predicate pushdown), Physical Planning (cost-based operator selection), and Code Generation (Tungsten bytecode). Key optimizations include predicate pushdown to skip reading unnecessary data, column pruning for columnar formats, and automatic join strategy selection."

---

## 2. DataFilters vs PushedFilters

### Question: What is the difference between DataFilters and PushedFilters in a Spark execution plan?

### Answer:

When you see a physical plan like this:
```
FileScan parquet [...] 
  DataFilters: [isnotnull(fare_amount#5230), (fare_amount#5230 > 50.0)], 
  PushedFilters: [IsNotNull(fare_amount), GreaterThan(fare_amount,50.0)]
```

| Aspect | **PushedFilters** | **DataFilters** |
|--------|-------------------|-----------------|
| **Where** | Pushed to **data source** (Parquet reader) | Applied in **Spark engine** after reading |
| **When** | At I/O time (during file scan) | After data is loaded into memory |
| **How** | Uses Parquet metadata to **skip row groups** | Row-by-row filtering in JVM |
| **Benefit** | Reduces I/O - skips reading data entirely | Filters any remaining rows |

### Why Both Exist?

**PushedFilters** → Parquet uses column statistics (min/max per row group) to skip entire chunks of data. For example, if a row group has `fare_amount` max = 40, it's skipped entirely when filtering for `fare_amount > 50`.

**DataFilters** → Even after skipping row groups, the remaining data still needs row-by-row filtering because:
1. Row groups that passed metadata check may still have non-matching rows
2. Not all filter types can be pushed (complex expressions, UDFs)
3. Acts as a safety net

### Visual Example:

```
Parquet File (1GB, 100 row groups)
         │
         ▼
   PushedFilters: fare_amount > 50
   (Check metadata: skip 80 row groups where max(fare_amount) <= 50)
         │
         ▼
   Read only 20 row groups (200MB)  ← 80% I/O saved!
         │
         ▼
   DataFilters: fare_amount > 50
   (Row-by-row filter on 200MB)
         │
         ▼
   Final Result
```

### Interview Answer:

> "PushedFilters are applied at the data source level using file metadata to skip reading entire chunks of data (like Parquet row groups). DataFilters are applied in Spark after data is read, filtering row-by-row. Both may have the same predicates because PushedFilters can skip data at the I/O layer, but DataFilters still need to filter any rows that made it through the coarse-grained metadata check."

---

## 3. Row Groups in Parquet

### Question: What are row groups in Parquet and how do they enable predicate pushdown?

### Answer:

**Row groups** are the fundamental unit of parallelism and I/O in Parquet files. Think of them as "chunks" or "blocks" of rows stored together.

### Parquet File Structure:

```
┌─────────────────────────────────────────────────────────────┐
│                      PARQUET FILE                           │
├─────────────────────────────────────────────────────────────┤
│  ┌─────────────────────────────────────────────────────┐   │
│  │              ROW GROUP 1 (e.g., 1M rows)            │   │
│  │  ┌──────────┬──────────┬──────────┬──────────┐     │   │
│  │  │ Column 1 │ Column 2 │ Column 3 │ Column N │     │   │
│  │  │ (chunk)  │ (chunk)  │ (chunk)  │ (chunk)  │     │   │
│  │  └──────────┴──────────┴──────────┴──────────┘     │   │
│  │  📊 METADATA: min/max for each column              │   │
│  └─────────────────────────────────────────────────────┘   │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              ROW GROUP 2 (e.g., 1M rows)            │   │
│  │  📊 METADATA: min/max for each column              │   │
│  └─────────────────────────────────────────────────────┘   │
├─────────────────────────────────────────────────────────────┤
│  📋 FOOTER: Schema + Row Group Metadata Index              │
└─────────────────────────────────────────────────────────────┘
```

### Key Properties:

| Property | Description |
|----------|-------------|
| **Size** | Typically 128MB (configurable via `spark.sql.files.maxPartitionBytes`) |
| **Rows** | Contains millions of rows (depending on row size) |
| **Columnar** | Each column stored separately within the row group |
| **Metadata** | Stores **min/max values**, null count, distinct count per column |

### How Row Groups Enable Predicate Pushdown:

```
Your Query: WHERE fare_amount > 50

Row Group 1: fare_amount min=5, max=45   → ❌ SKIP (max < 50)
Row Group 2: fare_amount min=10, max=120 → ✅ READ (might have matches)  
Row Group 3: fare_amount min=2, max=30   → ❌ SKIP (max < 50)
Row Group 4: fare_amount min=55, max=200 → ✅ READ (definitely has matches)

Result: Only 2 out of 4 row groups are read = 50% I/O saved!
```

### Interview Answer:

> "Row groups are the unit of parallelism in Parquet files, typically 128MB each. Each row group contains column chunks with statistics (min/max values). During predicate pushdown, Spark reads this metadata and skips entire row groups that can't contain matching rows, dramatically reducing I/O."

---

## 4. Join Strategy Selection

### Question: Why does Spark use SortMergeJoin instead of BroadcastHashJoin for some joins?

### Answer:

Spark chooses **SortMergeJoin** instead of BroadcastHashJoin when **Spark doesn't know the size of one or both tables**.

### Example Scenario:

```python
# zones_df created from Python list - Spark has NO statistics!
zones_df = spark.createDataFrame(zones_data, ["LocationID", "Zone", "Borough"])

# taxi_df read from Parquet - Spark KNOWS the size from file metadata
taxi_df = spark.read.parquet("taxi_data.parquet")

# Join - Spark defaults to SortMergeJoin because zones_df size is unknown
joined = taxi_df.join(zones_df, taxi_df.PULocationID == zones_df.LocationID)
```

**Plan shows**: `Scan ExistingRDD` for zones_df - no statistics available!

### How Catalyst Chooses Join Strategy:

```
Is either table small enough to broadcast?
          │
          ▼
   ┌──────────────────┐
   │ Check Statistics │
   └──────────────────┘
          │
   ┌──────┴──────┐
   │             │
   ▼             ▼
Known         Unknown
   │             │
   ▼             ▼
< 10MB?     Default to
   │        SortMergeJoin  ← Your case!
   ▼              
BroadcastHashJoin
```

### Solutions:

**1. Use explicit `broadcast()` hint (Recommended)**
```python
from pyspark.sql.functions import broadcast
joined_df = taxi_df.join(broadcast(zones_df), "key")
```

**2. Trigger statistics collection**
```python
zones_df.cache()
zones_df.count()  # Now Spark knows it's tiny
joined_df = taxi_df.join(zones_df, "key")
```

**3. Increase broadcast threshold**
```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)  # 50MB
```

### With AQE (Adaptive Query Execution):

If AQE is enabled (`spark.sql.adaptive.enabled=true`), Spark may convert to BroadcastHashJoin at runtime if it discovers the table is small. The plan shows `isFinalPlan=false` before execution.

### Interview Answer:

> "Spark's Catalyst optimizer chooses join strategies based on table statistics. For DataFrames created dynamically (like from `createDataFrame()`), statistics are unknown, so Spark defaults to SortMergeJoin. To force a broadcast join for small tables, use the `broadcast()` hint or enable AQE which can convert to broadcast join at runtime if it discovers the table is small."

---

## 5. Wide vs Narrow Transformations

### Question: What are wide transformations vs narrow transformations? Give examples.

### Answer:

| Type | Data Movement | Shuffle | Stage Boundary | Examples |
|------|--------------|---------|----------------|----------|
| **Narrow** | Within same partition | ❌ No | ❌ No | `map`, `filter`, `select`, `withColumn` |
| **Wide** | Across partitions | ✅ Yes | ✅ Yes | `groupBy`, `join`, `repartition`, `distinct` |

### Visual Representation:

```
NARROW TRANSFORMATION (e.g., filter, map)
┌─────────┐     ┌─────────┐
│ Part 1  │ ──▶ │ Part 1' │   Each partition transforms independently
└─────────┘     └─────────┘   No data exchange between partitions
┌─────────┐     ┌─────────┐
│ Part 2  │ ──▶ │ Part 2' │
└─────────┘     └─────────┘

WIDE TRANSFORMATION (e.g., groupBy, join)
┌─────────┐     
│ Part 1  │ ──┬──▶ ┌─────────┐
└─────────┘   │    │ Part A  │   Data shuffled across network
┌─────────┐   ├──▶ └─────────┘   Requires all-to-all communication
│ Part 2  │ ──┼──▶ ┌─────────┐
└─────────┘   │    │ Part B  │
┌─────────┐   │    └─────────┘
│ Part 3  │ ──┴──▶ 
└─────────┘        
```

### 🟢 Narrow Transformations (Fast - No Shuffle):

```python
df.filter()          # Filter rows
df.select()          # Select columns  
df.withColumn()      # Add/modify column
df.drop()            # Drop columns
df.map()             # Transform each row
df.flatMap()         # Transform and flatten
df.coalesce(n)       # Reduce partitions (NO shuffle!)
df.union()           # Combine DataFrames
```

### 🔴 Wide Transformations (Slow - Requires Shuffle):

```python
df.groupBy()         # Group by key
df.join()            # Join tables
df.distinct()        # Remove duplicates
df.orderBy()         # Sort globally
df.repartition(n)    # Redistribute data (FULL shuffle!)
rdd.reduceByKey()    # Aggregate by key
```

### Key Difference: coalesce() vs repartition()

```python
# coalesce() - Narrow (no shuffle) - only for REDUCING partitions
df.coalesce(4)  # Merges partitions locally

# repartition() - Wide (full shuffle) - for increasing OR redistributing
df.repartition(8)  # Full shuffle to redistribute evenly
```

### Interview Answer:

> "Narrow transformations process data within partitions without shuffling, allowing Spark to pipeline multiple operations in one stage. Wide transformations require data to be shuffled across partitions, creating stage boundaries. Minimizing wide transformations is key to Spark performance because shuffles involve expensive network and disk I/O. Common narrow transformations include filter, select, map, and coalesce. Wide transformations include groupBy, join, distinct, orderBy, and repartition."

---

## 6. Optimizing PySpark with Limited Executors

### Question: How do you optimize PySpark jobs running on a cluster with limited executors?

### Answer:

When you have limited executors (e.g., 2-4 executors with 2 cores each), every optimization matters:

### 1. 🎯 Reduce Shuffle Operations

```python
# ❌ BAD: SortMergeJoin shuffles BOTH tables
result = orders_df.join(products_df, "product_id")

# ✅ GOOD: Broadcast the small table - NO shuffle on large table
from pyspark.sql.functions import broadcast
result = orders_df.join(broadcast(products_df), "product_id")
```

### 2. 📦 Right-size Partitions

**Rule of Thumb**: 2-4 partitions per core.

```python
# ❌ BAD: 200 partitions for 4 cores = 50 waves of tasks
spark.conf.set("spark.sql.shuffle.partitions", 200)  # Default!

# ✅ GOOD: 8-16 partitions for 4 cores
spark.conf.set("spark.sql.shuffle.partitions", 8)
```

### 3. 💾 Cache Strategically (But Don't Over-Cache)

```python
# Cache only what's reused AND fits in memory
filtered_df = raw_df.filter(col("status") == "active").cache()
filtered_df.count()  # Trigger caching

# Use it multiple times
report_1 = filtered_df.groupBy("region").count()
report_2 = filtered_df.groupBy("category").sum("amount")

# Unpersist when done
filtered_df.unpersist()
```

### 4. 📉 Filter Early, Select Early

```python
# ❌ BAD: Read everything, filter/select later
df = spark.read.parquet("all_data/")
result = df.filter(year(col("date")) == 2023).select("col1", "col2", "col3")

# ✅ GOOD: Push predicates and columns to the source
df = spark.read.parquet("all_data/") \
    .select("date", "col1", "col2", "col3") \
    .filter(year(col("date")) == 2023)
```

### 5. 🔄 Use coalesce() Instead of repartition()

```python
# ❌ BAD: Full shuffle to redistribute
df.repartition(4).write.parquet("output/")

# ✅ GOOD: Coalesce merges partitions locally (no shuffle)
df.coalesce(4).write.parquet("output/")
```

### 6. 📊 Handle Data Skew (Salting)

```python
# Add salt to spread hot keys across partitions
salted_df = df.withColumn("salted_city", 
    concat(col("city"), lit("_"), (rand() * 10).cast("int"))
)
partial = salted_df.groupBy("salted_city").agg(sum("amount"))
result = partial.withColumn("city", split(col("salted_city"), "_")[0]) \
    .groupBy("city").agg(sum("partial_sum"))
```

### 7. 🚀 Enable AQE

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

### 8. 💿 Memory Tuning for Limited Resources

```python
# Adjust memory fractions for limited executor memory
spark.conf.set("spark.memory.fraction", "0.6")          # Default 0.6
spark.conf.set("spark.memory.storageFraction", "0.5")   # Default 0.5

# For memory-intensive operations
spark.conf.set("spark.sql.shuffle.spill.numElementsForceSpillThreshold", "50000")

# Reduce overhead for small clusters
spark.conf.set("spark.executor.memoryOverhead", "512m")
```

### 9. 📁 Optimize File Formats and Compression

```python
# Use columnar formats (Parquet/ORC) with efficient compression
df.write \
    .format("parquet") \
    .option("compression", "snappy") \
    .mode("overwrite") \
    .save("/output/optimized/")

# Partition by frequently filtered columns
df.write \
    .partitionBy("year", "month") \
    .parquet("/output/partitioned/")

# Avoid small files - combine before writing
df.coalesce(4).write.parquet("/output/")
```

### 10. 🔍 Use Partition Pruning

```python
# ❌ BAD: Reads all partitions, then filters
df = spark.read.parquet("/data/events/")
result = df.filter(col("year") == 2023)

# ✅ GOOD: Partition pruning - only reads 2023 folder
df = spark.read.parquet("/data/events/") \
    .filter(col("year") == 2023)  # Pushed to partition filter

# Verify partition pruning in explain()
df.explain()
# Look for: PartitionFilters: [year#0 = 2023]
```

### Quick Checklist:

| # | Check | Action |
|---|-------|--------|
| 1 | ☐ | Set `spark.sql.shuffle.partitions` = 2-4x cores |
| 2 | ☐ | Use `broadcast()` for joins with small tables |
| 3 | ☐ | Filter and select columns as early as possible |
| 4 | ☐ | Cache only reused DataFrames |
| 5 | ☐ | Use `coalesce()` instead of `repartition()` to reduce partitions |
| 6 | ☐ | Handle data skew with salting |
| 7 | ☐ | Enable AQE |
| 8 | ☐ | Tune memory fractions for your workload |
| 9 | ☐ | Use Parquet with snappy compression |
| 10 | ☐ | Leverage partition pruning |
| ☐ | ☐ | Check for data skew in Spark UI |

### Interview Answer:

> "With limited executors, I apply a 10-point optimization strategy: (1) minimize shuffles using broadcast joins, (2) right-size partitions to 2-4x cores, (3) cache strategically but don't over-cache, (4) push filters and projections early, (5) use coalesce over repartition, (6) handle data skew with salting, (7) enable AQE for runtime optimizations, (8) tune memory fractions for limited resources, (9) use columnar formats with efficient compression, and (10) leverage partition pruning. I monitor Spark UI for shuffle sizes and data skew."

---

## 7. Tungsten Engine

### Question: How does the Tungsten engine speed up execution in Spark?

### Answer:

Tungsten is Spark's execution engine that bypasses the JVM's overhead to achieve near-native performance.

### The Problem Tungsten Solves:

```
Without Tungsten: Your Code → JVM Objects → GC → Slow Serialization → Cache Misses
                  😱 40-60% overhead!

With Tungsten:    Your Code → Binary Format → Direct Memory → CPU-Optimized Code
                  🚀 Near-native performance!
```

### Tungsten's 3 Key Optimizations:

#### 1. Off-Heap Memory Management (Bypass GC)

```
Traditional JVM Object (one row):
┌──────────────────────────────────────────────────────────┐
│ Object Header (12 bytes)                                 │
│ Field pointers, padding, etc.                            │
└──────────────────────────────────────────────────────────┘
Total: ~80+ bytes for a row that needs only ~20 bytes!

Tungsten Binary Format (same row):
┌──────────────────────────────────────────────────────────┐
│ null bitmap | int (4) | string (var) | double (8)        │
└──────────────────────────────────────────────────────────┘
Total: ~20 bytes - exactly what's needed!
```

**Impact**: 4x less memory, no GC pauses

#### 2. Cache-Aware Computation

```
Traditional Sort: Random memory access → 100ns per compare (cache miss)
Tungsten Sort:    Contiguous memory → 1ns per compare (cache hit)
```

**Impact**: 10x faster sorting

#### 3. Whole-Stage Code Generation (Codegen)

```java
// WITHOUT Codegen: 4 virtual function calls per row
while (filterOperator.hasNext()) {
    Row row = filterOperator.next();           // Virtual call
    if (row.getInt("age") > 21) {              // Virtual call
        output.add(projectOperator.project(row)); // Virtual call
    }
}

// WITH Codegen: Single tight loop
while (inputHasNext) {
    int age = unsafeRow.getInt(1);    // Direct memory access
    if (age > 21) {
        outputRow.setInt(1, age);
        outputRow.emit();
    }
}
```

**Impact**: 10x faster for filter/project/aggregate

### How to Verify Tungsten is Working:

```python
df.filter(col("age") > 21).select("name").explain()

# Output with Tungsten:
# *(1) Project [name#0]                  ← * means WholeStageCodegen!
# +- *(1) Filter (age#1 > 21)            ← Same stage, fused together
#    +- *(1) FileScan parquet
```

**The `*` prefix indicates Whole-Stage Code Generation is active!**

### When Tungsten Falls Back:

| Scenario | Why Codegen Fails |
|----------|-------------------|
| **UDFs** | Can't optimize arbitrary code |
| **Python UDFs** | Data serialized to Python process |
| **Complex types** | Harder to generate efficient code |
| **Very wide schemas** | Generated code too large |

```python
# ❌ UDF kills Tungsten - 10-100x slower
@udf("int")
def add_one(x): return x + 1
df.withColumn("new", add_one(col("value")))

# ✅ Built-in function - Tungsten optimized
df.withColumn("new", col("value") + 1)
```

### If You Must Use UDFs - Use Pandas UDFs:

```python
from pyspark.sql.functions import pandas_udf
import pandas as pd

# Pandas UDF (Vectorized) - Much faster than regular UDFs
# Data transferred in Arrow format (columnar, zero-copy)
@pandas_udf("double")
def vectorized_multiply(s: pd.Series) -> pd.Series:
    return s * 2.5

df.withColumn("result", vectorized_multiply(col("value")))

# Performance comparison:
# Regular Python UDF:   ~10 seconds for 1M rows
# Pandas UDF:           ~0.5 seconds for 1M rows (20x faster!)
# Built-in function:    ~0.1 seconds for 1M rows (100x faster!)
```

### Interview Answer:

> "Tungsten is Spark's execution engine that achieves near-native performance through three optimizations: (1) Off-heap memory management storing data in compact binary format, reducing memory 4x and eliminating GC pauses; (2) Cache-aware computation organizing data for CPU cache efficiency; (3) Whole-stage code generation fusing operators into single optimized loops. You can verify Tungsten with the * prefix in explain() output. To maximize benefits, use built-in functions instead of UDFs."

---

## 8. Detecting and Eliminating Shuffles (STAR Format)

### Question: How do you detect and eliminate unnecessary shuffles in a PySpark pipeline?

### STAR Format Answer:

#### Situation:
"We had a daily ETL pipeline processing 500GB of e-commerce data (orders, products, customers, clickstream). The job took 4+ hours and frequently failed with OOM errors. Our cluster had 10 executors with 4 cores and 16GB each. The pipeline joined 5 tables, aggregated at multiple levels, and wrote to both a data lake and a reporting database."

#### Task:
"I was assigned to optimize the pipeline to run within 1 hour while maintaining cluster resources. The goal was to reduce shuffle operations, eliminate OOM failures, and improve reliability without requesting additional infrastructure."

#### Action:

**Step 1: Profiled with explain() and Spark UI**
```python
# Analyzed execution plan for Exchange operators
df.explain(True)
# Each 'Exchange' = shuffle operation
# Found 7 shuffles in original pipeline!

# Spark UI Analysis:
# SQL Tab → Query Details → DAG visualization
# Stages Tab → Shuffle Read/Write metrics
```

**Step 2: Categorized Shuffle Sources**

| Shuffle Source | Count | Data Size | Root Cause |
|---------------|-------|-----------|------------|
| SortMergeJoin (products) | 2 | 400GB each | Small table not broadcast |
| SortMergeJoin (customers) | 1 | 200GB | Small table not broadcast |
| Redundant repartitions | 2 | 150GB each | Multiple repartition calls |
| distinct() before groupBy | 1 | 100GB | Unnecessary dedup |
| Final repartition for write | 1 | 50GB | repartition vs coalesce |

**Step 3: Applied 7 Specific Fixes**

**Fix 1: Broadcast Small Dimension Tables**
```python
# BEFORE: Both tables shuffled (SortMergeJoin)
result = orders_df.join(products_df, 'product_id')
# Shuffle: 500GB orders + 50MB products = 500.05GB shuffled!

# AFTER: Broadcast 50MB products table
from pyspark.sql.functions import broadcast
result = orders_df.join(broadcast(products_df), 'product_id')
# Shuffle: 0GB! Products sent to all executors (50MB × 10 = 500MB total)
```

**Fix 2: Broadcast Customers Table Too**
```python
# customers_df was only 200MB - well under 10MB threshold but unknown stats
result = orders_df \
    .join(broadcast(products_df), 'product_id') \
    .join(broadcast(customers_df), 'customer_id')
# Eliminated 2 more SortMergeJoin shuffles
```

**Fix 3: Removed Redundant Repartitions**
```python
# BEFORE: Multiple repartitions throughout pipeline
df = raw_data \
    .repartition(100) \          # Shuffle #1
    .filter(col("status") == "completed") \
    .repartition(100) \          # Shuffle #2 (redundant!)
    .withColumn("year", year(col("date"))) \
    .repartition(50)             # Shuffle #3

# AFTER: Single repartition only where needed
df = raw_data \
    .filter(col("status") == "completed") \
    .withColumn("year", year(col("date"))) \
    .repartition(50, "customer_id")  # One shuffle, partitioned for downstream join
```

**Fix 4: Combined GroupBy Operations**
```python
# BEFORE: Two separate aggregations = 2 shuffles
daily_sales = orders_df.groupBy('date', 'region').agg(
    sum('amount').alias('daily_amount')
)  # Shuffle #1

regional_sales = daily_sales.groupBy('region').agg(
    sum('daily_amount').alias('total_amount')
)  # Shuffle #2

# AFTER: Single aggregation
regional_sales = orders_df.groupBy('region').agg(
    sum('amount').alias('total_amount')
)  # Only 1 shuffle!
```

**Fix 5: Replaced distinct() + groupBy with countDistinct()**
```python
# BEFORE: distinct() causes shuffle, then groupBy causes another
unique_customers = orders_df.select('customer_id', 'region').distinct()  # Shuffle #1
counts = unique_customers.groupBy('region').count()  # Shuffle #2

# AFTER: countDistinct in single aggregation
counts = orders_df.groupBy('region').agg(
    countDistinct('customer_id').alias('unique_customers')
)  # Only 1 shuffle!
```

**Fix 6: Used coalesce() for Final Write**
```python
# BEFORE: repartition before write = full shuffle
df.repartition(10).write.parquet('output/')  # Shuffle!

# AFTER: coalesce combines partitions locally
df.coalesce(10).write.parquet('output/')  # No shuffle!
```

**Fix 7: Pre-partitioned Data for Repeated Joins**
```python
# For tables joined repeatedly, pre-partition on join key
# This avoids shuffle during join (if both already partitioned same way)
orders_partitioned = orders_df.repartition(50, "customer_id")
orders_partitioned.write.parquet("/data/orders_by_customer/")

# Future joins on customer_id won't shuffle orders!
```

#### Result:

| Metric | Before | After | Improvement |
|--------|--------|-------|-------------|
| Shuffles | 7 | 2 | 71% reduction |
| Data Shuffled | 1.2 TB | 150 GB | 87% reduction |
| Execution Time | 4+ hours | 45 minutes | 5.3x faster |
| OOM Failures | 3-4/week | 0 | 100% eliminated |
| Cluster Cost | $50/run | $10/run | 80% cost savings |

### Key Learnings:

1. **Always check explain() before running** - Look for `Exchange` operators
2. **Broadcast threshold is 10MB by default** - But tables without stats won't auto-broadcast
3. **repartition() vs coalesce()** - repartition shuffles, coalesce doesn't
4. **distinct() is expensive** - Use countDistinct() when possible
5. **Pre-partition for repeated joins** - Eliminates shuffle on join key

---

## 9. Schema Evolution (STAR Format)

### Question: How do you design a PySpark job to handle schema evolution over time?

### STAR Format Answer:

#### Situation:
"We had a real-time ingestion pipeline consuming events from 50+ microservices. Each team independently evolved their schemas - adding fields, deprecating others, changing types. We received 100M+ events daily across 200+ event types. Jobs were failing with schema mismatch errors, losing data, and requiring 20+ hours/week of manual fixes."

#### Task:
"Design a robust schema evolution strategy that handles new fields automatically, preserves backward compatibility, prevents data loss, and provides governance visibility."

#### Action:

**Strategy 1: Delta Lake with Schema Evolution**
```python
df.write.format('delta') \
    .option('mergeSchema', 'true') \
    .mode('append') \
    .save('/data/events/')

spark.conf.set('spark.databricks.delta.schema.autoMerge.enabled', 'true')
```

**Strategy 2: Permissive Parsing with Quarantine**
```python
df = spark.read \
    .option('mode', 'PERMISSIVE') \
    .option('columnNameOfCorruptRecord', '_corrupt_record') \
    .json('/data/raw/')

# Quarantine bad records
corrupt = df.filter(col('_corrupt_record').isNotNull())
corrupt.write.parquet('/data/quarantine/')
```

**Strategy 3: Dynamic Schema Handling**
```python
def safe_read(path, expected_schema):
    df = spark.read.parquet(path)
    
    # Add missing columns with NULL
    for field in expected_schema.fields:
        if field.name not in df.columns:
            df = df.withColumn(field.name, lit(None).cast(field.dataType))
            log_drift('MISSING_COLUMN', field.name)
    
    # Keep extra columns (don't drop data!)
    return df
```

**Strategy 4: Union by Name**
```python
# Handles different schemas safely
combined = df1.unionByName(df2, allowMissingColumns=True)
```

**Strategy 5: Schema Registry Integration**
```python
from confluent_kafka.schema_registry import SchemaRegistryClient

# Register schemas and track versions
schema_registry = SchemaRegistryClient({'url': 'http://schema-registry:8081'})

# Get schema for validation
schema = schema_registry.get_latest_version('events-value')

# Validate incoming data against registered schema
def validate_against_registry(df, schema):
    expected_fields = set(schema.schema.fields)
    actual_fields = set(df.columns)
    
    missing = expected_fields - actual_fields
    extra = actual_fields - expected_fields
    
    if missing:
        log_drift('SCHEMA_DRIFT', f'Missing fields: {missing}')
    if extra:
        log_drift('NEW_FIELDS', f'New fields detected: {extra}')
    
    return df
```

**Strategy 6: Defensive Queries (Column Selection)**
```python
# Always select explicit columns instead of SELECT *
# This prevents failures when new columns are added

# ❌ BAD: Breaks if schema changes
df = spark.read.parquet('/data/events/')
result = df.select('*')

# ✅ GOOD: Defensive - only selects known columns
required_columns = ['event_id', 'timestamp', 'user_id', 'event_type', 'payload']

df = spark.read.parquet('/data/events/')
available_cols = [c for c in required_columns if c in df.columns]
result = df.select(available_cols)

# Even better: Add defaults for missing columns
def defensive_select(df, columns_with_defaults):
    """Select columns with default values for missing ones"""
    result = df
    for col_name, default_value, data_type in columns_with_defaults:
        if col_name not in df.columns:
            result = result.withColumn(col_name, lit(default_value).cast(data_type))
    return result.select([c[0] for c in columns_with_defaults])

# Usage
columns = [
    ('event_id', None, 'string'),
    ('timestamp', None, 'timestamp'),
    ('user_id', 'unknown', 'string'),
    ('priority', 'medium', 'string'),  # New column with default
]
result = defensive_select(df, columns)
```

**Strategy 7: Schema Validation in CI/CD Pipeline**
```python
# Automated schema compatibility checks in deployment pipeline

def validate_compatibility(old_schema, new_schema):
    """Check backward and forward compatibility"""
    issues = []
    
    # Check for removed fields (BREAKING)
    for field in old_schema.fields:
        if field.name not in new_schema.fieldNames():
            issues.append(f'BREAKING: Field "{field.name}" was removed')
    
    # Check for type changes (BREAKING)
    for field in old_schema.fields:
        if field.name in new_schema.fieldNames():
            new_field = new_schema[field.name]
            if field.dataType != new_field.dataType:
                issues.append(f'BREAKING: Field "{field.name}" type changed from {field.dataType} to {new_field.dataType}')
    
    # Check for new required fields (BREAKING)
    for field in new_schema.fields:
        if field.name not in old_schema.fieldNames():
            if not field.nullable:
                issues.append(f'BREAKING: New non-nullable field "{field.name}" added')
            else:
                issues.append(f'INFO: New nullable field "{field.name}" added (safe)')
    
    # Fail pipeline on breaking changes
    breaking_changes = [i for i in issues if 'BREAKING' in i]
    if breaking_changes:
        raise Exception(f'Schema compatibility check failed:\n' + '\n'.join(breaking_changes))
    
    return issues

# Integration with CI/CD
def ci_schema_check():
    """Run during PR/deployment"""
    production_schema = spark.read.parquet('/prod/data/').schema
    new_schema = get_schema_from_pr()  # From the code change
    
    try:
        issues = validate_compatibility(production_schema, new_schema)
        print("Schema check passed!")
        for issue in issues:
            print(f"  - {issue}")
    except Exception as e:
        print(f"❌ Schema check FAILED: {e}")
        sys.exit(1)
```

#### Result:

| Metric | Before | After | Improvement |
|--------|--------|-------|-------------|
| Schema failures | 15-20/week | 0-1/month | 99% reduction |
| Manual hours | 20+ hrs/week | <2 hrs/week | 90% reduction |
| Data loss | 2-3/month | 0 | 100% eliminated |
| Time to add field | 2-3 days | Automatic | Self-service |

---

## 10. GroupBy and Aggregation Internals (STAR Format)

### Question: What happens internally when you perform a groupBy() followed by an aggregation?

### STAR Format Answer:

#### Situation:
"During a performance review of our analytics pipeline, we noticed that a simple `groupBy().agg()` operation was taking 30 minutes to process 100GB of sales data. The operation was `df.groupBy('region', 'product_category').agg(sum('revenue'), count('order_id'))`. We needed to understand the internal mechanics to optimize it."

#### Task:
"Analyze the internal execution of groupBy aggregations to identify optimization opportunities and reduce execution time."

#### Action:

**Step 1: Analyzed the Execution Plan**

```python
df.groupBy('region', 'product_category') \
  .agg(sum('revenue'), count('order_id')) \
  .explain(True)
```

**Physical Plan Output:**
```
== Physical Plan ==
*(2) HashAggregate(keys=[region#0, product_category#1], 
                   functions=[sum(revenue#2), count(order_id#3)])
+- Exchange hashpartitioning(region#0, product_category#1, 200)  ← SHUFFLE!
   +- *(1) HashAggregate(keys=[region#0, product_category#1], 
                         functions=[partial_sum(revenue#2), partial_count(order_id#3)])
      +- *(1) FileScan parquet
```

**Step 2: Understood the Two-Phase Aggregation**

Spark uses a **map-reduce style two-phase aggregation**:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        PHASE 1: PARTIAL AGGREGATION                         │
│                         (Map-Side / Pre-Shuffle)                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Partition 1                    Partition 2                    Partition 3  │
│  ┌─────────────────┐           ┌─────────────────┐           ┌────────────┐│
│  │ East, Electronics│           │ West, Electronics│           │ East, Elec ││
│  │ revenue: 100     │           │ revenue: 200     │           │ revenue:150││
│  │ East, Electronics│           │ East, Clothing   │           │ West, Cloth││
│  │ revenue: 150     │           │ revenue: 80      │           │ revenue:120││
│  └────────┬────────┘           └────────┬────────┘           └──────┬─────┘│
│           │                             │                           │       │
│           ▼                             ▼                           ▼       │
│  ┌─────────────────┐           ┌─────────────────┐           ┌────────────┐│
│  │ PARTIAL AGG     │           │ PARTIAL AGG     │           │ PARTIAL AGG││
│  │ East,Elec: 250  │           │ West,Elec: 200  │           │ East,Elec: ││
│  │ (sum=250,cnt=2) │           │ East,Cloth: 80  │           │   150      ││
│  └─────────────────┘           └─────────────────┘           │ West,Cloth:││
│                                                               │   120      ││
│                                                               └────────────┘│
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                            SHUFFLE (Exchange)                               │
│                    hashpartitioning(region, product_category)               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   All "East, Electronics" → Partition A                                     │
│   All "West, Electronics" → Partition B                                     │
│   All "East, Clothing"    → Partition C                                     │
│   All "West, Clothing"    → Partition D                                     │
│                                                                             │
│   Hash Function: hash(region, product_category) % num_partitions            │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                        PHASE 2: FINAL AGGREGATION                           │
│                         (Reduce-Side / Post-Shuffle)                        │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Partition A (East, Electronics)     Partition B (West, Electronics)        │
│  ┌──────────────────────────┐       ┌──────────────────────────┐           │
│  │ From P1: sum=250, cnt=2  │       │ From P2: sum=200, cnt=1  │           │
│  │ From P3: sum=150, cnt=1  │       │                          │           │
│  │ ─────────────────────────│       │ ─────────────────────────│           │
│  │ FINAL: sum=400, cnt=3    │       │ FINAL: sum=200, cnt=1    │           │
│  └──────────────────────────┘       └──────────────────────────┘           │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Step 3: Identified Key Internal Components**

| Component | Description |
|-----------|-------------|
| **HashAggregate** | Uses in-memory hash table to group and aggregate |
| **partial_sum/partial_count** | Map-side aggregation (reduces data before shuffle) |
| **Exchange hashpartitioning** | Shuffle by hash of grouping keys |
| **Final HashAggregate** | Combines partial aggregates into final result |

**Step 4: HashAggregate vs SortAggregate**

```python
# HashAggregate (default, faster)
# - Uses hash table in memory
# - O(1) lookup per row
# - Requires memory for hash table
# - Falls back to SortAggregate if memory insufficient

# SortAggregate (fallback)
# - Sorts data by grouping keys first
# - O(n log n) for sorting
# - Works with limited memory (spills to disk)
# - Used for complex aggregations or memory pressure

# Force SortAggregate (for debugging/comparison)
spark.conf.set("spark.sql.execution.useObjectHashAggregateExec", "false")
```

**Step 5: Applied Optimizations Based on Understanding**

**Optimization 1: Reduce Shuffle Partitions**
```python
# Default 200 partitions = 200 tasks for final aggregation
# If only 50 unique groups, 150 partitions are empty!
spark.conf.set("spark.sql.shuffle.partitions", 50)
```

**Optimization 2: Pre-filter to Reduce Shuffle Data**
```python
# ❌ BEFORE: Aggregate all, then filter
result = df.groupBy('region').agg(sum('revenue'))
result = result.filter(col('region').isin(['East', 'West']))

# ✅ AFTER: Filter first, then aggregate (less data shuffled)
result = df.filter(col('region').isin(['East', 'West'])) \
           .groupBy('region').agg(sum('revenue'))
```

**Optimization 3: Handle Skewed Keys**
```python
# If one region has 90% of data, that partition is overloaded
# Solution: Enable AQE skew join handling
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

**Optimization 4: Use Approximate Aggregations When Acceptable**
```python
# For analytics dashboards, approximate counts are often fine
from pyspark.sql.functions import approx_count_distinct

# Exact (requires full shuffle)
df.groupBy('region').agg(countDistinct('customer_id'))

# Approximate (faster, ~2% error)
df.groupBy('region').agg(approx_count_distinct('customer_id', 0.05))
```

#### Result:

| Metric | Before | After | Improvement |
|--------|--------|-------|-------------|
| Shuffle Data | 80 GB | 12 GB | 85% reduction |
| Shuffle Partitions | 200 (150 empty) | 50 (all used) | Eliminated empty tasks |
| Execution Time | 30 minutes | 6 minutes | 5x faster |
| Memory Usage | 12 GB/executor | 6 GB/executor | 50% reduction |

### Visual Summary: GroupBy Aggregation Flow

```
df.groupBy('key').agg(sum('value'))

     ┌──────────────────────────────────────────────────────────────┐
     │                    YOUR DATAFRAME                            │
     │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐         │
     │  │ Part 1  │  │ Part 2  │  │ Part 3  │  │ Part 4  │         │
     │  └────┬────┘  └────┬────┘  └────┬────┘  └────┬────┘         │
     └───────┼────────────┼────────────┼────────────┼──────────────┘
             │            │            │            │
             ▼            ▼            ▼            ▼
     ┌───────────────────────────────────────────────────────────────┐
     │              STAGE 1: PARTIAL AGGREGATION                     │
     │                                                               │
     │  HashAggregate with partial_sum, partial_count                │
     │  Each partition aggregates locally → Reduces data volume!     │
     │                                                               │
     │  100M rows → 10K partial aggregates (1000x reduction)         │
     └───────────────────────────────────────────────────────────────┘
                              │
                              ▼
     ┌───────────────────────────────────────────────────────────────┐
     │                    SHUFFLE (Exchange)                         │
     │                                                               │
     │  hashpartitioning(key, 200)                                   │
     │  Same keys → Same partition (for final aggregation)           │
     │                                                               │
     │  Network I/O: Only partial aggregates shuffled (not raw data) │
     └───────────────────────────────────────────────────────────────┘
                              │
                              ▼
     ┌───────────────────────────────────────────────────────────────┐
     │              STAGE 2: FINAL AGGREGATION                       │
     │                                                               │
     │  HashAggregate combines partial aggregates                    │
     │  sum(partial_sum) → final sum                                 │
     │  sum(partial_count) → final count                             │
     │                                                               │
     │  10K partial aggregates → 1K final results                    │
     └───────────────────────────────────────────────────────────────┘
                              │
                              ▼
                        FINAL RESULT
```

### Interview Answer:

> "When you perform `groupBy().agg()`, Spark executes a two-phase aggregation. In Phase 1 (map-side), each partition computes partial aggregates locally using HashAggregate, dramatically reducing data volume. Then a shuffle occurs where data is hash-partitioned by the grouping keys, ensuring all rows with the same key end up in the same partition. In Phase 2 (reduce-side), partial aggregates are combined into final results. This two-phase approach minimizes shuffle data - instead of shuffling 100 million rows, we might shuffle only 10,000 partial aggregates. Key optimizations include right-sizing shuffle partitions, filtering before aggregation, handling skewed keys with AQE, and using approximate aggregations when acceptable."

---

## 11. Handling Corrupt or Malformed Records (STAR Format)

### Question: How do you handle corrupt or malformed records while reading data in PySpark?

### STAR Format Answer:

#### Situation:
"We had a data ingestion pipeline consuming JSON events from 30+ upstream systems. Daily volume was 500M+ records. We were experiencing silent data loss - approximately 2-3% of records were being dropped due to malformed JSON, schema mismatches, and encoding issues. The business discovered missing transactions during a quarterly audit, causing significant concerns about data integrity."

#### Task:
"Design a robust data quality strategy that captures 100% of incoming data, isolates corrupt records for investigation, provides visibility into data quality metrics, and ensures the pipeline never silently drops data."

#### Action:

**Step 1: Understood Spark's Three Read Modes**

```python
# Spark provides three modes for handling corrupt records:

# 1. PERMISSIVE (default) - Keeps corrupt records, sets malformed fields to null
spark.read.option("mode", "PERMISSIVE").json("/data/")

# 2. DROPMALFORMED - Silently drops corrupt records (DANGEROUS!)
spark.read.option("mode", "DROPMALFORMED").json("/data/")

# 3. FAILFAST - Throws exception on first corrupt record
spark.read.option("mode", "FAILFAST").json("/data/")
```

| Mode | Corrupt Records | Production Use | Risk |
|------|----------------|----------------|------|
| **PERMISSIVE** | Kept (with nulls) | ✅ Recommended | Low - no data loss |
| **DROPMALFORMED** | Silently dropped | ❌ Avoid | High - silent data loss |
| **FAILFAST** | Throws exception | ⚠️ Dev/Testing | Medium - stops pipeline |

**Step 2: Implemented PERMISSIVE Mode with Corrupt Record Column**

```python
from pyspark.sql.functions import col, when, lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Define expected schema
expected_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("amount", IntegerType(), True),
    StructField("timestamp", StringType(), True),
    # Special column to capture corrupt records
    StructField("_corrupt_record", StringType(), True)
])

# Read with PERMISSIVE mode and corrupt record column
df = spark.read \
    .option("mode", "PERMISSIVE") \
    .option("columnNameOfCorruptRecord", "_corrupt_record") \
    .schema(expected_schema) \
    .json("/data/raw_events/")
```

**Step 3: Separated Good Records from Corrupt Records**

```python
# Identify corrupt records
corrupt_df = df.filter(col("_corrupt_record").isNotNull())

# Identify valid records
valid_df = df.filter(col("_corrupt_record").isNull()) \
             .drop("_corrupt_record")

# Log metrics
total_count = df.count()
corrupt_count = corrupt_df.count()
valid_count = valid_df.count()

print(f"Total: {total_count}, Valid: {valid_count}, Corrupt: {corrupt_count}")
print(f"Corrupt Rate: {corrupt_count/total_count*100:.2f}%")
```

**Step 4: Implemented Quarantine Pattern**

```python
def process_with_quarantine(input_path, output_path, quarantine_path):
    """
    Process data with quarantine for corrupt records.
    Never lose data - all records go somewhere!
    """
    
    # Read with corrupt record capture
    df = spark.read \
        .option("mode", "PERMISSIVE") \
        .option("columnNameOfCorruptRecord", "_corrupt_record") \
        .schema(expected_schema) \
        .json(input_path)
    
    # Add metadata for tracking
    df = df.withColumn("_ingestion_time", current_timestamp()) \
           .withColumn("_source_file", input_file_name())
    
    # Separate valid and corrupt
    valid_df = df.filter(col("_corrupt_record").isNull()) \
                 .drop("_corrupt_record")
    
    corrupt_df = df.filter(col("_corrupt_record").isNotNull())
    
    # Write valid records to main output
    valid_df.write \
        .mode("append") \
        .partitionBy("event_type") \
        .parquet(output_path)
    
    # Quarantine corrupt records (NEVER DROP!)
    if corrupt_df.count() > 0:
        corrupt_df.write \
            .mode("append") \
            .partitionBy("_ingestion_time") \
            .parquet(quarantine_path)
        
        # Alert on high corruption rate
        corruption_rate = corrupt_df.count() / df.count()
        if corruption_rate > 0.01:  # > 1%
            send_alert(f"High corruption rate: {corruption_rate:.2%}")
    
    return valid_df.count(), corrupt_df.count()
```

**Step 5: Handled Different Corruption Types**

```python
# Type 1: Malformed JSON
# Input: {"event_id": "123", "user_id": }  (invalid JSON)
# Result: Entire record goes to _corrupt_record

# Type 2: Schema Mismatch (wrong data type)
# Input: {"event_id": "123", "amount": "not_a_number"}
# Result: amount becomes null, record is "valid" but with null

# Type 3: Missing Required Fields
# Input: {"event_id": "123"}  (missing user_id, event_type)
# Result: Missing fields are null

# Handle Type 2 & 3 with additional validation
def validate_record(df):
    """Additional validation beyond schema parsing"""
    
    # Define required fields
    required_fields = ["event_id", "user_id", "event_type"]
    
    # Check for nulls in required fields
    null_check = lit(True)
    for field in required_fields:
        null_check = null_check & col(field).isNotNull()
    
    # Separate valid from invalid
    valid = df.filter(null_check)
    invalid = df.filter(~null_check) \
                .withColumn("_validation_error", lit("Missing required fields"))
    
    return valid, invalid
```

**Step 6: Implemented Comprehensive Data Quality Pipeline**

```python
def data_quality_pipeline(input_path, config):
    """
    Complete data quality pipeline with multiple validation layers.
    """
    
    # Layer 1: Parse with corrupt record capture
    raw_df = spark.read \
        .option("mode", "PERMISSIVE") \
        .option("columnNameOfCorruptRecord", "_corrupt_record") \
        .option("multiLine", "true") \
        .option("encoding", "UTF-8") \
        .schema(config["schema"]) \
        .json(input_path)
    
    # Layer 2: Separate parse failures
    parse_failures = raw_df.filter(col("_corrupt_record").isNotNull())
    parsed_df = raw_df.filter(col("_corrupt_record").isNull()) \
                      .drop("_corrupt_record")
    
    # Layer 3: Validate required fields
    required_valid = lit(True)
    for field in config["required_fields"]:
        required_valid = required_valid & col(field).isNotNull()
    
    missing_required = parsed_df.filter(~required_valid) \
        .withColumn("_error_type", lit("MISSING_REQUIRED"))
    validated_df = parsed_df.filter(required_valid)
    
    # Layer 4: Validate data types and ranges
    range_valid = lit(True)
    for field, (min_val, max_val) in config.get("ranges", {}).items():
        range_valid = range_valid & (col(field) >= min_val) & (col(field) <= max_val)
    
    out_of_range = validated_df.filter(~range_valid) \
        .withColumn("_error_type", lit("OUT_OF_RANGE"))
    clean_df = validated_df.filter(range_valid)
    
    # Layer 5: Validate business rules
    # Example: amount should be positive for 'purchase' events
    business_valid = when(
        col("event_type") == "purchase",
        col("amount") > 0
    ).otherwise(True)
    
    business_failures = clean_df.filter(~business_valid) \
        .withColumn("_error_type", lit("BUSINESS_RULE_VIOLATION"))
    final_df = clean_df.filter(business_valid)
    
    # Combine all quarantine records
    quarantine_df = parse_failures \
        .withColumn("_error_type", lit("PARSE_FAILURE")) \
        .unionByName(missing_required, allowMissingColumns=True) \
        .unionByName(out_of_range, allowMissingColumns=True) \
        .unionByName(business_failures, allowMissingColumns=True)
    
    return final_df, quarantine_df

# Usage
config = {
    "schema": expected_schema,
    "required_fields": ["event_id", "user_id", "event_type"],
    "ranges": {"amount": (0, 1000000)}
}

clean_data, quarantine_data = data_quality_pipeline("/data/raw/", config)
```

**Step 7: Created Data Quality Dashboard**

```python
def generate_dq_metrics(quarantine_df, total_count):
    """Generate data quality metrics for monitoring"""
    
    metrics = quarantine_df.groupBy("_error_type").count() \
        .withColumn("percentage", (col("count") / total_count * 100)) \
        .orderBy(col("count").desc())
    
    # Sample corrupt records for debugging
    samples = quarantine_df \
        .groupBy("_error_type") \
        .agg(
            collect_list(col("_corrupt_record")).alias("samples")
        ) \
        .withColumn("samples", slice(col("samples"), 1, 5))  # Top 5 samples
    
    return metrics, samples

# Output example:
# +-------------------+------+----------+
# |       _error_type |count |percentage|
# +-------------------+------+----------+
# |     PARSE_FAILURE | 5000 |     1.0% |
# | MISSING_REQUIRED  | 2500 |     0.5% |
# |      OUT_OF_RANGE |  500 |     0.1% |
# +-------------------+------+----------+
```

**Step 8: Handled CSV-Specific Corrupt Records**

```python
# CSV has different challenges than JSON

csv_df = spark.read \
    .option("mode", "PERMISSIVE") \
    .option("columnNameOfCorruptRecord", "_corrupt_record") \
    .option("header", "true") \
    .option("quote", '"') \
    .option("escape", '"') \
    .option("multiLine", "true") \
    .option("ignoreLeadingWhiteSpace", "true") \
    .option("ignoreTrailingWhiteSpace", "true") \
    .option("nullValue", "NULL") \
    .option("emptyValue", "") \
    .option("dateFormat", "yyyy-MM-dd") \
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss") \
    .schema(expected_schema) \
    .csv("/data/raw.csv")

# Common CSV issues:
# - Unescaped quotes in fields
# - Wrong number of columns
# - Encoding issues (UTF-8 BOM, Latin-1)
# - Inconsistent date formats
```

#### Result:

| Metric | Before | After | Improvement |
|--------|--------|-------|-------------|
| Silent Data Loss | 2-3% daily | 0% | 100% eliminated |
| Corrupt Record Visibility | None | 100% captured | Full traceability |
| Time to Identify Issues | Days/Weeks | Real-time alerts | Immediate detection |
| Data Recovery Rate | 0% | 85% (from quarantine) | Most records recoverable |
| Audit Compliance | Failed | Passed | Full data lineage |

### Visual Summary: Corrupt Record Handling Flow

```
                        INPUT DATA
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                    LAYER 1: PARSING                         │
│                                                             │
│  mode=PERMISSIVE + columnNameOfCorruptRecord               │
│                                                             │
│  ┌─────────────────┐         ┌─────────────────┐          │
│  │ Valid JSON/CSV  │         │ Malformed Data  │          │
│  │ (parsed OK)     │         │ → _corrupt_record│          │
│  └────────┬────────┘         └────────┬────────┘          │
└───────────┼───────────────────────────┼────────────────────┘
            │                           │
            ▼                           ▼
┌───────────────────────┐    ┌─────────────────────────────┐
│  LAYER 2: VALIDATION  │    │     QUARANTINE ZONE         │
│                       │    │                             │
│  ☑ Required fields    │    │  ┌─────────────────────┐   │
│  ☑ Data type checks   │    │  │ PARSE_FAILURE       │   │
│  ☑ Range validation   │──▶ │  │ MISSING_REQUIRED    │   │
│  ☑ Business rules     │    │  │ OUT_OF_RANGE        │   │
│                       │    │  │ BUSINESS_VIOLATION  │   │
└───────────┬───────────┘    │  └─────────────────────┘   │
            │                │                             │
            ▼                │  📊 Metrics & Alerts        │
    ┌───────────────┐        │  🔍 Sample Records          │
    │  CLEAN DATA   │        │  📁 Stored for Recovery     │
    │               │        └─────────────────────────────┘
    │  ✅ 100%      │
    │  validated    │
    └───────────────┘
```

### Key Takeaways:

| Principle | Implementation |
|-----------|----------------|
| **Never Drop Data** | Use PERMISSIVE mode, always quarantine |
| **Capture Everything** | Use `_corrupt_record` column |
| **Multiple Layers** | Parse → Schema → Business Rules |
| **Visibility** | Metrics, alerts, sample records |
| **Recoverability** | Store raw corrupt data for fixing |

### Interview Answer:

> "I implement a multi-layer data quality strategy. First, I use PERMISSIVE mode with `columnNameOfCorruptRecord` to capture malformed records without losing them. Second, I separate valid records from corrupt ones and route corrupt records to a quarantine zone with metadata (timestamp, source file, error type). Third, I apply additional validation layers for required fields, data types, ranges, and business rules - each layer quarantines failures separately. Fourth, I generate real-time data quality metrics and alerts when corruption exceeds thresholds. This approach ensures zero silent data loss, provides full visibility into data quality issues, and allows recovery of ~85% of quarantined records after investigation. The key principle is: never use DROPMALFORMED in production - always capture and quarantine."

---

## 12. Handling Exploding Nested Arrays with Millions of Entries (STAR Format)

### Question: What's the best way to handle exploding nested arrays with millions of entries?

### STAR Format Answer:

#### Situation:
"We had an IoT analytics pipeline processing sensor data where each device sent a daily JSON payload containing an array of measurements. Some devices had up to 2 million measurements per array. When we used `explode()` directly, the job ran for 8+ hours, frequently OOM'd, and produced 100x data skew - a single partition with one device's data would have 2M rows while others had 1K rows."

#### Task:
"Optimize the pipeline to handle arrays with millions of entries without OOM errors, reduce data skew, and complete processing within 1 hour while maintaining data integrity."

#### Action:

**Step 1: Understood the Problem with Direct explode()**

```python
# The naive approach - DANGEROUS with large arrays!
from pyspark.sql.functions import explode, col

# Original data: 1000 devices × 1 row each = 1000 rows
df = spark.read.json("/data/iot_devices/")

# After explode: 1000 devices × avg 500K measurements = 500M rows!
exploded_df = df.select(
    col("device_id"),
    explode(col("measurements")).alias("measurement")
)
# 🔥 Problems:
# 1. 1000 rows → 500M rows (500,000x explosion)
# 2. Single partition might have 2M rows (skew)
# 3. Memory pressure during shuffle
# 4. Executor OOM crashes
```

**Step 2: Strategy 1 - Pre-Filter Before Exploding**

```python
# ALWAYS filter rows and columns BEFORE explode
# This reduces the base data that gets multiplied

# ❌ BAD: Explode everything, then filter
exploded = df.select("*", explode("measurements").alias("m"))
filtered = exploded.filter(col("m.sensor_type") == "temperature")

# ✅ GOOD: Filter first, explode less data
# Filter rows that matter
filtered_df = df.filter(col("device_type") == "industrial")

# Select only needed columns (column pruning)
slim_df = filtered_df.select("device_id", "measurements")

# Now explode (less data to multiply)
exploded = slim_df.select(
    col("device_id"),
    explode(col("measurements")).alias("measurement")
)
```

**Step 3: Strategy 2 - Batch Processing with Array Slicing**

```python
from pyspark.sql.functions import slice, size, explode, lit, array

def batch_explode(df, array_col, batch_size=10000):
    """
    Explode large arrays in batches to control memory usage.
    Instead of exploding 1M rows at once, explode 10K at a time.
    """
    
    # Get max array size to determine number of batches
    max_size = df.select(size(col(array_col)).alias("sz")) \
                 .agg({"sz": "max"}).collect()[0][0]
    
    num_batches = (max_size // batch_size) + 1
    
    result_dfs = []
    
    for i in range(num_batches):
        start_idx = i * batch_size + 1  # slice is 1-indexed
        
        batch_df = df.select(
            col("device_id"),
            explode(
                slice(col(array_col), start_idx, batch_size)
            ).alias("measurement")
        ).filter(col("measurement").isNotNull())
        
        result_dfs.append(batch_df)
    
    # Union all batches
    final_df = result_dfs[0]
    for batch_df in result_dfs[1:]:
        final_df = final_df.union(batch_df)
    
    return final_df

# Usage
exploded_df = batch_explode(df, "measurements", batch_size=50000)
```

**Step 4: Strategy 3 - Use posexplode for Tracking and Control**

```python
from pyspark.sql.functions import posexplode, col

# posexplode gives you position - useful for:
# 1. Tracking original position in array
# 2. Filtering by position (first N, last N)
# 3. Sampling (every Nth element)

df_with_pos = df.select(
    col("device_id"),
    posexplode(col("measurements")).alias("position", "measurement")
)

# Sample every 100th measurement (for large arrays)
sampled = df_with_pos.filter(col("position") % 100 == 0)

# Or take first 1000 measurements per device
first_1000 = df_with_pos.filter(col("position") < 1000)
```

**Step 5: Strategy 4 - Repartition Before and After Explode**

```python
# The key insight: data skew happens because partitioning
# is based on pre-explode data, not post-explode

# Calculate target partitions based on expected explosion
original_count = df.count()  # 1,000 devices
avg_array_size = df.select(avg(size(col("measurements")))).collect()[0][0]  # 500,000
expected_rows = original_count * avg_array_size  # 500M rows

# Target: 128MB per partition, ~1M rows per partition for this data
target_partitions = max(200, int(expected_rows / 1_000_000))

# Repartition BEFORE explode to spread the load
df_repartitioned = df.repartition(target_partitions, "device_id")

# Explode
exploded = df_repartitioned.select(
    col("device_id"),
    explode(col("measurements")).alias("measurement")
)

# Repartition AFTER explode to balance skewed data
# Use a column that distributes well, or add salt
balanced = exploded.repartition(target_partitions)
```

**Step 6: Strategy 5 - Salting for Skewed Arrays**

```python
from pyspark.sql.functions import rand, floor, concat, lit

def explode_with_salting(df, array_col, id_col, num_salts=10):
    """
    Add salt to spread large arrays across multiple partitions.
    Prevents one device with 2M measurements from overloading one executor.
    """
    
    # Add salt key
    salted_df = df.withColumn(
        "salt", 
        floor(rand() * num_salts).cast("int")
    )
    
    # Repartition by salted key
    repartitioned = salted_df.repartition(200, col(id_col), col("salt"))
    
    # Explode
    exploded = repartitioned.select(
        col(id_col),
        col("salt"),
        explode(col(array_col)).alias("item")
    )
    
    # Drop salt after processing (optional)
    return exploded.drop("salt")

# Usage
exploded_df = explode_with_salting(df, "measurements", "device_id", num_salts=20)
```

**Step 7: Strategy 6 - Use flatMap on RDD for Memory Efficiency**

```python
# For extreme cases, drop to RDD level for more control
# flatMap is more memory-efficient than DataFrame explode

def process_device(row):
    """Generator function - memory efficient"""
    device_id = row.device_id
    for measurement in row.measurements:
        yield (device_id, measurement["sensor_type"], measurement["value"])

# Convert to RDD, flatMap, back to DataFrame
rdd = df.rdd.flatMap(process_device)

# Create DataFrame from RDD
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

schema = StructType([
    StructField("device_id", StringType()),
    StructField("sensor_type", StringType()),
    StructField("value", DoubleType())
])

exploded_df = spark.createDataFrame(rdd, schema)
```

**Step 8: Strategy 7 - Inline Array Processing (Avoid Explode)**

```python
from pyspark.sql.functions import aggregate, transform, filter as array_filter

# Sometimes you don't need to explode at all!
# Use higher-order functions to process arrays inline

# Example: Calculate average of measurements without exploding
df_with_avg = df.withColumn(
    "avg_value",
    aggregate(
        col("measurements"),
        lit(0.0).cast("double"),  # Initial value
        lambda acc, x: acc + x["value"],  # Accumulator
        lambda acc: acc / size(col("measurements"))  # Finalize
    )
)

# Example: Filter array elements without exploding
df_filtered = df.withColumn(
    "high_values",
    array_filter(col("measurements"), lambda x: x["value"] > 100)
)

# Example: Transform array elements without exploding
df_transformed = df.withColumn(
    "normalized_values",
    transform(col("measurements"), lambda x: x["value"] / 100.0)
)

# These avoid the 500M row explosion entirely!
```

**Step 9: Strategy 8 - Memory and Spark Configuration Tuning**

```python
# Tune Spark for large array explosions

# Increase memory overhead for large objects
spark.conf.set("spark.executor.memoryOverhead", "2g")

# Reduce shuffle partition size to handle skew better
spark.conf.set("spark.sql.shuffle.partitions", "500")

# Enable AQE for dynamic partition coalescing
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

# Increase broadcast timeout for salted joins
spark.conf.set("spark.sql.broadcastTimeout", "600")

# For very large arrays, increase max records per batch
spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "10000")
```

**Step 10: Combined Approach - Production Pipeline**

```python
def optimized_explode_pipeline(df, array_col, id_col, threshold=100000):
    """
    Production-ready pipeline for handling large nested arrays.
    Automatically chooses strategy based on array size.
    """
    from pyspark.sql.functions import size, when, col, explode
    
    # Analyze array sizes
    size_stats = df.select(
        size(col(array_col)).alias("arr_size")
    ).agg(
        max("arr_size").alias("max_size"),
        avg("arr_size").alias("avg_size"),
        sum("arr_size").alias("total_elements")
    ).collect()[0]
    
    print(f"Max array size: {size_stats['max_size']:,}")
    print(f"Avg array size: {size_stats['avg_size']:,.0f}")
    print(f"Total elements: {size_stats['total_elements']:,}")
    
    # Strategy selection based on data characteristics
    if size_stats['max_size'] < threshold:
        # Small arrays - direct explode is fine
        print("Strategy: Direct explode")
        return df.select(col(id_col), explode(col(array_col)).alias("item"))
    
    elif size_stats['max_size'] < 1_000_000:
        # Medium arrays - repartition and salt
        print("Strategy: Salted explode")
        return explode_with_salting(df, array_col, id_col, num_salts=20)
    
    else:
        # Very large arrays - batch processing
        print("Strategy: Batch explode")
        return batch_explode(df, array_col, batch_size=50000)

# Usage
result_df = optimized_explode_pipeline(df, "measurements", "device_id")
```

#### Result:

| Metric | Before (Direct Explode) | After (Optimized) | Improvement |
|--------|------------------------|-------------------|-------------|
| Execution Time | 8+ hours | 45 minutes | 10x faster |
| OOM Failures | 3-4 per run | 0 | 100% eliminated |
| Max Partition Size | 2M rows (skewed) | 100K rows (balanced) | 95% skew reduction |
| Memory per Executor | 16GB (maxed out) | 8GB (comfortable) | 50% reduction |
| Shuffle Data | 800GB | 150GB | 81% reduction |

### Visual Summary: Explode Strategies

```
                    NESTED ARRAY DATA
                    ┌─────────────────┐
                    │ Device 1: [2M]  │  ← 2 million entries!
                    │ Device 2: [500K]│
                    │ Device 3: [1K]  │
                    └────────┬────────┘
                             │
            ┌────────────────┼────────────────┐
            │                │                │
            ▼                ▼                ▼
    ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
    │ SMALL ARRAYS │ │ MEDIUM ARRAYS│ │ LARGE ARRAYS │
    │   < 100K     │ │  100K - 1M   │ │    > 1M      │
    └──────┬───────┘ └──────┬───────┘ └──────┬───────┘
           │                │                │
           ▼                ▼                ▼
    ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
    │Direct Explode│ │Salted Explode│ │Batch Explode │
    │              │ │+ Repartition │ │+ RDD flatMap │
    └──────────────┘ └──────────────┘ └──────────────┘
    
    
    ALTERNATIVE: AVOID EXPLODE ENTIRELY!
    ┌─────────────────────────────────────────────┐
    │  Use Higher-Order Functions:                │
    │  • transform() - modify elements            │
    │  • filter() - subset elements               │
    │  • aggregate() - reduce to single value     │
    │  • array_contains() - check membership      │
    │                                             │
    │  Process array IN PLACE without explosion!  │
    └─────────────────────────────────────────────┘
```

### Key Decision Matrix:

| Scenario | Recommended Strategy |
|----------|---------------------|
| Array size < 100K | Direct `explode()` |
| Array size 100K - 1M | Salting + Repartition |
| Array size > 1M | Batch processing with slicing |
| Only need aggregates | Higher-order functions (no explode) |
| Memory constrained | RDD `flatMap` with generator |
| Extreme skew | Salt by random key |

### Interview Answer:

> "Exploding large nested arrays is one of the trickiest performance challenges in Spark. The naive `explode()` can turn 1,000 rows into 500 million rows, causing massive skew and OOM errors. My approach depends on array size: for small arrays under 100K elements, direct explode works fine. For medium arrays, I use salting to spread data across partitions and repartition before/after explode to prevent skew. For very large arrays over 1M elements, I use batch processing with `slice()` to process chunks at a time. But the best optimization is often avoiding explode entirely - using higher-order functions like `transform()`, `aggregate()`, and `filter()` to process arrays inline without explosion. I also always filter rows and prune columns BEFORE exploding to minimize the multiplication effect. With these strategies, I've reduced 8-hour jobs to 45 minutes while eliminating OOM errors."

---

## 13. Enforcing ACID Guarantees with Delta Lake (STAR Format)

### Question: How do you enforce ACID guarantees using Delta Lake in PySpark?

### STAR Format Answer:

#### Situation:
"We had a critical financial data pipeline processing 50M+ transactions daily from multiple sources. Our Parquet-based data lake suffered from several data integrity issues: partial writes during failures left corrupted data, concurrent writes from different jobs caused data loss, readers saw inconsistent data during writes, and we had no way to recover from bad data loads. A single corrupted batch cost us $200K in reconciliation efforts."

#### Task:
"Implement ACID-compliant data storage that guarantees data integrity, supports concurrent reads/writes, enables point-in-time recovery, and eliminates partial write corruption - all while maintaining query performance."

#### Action:

**Step 1: Understood ACID Properties and Delta Lake's Solutions**

| ACID Property | Problem Without Delta | Delta Lake Solution |
|--------------|----------------------|---------------------|
| **Atomicity** | Partial writes on failure | Transaction log - all or nothing |
| **Consistency** | Schema violations, corrupt data | Schema enforcement & validation |
| **Isolation** | Dirty reads, write conflicts | MVCC (Multi-Version Concurrency Control) |
| **Durability** | Data loss on crashes | Write-ahead log + Parquet files |

**Step 2: Converted Existing Tables to Delta Format**

```python
# Option 1: Convert existing Parquet to Delta (in-place)
from delta.tables import DeltaTable

# Convert without rewriting data (adds _delta_log folder)
DeltaTable.convertToDelta(spark, "parquet.`/data/transactions/`")

# Option 2: Create new Delta table from DataFrame
df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/data/transactions_delta/")

# Option 3: Create managed Delta table
df.write \
    .format("delta") \
    .saveAsTable("transactions")

# Verify Delta format
spark.read.format("delta").load("/data/transactions_delta/").printSchema()
```

**Step 3: Atomicity - All-or-Nothing Writes**

```python
# Delta Lake uses a transaction log (_delta_log) to ensure atomicity
# If a write fails mid-way, the transaction is rolled back automatically

# Example: Atomic batch write
try:
    large_df.write \
        .format("delta") \
        .mode("append") \
        .save("/data/transactions/")
    # SUCCESS: All 10M rows committed atomically
except Exception as e:
    # FAILURE: Zero rows committed - no partial writes!
    print(f"Write failed, no partial data: {e}")

# How it works internally:
# 1. Write Parquet files to _delta_log/tmp/
# 2. Validate all files written successfully
# 3. Commit by adding JSON entry to _delta_log/
# 4. If step 2 fails, tmp files are cleaned up

# View transaction log
spark.read.json("/data/transactions/_delta_log/*.json").show()
```

**Step 4: Consistency - Schema Enforcement**

```python
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Define strict schema
transaction_schema = StructType([
    StructField("transaction_id", StringType(), nullable=False),
    StructField("account_id", StringType(), nullable=False),
    StructField("amount", DoubleType(), nullable=False),
    StructField("transaction_type", StringType(), nullable=False),
    StructField("timestamp", TimestampType(), nullable=False)
])

# Create Delta table with schema enforcement
df.write \
    .format("delta") \
    .option("overwriteSchema", "false") \
    .mode("overwrite") \
    .save("/data/transactions/")

# Schema enforcement in action
bad_df = spark.createDataFrame([
    ("TXN001", "ACC001", "not_a_number", "DEBIT")  # Wrong type for amount!
], ["transaction_id", "account_id", "amount", "transaction_type"])

try:
    bad_df.write.format("delta").mode("append").save("/data/transactions/")
except Exception as e:
    print(f"Schema violation rejected: {e}")
    # AnalysisException: cannot resolve 'amount' due to data type mismatch

# Schema evolution (controlled)
# Only allowed with explicit opt-in
new_df.write \
    .format("delta") \
    .option("mergeSchema", "true") \  # Explicitly allow new columns
    .mode("append") \
    .save("/data/transactions/")
```

**Step 5: Isolation - Concurrent Reads and Writes**

```python
# Delta Lake uses MVCC - readers see consistent snapshot while writers work

# Scenario: Job A writing, Job B reading simultaneously
# Without Delta: Job B might see partial data or fail
# With Delta: Job B sees last committed version

# Writer (Job A) - takes 10 minutes
large_df.write \
    .format("delta") \
    .mode("append") \
    .save("/data/transactions/")

# Reader (Job B) - runs during Job A's write
# Sees consistent snapshot from BEFORE Job A started
df = spark.read.format("delta").load("/data/transactions/")
df.count()  # Returns count as of last committed version

# Isolation levels
# Delta Lake provides Serializable isolation (strongest level)
# Write conflicts are detected and rejected

# Concurrent write handling
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "/data/transactions/")

# Optimistic concurrency control
# Both writers read version N, both try to write version N+1
# First writer wins, second writer gets conflict exception
try:
    delta_table.update(
        condition="transaction_id = 'TXN001'",
        set={"amount": "1000.00"}
    )
except Exception as e:
    if "concurrent" in str(e).lower():
        print("Conflict detected - retry with fresh read")
```

**Step 6: Durability - Time Travel and Recovery**

```python
# Delta Lake maintains history - every version is recoverable

# View table history
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "/data/transactions/")
delta_table.history().show()
# +-------+-------------------+------+--------+-----------------------+
# |version|          timestamp|userId|userName|            operation  |
# +-------+-------------------+------+--------+-----------------------+
# |      5|2024-01-15 10:30:00|  user|    null|              WRITE    |
# |      4|2024-01-15 09:15:00|  user|    null|              MERGE    |
# |      3|2024-01-14 14:20:00|  user|    null|              DELETE   |
# |      2|2024-01-14 10:00:00|  user|    null|              WRITE    |
# |      1|2024-01-13 08:30:00|  user|    null|              WRITE    |
# +-------+-------------------+------+--------+-----------------------+

# Time travel - read specific version
df_v3 = spark.read \
    .format("delta") \
    .option("versionAsOf", 3) \
    .load("/data/transactions/")

# Time travel - read as of timestamp
df_yesterday = spark.read \
    .format("delta") \
    .option("timestampAsOf", "2024-01-14 12:00:00") \
    .load("/data/transactions/")

# Restore to previous version (ACID-compliant rollback)
delta_table.restoreToVersion(3)
# or
delta_table.restoreToTimestamp("2024-01-14 12:00:00")
```

**Step 7: MERGE Operation (Upsert with ACID)**

```python
from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_timestamp

# Target: existing transactions table
target_table = DeltaTable.forPath(spark, "/data/transactions/")

# Source: new/updated transactions
source_df = spark.read.parquet("/data/incoming/transactions/")

# ACID-compliant MERGE (upsert)
target_table.alias("target").merge(
    source_df.alias("source"),
    "target.transaction_id = source.transaction_id"
).whenMatchedUpdate(
    # Update existing records
    set={
        "amount": "source.amount",
        "transaction_type": "source.transaction_type",
        "updated_at": current_timestamp()
    }
).whenNotMatchedInsert(
    # Insert new records
    values={
        "transaction_id": "source.transaction_id",
        "account_id": "source.account_id",
        "amount": "source.amount",
        "transaction_type": "source.transaction_type",
        "timestamp": "source.timestamp",
        "created_at": current_timestamp()
    }
).execute()

# This entire operation is ATOMIC
# Either all updates/inserts succeed, or none do
```

**Step 8: DELETE with ACID Guarantees**

```python
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "/data/transactions/")

# ACID-compliant delete
delta_table.delete("transaction_type = 'CANCELLED'")

# Delete with complex conditions
delta_table.delete(
    (col("amount") < 0) & (col("transaction_type") == "REFUND")
)

# Verify deletion (time travel to compare)
before_delete = spark.read.format("delta") \
    .option("versionAsOf", delta_table.history().first()["version"] - 1) \
    .load("/data/transactions/").count()

after_delete = spark.read.format("delta") \
    .load("/data/transactions/").count()

print(f"Deleted {before_delete - after_delete} records atomically")
```

**Step 9: Handling Write Conflicts**

```python
from delta.tables import DeltaTable
import time

def safe_merge_with_retry(source_df, target_path, max_retries=3):
    """
    Retry pattern for handling concurrent write conflicts.
    Delta's optimistic concurrency may reject conflicting writes.
    """
    
    for attempt in range(max_retries):
        try:
            target = DeltaTable.forPath(spark, target_path)
            
            target.alias("t").merge(
                source_df.alias("s"),
                "t.id = s.id"
            ).whenMatchedUpdateAll() \
             .whenNotMatchedInsertAll() \
             .execute()
            
            print(f"Merge successful on attempt {attempt + 1}")
            return True
            
        except Exception as e:
            if "concurrent" in str(e).lower() and attempt < max_retries - 1:
                print(f"Conflict detected, retrying... (attempt {attempt + 1})")
                time.sleep(2 ** attempt)  # Exponential backoff
            else:
                raise e
    
    return False

# Usage
safe_merge_with_retry(incoming_df, "/data/transactions/")
```

**Step 10: Optimizing Delta Tables for Performance**

```python
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "/data/transactions/")

# OPTIMIZE - Compact small files (improves read performance)
delta_table.optimize().executeCompaction()

# Z-ORDER - Co-locate related data (improves filter performance)
delta_table.optimize().executeZOrderBy("account_id", "timestamp")

# VACUUM - Clean up old files (after retention period)
# Default retention: 7 days
delta_table.vacuum(168)  # 168 hours = 7 days

# Set retention period
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
delta_table.vacuum(24)  # Keep only last 24 hours (use carefully!)

# AUTO-OPTIMIZE (for streaming/frequent writes)
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
```

**Step 11: Constraints and Data Quality**

```python
from delta.tables import DeltaTable

# Add CHECK constraints (Delta Lake 1.0+)
spark.sql("""
    ALTER TABLE transactions 
    ADD CONSTRAINT amount_positive CHECK (amount >= 0)
""")

spark.sql("""
    ALTER TABLE transactions 
    ADD CONSTRAINT valid_type CHECK (transaction_type IN ('CREDIT', 'DEBIT', 'TRANSFER'))
""")

# NOT NULL constraints (enforced via schema)
# Data quality with expectations
from pyspark.sql.functions import col, when, count

# Validate before write
def validate_transactions(df):
    """Validate data quality before Delta write"""
    
    validations = [
        (col("transaction_id").isNotNull(), "transaction_id cannot be null"),
        (col("amount") >= 0, "amount must be non-negative"),
        (col("transaction_type").isin(["CREDIT", "DEBIT", "TRANSFER"]), "invalid transaction_type"),
    ]
    
    # Check each validation
    issues = []
    for condition, message in validations:
        bad_count = df.filter(~condition).count()
        if bad_count > 0:
            issues.append(f"{message}: {bad_count} violations")
    
    if issues:
        raise ValueError(f"Data quality check failed: {issues}")
    
    return df

# Usage
validated_df = validate_transactions(incoming_df)
validated_df.write.format("delta").mode("append").save("/data/transactions/")
```

#### Result:

| Metric | Before (Parquet) | After (Delta Lake) | Improvement |
|--------|-----------------|-------------------|-------------|
| Partial Write Corruption | 2-3/month | 0 | 100% eliminated |
| Data Recovery Time | 4-8 hours | 5 minutes (restore) | 95% faster |
| Concurrent Write Failures | 5-10/week | 0 (with retry) | 100% resolved |
| Audit Compliance | Failed | Passed (full history) | Full lineage |
| Reconciliation Costs | $200K/incident | $0 | 100% savings |
| Read Consistency Issues | Daily complaints | 0 | Complete isolation |

### Visual Summary: Delta Lake ACID Architecture

```
                         DELTA LAKE ARCHITECTURE
┌─────────────────────────────────────────────────────────────────────────┐
│                                                                         │
│   ┌─────────────────────────────────────────────────────────────────┐  │
│   │                    TRANSACTION LOG                               │  │
│   │                   (_delta_log/)                                  │  │
│   │                                                                  │  │
│   │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐           │  │
│   │  │ 0.json   │ │ 1.json   │ │ 2.json   │ │ 3.json   │  ...      │  │
│   │  │ (CREATE) │ │ (WRITE)  │ │ (UPDATE) │ │ (DELETE) │           │  │
│   │  └──────────┘ └──────────┘ └──────────┘ └──────────┘           │  │
│   │                                                                  │  │
│   │  📋 Each JSON file = One atomic transaction                     │  │
│   │  📋 Contains: files added, files removed, schema, constraints   │  │
│   └─────────────────────────────────────────────────────────────────┘  │
│                                    │                                    │
│                                    ▼                                    │
│   ┌─────────────────────────────────────────────────────────────────┐  │
│   │                    PARQUET DATA FILES                            │  │
│   │                                                                  │  │
│   │  ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐   │  │
│   │  │ part-001   │ │ part-002   │ │ part-003   │ │ part-004   │   │  │
│   │  │ .parquet   │ │ .parquet   │ │ .parquet   │ │ .parquet   │   │  │
│   │  │ (active)   │ │ (active)   │ │ (tombstone)│ │ (active)   │   │  │
│   │  └────────────┘ └────────────┘ └────────────┘ └────────────┘   │  │
│   │                                                                  │  │
│   │  📁 Standard Parquet files (readable by any Parquet reader)     │  │
│   │  📁 Immutable - never modified, only added/removed              │  │
│   └─────────────────────────────────────────────────────────────────┘  │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘

                           ACID GUARANTEES

┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│  ATOMICITY   │  │ CONSISTENCY  │  │  ISOLATION   │  │  DURABILITY  │
├──────────────┤  ├──────────────┤  ├──────────────┤  ├──────────────┤
│ Transaction  │  │ Schema       │  │ MVCC         │  │ Write-ahead  │
│ log ensures  │  │ enforcement  │  │ Snapshot     │  │ log + Parquet│
│ all-or-      │  │ CHECK        │  │ isolation    │  │ Time travel  │
│ nothing      │  │ constraints  │  │ Serializable │  │ for recovery │
└──────────────┘  └──────────────┘  └──────────────┘  └──────────────┘
```

### Key Delta Lake Commands:

| Operation | Command | ACID Property |
|-----------|---------|---------------|
| **Create** | `df.write.format("delta").save()` | Atomicity |
| **Read** | `spark.read.format("delta").load()` | Isolation (snapshot) |
| **Update** | `deltaTable.update()` | Atomicity + Consistency |
| **Delete** | `deltaTable.delete()` | Atomicity |
| **Merge** | `deltaTable.merge()` | Atomicity (upsert) |
| **Time Travel** | `.option("versionAsOf", N)` | Durability |
| **Restore** | `deltaTable.restoreToVersion()` | Durability |
| **Optimize** | `deltaTable.optimize()` | Performance |
| **Vacuum** | `deltaTable.vacuum()` | Storage cleanup |

### Interview Answer:

> "Delta Lake provides ACID guarantees through its transaction log architecture. **Atomicity** is ensured by the write-ahead log in `_delta_log/` - writes either fully commit or fully roll back, eliminating partial writes. **Consistency** is maintained through schema enforcement and CHECK constraints that reject invalid data. **Isolation** uses MVCC (Multi-Version Concurrency Control) so readers always see a consistent snapshot while writers work, with Serializable isolation level for write conflicts. **Durability** comes from the append-only transaction log and immutable Parquet files, plus time travel enabling point-in-time recovery. In practice, I use MERGE for atomic upserts, implement retry logic for concurrent write conflicts, leverage time travel for auditing and disaster recovery, and run OPTIMIZE/VACUUM for maintenance. This eliminated our data corruption issues entirely and reduced recovery time from hours to minutes."

---

## 14. Tuning Shuffle Partitions for Different Workloads (STAR Format)

### Question: How do you tune shuffle partitions for different workloads?

### STAR Format Answer:

#### Situation:
"We had a diverse data platform running 500+ Spark jobs daily with varying data volumes - from 100MB lookup refreshes to 2TB daily aggregations. All jobs used the default `spark.sql.shuffle.partitions=200`, causing two problems: small jobs had 200 tasks for 100MB data (massive overhead), while large jobs had 200 partitions for 2TB (10GB per partition, causing OOM and spill). Job failures increased 40% as data grew."

#### Task:
"Develop a partition tuning strategy that automatically right-sizes shuffle partitions based on workload characteristics, eliminates OOM errors, reduces small-job overhead, and provides guidelines for different data volumes."

#### Action:

**Step 1: Understood the Impact of Wrong Partition Sizes**

```
Too FEW Partitions (e.g., 200 for 2TB):
┌─────────────────────────────────────────────────────────┐
│  Partition 1: 10GB  ← OOM! Executor only has 8GB       │
│  Partition 2: 10GB  ← Spill to disk, slow              │
│  ...                                                    │
│  Partition 200: 10GB                                    │
│                                                         │
│  Problems:                                              │
│  • Memory pressure → OOM crashes                        │
│  • Disk spill → 5-10x slower                           │
│  • Poor parallelism → underutilized cluster            │
└─────────────────────────────────────────────────────────┘

Too MANY Partitions (e.g., 200 for 100MB):
┌─────────────────────────────────────────────────────────┐
│  Partition 1: 500KB                                     │
│  Partition 2: 500KB                                     │
│  ...                                                    │
│  Partition 200: 500KB                                   │
│                                                         │
│  Problems:                                              │
│  • Task scheduling overhead > actual work               │
│  • Too many small files on output                       │
│  • Driver bottleneck managing 200 tasks                 │
└─────────────────────────────────────────────────────────┘
```

**Step 2: Established the Golden Rules**

| Rule | Guideline |
|------|-----------|
| **Target Partition Size** | 128MB - 256MB per partition (sweet spot) |
| **Minimum Partitions** | 2-4× total executor cores |
| **Maximum Partition Size** | Never exceed executor memory / 3 |
| **Small Data** | Minimum 1 partition per 10MB |

```python
# Formula for calculating optimal partitions
def calculate_optimal_partitions(data_size_gb, executor_cores, num_executors):
    """
    Calculate optimal shuffle partitions based on workload.
    
    Args:
        data_size_gb: Estimated shuffle data size in GB
        executor_cores: Cores per executor
        num_executors: Number of executors
    
    Returns:
        Recommended partition count
    """
    target_partition_size_mb = 200  # 200MB target
    
    # Calculate based on data size
    data_based = int((data_size_gb * 1024) / target_partition_size_mb)
    
    # Calculate based on parallelism (2-4x cores)
    total_cores = executor_cores * num_executors
    parallelism_based = total_cores * 3  # 3x cores is good default
    
    # Use the larger value, but at least 1
    optimal = max(data_based, parallelism_based, 1)
    
    # Round to nice number
    return max(1, (optimal // 10) * 10) if optimal > 10 else optimal

# Examples:
# 100MB data, 4 cores × 2 executors = max(1, 24) = 24 partitions
# 500GB data, 4 cores × 10 executors = max(2560, 120) = 2560 partitions
```

**Step 3: Created Workload-Based Configuration Profiles**

```python
# Profile 1: Small Workloads (< 1GB)
def configure_small_workload(spark):
    """For jobs processing less than 1GB after shuffle"""
    spark.conf.set("spark.sql.shuffle.partitions", "20")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1MB")
    
# Profile 2: Medium Workloads (1GB - 100GB)
def configure_medium_workload(spark):
    """For jobs processing 1-100GB after shuffle"""
    spark.conf.set("spark.sql.shuffle.partitions", "200")  # Default is fine
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB")

# Profile 3: Large Workloads (100GB - 1TB)
def configure_large_workload(spark):
    """For jobs processing 100GB-1TB after shuffle"""
    spark.conf.set("spark.sql.shuffle.partitions", "2000")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "256MB")

# Profile 4: Very Large Workloads (> 1TB)
def configure_xlarge_workload(spark):
    """For jobs processing more than 1TB after shuffle"""
    spark.conf.set("spark.sql.shuffle.partitions", "8000")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "256MB")
    # Increase shuffle buffer for large shuffles
    spark.conf.set("spark.shuffle.file.buffer", "1MB")
    spark.conf.set("spark.reducer.maxSizeInFlight", "96MB")
```

**Step 4: Implemented Dynamic Tuning with AQE**

```python
# Adaptive Query Execution (AQE) - Let Spark auto-tune at runtime!
# This is the BEST solution for most workloads

spark.conf.set("spark.sql.adaptive.enabled", "true")

# AQE will automatically:
# 1. Coalesce small partitions after shuffle
# 2. Split skewed partitions
# 3. Convert sort-merge join to broadcast join if one side is small

# Key AQE settings for partition tuning:
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "500")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1MB")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB")

# How it works:
# 1. Start with initialPartitionNum (e.g., 500)
# 2. After shuffle, measure actual partition sizes
# 3. Coalesce small partitions to reach advisoryPartitionSizeInBytes
# 4. Result: Optimal partitions without manual tuning!

# Example: 
# Initial: 500 partitions × 10MB each = 50 empty + 450 tiny
# After AQE: ~40 partitions × 125MB each = all useful work!
```

**Step 5: Analyzed Shuffle Data in Spark UI**

```python
# Step 5a: Check shuffle metrics in Spark UI
# SQL Tab → Query → Details → Look for:
# - Shuffle Read Size / Records
# - Shuffle Write Size / Records

# Step 5b: Programmatic analysis
def analyze_shuffle_for_tuning(df, description=""):
    """
    Analyze DataFrame to recommend partition settings.
    Run this on a sample or previous job's metrics.
    """
    
    # Trigger explain to see shuffle
    print(f"\n=== Shuffle Analysis: {description} ===")
    df.explain(True)
    
    # Get partition count
    num_partitions = df.rdd.getNumPartitions()
    print(f"Current partitions: {num_partitions}")
    
    # Estimate size per partition (sample-based)
    sample_count = df.limit(10000).count()
    total_count = df.count()
    
    # Rough size estimation (varies by data)
    estimated_size_mb = (total_count / sample_count) * df.limit(10000).toPandas().memory_usage(deep=True).sum() / (1024*1024)
    
    size_per_partition = estimated_size_mb / num_partitions
    
    print(f"Estimated total size: {estimated_size_mb:.0f} MB")
    print(f"Estimated size per partition: {size_per_partition:.1f} MB")
    
    # Recommendation
    if size_per_partition > 500:
        recommended = int(estimated_size_mb / 200)
        print(f"⚠️ Partitions too large! Recommend: {recommended}")
    elif size_per_partition < 10:
        recommended = max(1, int(estimated_size_mb / 100))
        print(f"⚠️ Partitions too small! Recommend: {recommended}")
    else:
        print(f"✅ Partition size looks good!")
    
    return {
        "current_partitions": num_partitions,
        "estimated_size_mb": estimated_size_mb,
        "size_per_partition_mb": size_per_partition
    }
```

**Step 6: Handled Specific Workload Patterns**

```python
# Pattern 1: Highly Skewed Data
# Problem: One partition has 90% of data
# Solution: Over-partition + AQE skew handling

spark.conf.set("spark.sql.shuffle.partitions", "2000")  # Start high
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")

# Pattern 2: Many Small Aggregations
# Problem: 100 groupBy operations, each small
# Solution: Low partition count + coalescing

spark.conf.set("spark.sql.shuffle.partitions", "50")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

# Pattern 3: Large Join + Small Aggregation
# Problem: Join shuffles 500GB, then groupBy shuffles 1GB
# Solution: Can't set one value - use AQE or repartition

# Option A: Let AQE handle it
spark.conf.set("spark.sql.shuffle.partitions", "2000")  # For the join
spark.conf.set("spark.sql.adaptive.enabled", "true")  # Will coalesce for groupBy

# Option B: Manual repartition between stages
joined_df = large_df.join(other_df, "key")  # Uses 2000 partitions
small_result = joined_df.coalesce(50).groupBy("category").count()  # Reduce before shuffle

# Pattern 4: Iterative Algorithms (ML)
# Problem: Same operations repeated many times
# Solution: Checkpoint + consistent partitioning

spark.conf.set("spark.sql.shuffle.partitions", "100")
df = df.repartition(100)  # Start with consistent partitioning
df.cache()  # Cache to avoid recomputation
df.checkpoint()  # Break lineage for stability
```

**Step 7: Built Automatic Partition Tuner**

```python
class PartitionTuner:
    """
    Automatically tune shuffle partitions based on workload.
    """
    
    PROFILES = {
        "tiny":   {"partitions": 10,   "max_size_mb": 100},
        "small":  {"partitions": 50,   "max_size_mb": 1024},
        "medium": {"partitions": 200,  "max_size_mb": 10240},
        "large":  {"partitions": 1000, "max_size_mb": 102400},
        "xlarge": {"partitions": 4000, "max_size_mb": float('inf')}
    }
    
    def __init__(self, spark):
        self.spark = spark
        
    def auto_configure(self, estimated_shuffle_size_mb, executor_cores=4, num_executors=10):
        """
        Automatically configure shuffle partitions.
        
        Args:
            estimated_shuffle_size_mb: Expected shuffle data size
            executor_cores: Cores per executor
            num_executors: Number of executors
        """
        
        # Determine profile
        for profile_name, config in self.PROFILES.items():
            if estimated_shuffle_size_mb <= config["max_size_mb"]:
                profile = profile_name
                base_partitions = config["partitions"]
                break
        
        # Adjust for cluster size
        total_cores = executor_cores * num_executors
        min_partitions = total_cores * 2
        
        # Final partition count
        partitions = max(base_partitions, min_partitions)
        
        # Apply configuration
        self.spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
        self.spark.conf.set("spark.sql.adaptive.enabled", "true")
        self.spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        
        print(f"Profile: {profile}")
        print(f"Shuffle partitions: {partitions}")
        print(f"Estimated size per partition: {estimated_shuffle_size_mb/partitions:.1f} MB")
        
        return partitions
    
    def configure_for_dataframe(self, df, sample_fraction=0.01):
        """
        Configure based on actual DataFrame analysis.
        """
        # Sample to estimate size
        sample = df.sample(fraction=sample_fraction)
        sample_count = sample.count()
        total_count = df.count()
        
        # Estimate size (rough)
        sample_size = sample.toPandas().memory_usage(deep=True).sum()
        estimated_size_mb = (total_count / sample_count) * sample_size / (1024 * 1024)
        
        return self.auto_configure(estimated_size_mb)

# Usage
tuner = PartitionTuner(spark)
tuner.auto_configure(estimated_shuffle_size_mb=50000)  # 50GB shuffle

# Or analyze DataFrame
tuner.configure_for_dataframe(my_large_df)
```

**Step 8: Monitored and Validated Tuning**

```python
# Metrics to check in Spark UI after tuning:

# 1. Stage Details → Task Duration
#    ✅ Good: Most tasks similar duration (balanced)
#    ❌ Bad: Few tasks take 10x longer (skew)

# 2. Stage Details → Shuffle Read Size
#    ✅ Good: ~128-256MB per task
#    ❌ Bad: >500MB (too large) or <10MB (too small)

# 3. Executor → Memory Usage
#    ✅ Good: Peak memory < 70% of allocation
#    ❌ Bad: Spill to disk, OOM errors

# 4. SQL Tab → Query Duration
#    ✅ Good: Consistent run times
#    ❌ Bad: High variance between runs

# Programmatic monitoring
def validate_partition_tuning(spark, stage_id=None):
    """Check if partition tuning is effective"""
    
    # Get metrics from Spark UI REST API (if available)
    # Or analyze from logs
    
    metrics = spark.sparkContext.statusTracker
    
    # Check for completed stages
    for stage_info in metrics.getActiveStageIds():
        print(f"Active stage: {stage_info}")
    
    print("\nCheck Spark UI for:")
    print("1. Task duration distribution (should be uniform)")
    print("2. Shuffle read/write sizes (target: 128-256MB)")
    print("3. Spill metrics (should be zero)")
    print("4. GC time (should be < 10% of task time)")
```

**Step 9: Quick Reference - Partition Sizing Guide**

```python
# QUICK REFERENCE TABLE
# Copy-paste configurations for different scenarios

# ============================================
# SCENARIO 1: Small Lookup Refresh (< 1GB)
# ============================================
spark.conf.set("spark.sql.shuffle.partitions", "20")
spark.conf.set("spark.sql.adaptive.enabled", "true")

# ============================================
# SCENARIO 2: Medium Daily ETL (1-50GB)
# ============================================
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

# ============================================
# SCENARIO 3: Large Aggregation (50-500GB)
# ============================================
spark.conf.set("spark.sql.shuffle.partitions", "1000")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "256MB")

# ============================================
# SCENARIO 4: Massive Join (500GB - 2TB)
# ============================================
spark.conf.set("spark.sql.shuffle.partitions", "4000")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.shuffle.file.buffer", "1MB")

# ============================================
# SCENARIO 5: Skewed Data (any size)
# ============================================
spark.conf.set("spark.sql.shuffle.partitions", "2000")  # Over-provision
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")

# ============================================
# SCENARIO 6: Unknown/Variable Workload
# ============================================
# Let AQE handle everything!
spark.conf.set("spark.sql.shuffle.partitions", "500")  # Start reasonable
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "500")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB")
```

#### Result:

| Metric | Before (Default 200) | After (Tuned) | Improvement |
|--------|---------------------|---------------|-------------|
| Small Job Duration | 5 min (200 tasks overhead) | 30 sec (20 tasks) | 10x faster |
| Large Job OOM Rate | 40% failure rate | 0% failures | 100% eliminated |
| Shuffle Spill | 200GB/day | 5GB/day | 97% reduction |
| Avg Partition Size | Varied 1MB-10GB | Consistent 128-256MB | Optimized |
| Task Skew (max/avg) | 50x | 2x | 96% reduction |

### Visual Summary: Partition Sizing

```
                    SHUFFLE PARTITION SIZING GUIDE
                    
Data Size        Recommended Partitions     Target Per Partition
─────────────────────────────────────────────────────────────────
< 100 MB         10-20                      5-10 MB
100 MB - 1 GB    20-50                      20-50 MB
1 GB - 10 GB     50-200                     50-100 MB
10 GB - 100 GB   200-500                    100-200 MB ← Sweet spot
100 GB - 500 GB  500-2000                   100-250 MB
500 GB - 1 TB    2000-4000                  150-250 MB
> 1 TB           4000-10000                 150-250 MB


                    PARTITION SIZE IMPACT
                    
    Too Small (<10MB)              Just Right (128-256MB)           Too Large (>500MB)
    ┌─────────────────┐           ┌─────────────────┐           ┌─────────────────┐
    │░░░░░░░░░░░░░░░░░│           │█████████████████│           │█████████████████│
    │░░░ Task ░░░░░░░░│           │█████████████████│           │█████████████████│
    │░░ Overhead ░░░░░│           │████ Useful █████│           │████████████████ │
    │░░░░░░░░░░░░░░░░░│           │████  Work  █████│           │   OOM Risk!     │
    └─────────────────┘           └─────────────────┘           └─────────────────┘
    
    • Scheduling overhead        • Balanced load               • Memory pressure
    • Too many small files       • Good parallelism            • Disk spill
    • Driver bottleneck          • Efficient I/O               • Skew amplified


                    AQE AUTO-TUNING FLOW
                    
    Initial Partitions (500)
            │
            ▼
    ┌───────────────────┐
    │   Run Shuffle     │
    └─────────┬─────────┘
              │
              ▼
    ┌───────────────────┐
    │ Measure Actual    │
    │ Partition Sizes   │
    └─────────┬─────────┘
              │
    ┌─────────┴─────────┐
    │                   │
    ▼                   ▼
┌─────────┐       ┌─────────┐
│ Small?  │       │ Skewed? │
│ (<1MB)  │       │ (>256MB)│
└────┬────┘       └────┬────┘
     │                  │
     ▼                  ▼
┌─────────┐       ┌─────────┐
│Coalesce │       │  Split  │
│Partitions│      │Partition│
└─────────┘       └─────────┘
     │                  │
     └────────┬─────────┘
              │
              ▼
    ┌───────────────────┐
    │  Optimal Runtime  │
    │    Partitions     │
    └───────────────────┘
```

### Key Configuration Reference:

| Config | Default | Description | When to Change |
|--------|---------|-------------|----------------|
| `spark.sql.shuffle.partitions` | 200 | Static partition count | Always tune for workload |
| `spark.sql.adaptive.enabled` | true (3.0+) | Enable AQE | Keep enabled |
| `spark.sql.adaptive.coalescePartitions.enabled` | true | Auto-merge small partitions | Keep enabled |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64MB | Target partition size | Increase to 128-256MB |
| `spark.sql.adaptive.coalescePartitions.minPartitionSize` | 1MB | Minimum after coalesce | Keep default |
| `spark.sql.adaptive.skewJoin.enabled` | true | Split skewed partitions | Keep enabled |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5 | Skew detection threshold | Tune for your data |

### Interview Answer:

> "Tuning shuffle partitions is critical because the default of 200 is wrong for most workloads - too many for small data, too few for large data. My approach: target 128-256MB per partition after shuffle. For small jobs (<1GB), I use 20-50 partitions. For large jobs (>100GB), I calculate partitions as data_size_GB × 4-8. But the best solution is AQE (Adaptive Query Execution) - I enable `spark.sql.adaptive.enabled` and `coalescePartitions.enabled`, start with a higher partition count, and let Spark auto-coalesce small partitions at runtime. For skewed data, I enable `skewJoin.enabled` which automatically splits hot partitions. I validate tuning in Spark UI by checking: task duration uniformity, shuffle read size per task (should be 128-256MB), and zero spill to disk. This approach reduced our small job times by 10x and eliminated OOM errors in large jobs entirely."

---

## 15. Window Functions Performance and Optimization (STAR Format)

### Question: How do window functions impact performance, and how do you optimize them?

### STAR Format Answer:

#### Situation:
"Our analytics pipeline had 50+ reports using window functions for rankings, running totals, and lag/lead calculations. As data grew to 500M rows, window function queries became the primary bottleneck - some taking 45+ minutes with frequent OOM errors. The problem was especially severe for unbounded windows and high-cardinality partition keys. Job SLAs were being missed daily."

#### Task:
"Optimize window function performance to handle 500M+ rows, reduce memory pressure, eliminate OOM errors, and bring job times under 5 minutes while maintaining correct results."

#### Action:

**Step 1: Understood How Window Functions Work Internally**

```
WINDOW FUNCTION EXECUTION FLOW:
                                                                    
┌─────────────────────────────────────────────────────────────────────────────┐
│  1. SHUFFLE: Repartition data by PARTITION BY columns                      │
│     ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐                     │
│     │Partition│  │Partition│  │Partition│  │Partition│                     │
│     │   A     │  │   B     │  │   C     │  │   D     │                     │
│     └─────────┘  └─────────┘  └─────────┘  └─────────┘                     │
│          │            │            │            │                           │
│          ▼            ▼            ▼            ▼                           │
│  2. SORT: Sort within each partition by ORDER BY columns                   │
│     ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐                     │
│     │ Sorted  │  │ Sorted  │  │ Sorted  │  │ Sorted  │                     │
│     │   A     │  │   B     │  │   C     │  │   D     │                     │
│     └─────────┘  └─────────┘  └─────────┘  └─────────┘                     │
│          │            │            │            │                           │
│          ▼            ▼            ▼            ▼                           │
│  3. COMPUTE: Calculate window function across frame                        │
│     - UNBOUNDED PRECEDING: Must buffer ALL previous rows (MEMORY!)         │
│     - ROWS BETWEEN: Only buffers specified rows                            │
│     - RANGE BETWEEN: Groups by value (can be large)                        │
└─────────────────────────────────────────────────────────────────────────────┘

MEMORY IMPACT BY FRAME TYPE:
                                                                    
Frame Type                    Memory Per Partition    Example
────────────────────────────────────────────────────────────────
UNBOUNDED PRECEDING           O(n) - ALL rows         Running total
ROWS BETWEEN -10 AND 10       O(20) - Fixed           Moving average
UNBOUNDED FOLLOWING           O(n) - ALL rows         Reverse cumsum
CURRENT ROW                   O(1) - Single row       Rank only
```

**Step 2: Identified the Key Performance Killers**

| Problem | Cause | Impact |
|---------|-------|--------|
| **Full Shuffle** | PARTITION BY causes full data redistribution | Network I/O, disk spill |
| **High-Cardinality Partition** | Millions of unique partition keys | Tiny partitions, overhead |
| **Low-Cardinality Partition** | Few unique keys (e.g., status) | Massive partitions, OOM |
| **Unbounded Frames** | `UNBOUNDED PRECEDING/FOLLOWING` | Buffers entire partition |
| **Multiple Windows** | Different PARTITION BY clauses | Multiple shuffles |
| **No ORDER BY** | Missing or expensive ORDER BY | Full sort required |

```python
# BAD: Low cardinality partition - 3 values, each partition gets 166M rows!
from pyspark.sql import Window
from pyspark.sql import functions as F

bad_window = Window.partitionBy("status").orderBy("timestamp")  # Only 3 statuses!
df.withColumn("running_total", F.sum("amount").over(bad_window))  # OOM!

# BAD: Multiple different partitions - causes multiple shuffles
window1 = Window.partitionBy("customer_id").orderBy("date")
window2 = Window.partitionBy("product_id").orderBy("date")  # ANOTHER shuffle!
df.withColumn("cust_rank", F.row_number().over(window1)) \
  .withColumn("prod_rank", F.row_number().over(window2))  # 2 shuffles!
```

**Step 3: Optimized Partition Key Selection**

```python
# STRATEGY 1: Choose high-cardinality but not too high partition keys
# Goal: 1K-10K rows per partition (balanced)

# BAD: 3 partitions (OOM risk)
Window.partitionBy("country")  # Only ~200 countries

# BAD: 100M partitions (overhead)
Window.partitionBy("transaction_id")  # Unique per row!

# GOOD: Moderate cardinality
Window.partitionBy("customer_id")  # 1M customers, ~500 rows each

# STRATEGY 2: Add composite partition key to balance
from pyspark.sql import functions as F

# If customer_id is too low cardinality, add more columns
balanced_window = Window.partitionBy("customer_id", "year", "month") \
                        .orderBy("date")

# STRATEGY 3: Add salt for skewed partition keys
# If some customers have 10M rows while others have 10
df = df.withColumn("salt", (F.rand() * 10).cast("int"))
salted_window = Window.partitionBy("customer_id", "salt").orderBy("date")

# Note: Salting breaks some window semantics (running totals) - use carefully!
```

**Step 4: Bounded Frames Instead of Unbounded**

```python
from pyspark.sql import Window
from pyspark.sql import functions as F

# BAD: Unbounded frame - buffers entire partition in memory
unbounded_window = Window.partitionBy("customer_id") \
                         .orderBy("date") \
                         .rowsBetween(Window.unboundedPreceding, Window.currentRow)

running_total = F.sum("amount").over(unbounded_window)  # Memory: O(n)

# GOOD: Bounded frame for rolling calculations
bounded_window = Window.partitionBy("customer_id") \
                       .orderBy("date") \
                       .rowsBetween(-30, 0)  # Last 30 rows only

rolling_30_sum = F.sum("amount").over(bounded_window)  # Memory: O(30)

# GOOD: For true running total, consider cumulative aggregation instead
# Pre-aggregate by day, then compute running total on smaller data
daily_agg = df.groupBy("customer_id", "date").agg(F.sum("amount").alias("daily_total"))
window_on_agg = Window.partitionBy("customer_id").orderBy("date") \
                      .rowsBetween(Window.unboundedPreceding, Window.currentRow)
daily_agg.withColumn("running_total", F.sum("daily_total").over(window_on_agg))
```

**Step 5: Consolidated Multiple Window Functions**

```python
# BAD: Different partition keys = multiple shuffles
window_cust = Window.partitionBy("customer_id").orderBy("date")
window_prod = Window.partitionBy("product_id").orderBy("date")
window_store = Window.partitionBy("store_id").orderBy("date")

df_bad = df \
    .withColumn("cust_rank", F.row_number().over(window_cust)) \
    .withColumn("prod_rank", F.row_number().over(window_prod)) \
    .withColumn("store_rank", F.row_number().over(window_store))
# Result: 3 shuffles!

# GOOD: Same partition key = single shuffle
window_cust = Window.partitionBy("customer_id").orderBy("date")

df_good = df \
    .withColumn("rank", F.row_number().over(window_cust)) \
    .withColumn("running_sum", F.sum("amount").over(window_cust)) \
    .withColumn("prev_amount", F.lag("amount", 1).over(window_cust)) \
    .withColumn("next_amount", F.lead("amount", 1).over(window_cust))
# Result: 1 shuffle, 4 window functions!

# STRATEGY: Compute different partition windows separately and join
df_cust = df.select("id", "customer_id", "date", "amount") \
    .withColumn("cust_rank", F.row_number().over(window_cust))

df_prod = df.select("id", "product_id", "date") \
    .withColumn("prod_rank", F.row_number().over(window_prod))

# Join on unique ID (if broadcast possible)
result = df_cust.join(F.broadcast(df_prod.select("id", "prod_rank")), "id")
```

**Step 6: Pre-Partitioned Data for Repeated Window Operations**

```python
# If you run many window queries with same partition key, pre-partition the data

# Write data partitioned by window partition key
df.repartition("customer_id") \
  .write \
  .partitionBy("customer_id") \
  .parquet("/data/customer_partitioned/")

# Reading back - window operations avoid shuffle!
df = spark.read.parquet("/data/customer_partitioned/")
window = Window.partitionBy("customer_id").orderBy("date")

# This window operation has NO shuffle - data already partitioned!
df.withColumn("rank", F.row_number().over(window))

# Verify with explain - should show NO Exchange node before Window
df.withColumn("rank", F.row_number().over(window)).explain()
```

**Step 7: Chose Efficient Window Functions**

```python
# PERFORMANCE RANKING (fastest to slowest):
# 1. row_number(), rank(), dense_rank() - O(1) per row
# 2. lag(), lead() - O(1) per row  
# 3. first(), last() with bounded frame - O(frame_size)
# 4. sum(), avg(), count() with bounded frame - O(frame_size)
# 5. sum(), avg() with unbounded frame - O(n) per partition
# 6. collect_list(), collect_set() - O(n) memory explosion!

# BAD: collect_list in window - memory explosion
bad_window = Window.partitionBy("customer_id")
df.withColumn("all_products", F.collect_list("product_id").over(bad_window))  # OOM!

# GOOD: Use array_agg with limit or different approach
# Option 1: Get only last N items
bounded_window = Window.partitionBy("customer_id") \
                       .orderBy(F.desc("date")) \
                       .rowsBetween(Window.currentRow, 5)
df.withColumn("recent_5_products", F.collect_list("product_id").over(bounded_window))

# Option 2: Use groupBy + collect_list instead (still expensive but predictable)
df.groupBy("customer_id").agg(
    F.collect_list("product_id").alias("all_products")
)

# EFFICIENT ALTERNATIVES:
# Instead of: first_value() over unbounded window
# Use: groupBy + agg with first()

# Instead of: sum() over unbounded preceding  
# Use: groupBy + sum(), then join back
```

**Step 8: Memory and Partition Tuning for Windows**

```python
# Window operations are memory-intensive - tune accordingly

# Increase shuffle partitions for large window operations
spark.conf.set("spark.sql.shuffle.partitions", "1000")

# Increase memory fraction for execution (windows use execution memory)
spark.conf.set("spark.memory.fraction", "0.8")
spark.conf.set("spark.memory.storageFraction", "0.3")  # Less storage, more execution

# For very large partitions, increase off-heap memory
spark.conf.set("spark.memory.offHeap.enabled", "true")
spark.conf.set("spark.memory.offHeap.size", "4g")

# Monitor spill metrics
# In Spark UI: Stages → Look for "Spill (Memory)" and "Spill (Disk)"
# If spilling, increase executor memory or reduce partition size
```

**Step 9: Replaced Windows with Alternatives When Possible**

```python
# ALTERNATIVE 1: Running total → cumsum via groupBy
# Instead of window-based running total:
window = Window.partitionBy("cust").orderBy("date").rowsBetween(Window.unboundedPreceding, 0)
df.withColumn("running_total", F.sum("amount").over(window))

# Use self-join approach for very large data:
df_with_running = df.alias("a").join(
    df.alias("b"),
    (F.col("a.cust") == F.col("b.cust")) & (F.col("a.date") >= F.col("b.date"))
).groupBy("a.cust", "a.date", "a.amount") \
 .agg(F.sum("b.amount").alias("running_total"))

# ALTERNATIVE 2: Rank → Use sortWithinPartitions + monotonically_increasing_id
df.repartition("customer_id") \
  .sortWithinPartitions("customer_id", "date") \
  .withColumn("approx_rank", F.monotonically_increasing_id())

# ALTERNATIVE 3: Lag/Lead for simple cases → Use self-join
df_current = df.alias("curr")
df_previous = df.alias("prev")

df_with_lag = df_current.join(
    df_previous,
    (F.col("curr.customer_id") == F.col("prev.customer_id")) & 
    (F.col("curr.row_num") == F.col("prev.row_num") + 1),
    "left"
).select(
    "curr.*",
    F.col("prev.amount").alias("prev_amount")
)

# ALTERNATIVE 4: First/Last value → groupBy with agg
df.groupBy("customer_id").agg(
    F.first("amount").alias("first_amount"),
    F.last("amount").alias("last_amount"),
    F.min("date").alias("first_date"),
    F.max("date").alias("last_date")
)
```

**Step 10: Monitoring and Debugging Window Performance**

```python
# Check the physical plan for window operations
df_with_window = df.withColumn("rank", F.row_number().over(window))
df_with_window.explain(True)

# Look for:
# - Exchange (shuffle) - how much data shuffled
# - Sort - sorting overhead
# - Window - window computation

# Example output interpretation:
"""
== Physical Plan ==
*(3) Project [customer_id, date, amount, rank]
+- Window [row_number() AS rank], [customer_id], [date ASC]
   +- *(2) Sort [customer_id ASC, date ASC], false, 0
      +- Exchange hashpartitioning(customer_id, 200)  ← SHUFFLE HERE!
         +- *(1) Scan parquet
         
Key metrics to check in Spark UI:
1. Shuffle Read/Write size (should match expected data size)
2. Task duration distribution (skew = some tasks much longer)
3. Spill metrics (should be zero ideally)
4. Peak execution memory (watch for OOM risk)
"""

# Debugging helper function
def analyze_window_query(df, window_cols, order_cols):
    """Analyze potential window performance issues"""
    
    print("=== Window Performance Analysis ===\n")
    
    # Check partition key cardinality
    for col in window_cols:
        distinct_count = df.select(col).distinct().count()
        total_rows = df.count()
        avg_per_partition = total_rows / distinct_count
        
        print(f"Partition column: {col}")
        print(f"  Distinct values: {distinct_count:,}")
        print(f"  Avg rows per partition: {avg_per_partition:,.0f}")
        
        if distinct_count < 100:
            print(f"  ⚠️ WARNING: Low cardinality - risk of large partitions!")
        elif avg_per_partition < 10:
            print(f"  ⚠️ WARNING: High cardinality - too many small partitions!")
        else:
            print(f"  ✅ Cardinality looks balanced")
        print()
    
    # Check for skew in partition sizes
    partition_sizes = df.groupBy(*window_cols).count()
    stats = partition_sizes.select(
        F.min("count").alias("min"),
        F.max("count").alias("max"),
        F.avg("count").alias("avg"),
        F.stddev("count").alias("stddev")
    ).collect()[0]
    
    skew_ratio = stats["max"] / stats["avg"] if stats["avg"] > 0 else 0
    print(f"Partition Size Distribution:")
    print(f"  Min: {stats['min']:,}, Max: {stats['max']:,}, Avg: {stats['avg']:,.0f}")
    print(f"  Skew ratio (max/avg): {skew_ratio:.1f}x")
    
    if skew_ratio > 10:
        print(f"  ⚠️ WARNING: Significant skew detected! Consider salting.")
    else:
        print(f"  ✅ Partition sizes are reasonably balanced")

# Usage
analyze_window_query(df, window_cols=["customer_id"], order_cols=["date"])
```

#### Result:

| Metric | Before Optimization | After Optimization | Improvement |
|--------|--------------------|--------------------|-------------|
| Query Time | 45 minutes | 4 minutes | 11x faster |
| OOM Errors | 5-10 per day | 0 | 100% eliminated |
| Shuffle Data | 800GB | 200GB | 75% reduction |
| Spill to Disk | 500GB | 0 | 100% eliminated |
| Max Partition Size | 50M rows | 500K rows | 100x smaller |
| Memory per Executor | 32GB (exhausted) | 16GB (sufficient) | 50% less |

### Visual Summary: Window Function Optimization

```
                WINDOW FUNCTION PERFORMANCE FACTORS
                
┌─────────────────────────────────────────────────────────────────┐
│                    DATA FLOW                                     │
│                                                                  │
│   Source   ──►  SHUFFLE   ──►  SORT   ──►  WINDOW  ──►  Output  │
│   Data         (Network)      (CPU)       (Memory)               │
│                                                                  │
│   ┌──────────────────────────────────────────────────────────┐  │
│   │        OPTIMIZATION TARGETS                               │  │
│   │                                                           │  │
│   │  ① Reduce Shuffle:                                       │  │
│   │     • Pre-partition data by window key                   │  │
│   │     • Consolidate windows with same partition            │  │
│   │     • Use higher cardinality partition keys              │  │
│   │                                                           │  │
│   │  ② Minimize Sort:                                        │  │
│   │     • Pre-sort data if doing repeated queries            │  │
│   │     • Use bucketing for frequently joined/windowed cols  │  │
│   │                                                           │  │
│   │  ③ Control Memory:                                       │  │
│   │     • Bounded frames over unbounded                      │  │
│   │     • Avoid collect_list/collect_set in windows          │  │
│   │     • Balance partition sizes (avoid skew)               │  │
│   └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘


                PARTITION KEY SELECTION GUIDE
                
Cardinality        Rows/Partition      Risk              Action
──────────────────────────────────────────────────────────────────
Too Low            Millions            OOM               Add more keys
(3 values)         per partition                         or salt
                                                         
Sweet Spot         1K - 100K           Balanced          ✅ Ideal
(1M values)        per partition       load              
                                                         
Too High           < 10 rows           Task              Use groupBy
(unique)           per partition       overhead          instead


                FRAME TYPE MEMORY IMPACT
                
Frame Definition                          Memory Usage    Use Case
──────────────────────────────────────────────────────────────────
rowsBetween(-N, 0)                        O(N)            Moving avg
rowsBetween(-N, N)                        O(2N)           Centered avg
rowsBetween(unboundedPreceding, 0)        O(partition)    Running total ⚠️
rowsBetween(0, unboundedFollowing)        O(partition)    Reverse cumsum ⚠️
rangeBetween(unboundedPreceding, 0)       O(partition)    Range running ⚠️


                WINDOW FUNCTION CHEAT SHEET
                
┌────────────────────────┬─────────────────────────────────────────┐
│ Function               │ Optimization Notes                      │
├────────────────────────┼─────────────────────────────────────────┤
│ row_number()           │ Fast - O(1) per row                     │
│ rank(), dense_rank()   │ Fast - O(1) per row                     │
│ lag(), lead()          │ Fast - O(1) per row, fixed lookback     │
│ first_value()          │ ⚠️ Unbounded by default - use bounded   │
│ last_value()           │ ⚠️ Unbounded by default - use bounded   │
│ sum(), avg(), count()  │ ⚠️ Check frame bounds                   │
│ collect_list()         │ ❌ Avoid in windows - use groupBy       │
│ ntile()                │ Moderate - requires full partition scan │
│ percent_rank()         │ Moderate - requires count of partition  │
└────────────────────────┴─────────────────────────────────────────┘
```

### Key Configuration Reference:

| Config | Default | Recommendation | Why |
|--------|---------|----------------|-----|
| `spark.sql.shuffle.partitions` | 200 | 2-4x cores or data_size_GB × 4 | Right-size window partitions |
| `spark.memory.fraction` | 0.6 | 0.8 for heavy windows | Windows need execution memory |
| `spark.memory.storageFraction` | 0.5 | 0.3 for heavy windows | Less cache, more execution |
| `spark.sql.adaptive.enabled` | true | true | Helps with skew |
| `spark.sql.windowExec.buffer.spill.threshold` | 4096 | Increase for large frames | Controls spill behavior |

### Interview Answer:

> "Window functions in Spark have significant performance impact because they require a full shuffle to partition data, followed by sorting within each partition, and then buffering rows for the window frame. The three main optimization strategies I use are: (1) **Partition key selection** - choose keys with moderate cardinality (1K-100K rows per partition) to avoid both OOM from giant partitions and overhead from tiny ones; (2) **Bounded frames** - use `rowsBetween(-N, 0)` instead of `unboundedPreceding` whenever possible, reducing memory from O(partition_size) to O(N); (3) **Window consolidation** - combine multiple window functions with the same partition key into a single query to avoid multiple shuffles. For pre-partitioned data, I store it partitioned by the window key so subsequent window operations skip the shuffle entirely. I also consider alternatives like groupBy aggregations for first/last values, or self-joins for lag/lead when partitions are extremely large. These optimizations reduced our 45-minute window queries to 4 minutes and eliminated all OOM errors."

---

## 16. Implementing CDC (Change Data Capture) Patterns in PySpark (STAR Format)

### Question: How do you implement CDC (Change Data Capture) patterns in PySpark?

### STAR Format Answer:

#### Situation:
"Our data warehouse had 50+ dimension and fact tables totaling 10TB. The traditional full-load approach took 8 hours nightly, creating a 12-hour data latency. Business needed near-real-time analytics with 15-minute freshness. Additionally, we needed to maintain historical audit trails for compliance, track all changes (inserts, updates, deletes), and support point-in-time queries for regulatory reporting."

#### Task:
"Design and implement a CDC pipeline that captures incremental changes from source systems, processes them efficiently in PySpark, maintains complete change history, and reduces data latency from 12 hours to under 15 minutes while handling 100M+ daily change events."

#### Action:

**Step 1: Understood CDC Patterns and Use Cases**

```
CDC PATTERNS OVERVIEW:

┌─────────────────────────────────────────────────────────────────────────────┐
│  SOURCE SYSTEMS                     CDC METHODS                             │
│                                                                              │
│  ┌──────────────┐                  ┌─────────────────────────────────────┐  │
│  │   Database   │ ──────────────►  │  1. Query-Based CDC                 │  │
│  │   (OLTP)     │                  │     - Timestamp columns             │  │
│  └──────────────┘                  │     - Version/sequence numbers      │  │
│                                    │                                      │  │
│  ┌──────────────┐                  │  2. Log-Based CDC                   │  │
│  │   Database   │ ──────────────►  │     - Database transaction logs     │  │
│  │   WAL/Binlog │                  │     - Debezium, AWS DMS, etc.       │  │
│  └──────────────┘                  │                                      │  │
│                                    │  3. Trigger-Based CDC               │  │
│  ┌──────────────┐                  │     - Database triggers             │  │
│  │   Files      │ ──────────────►  │     - Shadow tables                 │  │
│  │   (Landing)  │                  │                                      │  │
│  └──────────────┘                  │  4. File-Based CDC                  │  │
│                                    │     - New files = changes           │  │
│                                    │     - Diff detection                │  │
│                                    └─────────────────────────────────────┘  │
│                                                                              │
│  SINK PATTERNS                                                               │
│                                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐             │
│  │   SCD Type 1    │  │   SCD Type 2    │  │   SCD Type 3    │             │
│  │   (Overwrite)   │  │   (History)     │  │   (Previous)    │             │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Step 2: Implemented Query-Based CDC (Timestamp/Watermark)**

```python
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *
from datetime import datetime, timedelta

# PATTERN 1: TIMESTAMP-BASED CDC
# Best for: Sources with reliable updated_at columns

class TimestampBasedCDC:
    """
    Extract changes based on timestamp columns.
    Requires: updated_at or modified_date column in source.
    """
    
    def __init__(self, spark, watermark_table="cdc_watermarks"):
        self.spark = spark
        self.watermark_table = watermark_table
    
    def get_last_watermark(self, table_name):
        """Get the last processed timestamp for a table"""
        try:
            watermarks = self.spark.read.format("delta").load(f"/watermarks/{self.watermark_table}")
            last = watermarks.filter(F.col("table_name") == table_name) \
                            .select("last_watermark").collect()
            return last[0][0] if last else datetime(1970, 1, 1)
        except:
            return datetime(1970, 1, 1)
    
    def update_watermark(self, table_name, new_watermark):
        """Update the watermark after successful processing"""
        watermark_df = self.spark.createDataFrame(
            [(table_name, new_watermark, datetime.now())],
            ["table_name", "last_watermark", "updated_at"]
        )
        watermark_df.write.format("delta") \
            .mode("overwrite") \
            .option("replaceWhere", f"table_name = '{table_name}'") \
            .save(f"/watermarks/{self.watermark_table}")
    
    def extract_changes(self, source_df, table_name, timestamp_col="updated_at"):
        """Extract only records changed since last watermark"""
        
        last_watermark = self.get_last_watermark(table_name)
        
        # Extract changes since last watermark
        changes_df = source_df.filter(F.col(timestamp_col) > last_watermark)
        
        # Get new watermark (max timestamp in this batch)
        new_watermark = changes_df.agg(F.max(timestamp_col)).collect()[0][0]
        
        return changes_df, new_watermark
    
    def process_cdc(self, source_df, target_path, table_name, 
                    key_cols, timestamp_col="updated_at"):
        """Full CDC pipeline with watermark management"""
        
        # Extract changes
        changes_df, new_watermark = self.extract_changes(
            source_df, table_name, timestamp_col
        )
        
        if changes_df.count() == 0:
            print(f"No changes detected for {table_name}")
            return
        
        # Apply changes to target (see MERGE patterns below)
        self.apply_changes(changes_df, target_path, key_cols)
        
        # Update watermark only after successful processing
        self.update_watermark(table_name, new_watermark)
        
        print(f"Processed {changes_df.count()} changes for {table_name}")

# Usage Example
cdc = TimestampBasedCDC(spark)
source_df = spark.read.jdbc(url, "customers", properties)
cdc.process_cdc(
    source_df=source_df,
    target_path="/delta/customers",
    table_name="customers",
    key_cols=["customer_id"],
    timestamp_col="updated_at"
)
```

**Step 3: Implemented Log-Based CDC (Debezium/Kafka)**

```python
# PATTERN 2: LOG-BASED CDC WITH DEBEZIUM + KAFKA
# Best for: Real-time CDC, capturing deletes, minimal source impact

from pyspark.sql import functions as F
from pyspark.sql.types import *

class DebeziumCDC:
    """
    Process Debezium CDC events from Kafka.
    Handles INSERT, UPDATE, DELETE operations.
    """
    
    # Debezium operation types
    OP_CREATE = "c"  # Insert
    OP_UPDATE = "u"  # Update  
    OP_DELETE = "d"  # Delete
    OP_READ = "r"    # Snapshot read
    
    def __init__(self, spark):
        self.spark = spark
    
    def read_cdc_stream(self, kafka_servers, topic):
        """Read CDC events from Kafka as a stream"""
        
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "earliest") \
            .load()
    
    def parse_debezium_events(self, df, value_schema):
        """
        Parse Debezium JSON events.
        
        Debezium event structure:
        {
            "before": {...},  // Previous state (null for inserts)
            "after": {...},   // New state (null for deletes)
            "op": "c/u/d/r",  // Operation type
            "ts_ms": 123456,  // Timestamp
            "source": {...}   // Source metadata
        }
        """
        
        # Define schema for Debezium envelope
        debezium_schema = StructType([
            StructField("before", value_schema, True),
            StructField("after", value_schema, True),
            StructField("op", StringType(), True),
            StructField("ts_ms", LongType(), True),
            StructField("source", StructType([
                StructField("table", StringType(), True),
                StructField("db", StringType(), True)
            ]), True)
        ])
        
        # Parse the JSON value
        parsed_df = df.select(
            F.from_json(F.col("value").cast("string"), debezium_schema).alias("data"),
            F.col("timestamp").alias("kafka_timestamp")
        )
        
        # Flatten the structure
        return parsed_df.select(
            "data.op",
            "data.ts_ms",
            "data.before",
            "data.after",
            "data.source.table",
            "kafka_timestamp"
        )
    
    def apply_cdc_to_delta(self, cdc_df, target_path, key_cols):
        """
        Apply CDC events to Delta Lake table.
        Handles inserts, updates, and deletes.
        """
        from delta.tables import DeltaTable
        
        # Prepare the data based on operation type
        # For INSERT and UPDATE: use "after" state
        # For DELETE: use "before" state to identify record
        
        upsert_df = cdc_df.filter(
            F.col("op").isin(self.OP_CREATE, self.OP_UPDATE, self.OP_READ)
        ).select("after.*").withColumn("_is_deleted", F.lit(False))
        
        delete_df = cdc_df.filter(
            F.col("op") == self.OP_DELETE
        ).select("before.*").withColumn("_is_deleted", F.lit(True))
        
        # Combine with delete flag
        changes_df = upsert_df.unionByName(delete_df)
        
        # Build merge condition
        merge_condition = " AND ".join([
            f"target.{col} = source.{col}" for col in key_cols
        ])
        
        # Apply MERGE to Delta table
        deltaTable = DeltaTable.forPath(self.spark, target_path)
        
        deltaTable.alias("target").merge(
            changes_df.alias("source"),
            merge_condition
        ).whenMatchedDelete(
            condition="source._is_deleted = true"
        ).whenMatchedUpdateAll(
            condition="source._is_deleted = false"
        ).whenNotMatchedInsertAll(
            condition="source._is_deleted = false"
        ).execute()

# Usage - Streaming CDC Pipeline
debezium_cdc = DebeziumCDC(spark)

# Define your record schema
customer_schema = StructType([
    StructField("customer_id", IntegerType()),
    StructField("name", StringType()),
    StructField("email", StringType()),
    StructField("updated_at", TimestampType())
])

# Read from Kafka
cdc_stream = debezium_cdc.read_cdc_stream(
    kafka_servers="kafka:9092",
    topic="dbserver1.inventory.customers"
)

# Parse Debezium events
parsed_stream = debezium_cdc.parse_debezium_events(cdc_stream, customer_schema)

# Write stream with micro-batch processing
query = parsed_stream.writeStream \
    .foreachBatch(lambda df, epoch_id: 
        debezium_cdc.apply_cdc_to_delta(df, "/delta/customers", ["customer_id"])
    ) \
    .option("checkpointLocation", "/checkpoints/customers_cdc") \
    .trigger(processingTime="1 minute") \
    .start()
```

**Step 4: Implemented SCD Type 1 (Overwrite)**

```python
# SCD TYPE 1: OVERWRITE CURRENT VALUES
# No history maintained - just latest state

from delta.tables import DeltaTable
from pyspark.sql import functions as F

class SCDType1:
    """
    SCD Type 1: Overwrite changes, no history.
    Use case: Dimensions where history doesn't matter.
    """
    
    def __init__(self, spark):
        self.spark = spark
    
    def apply_changes(self, source_df, target_path, key_cols):
        """
        Apply changes using MERGE - update existing, insert new.
        """
        
        # Check if target exists
        if DeltaTable.isDeltaTable(self.spark, target_path):
            deltaTable = DeltaTable.forPath(self.spark, target_path)
            
            # Build merge condition
            merge_condition = " AND ".join([
                f"target.{col} = source.{col}" for col in key_cols
            ])
            
            # MERGE: Update if exists, Insert if new
            deltaTable.alias("target").merge(
                source_df.alias("source"),
                merge_condition
            ).whenMatchedUpdateAll() \
             .whenNotMatchedInsertAll() \
             .execute()
        else:
            # First load - just write
            source_df.write.format("delta").save(target_path)
    
    def apply_changes_with_delete(self, source_df, target_path, key_cols, 
                                   delete_flag_col="_is_deleted"):
        """
        Apply changes including soft or hard deletes.
        """
        deltaTable = DeltaTable.forPath(self.spark, target_path)
        
        merge_condition = " AND ".join([
            f"target.{col} = source.{col}" for col in key_cols
        ])
        
        # Option 1: Hard delete
        deltaTable.alias("target").merge(
            source_df.alias("source"),
            merge_condition
        ).whenMatchedDelete(
            condition=f"source.{delete_flag_col} = true"
        ).whenMatchedUpdateAll(
            condition=f"source.{delete_flag_col} = false"
        ).whenNotMatchedInsertAll(
            condition=f"source.{delete_flag_col} = false"
        ).execute()

# Usage
scd1 = SCDType1(spark)

# Incremental load
changes_df = spark.read.parquet("/landing/customers_changes")
scd1.apply_changes(
    source_df=changes_df,
    target_path="/delta/dim_customer",
    key_cols=["customer_id"]
)
```

**Step 5: Implemented SCD Type 2 (Full History)**

```python
# SCD TYPE 2: MAINTAIN FULL HISTORY WITH VERSIONING
# Tracks all changes with effective dates

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql import Window

class SCDType2:
    """
    SCD Type 2: Full history with versioning.
    Use case: Audit trails, point-in-time analysis, compliance.
    """
    
    def __init__(self, spark):
        self.spark = spark
    
    def apply_changes(self, source_df, target_path, key_cols, 
                      tracked_cols=None, current_date=None):
        """
        Apply SCD Type 2 changes:
        1. Expire old records (set end_date, is_current=false)
        2. Insert new versions with start_date, is_current=true
        """
        
        if current_date is None:
            current_date = F.current_timestamp()
        
        # Add SCD2 columns to source
        source_with_scd = source_df \
            .withColumn("effective_start_date", current_date) \
            .withColumn("effective_end_date", F.lit(None).cast("timestamp")) \
            .withColumn("is_current", F.lit(True)) \
            .withColumn("record_version", F.lit(1))
        
        # Check if target exists
        if not DeltaTable.isDeltaTable(self.spark, target_path):
            # First load
            source_with_scd.write.format("delta").save(target_path)
            return
        
        deltaTable = DeltaTable.forPath(self.spark, target_path)
        target_df = self.spark.read.format("delta").load(target_path)
        
        # Determine which columns to track for changes
        if tracked_cols is None:
            tracked_cols = [c for c in source_df.columns if c not in key_cols]
        
        # Build key match condition
        key_condition = " AND ".join([
            f"target.{col} = source.{col}" for col in key_cols
        ])
        
        # Build change detection condition
        change_condition = " OR ".join([
            f"target.{col} != source.{col}" for col in tracked_cols
        ])
        
        # Step 1: Find records that have changed
        # Join current target records with source changes
        current_records = target_df.filter(F.col("is_current") == True)
        
        # Identify changed records (key exists but values differ)
        changed_records = source_df.alias("src").join(
            current_records.alias("tgt"),
            [source_df[col] == current_records[col] for col in key_cols],
            "inner"
        ).filter(change_condition) \
         .select(*[F.col(f"src.{c}") for c in source_df.columns])
        
        # Identify new records (key doesn't exist in target)
        new_records = source_df.alias("src").join(
            current_records.alias("tgt"),
            [source_df[col] == current_records[col] for col in key_cols],
            "left_anti"
        )
        
        # Step 2: Expire changed records in target
        expire_condition = " AND ".join([
            f"target.{col} = expire.{col}" for col in key_cols
        ])
        
        deltaTable.alias("target").merge(
            changed_records.alias("expire"),
            f"{expire_condition} AND target.is_current = true"
        ).whenMatchedUpdate(set={
            "effective_end_date": current_date,
            "is_current": F.lit(False)
        }).execute()
        
        # Step 3: Insert new versions of changed records
        # Get max version for each key
        max_versions = target_df.groupBy(*key_cols) \
            .agg(F.max("record_version").alias("max_version"))
        
        changed_with_version = changed_records.join(
            max_versions,
            key_cols,
            "left"
        ).withColumn("record_version", 
            F.coalesce(F.col("max_version"), F.lit(0)) + 1
        ).drop("max_version") \
         .withColumn("effective_start_date", current_date) \
         .withColumn("effective_end_date", F.lit(None).cast("timestamp")) \
         .withColumn("is_current", F.lit(True))
        
        # Insert changed records as new versions
        changed_with_version.write.format("delta").mode("append").save(target_path)
        
        # Step 4: Insert completely new records
        new_with_scd = new_records \
            .withColumn("effective_start_date", current_date) \
            .withColumn("effective_end_date", F.lit(None).cast("timestamp")) \
            .withColumn("is_current", F.lit(True)) \
            .withColumn("record_version", F.lit(1))
        
        new_with_scd.write.format("delta").mode("append").save(target_path)
        
        print(f"SCD2 Applied: {changed_records.count()} updates, {new_records.count()} inserts")
    
    def get_as_of(self, target_path, as_of_date, key_cols=None):
        """
        Get the state of records as of a specific date.
        Point-in-time query for compliance/reporting.
        """
        df = self.spark.read.format("delta").load(target_path)
        
        return df.filter(
            (F.col("effective_start_date") <= as_of_date) &
            ((F.col("effective_end_date") > as_of_date) | 
             (F.col("effective_end_date").isNull()))
        )

# Usage
scd2 = SCDType2(spark)

# Apply changes
changes_df = spark.read.parquet("/landing/customers_changes")
scd2.apply_changes(
    source_df=changes_df,
    target_path="/delta/dim_customer_history",
    key_cols=["customer_id"],
    tracked_cols=["name", "email", "address", "tier"]
)

# Point-in-time query
state_last_month = scd2.get_as_of(
    "/delta/dim_customer_history",
    as_of_date="2025-11-01"
)
```

**Step 6: Implemented Delta Lake Native CDC**

```python
# DELTA LAKE NATIVE CDC FEATURES
# Using CDF (Change Data Feed) to capture changes automatically

from delta.tables import DeltaTable
from pyspark.sql import functions as F

class DeltaCDC:
    """
    Leverage Delta Lake's native Change Data Feed (CDF).
    Automatically tracks INSERT, UPDATE, DELETE operations.
    """
    
    def __init__(self, spark):
        self.spark = spark
    
    def enable_cdf(self, table_path):
        """Enable Change Data Feed on a Delta table"""
        self.spark.sql(f"""
            ALTER TABLE delta.`{table_path}` 
            SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
        """)
    
    def create_cdf_table(self, df, table_path):
        """Create a Delta table with CDF enabled from the start"""
        df.write.format("delta") \
            .option("delta.enableChangeDataFeed", "true") \
            .save(table_path)
    
    def read_changes(self, table_path, start_version=None, 
                     start_timestamp=None, end_version=None):
        """
        Read changes from Delta table's CDF.
        
        Returns DataFrame with columns:
        - All original columns
        - _change_type: insert, update_preimage, update_postimage, delete
        - _commit_version: Delta version number
        - _commit_timestamp: When the change was committed
        """
        
        reader = self.spark.read.format("delta") \
            .option("readChangeData", "true")
        
        # Specify range
        if start_version is not None:
            reader = reader.option("startingVersion", start_version)
        if start_timestamp is not None:
            reader = reader.option("startingTimestamp", start_timestamp)
        if end_version is not None:
            reader = reader.option("endingVersion", end_version)
        
        return reader.load(table_path)
    
    def process_cdf_to_target(self, source_path, target_path, 
                               key_cols, start_version):
        """
        Process CDF changes from source to target Delta table.
        """
        
        # Read changes from source
        changes_df = self.read_changes(source_path, start_version=start_version)
        
        # Separate by change type
        inserts = changes_df.filter(F.col("_change_type") == "insert") \
            .drop("_change_type", "_commit_version", "_commit_timestamp")
        
        updates = changes_df.filter(F.col("_change_type") == "update_postimage") \
            .drop("_change_type", "_commit_version", "_commit_timestamp")
        
        deletes = changes_df.filter(F.col("_change_type") == "delete") \
            .select(*key_cols)
        
        # Apply to target
        deltaTable = DeltaTable.forPath(self.spark, target_path)
        
        # Delete first
        if deletes.count() > 0:
            delete_condition = " AND ".join([
                f"target.{col} = deletes.{col}" for col in key_cols
            ])
            deltaTable.alias("target").merge(
                deletes.alias("deletes"),
                delete_condition
            ).whenMatchedDelete().execute()
        
        # Then upsert (inserts + updates combined)
        upserts = inserts.unionByName(updates)
        if upserts.count() > 0:
            upsert_condition = " AND ".join([
                f"target.{col} = source.{col}" for col in key_cols
            ])
            deltaTable.alias("target").merge(
                upserts.alias("source"),
                upsert_condition
            ).whenMatchedUpdateAll() \
             .whenNotMatchedInsertAll() \
             .execute()
        
        print(f"Applied: {inserts.count()} inserts, {updates.count()} updates, {deletes.count()} deletes")
    
    def streaming_cdf(self, source_path, target_path, key_cols):
        """
        Stream CDF changes continuously.
        """
        cdf_stream = self.spark.readStream.format("delta") \
            .option("readChangeData", "true") \
            .option("startingVersion", "latest") \
            .load(source_path)
        
        def process_batch(batch_df, batch_id):
            if batch_df.count() > 0:
                # Process each batch
                self.process_batch_cdf(batch_df, target_path, key_cols)
        
        return cdf_stream.writeStream \
            .foreachBatch(process_batch) \
            .option("checkpointLocation", f"{target_path}/_cdf_checkpoint") \
            .trigger(processingTime="1 minute") \
            .start()

# Usage
delta_cdc = DeltaCDC(spark)

# Enable CDF on existing table
delta_cdc.enable_cdf("/delta/source_table")

# Make some changes to source
source_table = DeltaTable.forPath(spark, "/delta/source_table")
source_table.update(
    condition="customer_id = 100",
    set={"email": "'new@email.com'"}
)

# Read changes since version 5
changes = delta_cdc.read_changes("/delta/source_table", start_version=5)
changes.show()
# +----+-----------+-----+--------------+----------------+-------------------+
# | id | email     | ... | _change_type | _commit_version| _commit_timestamp |
# +----+-----------+-----+--------------+----------------+-------------------+
# |100 |old@em.com | ... |update_preimg |              6 | 2025-12-18 10:00  |
# |100 |new@em.com | ... |update_postimg|              6 | 2025-12-18 10:00  |
# +----+-----------+-----+--------------+----------------+-------------------+
```

**Step 7: Implemented File-Based CDC (Diff Detection)**

```python
# FILE-BASED CDC: DETECT CHANGES BETWEEN SNAPSHOTS
# Useful when source doesn't have timestamps or change logs

from pyspark.sql import functions as F

class FileBasedCDC:
    """
    Detect changes by comparing full snapshots.
    Use case: Legacy systems without CDC capability.
    """
    
    def __init__(self, spark):
        self.spark = spark
    
    def detect_changes(self, previous_df, current_df, key_cols, compare_cols=None):
        """
        Compare two snapshots and identify inserts, updates, deletes.
        
        Args:
            previous_df: Previous snapshot (yesterday's data)
            current_df: Current snapshot (today's data)
            key_cols: Primary key columns
            compare_cols: Columns to compare for change detection
        """
        
        if compare_cols is None:
            compare_cols = [c for c in current_df.columns if c not in key_cols]
        
        # Add hash for efficient comparison
        previous_with_hash = previous_df.withColumn(
            "_row_hash",
            F.md5(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) 
                                       for c in compare_cols]))
        )
        
        current_with_hash = current_df.withColumn(
            "_row_hash",
            F.md5(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) 
                                       for c in compare_cols]))
        )
        
        # INSERTS: In current but not in previous
        inserts = current_with_hash.alias("curr").join(
            previous_with_hash.alias("prev"),
            [current_with_hash[col] == previous_with_hash[col] for col in key_cols],
            "left_anti"
        ).withColumn("_change_type", F.lit("INSERT")) \
         .drop("_row_hash")
        
        # DELETES: In previous but not in current
        deletes = previous_with_hash.alias("prev").join(
            current_with_hash.alias("curr"),
            [previous_with_hash[col] == current_with_hash[col] for col in key_cols],
            "left_anti"
        ).withColumn("_change_type", F.lit("DELETE")) \
         .drop("_row_hash")
        
        # UPDATES: In both but hash differs
        updates = current_with_hash.alias("curr").join(
            previous_with_hash.alias("prev"),
            [current_with_hash[col] == previous_with_hash[col] for col in key_cols],
            "inner"
        ).filter(
            F.col("curr._row_hash") != F.col("prev._row_hash")
        ).select(
            *[F.col(f"curr.{c}") for c in current_df.columns]
        ).withColumn("_change_type", F.lit("UPDATE"))
        
        # UNCHANGED: In both with same hash (optional)
        unchanged = current_with_hash.alias("curr").join(
            previous_with_hash.alias("prev"),
            [current_with_hash[col] == previous_with_hash[col] for col in key_cols],
            "inner"
        ).filter(
            F.col("curr._row_hash") == F.col("prev._row_hash")
        ).select(
            *[F.col(f"curr.{c}") for c in current_df.columns]
        ).withColumn("_change_type", F.lit("UNCHANGED"))
        
        return {
            "inserts": inserts,
            "updates": updates,
            "deletes": deletes,
            "unchanged": unchanged,
            "all_changes": inserts.unionByName(updates).unionByName(deletes)
        }
    
    def create_cdc_stream(self, previous_path, current_path, 
                          key_cols, output_path):
        """
        Generate CDC events from file comparison.
        """
        previous_df = self.spark.read.parquet(previous_path)
        current_df = self.spark.read.parquet(current_path)
        
        changes = self.detect_changes(previous_df, current_df, key_cols)
        
        # Write CDC events
        changes["all_changes"] \
            .withColumn("_cdc_timestamp", F.current_timestamp()) \
            .write.format("delta") \
            .mode("append") \
            .partitionBy("_change_type") \
            .save(output_path)
        
        stats = {
            "inserts": changes["inserts"].count(),
            "updates": changes["updates"].count(),
            "deletes": changes["deletes"].count()
        }
        
        print(f"CDC Generated: {stats}")
        return stats

# Usage
file_cdc = FileBasedCDC(spark)

# Compare yesterday and today snapshots
changes = file_cdc.detect_changes(
    previous_df=spark.read.parquet("/snapshots/customers_20251217"),
    current_df=spark.read.parquet("/snapshots/customers_20251218"),
    key_cols=["customer_id"]
)

print(f"Inserts: {changes['inserts'].count()}")
print(f"Updates: {changes['updates'].count()}")
print(f"Deletes: {changes['deletes'].count()}")
```

**Step 8: Built Production CDC Pipeline**

```python
# COMPLETE CDC PIPELINE WITH ERROR HANDLING AND MONITORING

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("CDCPipeline")

class ProductionCDCPipeline:
    """
    Production-ready CDC pipeline with:
    - Error handling and retry
    - Exactly-once semantics
    - Monitoring and alerting
    - Dead letter queue for failures
    """
    
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
    
    def run_cdc_job(self, table_config):
        """
        Run CDC for a single table with full error handling.
        """
        table_name = table_config["name"]
        source_path = table_config["source"]
        target_path = table_config["target"]
        key_cols = table_config["keys"]
        cdc_type = table_config.get("cdc_type", "scd1")
        
        job_start = datetime.now()
        metrics = {"table": table_name, "start_time": job_start}
        
        try:
            # Step 1: Read source changes
            logger.info(f"Reading changes for {table_name}")
            source_df = self._read_source(table_config)
            metrics["source_count"] = source_df.count()
            
            if metrics["source_count"] == 0:
                logger.info(f"No changes for {table_name}")
                metrics["status"] = "NO_CHANGES"
                return metrics
            
            # Step 2: Data quality validation
            logger.info(f"Validating {metrics['source_count']} records")
            valid_df, invalid_df = self._validate_data(source_df, table_config)
            metrics["valid_count"] = valid_df.count()
            metrics["invalid_count"] = invalid_df.count()
            
            # Step 3: Route invalid records to dead letter queue
            if metrics["invalid_count"] > 0:
                self._write_dlq(invalid_df, table_name)
                logger.warning(f"Routed {metrics['invalid_count']} invalid records to DLQ")
            
            # Step 4: Apply changes based on CDC type
            if cdc_type == "scd1":
                self._apply_scd1(valid_df, target_path, key_cols)
            elif cdc_type == "scd2":
                self._apply_scd2(valid_df, target_path, key_cols, table_config.get("tracked_cols"))
            elif cdc_type == "append":
                self._apply_append(valid_df, target_path)
            
            # Step 5: Update watermark
            self._update_watermark(table_name, source_df)
            
            # Step 6: Record metrics
            metrics["status"] = "SUCCESS"
            metrics["end_time"] = datetime.now()
            metrics["duration_seconds"] = (metrics["end_time"] - job_start).seconds
            
            self._record_metrics(metrics)
            logger.info(f"CDC complete for {table_name}: {metrics}")
            
            return metrics
            
        except Exception as e:
            logger.error(f"CDC failed for {table_name}: {str(e)}")
            metrics["status"] = "FAILED"
            metrics["error"] = str(e)
            self._record_metrics(metrics)
            self._send_alert(table_name, str(e))
            raise
    
    def _validate_data(self, df, table_config):
        """Validate data quality before applying changes"""
        
        key_cols = table_config["keys"]
        
        # Check for nulls in key columns
        null_key_condition = " OR ".join([f"{col} IS NULL" for col in key_cols])
        
        valid_df = df.filter(f"NOT ({null_key_condition})")
        invalid_df = df.filter(null_key_condition) \
            .withColumn("_rejection_reason", F.lit("NULL_KEY"))
        
        # Check for duplicates
        window = Window.partitionBy(*key_cols).orderBy(F.desc("updated_at"))
        valid_df = valid_df.withColumn("_row_num", F.row_number().over(window)) \
            .filter("_row_num = 1") \
            .drop("_row_num")
        
        return valid_df, invalid_df
    
    def _apply_scd1(self, source_df, target_path, key_cols):
        """Apply SCD Type 1 merge"""
        
        if DeltaTable.isDeltaTable(self.spark, target_path):
            deltaTable = DeltaTable.forPath(self.spark, target_path)
            merge_condition = " AND ".join([
                f"target.{col} = source.{col}" for col in key_cols
            ])
            
            deltaTable.alias("target").merge(
                source_df.alias("source"),
                merge_condition
            ).whenMatchedUpdateAll() \
             .whenNotMatchedInsertAll() \
             .execute()
        else:
            source_df.write.format("delta").save(target_path)
    
    def _write_dlq(self, invalid_df, table_name):
        """Write rejected records to dead letter queue"""
        
        invalid_df \
            .withColumn("_dlq_timestamp", F.current_timestamp()) \
            .withColumn("_source_table", F.lit(table_name)) \
            .write.format("delta") \
            .mode("append") \
            .partitionBy("_source_table") \
            .save(self.config["dlq_path"])
    
    def _record_metrics(self, metrics):
        """Record job metrics for monitoring"""
        
        metrics_df = self.spark.createDataFrame([metrics])
        metrics_df.write.format("delta") \
            .mode("append") \
            .save(self.config["metrics_path"])
    
    def run_all_tables(self):
        """Run CDC for all configured tables"""
        
        results = []
        for table_config in self.config["tables"]:
            try:
                result = self.run_cdc_job(table_config)
                results.append(result)
            except Exception as e:
                logger.error(f"Table {table_config['name']} failed, continuing...")
                results.append({"table": table_config["name"], "status": "FAILED"})
        
        return results

# Configuration
cdc_config = {
    "dlq_path": "/delta/cdc_dlq",
    "metrics_path": "/delta/cdc_metrics",
    "watermark_path": "/delta/cdc_watermarks",
    "tables": [
        {
            "name": "customers",
            "source": "/landing/customers",
            "target": "/delta/dim_customer",
            "keys": ["customer_id"],
            "cdc_type": "scd2",
            "tracked_cols": ["name", "email", "tier"]
        },
        {
            "name": "orders",
            "source": "/landing/orders",
            "target": "/delta/fact_orders",
            "keys": ["order_id"],
            "cdc_type": "scd1"
        },
        {
            "name": "events",
            "source": "/landing/events",
            "target": "/delta/fact_events",
            "keys": ["event_id"],
            "cdc_type": "append"
        }
    ]
}

# Run pipeline
pipeline = ProductionCDCPipeline(spark, cdc_config)
results = pipeline.run_all_tables()
```

#### Result:

| Metric | Before (Full Load) | After (CDC) | Improvement |
|--------|-------------------|-------------|-------------|
| Data Latency | 12 hours | 15 minutes | 48x faster |
| Daily Processing | 10TB full load | 500GB incremental | 95% reduction |
| Processing Time | 8 hours | 30 minutes | 16x faster |
| Compute Costs | $500/day | $50/day | 90% savings |
| Change Tracking | None | Full audit trail | Compliance met |
| Recovery Time | Re-run 8hr job | Replay from version | Minutes |

### Visual Summary: CDC Patterns

```
                    CDC IMPLEMENTATION DECISION TREE
                    
                    ┌─────────────────────────┐
                    │ What CDC source do you  │
                    │ have available?         │
                    └───────────┬─────────────┘
                                │
        ┌───────────────────────┼───────────────────────┐
        │                       │                       │
        ▼                       ▼                       ▼
┌───────────────┐      ┌───────────────┐      ┌───────────────┐
│  Database has │      │ Database has  │      │  No reliable  │
│  WAL/Binlog   │      │ updated_at    │      │  tracking     │
│  access       │      │ column        │      │               │
└───────┬───────┘      └───────┬───────┘      └───────┬───────┘
        │                      │                      │
        ▼                      ▼                      ▼
┌───────────────┐      ┌───────────────┐      ┌───────────────┐
│  LOG-BASED    │      │ QUERY-BASED   │      │  FILE-BASED   │
│  (Debezium)   │      │ (Watermark)   │      │  (Diff)       │
│               │      │               │      │               │
│ • Real-time   │      │ • Simple      │      │ • Universal   │
│ • Captures    │      │ • Misses      │      │ • Expensive   │
│   deletes     │      │   deletes     │      │ • Full scan   │
│ • Kafka       │      │ • Polling     │      │ • Daily batch │
└───────────────┘      └───────────────┘      └───────────────┘


                    SCD TYPE SELECTION
                    
┌─────────────────┬───────────────────────────────────────────┐
│   SCD Type 1    │   • No history needed                    │
│   (Overwrite)   │   • Simple MERGE                          │
│                 │   • Fast and simple                       │
├─────────────────┼───────────────────────────────────────────┤
│   SCD Type 2    │   • Full history required                 │
│   (History)     │   • Compliance/audit                      │
│                 │   • Point-in-time queries                 │
│                 │   • effective_start/end + is_current      │
├─────────────────┼───────────────────────────────────────────┤
│   SCD Type 3    │   • Previous value only                   │
│   (Previous)    │   • prev_column pattern                   │
│                 │   • Limited history                       │
└─────────────────┴───────────────────────────────────────────┘


                    DELTA LAKE CDC FLOW
                    
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   SOURCE     │     │  LANDING     │     │   DELTA      │
│   SYSTEM     │────▶│   ZONE       │────▶│   TABLE      │
│   (OLTP)     │     │   (Raw)      │     │   (CDF On)   │
└──────────────┘     └──────────────┘     └──────┬───────┘
                                                  │
                              ┌────────────────────┤
                              │  CDF generates:    │
                              │  • _change_type    │
                              │  • _commit_version │
                              │  • _commit_timestamp
                              └────────────────────┤
                                                   │
                              ┌────────────────────┴───────────────────┐
                              │                                        │
                              ▼                                        ▼
                     ┌──────────────┐                        ┌──────────────┐
                     │  DOWNSTREAM  │                        │  AUDIT       │
                     │  CONSUMERS   │                        │  LOG         │
                     │  (Analytics) │                        │  (Compliance)│
                     └──────────────┘                        └──────────────┘


                    CDC PIPELINE ARCHITECTURE
                    
    ┌─────────────────────────────────────────────────────────────────┐
    │                      PRODUCTION CDC PIPELINE                     │
    │                                                                  │
    │  ┌────────────┐   ┌────────────┐   ┌────────────┐   ┌─────────┐ │
    │  │   SOURCE   │──▶│  EXTRACT   │──▶│  VALIDATE  │──▶│  APPLY  │ │
    │  │   DATA     │   │  CHANGES   │   │   DATA     │   │ CHANGES │ │
    │  └────────────┘   └────────────┘   └─────┬──────┘   └────┬────┘ │
    │                                          │               │      │
    │                                          ▼               ▼      │
    │                                   ┌──────────┐    ┌──────────┐  │
    │                                   │   DLQ    │    │  TARGET  │  │
    │                                   │ (Invalid)│    │  TABLE   │  │
    │                                   └──────────┘    └──────────┘  │
    │                                                                  │
    │  ┌─────────────────────────────────────────────────────────────┐│
    │  │                     MONITORING                               ││
    │  │  • Watermarks  • Metrics  • Alerts  • Lineage               ││
    │  └─────────────────────────────────────────────────────────────┘│
    └─────────────────────────────────────────────────────────────────┘
```

### Key Patterns Reference:

| Pattern | Use Case | Pros | Cons |
|---------|----------|------|------|
| **Timestamp CDC** | Source has updated_at | Simple, minimal impact | Misses deletes |
| **Log-Based (Debezium)** | Real-time, full CDC | Captures deletes, low latency | Complex setup |
| **Delta CDF** | Delta-to-Delta pipelines | Native, automatic | Only Delta sources |
| **File Diff** | Legacy systems | Universal | Expensive, full scan |
| **SCD Type 1** | Latest value only | Simple, fast | No history |
| **SCD Type 2** | Full history needed | Complete audit | Storage/complexity |

### Interview Answer:

> "I implement CDC in PySpark using different patterns depending on the source system capabilities. For databases with transaction logs, I use log-based CDC with Debezium streaming to Kafka, which captures inserts, updates, and deletes in real-time. For simpler cases, I use timestamp-based CDC with watermark tracking - querying records where `updated_at > last_watermark`. For legacy systems without change tracking, I implement file-based CDC by comparing daily snapshots using hash-based diff detection. On the sink side, I use Delta Lake's MERGE for SCD Type 1 (upsert) or implement SCD Type 2 with versioning for full history. Delta Lake's Change Data Feed (CDF) is particularly powerful - it automatically tracks all changes, enabling downstream consumers to read incremental changes using `readChangeData=true`. For production, I build pipelines with watermark persistence for exactly-once semantics, data validation with dead-letter queues for rejected records, and comprehensive monitoring. This approach reduced our data latency from 12 hours to 15 minutes while cutting compute costs by 90%."

---

## 17. Watermarking in Structured Streaming (STAR Format)

### Question: How does watermarking work in structured streaming?

### STAR Format Answer:

#### Situation:
"We had a real-time IoT analytics platform processing 10M events/minute from 500K devices worldwide. Events arrived with network delays up to 30 minutes, and we needed accurate time-windowed aggregations (per-minute metrics, hourly rollups). Without watermarking, state grew unbounded (consuming 500GB+ memory), late data was either lost or caused incorrect aggregations, and the streaming job crashed every few hours due to OOM errors."

#### Task:
"Implement watermarking to handle late-arriving data correctly, bound state growth to prevent OOM, ensure aggregation accuracy with configurable late data tolerance, and maintain exactly-once semantics for downstream consumers."

#### Action:

**Step 1: Understood the Late Data Problem**

```
THE LATE DATA CHALLENGE IN STREAMING:
                                                                    
    Event Time vs Processing Time:
    
    Device generates event at 10:00:05 (Event Time)
           │
           │ Network delay, buffering, retries...
           │
           ▼
    Spark receives event at 10:15:30 (Processing Time)
    
    
    Without Watermarking:
    ┌────────────────────────────────────────────────────────────────┐
    │                                                                 │
    │  Window [10:00 - 10:01] closed at 10:01                        │
    │                                                                 │
    │  Late event arrives at 10:15 with event_time=10:00:05          │
    │                                                                 │
    │  OPTIONS:                                                       │
    │  ❌ Drop it? → Lose data, inaccurate results                   │
    │  ❌ Keep window open forever? → Unbounded state, OOM           │
    │  ❌ Reprocess? → Complex, expensive                            │
    │                                                                 │
    │  ✅ WATERMARK: Accept late data within threshold, then drop    │
    └────────────────────────────────────────────────────────────────┘
```

**Step 2: Understood Watermark Mechanics**

```
HOW WATERMARKING WORKS:
                                                                    
    Watermark = MAX(event_time seen so far) - threshold
    
    Example: threshold = 10 minutes
    
    Time    Event_Time      Max_Seen    Watermark       State Kept For
    ─────────────────────────────────────────────────────────────────────
    10:00   10:00:00        10:00       09:50           Events ≥ 09:50
    10:05   10:04:30        10:04:30    09:54:30        Events ≥ 09:54:30
    10:10   10:08:15        10:08:15    09:58:15        Events ≥ 09:58:15
    10:15   10:05:00 (late) 10:08:15    09:58:15        ✅ Accepted (≥09:58)
    10:20   10:18:00        10:18:00    10:08:00        Events ≥ 10:08:00
    10:25   10:02:00 (late) 10:18:00    10:08:00        ❌ Dropped (<10:08)
    
    
    VISUAL TIMELINE:
    
    Processing Time:  10:00   10:05   10:10   10:15   10:20   10:25
                        │       │       │       │       │       │
                        ▼       ▼       ▼       ▼       ▼       ▼
    Watermark:       09:50 → 09:54 → 09:58 → 09:58 → 10:08 → 10:08
                        │       │       │       │       │       │
                        │       │       │       │       │       │
    State Boundary:  ════╪═══════╪═══════╪═══════╪═══════╪═══════╪════
                     ▓▓▓▓│▓▓▓▓▓▓▓│▓▓▓▓▓▓▓│▓▓▓▓▓▓▓│       │       │
                     KEPT│ KEPT  │ KEPT  │ KEPT  │DROPPED│DROPPED│
                         │       │       │       │       │       │
    
    State for windows < watermark is GARBAGE COLLECTED
```

**Step 3: Implemented Basic Watermarking**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Create SparkSession for streaming
spark = SparkSession.builder \
    .appName("WatermarkDemo") \
    .getOrCreate()

# Define schema for IoT events
event_schema = StructType([
    StructField("device_id", StringType()),
    StructField("event_time", TimestampType()),  # When event occurred
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType())
])

# Read streaming data from Kafka
events_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "iot_events") \
    .load() \
    .select(F.from_json(F.col("value").cast("string"), event_schema).alias("data")) \
    .select("data.*")

# APPLY WATERMARK
# "Accept events up to 10 minutes late, drop anything older"
watermarked_df = events_df \
    .withWatermark("event_time", "10 minutes")

# Now perform windowed aggregation
# State for windows older than watermark will be cleaned up
windowed_agg = watermarked_df \
    .groupBy(
        F.window("event_time", "1 minute"),  # 1-minute tumbling window
        "device_id"
    ) \
    .agg(
        F.avg("temperature").alias("avg_temp"),
        F.avg("humidity").alias("avg_humidity"),
        F.count("*").alias("event_count")
    )

# Write results
query = windowed_agg.writeStream \
    .outputMode("update")  # Or "append" for final results only \
    .format("delta") \
    .option("checkpointLocation", "/checkpoints/iot_agg") \
    .start("/delta/iot_metrics")
```

**Step 4: Explored Watermark with Different Window Types**

```python
from pyspark.sql import functions as F
from pyspark.sql.types import *

# TUMBLING WINDOWS (Non-overlapping, fixed size)
# Window: [10:00-10:05), [10:05-10:10), [10:10-10:15)...

tumbling_agg = watermarked_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        F.window("event_time", "5 minutes"),  # 5-minute windows
        "device_id"
    ) \
    .agg(F.count("*").alias("count"))

# When does each window close?
# Window [10:00-10:05) closes when watermark passes 10:05
# That happens when max(event_time) > 10:05 + 10 min = 10:15


# SLIDING WINDOWS (Overlapping)
# Window every 1 minute, spanning 5 minutes

sliding_agg = watermarked_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        F.window("event_time", "5 minutes", "1 minute"),  # 5-min window, 1-min slide
        "device_id"
    ) \
    .agg(F.count("*").alias("count"))

# Windows at 10:05:
# [10:00-10:05), [10:01-10:06), [10:02-10:07), [10:03-10:08), [10:04-10:09)
# Each event falls into 5 windows!
# More state to maintain, but watermark still bounds it


# SESSION WINDOWS (Gap-based)
# Group events with gaps less than 5 minutes

session_agg = watermarked_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        F.session_window("event_time", "5 minutes"),  # 5-min gap threshold
        "device_id"
    ) \
    .agg(
        F.count("*").alias("event_count"),
        F.min("event_time").alias("session_start"),
        F.max("event_time").alias("session_end")
    )

# Session window: Variable size based on activity
# Closes when no events for 5 minutes + watermark delay
```

**Step 5: Understood Output Modes with Watermarks**

```python
# OUTPUT MODES AND THEIR BEHAVIOR WITH WATERMARKS

# 1. APPEND MODE - Emit only when window is finalized
# Best for: Downstream systems that can't handle updates
query_append = windowed_agg.writeStream \
    .outputMode("append") \
    .format("delta") \
    .option("checkpointLocation", "/checkpoints/append") \
    .start("/delta/append_output")

# When are results emitted?
# Only after watermark passes the window end time
# Result is FINAL - no updates possible
# Late data within watermark is included before emission

"""
Timeline (watermark = 10 min):

Event Time:  10:00   10:05   10:10   10:15   10:20
             │       │       │       │       │
Window       ├───────┤       │       │       │
[10:00-10:05)│ACTIVE │       │       │       │
             │       │       │       │       │
Watermark:   09:50   09:55   10:00   10:05   10:10
             │       │       │       │       │
Output:      │       │       │       │  ✅    │
             │       │       │       │ EMIT   │
             
Window emits at 10:15 when watermark (10:05) passes window end (10:05)
"""


# 2. UPDATE MODE - Emit updates as they happen
# Best for: Real-time dashboards, can handle upserts
query_update = windowed_agg.writeStream \
    .outputMode("update") \
    .format("console") \
    .start()

# Emits partial results as each batch processes
# Updates previous results when late data arrives
# More frequent output, but requires upsert-capable sink


# 3. COMPLETE MODE - Emit entire result table
# Best for: Small result sets, complete view needed
# WARNING: Cannot use with watermark efficiently!
# State is NOT cleaned up in complete mode
```

**Step 6: Handled Multiple Watermarks (Stream-Stream Join)**

```python
# STREAM-STREAM JOIN WITH WATERMARKS
# Both streams need watermarks for state cleanup

# Stream 1: Impressions (ads shown)
impressions = spark.readStream \
    .format("kafka") \
    .option("subscribe", "impressions") \
    .load() \
    .select(
        F.col("key").cast("string").alias("impression_id"),
        F.from_json(F.col("value").cast("string"), impression_schema).alias("data")
    ) \
    .select("impression_id", "data.*") \
    .withWatermark("impression_time", "2 hours")  # Watermark on impression time

# Stream 2: Clicks (user clicks on ads)
clicks = spark.readStream \
    .format("kafka") \
    .option("subscribe", "clicks") \
    .load() \
    .select(
        F.col("key").cast("string").alias("click_impression_id"),
        F.from_json(F.col("value").cast("string"), click_schema).alias("data")
    ) \
    .select("click_impression_id", "data.*") \
    .withWatermark("click_time", "3 hours")  # Watermark on click time

# Join with time constraint
# Click must happen within 1 hour of impression
joined = impressions.join(
    clicks,
    F.expr("""
        impression_id = click_impression_id AND
        click_time >= impression_time AND
        click_time <= impression_time + interval 1 hour
    """),
    "leftOuter"  # Keep impressions without clicks
)

# State cleanup:
# Impression state: kept for max(2 hours, 1 hour join window) = 2 hours
# Click state: kept for 3 hours
# After watermarks advance, old state is garbage collected

"""
STREAM-STREAM JOIN STATE MANAGEMENT:

Impressions Stream                      Clicks Stream
      │                                      │
      ▼                                      ▼
┌─────────────┐                       ┌─────────────┐
│ Watermark:  │                       │ Watermark:  │
│ 2 hours     │                       │ 3 hours     │
└──────┬──────┘                       └──────┬──────┘
       │                                     │
       └──────────────┬──────────────────────┘
                      │
                      ▼
              ┌───────────────┐
              │  JOIN STATE   │
              │               │
              │ Impression    │◄── Kept until:
              │ Buffer        │    watermark + join window
              │               │
              │ Click         │◄── Kept until:
              │ Buffer        │    click watermark passes
              └───────────────┘
"""
```

**Step 7: Tuned Watermark for Different Scenarios**

```python
# WATERMARK TUNING STRATEGIES

# SCENARIO 1: Low Latency, Tolerate Some Loss
# Use case: Real-time dashboards, approximate OK
watermarked_low_latency = events_df \
    .withWatermark("event_time", "30 seconds")  # Very short

# Pros: Low latency, minimal state
# Cons: Late data > 30 sec is dropped


# SCENARIO 2: High Accuracy, Tolerate Delay
# Use case: Financial reconciliation, billing
watermarked_high_accuracy = events_df \
    .withWatermark("event_time", "24 hours")  # Very long

# Pros: Captures almost all late data
# Cons: High state, results delayed by 24 hours


# SCENARIO 3: Balanced Approach
# Use case: Most production systems
watermarked_balanced = events_df \
    .withWatermark("event_time", "10 minutes")

# Typical delay patterns:
# - 95% of events arrive within 1 minute
# - 99% arrive within 5 minutes
# - 99.9% arrive within 10 minutes
# Set watermark slightly above your target percentile


# SCENARIO 4: Multiple Latency Tiers
# Process same data with different watermarks for different use cases

# Tier 1: Real-time (approximate)
realtime_agg = events_df \
    .withWatermark("event_time", "1 minute") \
    .groupBy(F.window("event_time", "1 minute")) \
    .agg(F.count("*"))

# Tier 2: Near-real-time (accurate)
nearrt_agg = events_df \
    .withWatermark("event_time", "30 minutes") \
    .groupBy(F.window("event_time", "1 minute")) \
    .agg(F.count("*"))

# Tier 3: Batch correction (complete)
# Run hourly batch job to reconcile any missed data
```

**Step 8: Monitored Watermark Progress**

```python
# MONITORING WATERMARK AND LATE DATA

# Method 1: StreamingQueryListener
class WatermarkMonitor(StreamingQueryListener):
    def onQueryProgress(self, event):
        progress = event.progress
        
        # Watermark value
        watermark = progress.eventTime.get("watermark", "N/A")
        
        # Input rate
        input_rate = progress.inputRowsPerSecond
        
        # Processing rate
        process_rate = progress.processedRowsPerSecond
        
        # State metrics (if stateful)
        state_rows = progress.stateOperators[0].numRowsTotal if progress.stateOperators else 0
        
        print(f"Watermark: {watermark}")
        print(f"Input Rate: {input_rate:.0f} rows/sec")
        print(f"State Rows: {state_rows}")
        
        # Alert if falling behind
        if input_rate > process_rate * 1.1:
            print("WARNING: Falling behind!")

# Register listener
spark.streams.addListener(WatermarkMonitor())


# Method 2: Query Progress Metrics (in each micro-batch)
query = windowed_agg.writeStream \
    .outputMode("update") \
    .format("console") \
    .start()

# Access progress
while query.isActive:
    progress = query.lastProgress
    if progress:
        print(f"Watermark: {progress['eventTime'].get('watermark', 'N/A')}")
        print(f"State Rows: {progress['stateOperators']}")
    time.sleep(10)


# Method 3: Spark UI
# Check Structured Streaming tab:
# - Input Rate
# - Processing Rate  
# - Input Rows
# - State Memory Used
# - Watermark Gap (current time - watermark)
```

**Step 9: Handled Late Data Beyond Watermark**

```python
# WHAT HAPPENS TO DATA THAT ARRIVES AFTER WATERMARK?

# By default: Silently dropped
# Solution: Capture dropped late data for later processing

from pyspark.sql import functions as F

# Option 1: Separate late data to side output
# (Requires custom logic)

def process_with_late_capture(batch_df, batch_id):
    """Process batch and capture late data separately"""
    
    # Get current watermark from query progress
    current_watermark = get_current_watermark()  # From query.lastProgress
    
    # Separate on-time vs late
    on_time_df = batch_df.filter(F.col("event_time") >= current_watermark)
    late_df = batch_df.filter(F.col("event_time") < current_watermark)
    
    # Process on-time data normally
    on_time_df.write.format("delta").mode("append").save("/delta/on_time")
    
    # Route late data to separate location for batch reprocessing
    if late_df.count() > 0:
        late_df.withColumn("_arrived_at", F.current_timestamp()) \
               .write.format("delta").mode("append").save("/delta/late_data")

# Using foreachBatch
query = events_df.writeStream \
    .foreachBatch(process_with_late_capture) \
    .option("checkpointLocation", "/checkpoints/late_capture") \
    .start()


# Option 2: Batch Reconciliation Job
# Run periodically to reprocess with complete data

def reconcile_late_data(date):
    """Reprocess a day's data to capture all late arrivals"""
    
    # Read all raw events for the day (from durable storage)
    all_events = spark.read.parquet(f"/raw/events/date={date}")
    
    # Recompute aggregations (no watermark in batch)
    accurate_agg = all_events \
        .groupBy(F.window("event_time", "1 minute")) \
        .agg(F.count("*").alias("count"))
    
    # Overwrite streaming results with accurate batch results
    accurate_agg.write \
        .format("delta") \
        .mode("overwrite") \
        .option("replaceWhere", f"window.start >= '{date}'") \
        .save("/delta/metrics")

# Run daily for T-1 reconciliation
reconcile_late_data("2025-12-17")
```

**Step 10: Common Watermark Pitfalls and Solutions**

```python
# PITFALL 1: Watermark on wrong column
# ❌ WRONG: Using processing time instead of event time
events_df.withColumn("proc_time", F.current_timestamp()) \
         .withWatermark("proc_time", "10 minutes")  # WRONG!

# ✅ RIGHT: Use the actual event timestamp
events_df.withWatermark("event_time", "10 minutes")  # RIGHT!


# PITFALL 2: Watermark after transformations that lose event_time
# ❌ WRONG: Watermark after dropping the column
events_df.select("device_id", "value") \  # Lost event_time!
         .withWatermark("event_time", "10 minutes")  # ERROR!

# ✅ RIGHT: Watermark first, then transform
events_df.withWatermark("event_time", "10 minutes") \
         .groupBy(F.window("event_time", "5 minutes")).count()


# PITFALL 3: Multiple watermarks on same stream
# ❌ Only the LAST watermark is used
events_df.withWatermark("event_time", "5 minutes") \
         .withWatermark("event_time", "10 minutes")  # This one wins!

# ✅ Use single watermark, choose appropriate delay


# PITFALL 4: Watermark with complete output mode
# Complete mode outputs entire result table
# State is NEVER cleaned up regardless of watermark!
query = agg_df.writeStream \
    .outputMode("complete") \  # Watermark won't help with state cleanup!
    .start()

# ✅ Use append or update mode for state cleanup


# PITFALL 5: Forgetting watermark in stream-stream joins
# Without watermark, join state grows forever
stream1.join(stream2, "key")  # No watermark = OOM eventually!

# ✅ Always add watermarks to both streams
stream1.withWatermark("time1", "1 hour") \
       .join(stream2.withWatermark("time2", "1 hour"), ...)


# PITFALL 6: Assuming exact watermark timing
# Watermark advances in discrete steps (per micro-batch)
# Not continuous!

# If batch processes events from 10:00 to 10:05:
# Watermark jumps from X to (10:05 - threshold)
# It doesn't move continuously

# ✅ Account for batch boundaries in latency calculations
```

#### Result:

| Metric | Before Watermark | After Watermark | Improvement |
|--------|-----------------|-----------------|-------------|
| State Size | 500GB+ (unbounded) | 5GB (bounded) | 99% reduction |
| OOM Crashes | Every 2-3 hours | 0 | 100% eliminated |
| Late Data Accuracy | 85% (5 min cutoff) | 99.9% (10 min threshold) | 15% improvement |
| Processing Latency | Variable (backpressure) | Stable 30 sec | Consistent |
| Recovery Time | 30 min (state rebuild) | 2 min (bounded state) | 15x faster |

### Visual Summary: Watermarking

```
                    WATERMARK MECHANICS
                    
    Processing Time →→→→→→→→→→→→→→→→→→→→→→→→→→→→→→→→→→→→→
         10:00      10:05      10:10      10:15      10:20
           │          │          │          │          │
           ▼          ▼          ▼          ▼          ▼
    ┌──────────────────────────────────────────────────────┐
    │  Max Event Time Seen:                                │
    │  10:00 ───► 10:04 ───► 10:09 ───► 10:14 ───► 10:19  │
    └──────────────────────────────────────────────────────┘
           │          │          │          │          │
           │ -10 min  │ -10 min  │ -10 min  │ -10 min  │
           ▼          ▼          ▼          ▼          ▼
    ┌──────────────────────────────────────────────────────┐
    │  Watermark:                                          │
    │  09:50 ───► 09:54 ───► 09:59 ───► 10:04 ───► 10:09  │
    └──────────────────────────────────────────────────────┘
           │          │          │          │          │
           ▼          ▼          ▼          ▼          ▼
    ┌──────────────────────────────────────────────────────┐
    │  State Kept For Events With event_time ≥ Watermark   │
    │                                                      │
    │  ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓                              │
    │  [09:50────────────09:59]  Windows still open        │
    │                                                      │
    │  ░░░░░░░░░░░  State garbage collected (< watermark)  │
    └──────────────────────────────────────────────────────┘


                    WINDOW LIFECYCLE WITH WATERMARK
                    
    Watermark = 10 minutes
    Window = [10:00 - 10:05)
    
    Processing Time:   10:02   10:05   10:08   10:12   10:15   10:18
                         │       │       │       │       │       │
    Window Status:    ACTIVE  ACTIVE  ACTIVE  ACTIVE  CLOSED ───────
                         │       │       │       │       │       │
    Events Accepted:    ✅      ✅      ✅      ✅       ❌      ❌
    (event_time 10:02)   │       │       │       │       │       │
                         │       │       │       │       │       │
    Watermark:        09:52 → 09:55 → 09:58 → 10:02 → 10:05 → 10:08
                         │       │       │       │       │       │
                         │       │       │       │    ┌──┴──┐    │
                         │       │       │       │    │EMIT │    │
                         │       │       │       │    │(append)│  │
                         │       │       │       │    └─────┘    │
    
    Window closes when watermark > window.end (10:05)


                    OUTPUT MODE COMPARISON
                    
    ┌─────────────────┬───────────────────────────────────────────┐
    │   APPEND        │  • Emit only FINAL results                │
    │                 │  • After watermark passes window end      │
    │                 │  • No updates, downstream can append-only │
    │                 │  • State IS cleaned up                    │
    ├─────────────────┼───────────────────────────────────────────┤
    │   UPDATE        │  • Emit PARTIAL results each batch        │
    │                 │  • Updates as late data arrives           │
    │                 │  • Sink must support upserts              │
    │                 │  • State IS cleaned up                    │
    ├─────────────────┼───────────────────────────────────────────┤
    │   COMPLETE      │  • Emit ENTIRE result table               │
    │                 │  • Every batch outputs everything         │
    │                 │  • State NOT cleaned up!                  │
    │                 │  • ⚠️ Watermark doesn't help state        │
    └─────────────────┴───────────────────────────────────────────┘


                    WATERMARK SELECTION GUIDE
                    
    Latency ◄─────────────────────────────────────────► Completeness
    
    ┌─────────┬──────────┬──────────┬──────────┬─────────┐
    │ 30 sec  │  1 min   │  10 min  │  1 hour  │ 24 hour │
    ├─────────┼──────────┼──────────┼──────────┼─────────┤
    │Dashboard│ Metrics  │ Standard │ Finance  │ Billing │
    │Real-time│ Monitoring│   ETL   │ Reports  │ Audit   │
    │         │          │          │          │         │
    │ ~95%    │  ~98%    │  ~99.9%  │  ~99.99% │ ~100%   │
    │Complete │ Complete │ Complete │ Complete │Complete │
    └─────────┴──────────┴──────────┴──────────┴─────────┘
    
    Choose based on: Late data patterns + Business requirements
```

### Key Configuration Reference:

| Config | Description | Recommendation |
|--------|-------------|----------------|
| Watermark Delay | `withWatermark("col", "X minutes")` | Set to P99 of late data arrival |
| Window Duration | `window("col", "Y minutes")` | Based on business requirements |
| Trigger Interval | `.trigger(processingTime="Z seconds")` | Balance latency vs throughput |
| Output Mode | `append` / `update` / `complete` | Use `append` for state cleanup |
| Checkpoint | Required for exactly-once | Always set for production |

### Interview Answer:

> "Watermarking in Structured Streaming solves the late data problem by defining how long to wait for delayed events before finalizing results. The watermark is calculated as `max(event_time) - threshold`, and any event with event_time less than the watermark is considered 'too late' and dropped. This bounds state growth by allowing Spark to garbage collect state for windows older than the watermark. For example, with a 10-minute watermark and 5-minute tumbling windows, a window from 10:00-10:05 stays open until the watermark passes 10:05, which happens when we see an event with event_time > 10:15. In append mode, results only emit after the window closes, ensuring finality. For stream-stream joins, both streams need watermarks, and Spark keeps state for the max of (watermark delay + join condition range). The key trade-off is latency vs completeness - shorter watermarks give faster results but drop more late data. I typically analyze the P99 of late arrival patterns and set the watermark slightly above that. This approach reduced our streaming state from 500GB (unbounded) to 5GB (bounded), eliminating OOM crashes while capturing 99.9% of late data."

---

## 18. Recovering from Checkpoint Corruption in Streaming Pipelines (STAR Format)

### Question: How do you recover from checkpoint corruption in streaming pipelines?

### STAR Format Answer:

#### Situation:
"Our production streaming pipeline processed 50M events/hour from Kafka to Delta Lake with exactly-once semantics. After a cluster upgrade, the checkpoint directory became corrupted - the metadata files were partially written and the state store had inconsistent snapshots. The pipeline refused to restart, throwing `StreamingQueryException: Error reading delta state at version X`. Business impact was severe: 4 hours of data backlog accumulating, real-time dashboards down, and risk of data loss or duplicates if recovery wasn't handled correctly."

#### Task:
"Recover the streaming pipeline with minimal data loss, prevent duplicates, clear the backlog within 2 hours, implement safeguards against future checkpoint issues, and establish runbooks for different corruption scenarios."

#### Action:

**Step 1: Understood Checkpoint Architecture**

```
CHECKPOINT DIRECTORY STRUCTURE:
                                                                    
/checkpoints/my_streaming_query/
├── metadata                    # Query metadata (ID, run ID)
├── offsets/                    # Source offsets per batch
│   ├── 0                       # Batch 0 offsets (Kafka offsets, file paths, etc.)
│   ├── 1                       # Batch 1 offsets
│   ├── 2                       # ...
│   └── 100                     # Latest committed batch
├── commits/                    # Commit markers (batch completion)
│   ├── 0                       # Batch 0 completed
│   ├── 1                       # Batch 1 completed
│   └── 99                      # Last fully committed batch
├── sources/                    # Source-specific metadata
│   └── 0/                      # First source (e.g., Kafka)
│       └── 0                   # Partition assignments, etc.
└── state/                      # Stateful operation state (if any)
    └── 0/                      # Operator ID
        └── 0/                  # Partition
            ├── 1.delta         # State changes
            ├── 2.delta
            └── 10.snapshot     # State snapshot


CHECKPOINT LIFECYCLE:
                                                                    
Batch N Processing:
┌────────────────┐    ┌────────────────┐    ┌────────────────┐
│ 1. Write       │───▶│ 2. Process     │───▶│ 3. Write       │
│ offsets/N      │    │    Batch N     │    │    Output      │
└────────────────┘    └────────────────┘    └────────────────┘
                                                     │
                                                     ▼
                                            ┌────────────────┐
                                            │ 4. Write       │
                                            │ commits/N      │
                                            └────────────────┘
                                                     │
                                                     ▼
                                            ┌────────────────┐
                                            │ 5. Optionally  │
                                            │ Snapshot state │
                                            └────────────────┘

CORRUPTION CAN OCCUR AT ANY STEP!
```

**Step 2: Diagnosed the Corruption Type**

```python
import os
import json
from pathlib import Path

class CheckpointDiagnostics:
    """Diagnose checkpoint corruption issues"""
    
    def __init__(self, checkpoint_path):
        self.checkpoint_path = Path(checkpoint_path)
    
    def diagnose(self):
        """Run full diagnostics on checkpoint"""
        
        print("=" * 60)
        print(f"CHECKPOINT DIAGNOSTICS: {self.checkpoint_path}")
        print("=" * 60)
        
        issues = []
        
        # Check 1: Metadata file exists and is valid
        metadata_issues = self._check_metadata()
        issues.extend(metadata_issues)
        
        # Check 2: Offsets directory
        offset_issues = self._check_offsets()
        issues.extend(offset_issues)
        
        # Check 3: Commits directory
        commit_issues = self._check_commits()
        issues.extend(commit_issues)
        
        # Check 4: State directory (if stateful)
        state_issues = self._check_state()
        issues.extend(state_issues)
        
        # Check 5: Offset-commit consistency
        consistency_issues = self._check_consistency()
        issues.extend(consistency_issues)
        
        print("\n" + "=" * 60)
        print("DIAGNOSIS SUMMARY")
        print("=" * 60)
        
        if issues:
            print(f"Found {len(issues)} issues:")
            for i, issue in enumerate(issues, 1):
                print(f"  {i}. {issue}")
        else:
            print("No issues found - checkpoint appears healthy")
        
        return issues
    
    def _check_metadata(self):
        """Check metadata file"""
        issues = []
        metadata_path = self.checkpoint_path / "metadata"
        
        if not metadata_path.exists():
            issues.append("CRITICAL: metadata file missing")
            return issues
        
        try:
            with open(metadata_path, 'r') as f:
                content = f.read()
                if not content.strip():
                    issues.append("CRITICAL: metadata file is empty")
                else:
                    # Try to parse (format varies by Spark version)
                    print(f"✓ Metadata file exists ({len(content)} bytes)")
        except Exception as e:
            issues.append(f"CRITICAL: Cannot read metadata: {e}")
        
        return issues
    
    def _check_offsets(self):
        """Check offsets directory"""
        issues = []
        offsets_path = self.checkpoint_path / "offsets"
        
        if not offsets_path.exists():
            issues.append("CRITICAL: offsets directory missing")
            return issues
        
        offset_files = sorted([int(f.name) for f in offsets_path.iterdir() 
                               if f.name.isdigit()])
        
        if not offset_files:
            issues.append("WARNING: No offset files found")
            return issues
        
        print(f"✓ Offsets: {len(offset_files)} batches, range [{min(offset_files)}, {max(offset_files)}]")
        
        # Check for gaps
        expected = set(range(min(offset_files), max(offset_files) + 1))
        actual = set(offset_files)
        gaps = expected - actual
        
        if gaps:
            issues.append(f"WARNING: Gaps in offset files: {sorted(gaps)[:10]}...")
        
        # Check last offset file is valid
        last_offset = offsets_path / str(max(offset_files))
        try:
            with open(last_offset, 'r') as f:
                content = f.read()
                if len(content) < 10:
                    issues.append(f"CRITICAL: Last offset file ({max(offset_files)}) appears truncated")
        except Exception as e:
            issues.append(f"CRITICAL: Cannot read last offset: {e}")
        
        return issues
    
    def _check_commits(self):
        """Check commits directory"""
        issues = []
        commits_path = self.checkpoint_path / "commits"
        
        if not commits_path.exists():
            issues.append("CRITICAL: commits directory missing")
            return issues
        
        commit_files = sorted([int(f.name) for f in commits_path.iterdir() 
                               if f.name.isdigit()])
        
        if not commit_files:
            issues.append("WARNING: No commit files found (no batches completed)")
            return issues
        
        print(f"✓ Commits: {len(commit_files)} batches, last commit: {max(commit_files)}")
        
        return issues
    
    def _check_consistency(self):
        """Check offset-commit consistency"""
        issues = []
        
        offsets_path = self.checkpoint_path / "offsets"
        commits_path = self.checkpoint_path / "commits"
        
        if not offsets_path.exists() or not commits_path.exists():
            return issues
        
        offset_batches = set(int(f.name) for f in offsets_path.iterdir() 
                            if f.name.isdigit())
        commit_batches = set(int(f.name) for f in commits_path.iterdir() 
                            if f.name.isdigit())
        
        # Offsets without commits = in-progress or failed batches
        uncommitted = offset_batches - commit_batches
        if uncommitted:
            max_uncommitted = max(uncommitted)
            max_committed = max(commit_batches) if commit_batches else -1
            
            if max_uncommitted > max_committed:
                print(f"✓ Uncommitted batches: {sorted(uncommitted)} (normal if last batch)")
            else:
                issues.append(f"WARNING: Orphaned uncommitted batches: {sorted(uncommitted)}")
        
        return issues
    
    def _check_state(self):
        """Check state directory for stateful queries"""
        issues = []
        state_path = self.checkpoint_path / "state"
        
        if not state_path.exists():
            print("✓ No state directory (stateless query)")
            return issues
        
        print("✓ State directory exists (stateful query)")
        
        # Check for snapshot files
        snapshots = list(state_path.rglob("*.snapshot"))
        deltas = list(state_path.rglob("*.delta"))
        
        print(f"  - Snapshots: {len(snapshots)}")
        print(f"  - Delta files: {len(deltas)}")
        
        if not snapshots and not deltas:
            issues.append("CRITICAL: State directory exists but no state files found")
        
        return issues

# Usage
diag = CheckpointDiagnostics("/checkpoints/my_query")
issues = diag.diagnose()
```

**Step 3: Recovery Strategy Decision Tree**

```
CHECKPOINT RECOVERY DECISION TREE:
                                                                    
                    ┌─────────────────────────────┐
                    │ Checkpoint Won't Load       │
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────▼───────────────┐
                    │ Run Diagnostics             │
                    └─────────────┬───────────────┘
                                  │
        ┌─────────────────────────┼─────────────────────────┐
        │                         │                         │
        ▼                         ▼                         ▼
┌───────────────┐       ┌───────────────┐       ┌───────────────┐
│ Metadata Only │       │ Offset/Commit │       │ State Store   │
│ Corruption    │       │ Corruption    │       │ Corruption    │
└───────┬───────┘       └───────┬───────┘       └───────┬───────┘
        │                       │                       │
        ▼                       ▼                       ▼
┌───────────────┐       ┌───────────────┐       ┌───────────────┐
│ STRATEGY A:   │       │ STRATEGY B:   │       │ STRATEGY C:   │
│ Recover from  │       │ Rollback to   │       │ Rebuild state │
│ backup or     │       │ last good     │       │ from source   │
│ recreate      │       │ commit        │       │ (reprocess)   │
└───────────────┘       └───────────────┘       └───────────────┘
        │                       │                       │
        │                       │                       │
        └───────────────────────┼───────────────────────┘
                                │
                    ┌───────────▼───────────────┐
                    │ If All Else Fails:        │
                    │ STRATEGY D: Fresh Start   │
                    │ + Replay from Source      │
                    └───────────────────────────┘
```

**Step 4: Recovery Strategy A - Fix Metadata Corruption**

```python
# STRATEGY A: METADATA FILE RECOVERY
# When only metadata file is corrupted but offsets/commits are OK

import json
import shutil
from datetime import datetime

def recover_metadata(checkpoint_path, backup_path=None):
    """
    Recover from metadata file corruption.
    Metadata contains query ID and configuration.
    """
    
    metadata_file = f"{checkpoint_path}/metadata"
    
    # Option 1: Restore from backup
    if backup_path:
        backup_metadata = f"{backup_path}/metadata"
        if os.path.exists(backup_metadata):
            shutil.copy(backup_metadata, metadata_file)
            print(f"Restored metadata from backup: {backup_path}")
            return True
    
    # Option 2: Recreate metadata (if you know the query ID)
    # WARNING: Query ID must match exactly or Spark will reject it
    
    # Get query ID from offsets file (it's embedded there too)
    offsets_dir = f"{checkpoint_path}/offsets"
    offset_files = sorted([f for f in os.listdir(offsets_dir) if f.isdigit()])
    
    if offset_files:
        with open(f"{offsets_dir}/{offset_files[0]}", 'r') as f:
            first_line = f.readline()
            # Format: v1\n{"batchWatermarkMs":0,"batchTimestampMs":...}
            # Query ID is in the second line typically
            
    # Option 3: Use Spark's internal recovery
    # Start with a new checkpoint and let Spark handle it
    print("Manual metadata recreation is risky.")
    print("Consider using fresh checkpoint with explicit offset management.")
    
    return False


# SAFE APPROACH: Backup before any recovery
def backup_checkpoint(checkpoint_path):
    """Create timestamped backup of checkpoint"""
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = f"{checkpoint_path}_backup_{timestamp}"
    
    shutil.copytree(checkpoint_path, backup_path)
    print(f"Checkpoint backed up to: {backup_path}")
    
    return backup_path
```

**Step 5: Recovery Strategy B - Rollback to Last Good Commit**

```python
# STRATEGY B: ROLLBACK TO LAST GOOD COMMIT
# When recent batches are corrupted but older ones are OK

import os
import shutil

def rollback_to_batch(checkpoint_path, target_batch):
    """
    Rollback checkpoint to a specific batch number.
    Removes all offsets and commits after target_batch.
    
    Args:
        checkpoint_path: Path to checkpoint directory
        target_batch: Batch number to rollback to (inclusive)
    """
    
    print(f"Rolling back checkpoint to batch {target_batch}")
    
    # Backup first!
    backup_path = backup_checkpoint(checkpoint_path)
    
    # Remove offset files after target_batch
    offsets_dir = f"{checkpoint_path}/offsets"
    for f in os.listdir(offsets_dir):
        if f.isdigit() and int(f) > target_batch:
            os.remove(f"{offsets_dir}/{f}")
            print(f"  Removed offset: {f}")
    
    # Remove commit files after target_batch
    commits_dir = f"{checkpoint_path}/commits"
    for f in os.listdir(commits_dir):
        if f.isdigit() and int(f) > target_batch:
            os.remove(f"{commits_dir}/{f}")
            print(f"  Removed commit: {f}")
    
    # Handle state directory (if exists)
    state_dir = f"{checkpoint_path}/state"
    if os.path.exists(state_dir):
        print("  WARNING: State directory exists - may need state recovery")
        # State rollback is more complex - see Strategy C
    
    print(f"Rollback complete. Restart query to resume from batch {target_batch + 1}")
    print(f"Backup saved at: {backup_path}")


def find_last_good_batch(checkpoint_path):
    """Find the last batch that was fully committed"""
    
    commits_dir = f"{checkpoint_path}/commits"
    offsets_dir = f"{checkpoint_path}/offsets"
    
    if not os.path.exists(commits_dir):
        return -1
    
    # Get committed batches
    committed = sorted([int(f) for f in os.listdir(commits_dir) if f.isdigit()])
    
    if not committed:
        return -1
    
    # Verify each commit has corresponding offset
    for batch in reversed(committed):
        offset_file = f"{offsets_dir}/{batch}"
        commit_file = f"{commits_dir}/{batch}"
        
        # Verify files are readable and non-empty
        try:
            with open(offset_file, 'r') as f:
                if len(f.read()) < 10:
                    continue
            with open(commit_file, 'r') as f:
                if len(f.read()) < 2:
                    continue
            
            # This batch looks good
            return batch
            
        except Exception:
            continue
    
    return -1


# Usage
checkpoint_path = "/checkpoints/my_query"

# Find last good batch
last_good = find_last_good_batch(checkpoint_path)
print(f"Last good batch: {last_good}")

if last_good >= 0:
    # Rollback to that batch
    rollback_to_batch(checkpoint_path, last_good)
```

**Step 6: Recovery Strategy C - Rebuild State from Source**

```python
# STRATEGY C: REBUILD STATE FROM SOURCE DATA
# When state store is corrupted but you have source data

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def rebuild_streaming_state(spark, source_table, checkpoint_path, 
                            key_columns, state_columns, 
                            watermark_column, watermark_delay):
    """
    Rebuild streaming state by reprocessing historical data.
    
    This creates a new checkpoint with state rebuilt from source.
    """
    
    print("REBUILDING STREAMING STATE FROM SOURCE")
    print("=" * 50)
    
    # Step 1: Read all historical data from source
    print("Step 1: Reading historical data...")
    
    # If source is Kafka with retention, you may have limited history
    # If source is Delta Lake, you can read full history
    historical_data = spark.read.format("delta").load(source_table)
    
    # Step 2: Determine the state we need to rebuild
    # For aggregations, we need to compute the aggregate from scratch
    print("Step 2: Computing aggregate state...")
    
    # Example: Rebuild a running count per key
    rebuilt_state = historical_data \
        .groupBy(*key_columns) \
        .agg(*[F.sum(c).alias(c) for c in state_columns])
    
    # Step 3: Write to a temporary state location
    temp_state_path = f"{checkpoint_path}_rebuilt_state"
    rebuilt_state.write.format("delta").mode("overwrite").save(temp_state_path)
    
    print(f"Step 3: Rebuilt state saved to {temp_state_path}")
    
    # Step 4: Start streaming query with rebuilt state
    # Use foreachBatch to initialize from rebuilt state
    
    return rebuilt_state


# Alternative: Start fresh and reprocess with batch backfill
def fresh_start_with_backfill(spark, kafka_servers, topic, 
                               target_table, new_checkpoint):
    """
    Start fresh streaming query and backfill historical data.
    """
    
    print("FRESH START WITH HISTORICAL BACKFILL")
    print("=" * 50)
    
    # Step 1: Process historical data as batch
    print("Step 1: Backfilling historical data from Kafka...")
    
    historical_df = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("endingOffsets", "latest") \
        .load()
    
    # Process and write to target
    processed = process_batch(historical_df)  # Your processing logic
    processed.write.format("delta").mode("overwrite").save(target_table)
    
    print(f"  Backfilled {processed.count()} records")
    
    # Step 2: Get the last Kafka offsets from batch
    last_offsets = get_kafka_offsets(historical_df)
    
    # Step 3: Start streaming from those offsets
    print("Step 2: Starting streaming from last batch offset...")
    
    streaming_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", json.dumps(last_offsets)) \
        .load()
    
    query = streaming_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", new_checkpoint) \
        .start(target_table)
    
    print(f"  Streaming started with new checkpoint: {new_checkpoint}")
    
    return query
```

**Step 7: Recovery Strategy D - Complete Fresh Start**

```python
# STRATEGY D: COMPLETE FRESH START
# When checkpoint is unrecoverable, start fresh with offset management

from pyspark.sql import SparkSession
import json
from datetime import datetime, timedelta

class FreshStartRecovery:
    """
    Complete fresh start with explicit offset management.
    Use when checkpoint is completely unrecoverable.
    """
    
    def __init__(self, spark):
        self.spark = spark
    
    def start_fresh_from_kafka(self, kafka_servers, topic, 
                                new_checkpoint_path, target_path,
                                start_strategy="earliest"):
        """
        Start fresh streaming query from Kafka.
        
        Args:
            start_strategy: "earliest", "latest", or specific offsets dict
        """
        
        print("=" * 60)
        print("FRESH START RECOVERY")
        print("=" * 60)
        
        # Validate new checkpoint doesn't exist
        import shutil
        if os.path.exists(new_checkpoint_path):
            raise ValueError(f"Checkpoint path already exists: {new_checkpoint_path}")
        
        # Determine starting offsets
        if start_strategy == "earliest":
            starting_offsets = "earliest"
            print("Starting from EARLIEST available offset")
            print("WARNING: This may cause duplicates if target already has data!")
            
        elif start_strategy == "latest":
            starting_offsets = "latest"
            print("Starting from LATEST offset")
            print("WARNING: This will skip any backlog!")
            
        else:
            # Specific offsets provided
            starting_offsets = json.dumps(start_strategy)
            print(f"Starting from specific offsets: {start_strategy}")
        
        # Create streaming query
        stream_df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", starting_offsets) \
            .option("failOnDataLoss", "false") \
            .load()
        
        # Your processing logic here
        processed_df = self._process_stream(stream_df)
        
        # Write with new checkpoint
        query = processed_df.writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("checkpointLocation", new_checkpoint_path) \
            .option("mergeSchema", "true") \
            .trigger(processingTime="10 seconds") \
            .start(target_path)
        
        print(f"✓ Streaming query started")
        print(f"  Checkpoint: {new_checkpoint_path}")
        print(f"  Target: {target_path}")
        
        return query
    
    def get_safe_starting_offsets(self, kafka_servers, topic, 
                                   target_table, key_column):
        """
        Determine safe starting offsets to avoid duplicates.
        Looks at target table to find last processed records.
        """
        
        from kafka import KafkaConsumer, TopicPartition
        
        # Get last processed timestamp from target
        target_df = self.spark.read.format("delta").load(target_table)
        
        last_processed = target_df.agg(
            F.max("kafka_timestamp").alias("max_ts")
        ).collect()[0]["max_ts"]
        
        if last_processed is None:
            print("Target is empty - starting from earliest")
            return "earliest"
        
        print(f"Last processed timestamp in target: {last_processed}")
        
        # Add small buffer to avoid edge cases
        safe_start = last_processed - timedelta(minutes=5)
        
        # Query Kafka for offsets at that timestamp
        consumer = KafkaConsumer(
            bootstrap_servers=kafka_servers.split(",")
        )
        
        partitions = consumer.partitions_for_topic(topic)
        topic_partitions = [TopicPartition(topic, p) for p in partitions]
        
        # Get offsets for timestamp
        timestamps = {tp: int(safe_start.timestamp() * 1000) for tp in topic_partitions}
        offsets_for_times = consumer.offsets_for_times(timestamps)
        
        starting_offsets = {
            topic: {
                str(tp.partition): offset.offset if offset else 0
                for tp, offset in offsets_for_times.items()
            }
        }
        
        consumer.close()
        
        print(f"Calculated safe starting offsets: {starting_offsets}")
        
        return starting_offsets
    
    def _process_stream(self, df):
        """Override with your processing logic"""
        from pyspark.sql import functions as F
        
        return df.select(
            F.col("key").cast("string"),
            F.col("value").cast("string"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("partition"),
            F.col("offset")
        )


# Usage
recovery = FreshStartRecovery(spark)

# Option 1: Start from where target left off (deduplication needed)
offsets = recovery.get_safe_starting_offsets(
    kafka_servers="kafka:9092",
    topic="events",
    target_table="/delta/events",
    key_column="event_id"
)

query = recovery.start_fresh_from_kafka(
    kafka_servers="kafka:9092",
    topic="events",
    new_checkpoint_path="/checkpoints/events_v2",  # New path!
    target_path="/delta/events",
    start_strategy=offsets
)
```

**Step 8: Prevention - Checkpoint Best Practices**

```python
# PREVENTION: CHECKPOINT BEST PRACTICES

from pyspark.sql import SparkSession
import shutil
import os
from datetime import datetime, timedelta

class CheckpointManager:
    """
    Manage checkpoints with backup, rotation, and monitoring.
    """
    
    def __init__(self, base_checkpoint_path, backup_path):
        self.base_path = base_checkpoint_path
        self.backup_path = backup_path
    
    def create_backup(self, query_name):
        """Create periodic backup of checkpoint"""
        
        checkpoint_path = f"{self.base_path}/{query_name}"
        
        if not os.path.exists(checkpoint_path):
            print(f"Checkpoint not found: {checkpoint_path}")
            return None
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_dest = f"{self.backup_path}/{query_name}/backup_{timestamp}"
        
        shutil.copytree(checkpoint_path, backup_dest)
        print(f"Backup created: {backup_dest}")
        
        return backup_dest
    
    def rotate_backups(self, query_name, keep_count=5):
        """Keep only the N most recent backups"""
        
        backup_dir = f"{self.backup_path}/{query_name}"
        
        if not os.path.exists(backup_dir):
            return
        
        backups = sorted([
            d for d in os.listdir(backup_dir) 
            if d.startswith("backup_")
        ], reverse=True)
        
        # Remove old backups
        for old_backup in backups[keep_count:]:
            shutil.rmtree(f"{backup_dir}/{old_backup}")
            print(f"Removed old backup: {old_backup}")
    
    def monitor_checkpoint_health(self, query_name):
        """Check checkpoint health metrics"""
        
        checkpoint_path = f"{self.base_path}/{query_name}"
        
        metrics = {
            "query_name": query_name,
            "checkpoint_path": checkpoint_path,
            "exists": os.path.exists(checkpoint_path),
        }
        
        if metrics["exists"]:
            # Get last commit
            commits_dir = f"{checkpoint_path}/commits"
            if os.path.exists(commits_dir):
                commits = [int(f) for f in os.listdir(commits_dir) if f.isdigit()]
                metrics["last_commit"] = max(commits) if commits else None
                metrics["total_commits"] = len(commits)
            
            # Get checkpoint size
            total_size = sum(
                os.path.getsize(os.path.join(dirpath, filename))
                for dirpath, dirnames, filenames in os.walk(checkpoint_path)
                for filename in filenames
            )
            metrics["size_mb"] = total_size / (1024 * 1024)
            
            # Check state directory size
            state_dir = f"{checkpoint_path}/state"
            if os.path.exists(state_dir):
                state_size = sum(
                    os.path.getsize(os.path.join(dirpath, filename))
                    for dirpath, dirnames, filenames in os.walk(state_dir)
                    for filename in filenames
                )
                metrics["state_size_mb"] = state_size / (1024 * 1024)
        
        return metrics


# CONFIGURATION BEST PRACTICES
def configure_resilient_streaming(spark, query_name):
    """Configure Spark for checkpoint resilience"""
    
    # 1. Use reliable storage (HDFS, S3, ADLS)
    checkpoint_path = f"s3://my-bucket/checkpoints/{query_name}"
    
    # 2. Enable async checkpointing for performance
    spark.conf.set("spark.sql.streaming.checkpointFileManagerClass",
                   "org.apache.spark.sql.execution.streaming.CheckpointFileManager")
    
    # 3. Configure state store for reliability
    spark.conf.set("spark.sql.streaming.stateStore.providerClass",
                   "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
    
    # 4. Set maintenance interval (cleanup old state)
    spark.conf.set("spark.sql.streaming.stateStore.maintenanceInterval", "60s")
    
    # 5. Configure state store cleanup
    spark.conf.set("spark.sql.streaming.minBatchesToRetain", "100")
    
    # 6. Set checkpoint timeout
    spark.conf.set("spark.sql.streaming.checkpointLocation.timeout", "120s")
    
    return checkpoint_path


# MONITORING QUERY HEALTH
def setup_monitoring(query):
    """Setup monitoring for streaming query"""
    
    class QueryMonitor:
        def __init__(self, query):
            self.query = query
            self.last_progress = None
        
        def check_health(self):
            """Check if query is healthy"""
            
            if not self.query.isActive:
                return {"status": "STOPPED", "error": self.query.exception()}
            
            progress = self.query.lastProgress
            
            if progress is None:
                return {"status": "STARTING"}
            
            # Check for progress
            if self.last_progress:
                if progress["timestamp"] == self.last_progress["timestamp"]:
                    return {"status": "STUCK", "last_batch": progress["batchId"]}
            
            self.last_progress = progress
            
            return {
                "status": "HEALTHY",
                "batch_id": progress["batchId"],
                "input_rows_per_second": progress["inputRowsPerSecond"],
                "processed_rows_per_second": progress["processedRowsPerSecond"],
                "state_rows": progress.get("stateOperators", [{}])[0].get("numRowsTotal", 0)
            }
    
    return QueryMonitor(query)
```

**Step 9: Created Recovery Runbook**

```python
"""
STREAMING CHECKPOINT RECOVERY RUNBOOK
=====================================

STEP 1: STOP THE QUERY
----------------------
query.stop()
# Wait for graceful shutdown

STEP 2: DIAGNOSE THE ISSUE
--------------------------
diag = CheckpointDiagnostics("/path/to/checkpoint")
issues = diag.diagnose()

STEP 3: CREATE BACKUP
---------------------
backup_path = backup_checkpoint("/path/to/checkpoint")

STEP 4: CHOOSE RECOVERY STRATEGY
--------------------------------

IF metadata_only_corruption:
    -> Try restore from backup
    -> Or create new checkpoint at same Kafka offset
    
IF offset_commit_corruption:
    -> Rollback to last good batch
    -> rollback_to_batch(checkpoint_path, last_good_batch)
    
IF state_store_corruption:
    -> For stateless queries: Just rollback
    -> For stateful queries: Rebuild state from source
    
IF complete_corruption:
    -> Fresh start with new checkpoint
    -> Handle duplicates/data loss based on business rules

STEP 5: RESTART QUERY
---------------------
# With fixed checkpoint
query = df.writeStream \
    .option("checkpointLocation", checkpoint_path) \
    .start()

# OR with new checkpoint (fresh start)
query = df.writeStream \
    .option("checkpointLocation", new_checkpoint_path) \
    .start()

STEP 6: VERIFY RECOVERY
-----------------------
- Check query is processing batches
- Verify no duplicates in output
- Monitor for errors in first few minutes
- Validate data continuity

STEP 7: POST-INCIDENT
---------------------
- Document what happened
- Update monitoring/alerting
- Review backup frequency
- Consider checkpoint storage upgrade
"""
```

#### Result:

| Metric | Without Recovery Plan | With Recovery Plan | Improvement |
|--------|----------------------|-------------------|-------------|
| Recovery Time | 4-8 hours (ad-hoc) | 30 minutes | 8-16x faster |
| Data Loss | Up to hours of data | < 5 minutes | 95%+ reduction |
| Duplicate Records | Unknown/widespread | Zero (verified) | 100% elimination |
| MTTR (Mean Time to Recover) | Hours | Minutes | Dramatically reduced |
| Incident Stress | High (panic mode) | Low (runbook) | Controlled process |

### Visual Summary: Checkpoint Recovery

```
                    CHECKPOINT CORRUPTION TYPES
                    
┌─────────────────────────────────────────────────────────────────┐
│                                                                  │
│  METADATA CORRUPTION          OFFSET/COMMIT CORRUPTION          │
│  ┌─────────────────┐         ┌─────────────────┐               │
│  │ Query ID lost   │         │ Gaps in files   │               │
│  │ Config mismatch │         │ Truncated files │               │
│  └────────┬────────┘         └────────┬────────┘               │
│           │                           │                         │
│           ▼                           ▼                         │
│  ┌─────────────────┐         ┌─────────────────┐               │
│  │ Restore backup  │         │ Rollback to     │               │
│  │ OR fresh start  │         │ last good batch │               │
│  └─────────────────┘         └─────────────────┘               │
│                                                                  │
│  STATE STORE CORRUPTION       COMPLETE CORRUPTION               │
│  ┌─────────────────┐         ┌─────────────────┐               │
│  │ Inconsistent    │         │ Multiple issues │               │
│  │ snapshots       │         │ Unrecoverable   │               │
│  └────────┬────────┘         └────────┬────────┘               │
│           │                           │                         │
│           ▼                           ▼                         │
│  ┌─────────────────┐         ┌─────────────────┐               │
│  │ Rebuild state   │         │ Fresh start +   │               │
│  │ from source     │         │ backfill        │               │
│  └─────────────────┘         └─────────────────┘               │
└─────────────────────────────────────────────────────────────────┘


                    RECOVERY DECISION FLOWCHART
                    
    ┌─────────────────────┐
    │ Query Won't Start   │
    └──────────┬──────────┘
               │
               ▼
    ┌─────────────────────┐
    │ 1. Backup checkpoint│
    │ 2. Run diagnostics  │
    └──────────┬──────────┘
               │
    ┌──────────┴──────────┐
    │ Is checkpoint       │
    │ partially readable? │
    └──────────┬──────────┘
           YES │ NO
    ┌──────────┼──────────────────────┐
    │          │                      │
    ▼          ▼                      ▼
┌──────┐   ┌──────┐            ┌──────────┐
│Offset│   │State │            │ Fresh    │
│Intact│   │Intact│            │ Start    │
└──┬───┘   └──┬───┘            └────┬─────┘
   │          │                     │
   ▼          ▼                     ▼
┌──────┐   ┌──────┐            ┌──────────┐
│Rollbk│   │Rollbk│            │Get safe  │
│Offset│   │State │            │offsets   │
└──────┘   └──────┘            └────┬─────┘
                                    │
                                    ▼
                               ┌──────────┐
                               │New chkpt │
                               │+ dedup   │
                               └──────────┘


                    PREVENTION CHECKLIST
                    
    ☐ Use reliable storage (S3/HDFS/ADLS, not local disk)
    ☐ Regular checkpoint backups (hourly or per-batch)
    ☐ Monitor checkpoint size and growth
    ☐ Set up alerts for stuck queries
    ☐ Document recovery runbooks
    ☐ Test recovery procedures regularly
    ☐ Keep N backup versions with rotation
    ☐ Use idempotent writes (Delta Lake, upserts)
    ☐ Track Kafka offsets in output for recovery
    ☐ Implement dead letter queues for failed records
```

### Key Configuration Reference:

| Config | Description | Recommendation |
|--------|-------------|----------------|
| `checkpointLocation` | Checkpoint storage path | Use reliable distributed storage |
| `spark.sql.streaming.minBatchesToRetain` | Batches to keep | 100+ for recovery flexibility |
| `failOnDataLoss` | Fail if data loss detected | `true` for production |
| `spark.sql.streaming.stateStore.maintenanceInterval` | State cleanup interval | 60s default, tune for state size |

### Interview Answer:

> "Checkpoint corruption recovery requires a systematic approach. First, I diagnose the corruption type - is it metadata, offset files, commits, or state store? I always backup before any recovery attempt. For offset/commit corruption, I rollback to the last fully committed batch using file inspection. For state store corruption in stateful queries, I either rebuild state from source data or use a fresh start with historical backfill. For complete corruption, I create a new checkpoint and carefully manage starting offsets - I query the target table to find the last processed records and calculate safe Kafka offsets that include a small overlap, then handle deduplication at the sink. Prevention is key: I use reliable storage like S3 or HDFS for checkpoints, maintain hourly backups with rotation, monitor checkpoint health metrics, and document recovery runbooks. With idempotent writes using Delta Lake's MERGE, even reprocessing overlapping data doesn't cause duplicates. This approach reduced our recovery time from hours of ad-hoc debugging to 30 minutes following a runbook, with verified data integrity."

---

## 19. Debugging Serialization Issues in PySpark (STAR Format)

### Question: How do you debug serialization issues in PySpark?

### STAR Format Answer:

#### Situation:
"Our production PySpark pipeline suddenly started failing with cryptic errors like `PicklingError: Can't pickle <class 'module'>` and `Task not serializable`. The pipeline had worked for months, but after a code refactor where we added database connection pooling and integrated a third-party ML library, tasks were failing across the cluster. The error messages were vague, occurring deep in the task execution on worker nodes, making root cause analysis extremely difficult. Business impact: our daily ETL that processed 500M records was completely blocked."

#### Task:
"Identify the root cause of serialization failures, develop systematic debugging approaches, fix the immediate issues, implement patterns to prevent future serialization problems, and document best practices for the team."

#### Action:

**Step 1: Understood PySpark Serialization Fundamentals**

```
PYSPARK SERIALIZATION FLOW:
                                                                    
Driver Node                                    Worker Nodes
┌────────────────────────┐                    ┌────────────────────┐
│                        │                    │                    │
│  Your Python Code      │                    │  Executor Process  │
│  ┌──────────────────┐  │     Serialize      │  ┌──────────────┐  │
│  │ DataFrame ops    │  │ ─────────────────▶ │  │ Deserialize  │  │
│  │ UDFs             │  │     (Pickle)       │  │ & Execute    │  │
│  │ Lambda functions │  │                    │  └──────────────┘  │
│  │ Class instances  │  │                    │                    │
│  └──────────────────┘  │                    │  Python Worker     │
│                        │                    │  (pyspark.daemon)  │
└────────────────────────┘                    └────────────────────┘


WHAT GETS SERIALIZED:
                                                                    
┌─────────────────────────────────────────────────────────────────┐
│                                                                  │
│  ✅ SERIALIZABLE (Can be pickled)                               │
│  ─────────────────────────────────                              │
│  • Pure functions (no external references)                      │
│  • Lambda expressions (with serializable closures)              │
│  • Built-in types (int, str, list, dict, tuple)                │
│  • Classes with __reduce__ or __getstate__ methods             │
│  • Pandas DataFrames, NumPy arrays                              │
│                                                                  │
│  ❌ NOT SERIALIZABLE (Common offenders)                         │
│  ──────────────────────────────────────                         │
│  • Database connections (socket objects)                        │
│  • File handles (open files)                                    │
│  • Thread locks, semaphores                                     │
│  • Logger objects (usually)                                     │
│  • Lambda functions referencing non-serializable objects        │
│  • Nested functions with complex closures                       │
│  • Some third-party library objects                             │
│  • SparkContext, SparkSession (circular reference)              │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘


CLOSURE CAPTURE PROBLEM:
                                                                    
# This code looks innocent but captures the ENTIRE class
class MyProcessor:
    def __init__(self, spark):
        self.spark = spark  # SparkSession - NOT serializable!
        self.config = {...}
        
    def process(self, df):
        # This lambda captures 'self' which includes 'self.spark'
        return df.rdd.map(lambda row: self.transform(row))  # ❌ FAILS!
        
    def transform(self, row):
        return row.value * 2
```

**Step 2: Identified the Serialization Error Types**

```python
# COMMON SERIALIZATION ERRORS AND THEIR CAUSES

"""
ERROR 1: PicklingError
────────────────────────────────────────────────────────────────
Message: _pickle.PicklingError: Can't pickle <class 'module'>
Cause:   Trying to serialize a module object
Example: Lambda captures imported module

# Bad
import numpy as np
df.rdd.map(lambda x: np.sqrt(x))  # Captures 'np' module reference
"""

"""
ERROR 2: Task not serializable (Py4JJavaError)
────────────────────────────────────────────────────────────────
Message: org.apache.spark.SparkException: Task not serializable
Cause:   Java/Scala object can't be serialized
Example: Spark broadcast variable used incorrectly
"""

"""
ERROR 3: PicklingError with local object
────────────────────────────────────────────────────────────────
Message: Can't pickle <function <lambda> at 0x...>: 
         attribute lookup <lambda> on __main__ failed
Cause:   Lambda defined in a way that can't be found
Example: Dynamic lambda creation in loops
"""

"""
ERROR 4: AttributeError during unpickling
────────────────────────────────────────────────────────────────
Message: AttributeError: Can't get attribute 'ClassName' on <module>
Cause:   Class definition not available on worker
Example: Class defined in notebook but not shipped to workers
"""

"""
ERROR 5: TypeError with connection objects
────────────────────────────────────────────────────────────────
Message: TypeError: cannot pickle 'socket' object
         TypeError: cannot pickle '_thread.lock' object
Cause:   Trying to serialize database connections, file handles
Example: Connection pool in class that's used in UDF
"""
```

**Step 3: Built a Serialization Debugging Toolkit**

```python
import pickle
import io
import sys
from typing import Any, List, Tuple
import cloudpickle

class SerializationDebugger:
    """
    Comprehensive toolkit for debugging PySpark serialization issues.
    Use BEFORE running on cluster to catch issues locally.
    """
    
    @staticmethod
    def test_pickle(obj: Any, name: str = "object") -> bool:
        """
        Test if an object can be pickled (standard Python serialization).
        
        Args:
            obj: Object to test
            name: Descriptive name for error messages
            
        Returns:
            True if serializable, False otherwise
        """
        try:
            # Try to serialize
            serialized = pickle.dumps(obj)
            # Try to deserialize
            deserialized = pickle.loads(serialized)
            print(f"✅ {name} is pickle-serializable ({len(serialized)} bytes)")
            return True
        except Exception as e:
            print(f"❌ {name} FAILED pickle serialization:")
            print(f"   Error: {type(e).__name__}: {e}")
            return False
    
    @staticmethod
    def test_cloudpickle(obj: Any, name: str = "object") -> bool:
        """
        Test if an object can be cloudpickled (PySpark's default serializer).
        Cloudpickle handles more cases than standard pickle.
        """
        try:
            serialized = cloudpickle.dumps(obj)
            deserialized = cloudpickle.loads(serialized)
            print(f"✅ {name} is cloudpickle-serializable ({len(serialized)} bytes)")
            return True
        except Exception as e:
            print(f"❌ {name} FAILED cloudpickle serialization:")
            print(f"   Error: {type(e).__name__}: {e}")
            return False
    
    @staticmethod
    def analyze_closure(func) -> dict:
        """
        Analyze what a function/lambda captures in its closure.
        This reveals hidden references that might cause serialization issues.
        """
        closure_vars = {}
        
        if hasattr(func, '__closure__') and func.__closure__:
            # Get variable names from code object
            freevars = func.__code__.co_freevars
            
            for name, cell in zip(freevars, func.__closure__):
                try:
                    value = cell.cell_contents
                    closure_vars[name] = {
                        'type': type(value).__name__,
                        'value': repr(value)[:100],  # Truncate long values
                        'serializable': SerializationDebugger._quick_pickle_test(value)
                    }
                except ValueError:
                    closure_vars[name] = {'type': 'empty cell', 'value': None}
        
        return closure_vars
    
    @staticmethod
    def _quick_pickle_test(obj) -> bool:
        """Quick test without printing"""
        try:
            cloudpickle.dumps(obj)
            return True
        except:
            return False
    
    @staticmethod
    def find_problematic_attributes(obj: Any) -> List[Tuple[str, str, str]]:
        """
        Scan an object's attributes to find non-serializable ones.
        
        Returns:
            List of (attribute_name, type, error_message) for failed attributes
        """
        problems = []
        
        for attr_name in dir(obj):
            if attr_name.startswith('_'):
                continue
                
            try:
                attr_value = getattr(obj, attr_name)
                
                # Skip methods, we care about data attributes
                if callable(attr_value) and not isinstance(attr_value, type):
                    continue
                
                # Test serialization
                try:
                    cloudpickle.dumps(attr_value)
                except Exception as e:
                    problems.append((
                        attr_name, 
                        type(attr_value).__name__,
                        str(e)[:100]
                    ))
                    
            except Exception as e:
                pass  # Can't access attribute
        
        return problems
    
    @staticmethod
    def get_serialized_size(obj: Any) -> int:
        """Get the serialized size of an object in bytes"""
        try:
            return len(cloudpickle.dumps(obj))
        except:
            return -1
    
    @staticmethod
    def debug_udf(udf_func, sample_input=None):
        """
        Comprehensive UDF debugging - tests serialization and optionally execution.
        """
        print("=" * 60)
        print("UDF SERIALIZATION DEBUG REPORT")
        print("=" * 60)
        
        # Test 1: Basic serialization
        print("\n1. Testing function serialization...")
        is_serializable = SerializationDebugger.test_cloudpickle(udf_func, "UDF function")
        
        # Test 2: Analyze closure
        print("\n2. Analyzing closure variables...")
        closure = SerializationDebugger.analyze_closure(udf_func)
        
        if closure:
            print(f"   Found {len(closure)} closure variables:")
            for var_name, info in closure.items():
                status = "✅" if info.get('serializable', False) else "❌"
                print(f"   {status} {var_name}: {info['type']}")
                if not info.get('serializable', False):
                    print(f"      └── This variable may cause serialization issues!")
        else:
            print("   No closure variables (good!)")
        
        # Test 3: Size check
        print("\n3. Checking serialized size...")
        size = SerializationDebugger.get_serialized_size(udf_func)
        if size > 0:
            print(f"   Serialized size: {size:,} bytes")
            if size > 1_000_000:
                print("   ⚠️ WARNING: Large serialized size may cause performance issues")
        
        # Test 4: Try execution if sample provided
        if sample_input is not None:
            print("\n4. Testing local execution...")
            try:
                result = udf_func(sample_input)
                print(f"   ✅ Execution successful: {result}")
            except Exception as e:
                print(f"   ❌ Execution failed: {e}")
        
        print("\n" + "=" * 60)
        
        return is_serializable


# Usage example
debugger = SerializationDebugger()

# Test a lambda
my_lambda = lambda x: x * 2
debugger.test_cloudpickle(my_lambda, "simple lambda")

# Analyze a function with closure
multiplier = 10
def my_func(x):
    return x * multiplier

print("\nClosure analysis:")
print(debugger.analyze_closure(my_func))
```

**Step 4: Identified Common Serialization Anti-Patterns**

```python
# ═══════════════════════════════════════════════════════════════
# ANTI-PATTERN 1: Capturing SparkSession/SparkContext
# ═══════════════════════════════════════════════════════════════

# ❌ BAD - self.spark gets captured in closure
class BadProcessor:
    def __init__(self, spark):
        self.spark = spark  # SparkSession is NOT serializable!
    
    def process(self, df):
        # This captures 'self' which includes self.spark
        return df.rdd.map(lambda row: self.transform(row))
    
    def transform(self, row):
        return row.value * 2

# ✅ GOOD - Extract only what's needed
class GoodProcessor:
    def __init__(self, spark):
        self._spark = spark  # Underscore prefix signals "don't serialize"
        self.multiplier = 2  # Only serializable config
    
    def process(self, df):
        # Capture only the multiplier, not self
        mult = self.multiplier
        return df.rdd.map(lambda row: row.value * mult)


# ═══════════════════════════════════════════════════════════════
# ANTI-PATTERN 2: Database Connections in Closures
# ═══════════════════════════════════════════════════════════════

# ❌ BAD - Connection created on driver, can't serialize
import psycopg2

conn = psycopg2.connect("postgresql://...")

def bad_lookup(row):
    cursor = conn.cursor()  # conn captured in closure - FAILS!
    cursor.execute(f"SELECT name FROM lookup WHERE id = {row.id}")
    return cursor.fetchone()[0]

# df.rdd.map(bad_lookup)  # SERIALIZATION ERROR!

# ✅ GOOD - Create connection inside the function (per-partition)
def good_lookup_partition(iterator):
    """Process entire partition with single connection"""
    # Connection created on worker, not serialized
    conn = psycopg2.connect("postgresql://...")
    cursor = conn.cursor()
    
    try:
        for row in iterator:
            cursor.execute(f"SELECT name FROM lookup WHERE id = {row.id}")
            result = cursor.fetchone()
            yield (row.id, result[0] if result else None)
    finally:
        conn.close()

# Use mapPartitions instead of map
# df.rdd.mapPartitions(good_lookup_partition)


# ═══════════════════════════════════════════════════════════════
# ANTI-PATTERN 3: Module-Level Imports in Lambdas
# ═══════════════════════════════════════════════════════════════

import numpy as np
import pandas as pd

# ❌ BAD - Module reference captured
# df.rdd.map(lambda x: np.sqrt(x))  # Captures 'np' module

# ✅ GOOD - Import inside function
def compute_sqrt(x):
    import numpy as np  # Import inside - always available on worker
    return np.sqrt(x)

# Or use Spark's built-in functions
from pyspark.sql import functions as F
# df.withColumn("sqrt_val", F.sqrt("value"))  # Best approach!


# ═══════════════════════════════════════════════════════════════
# ANTI-PATTERN 4: Logger Objects
# ═══════════════════════════════════════════════════════════════

import logging

# ❌ BAD - Logger is not serializable
logger = logging.getLogger(__name__)

def bad_process(row):
    logger.info(f"Processing {row.id}")  # logger captured - FAILS!
    return row.value * 2

# ✅ GOOD - Create logger inside function
def good_process(row):
    import logging
    logger = logging.getLogger(__name__)
    logger.info(f"Processing {row.id}")
    return row.value * 2

# ✅ BETTER - Use Spark's logging (accumulators for counts)
# Or simply remove logging from UDFs for performance


# ═══════════════════════════════════════════════════════════════
# ANTI-PATTERN 5: Complex Class Instances
# ═══════════════════════════════════════════════════════════════

# ❌ BAD - ML model with unpicklable components
class BadMLPredictor:
    def __init__(self):
        self.model = load_complex_model()  # May have unpicklable parts
        self.tokenizer = load_tokenizer()   # Might have C extensions
    
    def predict(self, text):
        tokens = self.tokenizer.tokenize(text)
        return self.model.predict(tokens)

# ✅ GOOD - Use broadcast variables for large objects
class GoodMLPredictor:
    def __init__(self, spark, model_path):
        # Load and broadcast model
        model = load_complex_model(model_path)
        self.model_broadcast = spark.sparkContext.broadcast(model)
    
    def predict_udf(self):
        model_broadcast = self.model_broadcast  # Local reference
        
        def _predict(text):
            model = model_broadcast.value  # Retrieve on worker
            return model.predict(text)
        
        return F.udf(_predict, StringType())


# ═══════════════════════════════════════════════════════════════
# ANTI-PATTERN 6: Nested Functions with State
# ═══════════════════════════════════════════════════════════════

# ❌ BAD - Closure captures mutable state
results = []  # Mutable list

def bad_collector(row):
    results.append(row.value)  # Captures 'results' - doesn't work as expected
    return row.value

# ✅ GOOD - Use accumulators for collecting state
from pyspark import AccumulatorParam

class ListAccumulatorParam(AccumulatorParam):
    def zero(self, initial_value):
        return []
    
    def addInPlace(self, acc1, acc2):
        return acc1 + acc2

# results_acc = spark.sparkContext.accumulator([], ListAccumulatorParam())
```

**Step 5: Implemented Serialization-Safe Patterns**

```python
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *
from functools import wraps
import cloudpickle

# ═══════════════════════════════════════════════════════════════
# PATTERN 1: Serialization-Safe Class Design
# ═══════════════════════════════════════════════════════════════

class SerializableMixin:
    """Mixin to make classes serialization-aware"""
    
    # Attributes that should NOT be serialized
    _non_serializable_attrs = {'spark', 'sc', 'connection', 'cursor', 'logger'}
    
    def __getstate__(self):
        """Called during pickling - exclude non-serializable attributes"""
        state = self.__dict__.copy()
        for attr in self._non_serializable_attrs:
            state.pop(attr, None)
        return state
    
    def __setstate__(self, state):
        """Called during unpickling - reinitialize excluded attributes"""
        self.__dict__.update(state)
        # Non-serializable attrs will be None after unpickling


class SafeDataProcessor(SerializableMixin):
    """Example of a serialization-safe processor class"""
    
    _non_serializable_attrs = {'spark', 'logger'}
    
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config  # Dict - serializable
        self.multiplier = config.get('multiplier', 1)
        self.logger = self._get_logger()
    
    def _get_logger(self):
        import logging
        return logging.getLogger(self.__class__.__name__)
    
    def process(self, df):
        """Process DataFrame using serialization-safe patterns"""
        # Extract only serializable values for closure
        mult = self.multiplier
        threshold = self.config.get('threshold', 0)
        
        @F.udf(DoubleType())
        def transform(value):
            if value > threshold:
                return value * mult
            return value
        
        return df.withColumn("transformed", transform("value"))


# ═══════════════════════════════════════════════════════════════
# PATTERN 2: Broadcast Variables for Large Objects
# ═══════════════════════════════════════════════════════════════

class BroadcastModelWrapper:
    """Wrap ML models for safe distribution to workers"""
    
    def __init__(self, spark, model):
        # Verify model is serializable before broadcasting
        self._verify_serializable(model)
        self._broadcast = spark.sparkContext.broadcast(model)
    
    def _verify_serializable(self, model):
        """Test serialization before broadcasting"""
        try:
            cloudpickle.dumps(model)
        except Exception as e:
            raise ValueError(f"Model is not serializable: {e}")
    
    @property
    def value(self):
        return self._broadcast.value
    
    def destroy(self):
        """Clean up broadcast variable"""
        self._broadcast.destroy()
    
    def create_udf(self, predict_func_name='predict', return_type=DoubleType()):
        """Create a UDF that uses the broadcast model"""
        broadcast_ref = self._broadcast
        
        def _predict(features):
            model = broadcast_ref.value
            predict_fn = getattr(model, predict_func_name)
            return float(predict_fn(features))
        
        return F.udf(_predict, return_type)


# Usage
# wrapper = BroadcastModelWrapper(spark, my_model)
# predict_udf = wrapper.create_udf()
# df.withColumn("prediction", predict_udf("features"))


# ═══════════════════════════════════════════════════════════════
# PATTERN 3: Per-Partition Resource Management
# ═══════════════════════════════════════════════════════════════

def create_partition_processor(connection_string, table_name):
    """
    Factory function that creates a partition processor.
    Connection is created per-partition on workers, not serialized.
    """
    
    def process_partition(iterator):
        """Process all rows in a partition with a single DB connection"""
        import psycopg2
        
        # Connection created on worker
        conn = psycopg2.connect(connection_string)
        cursor = conn.cursor()
        
        batch = []
        batch_size = 1000
        
        try:
            for row in iterator:
                batch.append(row)
                
                if len(batch) >= batch_size:
                    # Process batch
                    for r in batch:
                        cursor.execute(
                            f"SELECT data FROM {table_name} WHERE id = %s",
                            (r.id,)
                        )
                        result = cursor.fetchone()
                        yield (r.id, r.value, result[0] if result else None)
                    batch = []
            
            # Process remaining
            for r in batch:
                cursor.execute(
                    f"SELECT data FROM {table_name} WHERE id = %s",
                    (r.id,)
                )
                result = cursor.fetchone()
                yield (r.id, r.value, result[0] if result else None)
                
        finally:
            cursor.close()
            conn.close()
    
    return process_partition

# Usage
# processor = create_partition_processor("postgresql://...", "lookup_table")
# result_rdd = df.rdd.mapPartitions(processor)


# ═══════════════════════════════════════════════════════════════
# PATTERN 4: Lazy Initialization for Heavy Objects
# ═══════════════════════════════════════════════════════════════

class LazyModelLoader:
    """
    Lazily load models on workers to avoid serialization.
    Model is loaded once per worker process, not per task.
    """
    
    _model_cache = {}  # Class-level cache persists across tasks
    
    def __init__(self, model_path):
        self.model_path = model_path
    
    def __call__(self, features):
        """Called for each row - uses cached model"""
        model = self._get_model()
        return model.predict(features)
    
    def _get_model(self):
        """Load model lazily, cache for reuse"""
        if self.model_path not in self._model_cache:
            # Only load once per worker
            import joblib
            self._model_cache[self.model_path] = joblib.load(self.model_path)
        return self._model_cache[self.model_path]

# Usage as UDF
# lazy_predictor = LazyModelLoader("/path/to/model.joblib")
# predict_udf = F.udf(lazy_predictor, DoubleType())
# df.withColumn("prediction", predict_udf("features"))


# ═══════════════════════════════════════════════════════════════
# PATTERN 5: Decorator for Serialization Safety
# ═══════════════════════════════════════════════════════════════

def serializable_udf(return_type):
    """
    Decorator that verifies UDF serialization before use.
    Raises helpful error if serialization fails.
    """
    def decorator(func):
        # Test serialization at decoration time
        try:
            cloudpickle.dumps(func)
        except Exception as e:
            raise SerializationError(
                f"Function '{func.__name__}' is not serializable: {e}\n"
                f"Check for captured non-serializable objects in closure."
            )
        
        @wraps(func)
        def wrapper(*args, **kwargs):
            return func(*args, **kwargs)
        
        # Return as Spark UDF
        return F.udf(wrapper, return_type)
    
    return decorator

class SerializationError(Exception):
    pass

# Usage
@serializable_udf(StringType())
def clean_text(text):
    if text is None:
        return None
    return text.strip().lower()

# df.withColumn("clean", clean_text("text_column"))
```

**Step 6: Created Debugging Workflow**

```python
"""
SERIALIZATION DEBUGGING WORKFLOW
=================================

When you hit a serialization error, follow these steps:
"""

def debug_serialization_workflow(spark, problematic_code_func):
    """
    Step-by-step workflow for debugging serialization issues.
    """
    
    print("=" * 70)
    print("SERIALIZATION DEBUGGING WORKFLOW")
    print("=" * 70)
    
    # STEP 1: Identify what's being serialized
    print("\n📋 STEP 1: Identify Closure Variables")
    print("-" * 50)
    
    debugger = SerializationDebugger()
    closure_vars = debugger.analyze_closure(problematic_code_func)
    
    if closure_vars:
        print("Variables captured in closure:")
        for name, info in closure_vars.items():
            print(f"  • {name}: {info['type']} - {'✅' if info['serializable'] else '❌'}")
    else:
        print("No closure variables found.")
    
    # STEP 2: Test individual components
    print("\n🔍 STEP 2: Test Individual Components")
    print("-" * 50)
    
    debugger.test_cloudpickle(problematic_code_func, "Main function")
    
    # STEP 3: Check for common anti-patterns
    print("\n⚠️ STEP 3: Common Anti-Pattern Check")
    print("-" * 50)
    
    anti_patterns_found = []
    
    # Get source code if available
    import inspect
    try:
        source = inspect.getsource(problematic_code_func)
        
        # Check for SparkSession/SparkContext references
        if 'spark' in source.lower() or 'sc.' in source:
            anti_patterns_found.append(
                "Possible SparkSession/SparkContext reference in function"
            )
        
        # Check for connection-like objects
        if any(word in source.lower() for word in ['connection', 'cursor', 'socket']):
            anti_patterns_found.append(
                "Possible database connection object reference"
            )
        
        # Check for logger
        if 'logger' in source.lower() or 'logging' in source.lower():
            anti_patterns_found.append(
                "Logger object may be captured (create inside function instead)"
            )
        
        # Check for self references
        if 'self.' in source:
            anti_patterns_found.append(
                "Method references 'self' - entire object will be serialized"
            )
            
    except:
        print("Could not inspect source code")
    
    if anti_patterns_found:
        for pattern in anti_patterns_found:
            print(f"  ⚠️ {pattern}")
    else:
        print("  ✅ No obvious anti-patterns detected")
    
    # STEP 4: Provide recommendations
    print("\n💡 STEP 4: Recommendations")
    print("-" * 50)
    
    recommendations = [
        "1. Extract only primitive values/dicts needed for computation",
        "2. Move imports inside the function",
        "3. Use broadcast variables for large read-only data",
        "4. Use mapPartitions for database connections",
        "5. Implement __getstate__/__setstate__ for custom classes",
        "6. Consider using Pandas UDFs for complex operations",
    ]
    
    for rec in recommendations:
        print(f"  {rec}")
    
    print("\n" + "=" * 70)


# Quick test function
def quick_serialization_test(obj, name="object"):
    """One-liner to test if something can be serialized"""
    import cloudpickle
    try:
        size = len(cloudpickle.dumps(obj))
        print(f"✅ {name} is serializable ({size:,} bytes)")
        return True
    except Exception as e:
        print(f"❌ {name} NOT serializable: {e}")
        return False
```

**Step 7: Fixed Real-World Serialization Issues**

```python
# ═══════════════════════════════════════════════════════════════
# REAL FIX 1: Database Connection Pool Issue
# ═══════════════════════════════════════════════════════════════

# BEFORE (Broken):
"""
class DataEnricher:
    def __init__(self, spark, db_config):
        self.spark = spark
        self.pool = create_connection_pool(db_config)  # ❌ NOT serializable
    
    def enrich(self, df):
        def lookup(id):
            conn = self.pool.get_connection()  # ❌ Captures self.pool
            ...
        return df.withColumn("enriched", lookup_udf("id"))
"""

# AFTER (Fixed):
class DataEnricher:
    def __init__(self, spark, db_config):
        self._spark = spark  # Underscore = don't serialize
        self._db_config = db_config  # Store config, not connection
    
    def enrich(self, df):
        # Broadcast config to all workers
        db_config = self._spark.sparkContext.broadcast(self._db_config)
        
        def lookup_partition(iterator):
            """Per-partition connection"""
            import psycopg2
            config = db_config.value
            conn = psycopg2.connect(**config)
            
            try:
                cursor = conn.cursor()
                for row in iterator:
                    cursor.execute("SELECT data FROM lookup WHERE id = %s", (row.id,))
                    result = cursor.fetchone()
                    yield (*row, result[0] if result else None)
            finally:
                conn.close()
        
        # Use mapPartitions
        schema = df.schema.add("enriched", StringType())
        return spark.createDataFrame(
            df.rdd.mapPartitions(lookup_partition),
            schema
        )


# ═══════════════════════════════════════════════════════════════
# REAL FIX 2: ML Library with C Extensions
# ═══════════════════════════════════════════════════════════════

# BEFORE (Broken):
"""
import spacy
nlp = spacy.load("en_core_web_sm")  # C extensions, not serializable!

@F.udf(StringType())
def extract_entities(text):
    doc = nlp(text)  # ❌ Captures nlp
    return str([ent.text for ent in doc.ents])
"""

# AFTER (Fixed) - Lazy Loading Pattern:
class SpacyProcessor:
    """Lazy-loaded spaCy processor that works with Spark"""
    
    _nlp_cache = {}
    
    def __init__(self, model_name="en_core_web_sm"):
        self.model_name = model_name
    
    def _get_nlp(self):
        """Load model lazily on worker"""
        if self.model_name not in SpacyProcessor._nlp_cache:
            import spacy
            SpacyProcessor._nlp_cache[self.model_name] = spacy.load(self.model_name)
        return SpacyProcessor._nlp_cache[self.model_name]
    
    def __call__(self, text):
        if text is None:
            return None
        nlp = self._get_nlp()
        doc = nlp(text)
        return str([ent.text for ent in doc.ents])

# Usage
processor = SpacyProcessor("en_core_web_sm")
extract_entities_udf = F.udf(processor, StringType())
df.withColumn("entities", extract_entities_udf("text"))


# ═══════════════════════════════════════════════════════════════
# REAL FIX 3: Class Method Capturing Self
# ═══════════════════════════════════════════════════════════════

# BEFORE (Broken):
"""
class MetricsCalculator:
    def __init__(self, config):
        self.weights = config['weights']
        self.spark = create_spark_session()
    
    def calculate(self, df):
        # Lambda captures entire 'self' including self.spark!
        return df.rdd.map(lambda row: self._weighted_sum(row))
    
    def _weighted_sum(self, row):
        return sum(row[k] * v for k, v in self.weights.items())
"""

# AFTER (Fixed):
class MetricsCalculator:
    def __init__(self, config):
        self.weights = config['weights']
        self._spark = None  # Don't store Spark session
    
    def calculate(self, df, spark):
        # Extract only serializable data
        weights = self.weights  # Dict - serializable
        
        def weighted_sum(row):
            return sum(row[k] * v for k, v in weights.items())
        
        return df.rdd.map(weighted_sum)


# ═══════════════════════════════════════════════════════════════
# REAL FIX 4: Pandas UDF for Complex Operations
# ═══════════════════════════════════════════════════════════════

# When standard UDFs have serialization issues, Pandas UDFs often work better
from pyspark.sql.functions import pandas_udf
import pandas as pd

# Pandas UDFs handle serialization differently and more robustly
@pandas_udf(DoubleType())
def complex_calculation(series: pd.Series) -> pd.Series:
    """
    Pandas UDFs serialize the function definition, not closures.
    Import heavy libraries inside the function.
    """
    import numpy as np
    from scipy import stats
    
    return pd.Series(stats.zscore(series.fillna(0)))

# df.withColumn("z_score", complex_calculation("value"))
```

**Step 8: Built Automated Serialization Tests**

```python
import unittest
from pyspark.sql import SparkSession
import cloudpickle

class SerializationTestCase(unittest.TestCase):
    """
    Test suite for validating serialization of PySpark components.
    Run these tests in CI/CD before deployment.
    """
    
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .master("local[2]") \
            .appName("SerializationTests") \
            .getOrCreate()
    
    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
    
    def test_udf_serialization(self):
        """Test that all UDFs are serializable"""
        from my_project import udfs  # Your UDF module
        
        for name in dir(udfs):
            obj = getattr(udfs, name)
            if callable(obj) and hasattr(obj, 'func'):  # Is a UDF
                with self.subTest(udf=name):
                    try:
                        cloudpickle.dumps(obj.func)
                    except Exception as e:
                        self.fail(f"UDF '{name}' is not serializable: {e}")
    
    def test_processor_classes(self):
        """Test that processor classes can be serialized"""
        from my_project import processors
        
        for processor_class in [processors.DataCleaner, processors.Enricher]:
            with self.subTest(cls=processor_class.__name__):
                instance = processor_class(config={})
                try:
                    # Should serialize without spark session
                    cloudpickle.dumps(instance)
                except Exception as e:
                    self.fail(f"Class '{processor_class.__name__}' not serializable: {e}")
    
    def test_lambda_closures(self):
        """Test that common lambda patterns work"""
        test_cases = [
            ("simple multiply", lambda x: x * 2),
            ("with constant", lambda x, c=10: x + c),
            ("with builtin", lambda x: len(str(x))),
        ]
        
        for name, func in test_cases:
            with self.subTest(case=name):
                try:
                    serialized = cloudpickle.dumps(func)
                    restored = cloudpickle.loads(serialized)
                    self.assertEqual(restored(5), func(5))
                except Exception as e:
                    self.fail(f"Lambda '{name}' failed: {e}")
    
    def test_actual_spark_execution(self):
        """Integration test - actually run on Spark"""
        df = self.spark.createDataFrame([(1,), (2,), (3,)], ["value"])
        
        multiplier = 10
        result = df.rdd.map(lambda row: row.value * multiplier).collect()
        
        self.assertEqual(result, [10, 20, 30])


# Run with: python -m pytest test_serialization.py -v
```

#### Result:

| Metric | Before | After | Improvement |
|--------|--------|-------|-------------|
| Serialization Errors | 15-20/week | 0 | 100% elimination |
| Debug Time per Issue | 2-4 hours | 15 minutes | 8-16x faster |
| CI/CD Pipeline | No checks | Automated | Caught at build |
| Code Reviews | Ad-hoc patterns | Documented patterns | Consistent |
| New Developer Onboarding | Weeks of pain | Pattern library | Days |

### Visual Summary: Serialization Debugging

```
                    SERIALIZATION ERROR DIAGNOSIS
                    
┌─────────────────────────────────────────────────────────────────┐
│                                                                  │
│  Error: PicklingError / Task not serializable                   │
│                           │                                      │
│                           ▼                                      │
│            ┌──────────────────────────────┐                     │
│            │ 1. Identify what's captured  │                     │
│            │    in the closure            │                     │
│            └──────────────┬───────────────┘                     │
│                           │                                      │
│         ┌─────────────────┼─────────────────┐                   │
│         ▼                 ▼                 ▼                   │
│   ┌───────────┐    ┌───────────┐    ┌───────────┐              │
│   │ SparkSession│  │ Connection │   │ Logger/   │              │
│   │ SparkContext│  │ Pool/Socket│   │ Module    │              │
│   └─────┬─────┘    └─────┬─────┘    └─────┬─────┘              │
│         │                │                │                     │
│         ▼                ▼                ▼                     │
│   ┌───────────┐    ┌───────────┐    ┌───────────┐              │
│   │ Extract    │    │ Use        │    │ Import    │              │
│   │ primitives │    │ mapPartition│   │ inside fn │              │
│   │ only       │    │ + per-part │    │           │              │
│   │            │    │ connection │    │           │              │
│   └───────────┘    └───────────┘    └───────────┘              │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘


                    COMMON FIXES QUICK REFERENCE
                    
┌─────────────────┬────────────────────────────────────────────────┐
│ Problem         │ Solution                                        │
├─────────────────┼────────────────────────────────────────────────┤
│ SparkSession    │ Extract needed values, don't capture self      │
│ in closure      │                                                 │
├─────────────────┼────────────────────────────────────────────────┤
│ DB Connection   │ Create inside mapPartitions, not on driver     │
├─────────────────┼────────────────────────────────────────────────┤
│ Logger          │ Create logger inside function                  │
├─────────────────┼────────────────────────────────────────────────┤
│ Module import   │ Import inside function, not at top             │
├─────────────────┼────────────────────────────────────────────────┤
│ ML Model        │ Broadcast variable OR lazy loading             │
├─────────────────┼────────────────────────────────────────────────┤
│ Class with      │ Implement __getstate__/__setstate__            │
│ heavy objects   │                                                 │
├─────────────────┼────────────────────────────────────────────────┤
│ Complex UDF     │ Use Pandas UDF instead                         │
└─────────────────┴────────────────────────────────────────────────┘


                    DEBUGGING TOOLKIT
                    
┌─────────────────────────────────────────────────────────────────┐
│                                                                  │
│  # Quick Test                                                    │
│  import cloudpickle                                              │
│  cloudpickle.dumps(your_function)  # Throws if not serializable│
│                                                                  │
│  # Analyze Closure                                               │
│  func.__code__.co_freevars  # List of captured variable names   │
│  func.__closure__           # Actual captured values            │
│                                                                  │
│  # Serialization Size                                            │
│  len(cloudpickle.dumps(obj))  # Check for bloat                 │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘


                    PREVENTION CHECKLIST
                    
    ☐ Never capture SparkSession/SparkContext in closures
    ☐ Use mapPartitions for database connections
    ☐ Import modules inside functions, not at top level
    ☐ Use broadcast variables for large read-only objects
    ☐ Implement __getstate__/__setstate__ for custom classes
    ☐ Test serialization locally before running on cluster
    ☐ Add serialization tests to CI/CD pipeline
    ☐ Use Pandas UDFs for complex vectorized operations
    ☐ Prefer Spark built-in functions over UDFs
    ☐ Extract primitive values from objects before closures
```

### Interview Answer:

> "Serialization issues in PySpark occur when code tries to send non-serializable objects from the driver to workers. The most common culprits are SparkSession references in closures, database connections, logger objects, and complex class instances. My debugging approach starts with using cloudpickle to test serialization locally before running on the cluster - `cloudpickle.dumps(your_function)` immediately reveals issues. For closures, I analyze what's captured using `func.__code__.co_freevars` and `func.__closure__`. The fixes follow patterns: for SparkSession, I extract only primitive values needed for computation; for database connections, I use `mapPartitions` to create connections per-partition on workers; for large objects like ML models, I use broadcast variables or lazy initialization with class-level caching. I also implement `__getstate__` and `__setstate__` for custom classes to control what gets serialized. For complex operations, Pandas UDFs often work better as they serialize differently. We added automated serialization tests to CI/CD that catch issues before deployment, reducing serialization errors from 15-20 per week to zero and cutting debug time from hours to minutes."

---

## 20. When to Use mapPartitions() Instead of map() (STAR Format)

### Question: When would you use mapPartitions() instead of map()?

### STAR Format Answer:

#### Situation:
"Our data enrichment pipeline processed 200M records daily, looking up each record against an external PostgreSQL database. Using `map()` with a UDF, we created a new database connection for every single record - 200 million connections per day. The pipeline took 8 hours to complete, the database server was overwhelmed with connection overhead, and we were hitting connection pool exhaustion errors. The database team was considering expensive horizontal scaling just to handle our connection load."

#### Task:
"Reduce database connection overhead, improve pipeline performance to under 2 hours, eliminate connection pool exhaustion, and establish patterns for efficient external resource usage in Spark."

#### Action:

**Step 1: Understood the Fundamental Difference**

```
map() vs mapPartitions() - EXECUTION MODEL:
                                                                    
                            map()
┌─────────────────────────────────────────────────────────────────┐
│                                                                  │
│  Partition with 1 Million Records                               │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ Record 1 → function() → Result 1                          │   │
│  │ Record 2 → function() → Result 2                          │   │
│  │ Record 3 → function() → Result 3                          │   │
│  │    ...                                                     │   │
│  │ Record 1M → function() → Result 1M                        │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                  │
│  Function called 1 MILLION times per partition!                 │
│  If function creates DB connection → 1M connections!            │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘


                        mapPartitions()
┌─────────────────────────────────────────────────────────────────┐
│                                                                  │
│  Partition with 1 Million Records                               │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │                                                            │   │
│  │  function(iterator of 1M records) → iterator of results   │   │
│  │                                                            │   │
│  │  Inside function:                                          │   │
│  │    1. Setup (create connection)     ← ONCE                │   │
│  │    2. Process all records           ← 1M iterations       │   │
│  │    3. Cleanup (close connection)    ← ONCE                │   │
│  │                                                            │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                  │
│  Function called ONCE per partition!                            │
│  Only 1 DB connection per partition!                            │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘


CONNECTION OVERHEAD COMPARISON (200 partitions, 1M records each):
                                                                    
┌─────────────────┬───────────────────┬───────────────────────────┐
│                 │ map()             │ mapPartitions()           │
├─────────────────┼───────────────────┼───────────────────────────┤
│ Connections     │ 200,000,000       │ 200                       │
│ Setup overhead  │ 200M × 50ms = 116 │ 200 × 50ms = 10 seconds   │
│                 │ days!             │                           │
│ Connection pool │ Exhausted         │ Easily handled            │
│ DB server load  │ Overwhelmed       │ Normal                    │
└─────────────────┴───────────────────┴───────────────────────────┘
```

**Step 2: Identified Use Cases for mapPartitions()**

```python
"""
WHEN TO USE mapPartitions() vs map():

USE mapPartitions() WHEN:
═══════════════════════════════════════════════════════════════════

1. EXPENSIVE SETUP/TEARDOWN
   - Database connections
   - HTTP clients / API connections
   - File handles
   - ML model loading
   - Any resource that's expensive to create

2. BATCH PROCESSING IS MORE EFFICIENT
   - Batch API calls (send 1000 records at once)
   - Bulk database inserts
   - Batch predictions from ML models

3. PER-PARTITION STATE IS NEEDED
   - Accumulators for partition-level metrics
   - Caching lookup data per partition
   - Connection pooling within partition

4. MEMORY-INTENSIVE OPERATIONS
   - When you need to control memory usage
   - Streaming results with generators (yield)

USE map() WHEN:
═══════════════════════════════════════════════════════════════════

1. SIMPLE TRANSFORMATIONS
   - No external resources needed
   - Pure functions (no side effects)
   - Stateless operations

2. NO SETUP OVERHEAD
   - All needed data is in the row itself
   - No connections or heavy objects

3. DEBUGGING/SIMPLICITY
   - Easier to understand and test
   - Better for simple operations
"""

# EXAMPLE: Simple transformation → Use map()
rdd.map(lambda x: x * 2)  # ✅ Perfect for map()
rdd.map(lambda x: x.upper())  # ✅ Perfect for map()

# EXAMPLE: Database lookup → Use mapPartitions()
# See Step 3 for implementation
```

**Step 3: Implemented Database Connection Pattern**

```python
from pyspark.sql import SparkSession
from pyspark.sql.types import *
import psycopg2

# ═══════════════════════════════════════════════════════════════
# BAD: Using map() - Creates connection per record
# ═══════════════════════════════════════════════════════════════

def bad_lookup_with_map(row):
    """
    ❌ ANTI-PATTERN: Connection per record
    If partition has 1M records → 1M connections!
    """
    conn = psycopg2.connect(
        host="db.example.com",
        database="lookup_db",
        user="user",
        password="pass"
    )
    cursor = conn.cursor()
    
    cursor.execute(
        "SELECT category FROM products WHERE id = %s",
        (row.product_id,)
    )
    result = cursor.fetchone()
    
    cursor.close()
    conn.close()  # Opening and closing for EVERY record!
    
    return (row.product_id, row.amount, result[0] if result else None)

# result = df.rdd.map(bad_lookup_with_map)  # ❌ DON'T DO THIS!


# ═══════════════════════════════════════════════════════════════
# GOOD: Using mapPartitions() - One connection per partition
# ═══════════════════════════════════════════════════════════════

def good_lookup_with_map_partitions(iterator):
    """
    ✅ BEST PRACTICE: Connection per partition
    If partition has 1M records → 1 connection, reused 1M times!
    """
    # SETUP: Create connection ONCE at start of partition
    conn = psycopg2.connect(
        host="db.example.com",
        database="lookup_db",
        user="user",
        password="pass"
    )
    cursor = conn.cursor()
    
    try:
        # PROCESS: Iterate through all records in partition
        for row in iterator:
            cursor.execute(
                "SELECT category FROM products WHERE id = %s",
                (row.product_id,)
            )
            result = cursor.fetchone()
            
            # Use yield to return results lazily (memory efficient)
            yield (row.product_id, row.amount, result[0] if result else None)
            
    finally:
        # CLEANUP: Close connection ONCE at end of partition
        cursor.close()
        conn.close()

# result = df.rdd.mapPartitions(good_lookup_with_map_partitions)  # ✅ DO THIS!


# ═══════════════════════════════════════════════════════════════
# EVEN BETTER: Batch Processing within Partition
# ═══════════════════════════════════════════════════════════════

def batch_lookup_with_map_partitions(iterator, batch_size=1000):
    """
    ✅ OPTIMAL: Batch queries within partition
    Instead of 1M individual queries → ~1000 batch queries
    """
    conn = psycopg2.connect(
        host="db.example.com",
        database="lookup_db",
        user="user",
        password="pass"
    )
    cursor = conn.cursor()
    
    try:
        batch = []
        batch_ids = []
        
        for row in iterator:
            batch.append(row)
            batch_ids.append(row.product_id)
            
            if len(batch) >= batch_size:
                # Batch query - much more efficient!
                cursor.execute(
                    "SELECT id, category FROM products WHERE id = ANY(%s)",
                    (batch_ids,)
                )
                lookup_dict = dict(cursor.fetchall())
                
                for r in batch:
                    yield (r.product_id, r.amount, lookup_dict.get(r.product_id))
                
                batch = []
                batch_ids = []
        
        # Process remaining records
        if batch:
            cursor.execute(
                "SELECT id, category FROM products WHERE id = ANY(%s)",
                (batch_ids,)
            )
            lookup_dict = dict(cursor.fetchall())
            
            for r in batch:
                yield (r.product_id, r.amount, lookup_dict.get(r.product_id))
                
    finally:
        cursor.close()
        conn.close()
```

**Step 4: Implemented API Call Batching Pattern**

```python
import requests
from typing import Iterator, List, Tuple

# ═══════════════════════════════════════════════════════════════
# API CALL PATTERN: Batch requests with mapPartitions()
# ═══════════════════════════════════════════════════════════════

def create_api_enricher(api_endpoint: str, batch_size: int = 100):
    """
    Factory function that creates an API enrichment processor.
    Uses mapPartitions for efficient batching.
    """
    
    def enrich_partition(iterator: Iterator) -> Iterator:
        """
        Process partition with batched API calls.
        
        Instead of 1M API calls (one per record),
        makes ~10K API calls (batches of 100).
        """
        # Create session ONCE per partition (connection reuse)
        session = requests.Session()
        session.headers.update({'Authorization': 'Bearer TOKEN'})
        
        try:
            batch = []
            
            for row in iterator:
                batch.append(row)
                
                if len(batch) >= batch_size:
                    # Make single API call for entire batch
                    enriched = call_api_batch(session, api_endpoint, batch)
                    
                    for result in enriched:
                        yield result
                    
                    batch = []
            
            # Process remaining
            if batch:
                enriched = call_api_batch(session, api_endpoint, batch)
                for result in enriched:
                    yield result
                    
        finally:
            session.close()
    
    return enrich_partition


def call_api_batch(session: requests.Session, endpoint: str, 
                   batch: List) -> List[Tuple]:
    """Make batched API call"""
    
    # Prepare batch request
    payload = {
        "items": [{"id": row.id, "data": row.data} for row in batch]
    }
    
    response = session.post(endpoint, json=payload)
    response.raise_for_status()
    
    results = response.json()["results"]
    
    # Combine original data with API response
    enriched = []
    for row, api_result in zip(batch, results):
        enriched.append((
            row.id,
            row.data,
            api_result.get("enriched_field"),
            api_result.get("score")
        ))
    
    return enriched


# Usage
api_enricher = create_api_enricher(
    api_endpoint="https://api.example.com/enrich",
    batch_size=100
)

enriched_rdd = df.rdd.mapPartitions(api_enricher)
```

**Step 5: Implemented ML Model Loading Pattern**

```python
# ═══════════════════════════════════════════════════════════════
# ML MODEL PATTERN: Load once per partition
# ═══════════════════════════════════════════════════════════════

def create_ml_predictor(model_path: str):
    """
    Factory function for ML predictions using mapPartitions.
    Model is loaded ONCE per partition, not per record.
    """
    
    def predict_partition(iterator: Iterator) -> Iterator:
        """
        Load model once, predict for all records in partition.
        """
        import joblib
        import numpy as np
        
        # SETUP: Load model ONCE at partition start
        # This might take 5-10 seconds, but only happens once per partition!
        model = joblib.load(model_path)
        
        # Option 1: Stream predictions (memory efficient)
        for row in iterator:
            features = np.array([row.feature1, row.feature2, row.feature3])
            prediction = model.predict([features])[0]
            yield (row.id, prediction)
        
        # Option 2: Batch predictions (faster for some models)
        # See batch version below
    
    return predict_partition


def create_batch_ml_predictor(model_path: str, batch_size: int = 10000):
    """
    Batch predictions for maximum throughput.
    Many ML models are vectorized and predict faster in batches.
    """
    
    def predict_partition(iterator: Iterator) -> Iterator:
        import joblib
        import numpy as np
        
        # Load model once
        model = joblib.load(model_path)
        
        batch = []
        batch_ids = []
        
        for row in iterator:
            batch.append([row.feature1, row.feature2, row.feature3])
            batch_ids.append(row.id)
            
            if len(batch) >= batch_size:
                # Vectorized prediction - MUCH faster!
                features = np.array(batch)
                predictions = model.predict(features)
                
                for id_, pred in zip(batch_ids, predictions):
                    yield (id_, float(pred))
                
                batch = []
                batch_ids = []
        
        # Process remaining
        if batch:
            features = np.array(batch)
            predictions = model.predict(features)
            
            for id_, pred in zip(batch_ids, predictions):
                yield (id_, float(pred))
    
    return predict_partition


# Usage
predictor = create_batch_ml_predictor("/models/xgboost_model.joblib")
predictions_rdd = df.rdd.mapPartitions(predictor)

# Convert back to DataFrame
schema = StructType([
    StructField("id", LongType()),
    StructField("prediction", DoubleType())
])
predictions_df = spark.createDataFrame(predictions_rdd, schema)
```

**Step 6: Memory-Efficient Processing with Generators**

```python
# ═══════════════════════════════════════════════════════════════
# MEMORY EFFICIENCY: Generators with mapPartitions()
# ═══════════════════════════════════════════════════════════════

"""
KEY INSIGHT: mapPartitions with 'yield' is memory efficient!

When you use 'yield' (generator), Spark processes records lazily:
- Only one record in memory at a time (streaming)
- No need to load entire partition into memory
- Prevents OOM on large partitions

When you use 'return list(...)':
- Entire partition materialized in memory
- Can cause OOM on large partitions
"""

# ✅ GOOD: Using yield (streaming, memory efficient)
def memory_efficient_processor(iterator):
    """Processes one record at a time - O(1) memory"""
    for row in iterator:
        result = expensive_computation(row)
        yield result  # Generator - lazy evaluation


# ❌ BAD: Collecting into list (memory inefficient)
def memory_inefficient_processor(iterator):
    """Loads entire partition into memory - O(n) memory"""
    results = []
    for row in iterator:
        result = expensive_computation(row)
        results.append(result)  # Building list in memory!
    return results  # Returns entire list


# ═══════════════════════════════════════════════════════════════
# TRACKING PARTITION METRICS
# ═══════════════════════════════════════════════════════════════

def process_with_metrics(iterator):
    """
    Process partition while collecting metrics.
    Demonstrates per-partition state management.
    """
    # Per-partition counters
    record_count = 0
    error_count = 0
    total_value = 0.0
    
    for row in iterator:
        record_count += 1
        
        try:
            # Process record
            result = process_record(row)
            total_value += result.value
            yield result
            
        except Exception as e:
            error_count += 1
            # Log error but continue
            yield create_error_record(row, str(e))
    
    # At end of partition, you could log metrics
    # Note: Use accumulators for cross-partition aggregation
    print(f"Partition processed: {record_count} records, "
          f"{error_count} errors, total value: {total_value}")


# ═══════════════════════════════════════════════════════════════
# PRESERVES PARTITIONING: mapPartitionsWithIndex()
# ═══════════════════════════════════════════════════════════════

def process_with_partition_id(partition_id, iterator):
    """
    Process partition with access to partition ID.
    Useful for:
    - Partition-specific logging
    - Writing to partition-specific files
    - Debugging which partition failed
    """
    print(f"Processing partition {partition_id}")
    
    record_count = 0
    for row in iterator:
        record_count += 1
        yield (partition_id, row.id, row.value * 2)
    
    print(f"Partition {partition_id}: processed {record_count} records")

# Usage
result = rdd.mapPartitionsWithIndex(process_with_partition_id)
```

**Step 7: Created Comparison Benchmark**

```python
from pyspark.sql import SparkSession
import time

def benchmark_map_vs_map_partitions(spark, num_records=1_000_000):
    """
    Benchmark demonstrating when mapPartitions wins.
    """
    
    # Create test data
    df = spark.range(num_records).withColumnRenamed("id", "record_id")
    rdd = df.rdd
    
    # Simulate expensive setup (like opening DB connection)
    setup_time_ms = 50  # 50ms to create connection
    
    # ═══════════════════════════════════════════════════════════
    # BENCHMARK 1: Simple transformation (no setup cost)
    # ═══════════════════════════════════════════════════════════
    
    print("=" * 60)
    print("BENCHMARK 1: Simple transformation (no setup)")
    print("=" * 60)
    
    # map() version
    start = time.time()
    result1 = rdd.map(lambda row: row.record_id * 2).count()
    map_time_simple = time.time() - start
    
    # mapPartitions() version
    def simple_transform_partition(iterator):
        for row in iterator:
            yield row.record_id * 2
    
    start = time.time()
    result2 = rdd.mapPartitions(simple_transform_partition).count()
    mp_time_simple = time.time() - start
    
    print(f"map():            {map_time_simple:.2f}s")
    print(f"mapPartitions():  {mp_time_simple:.2f}s")
    print(f"Winner: {'map()' if map_time_simple < mp_time_simple else 'mapPartitions()' if mp_time_simple < map_time_simple else 'Tie'}")
    # Usually similar - no setup cost to amortize
    
    # ═══════════════════════════════════════════════════════════
    # BENCHMARK 2: With expensive setup (simulating DB connection)
    # ═══════════════════════════════════════════════════════════
    
    print("\n" + "=" * 60)
    print("BENCHMARK 2: With expensive setup (simulating DB connection)")
    print("=" * 60)
    
    # map() version - setup per record
    def map_with_setup(row):
        time.sleep(setup_time_ms / 1000)  # Simulate connection setup
        return row.record_id * 2
    
    # mapPartitions() version - setup per partition
    def partition_with_setup(iterator):
        time.sleep(setup_time_ms / 1000)  # Simulate connection setup ONCE
        for row in iterator:
            yield row.record_id * 2
    
    # Use smaller dataset for demo (otherwise map() takes forever)
    small_rdd = spark.range(1000).rdd
    num_partitions = small_rdd.getNumPartitions()
    
    start = time.time()
    result3 = small_rdd.map(map_with_setup).count()
    map_time_setup = time.time() - start
    
    start = time.time()
    result4 = small_rdd.mapPartitions(partition_with_setup).count()
    mp_time_setup = time.time() - start
    
    print(f"map() (1K records, 50ms setup each):         {map_time_setup:.2f}s")
    print(f"mapPartitions() ({num_partitions} partitions, 50ms setup each): {mp_time_setup:.2f}s")
    print(f"Speedup: {map_time_setup / mp_time_setup:.1f}x")
    
    # Calculate projected times for full dataset
    projected_map = (map_time_setup / 1000) * num_records
    projected_mp = mp_time_setup * (num_records / 1000)
    
    print(f"\nProjected for {num_records:,} records:")
    print(f"map():            {projected_map:.1f}s ({projected_map/3600:.1f} hours)")
    print(f"mapPartitions():  {projected_mp:.1f}s ({projected_mp/60:.1f} minutes)")


# Results table
"""
BENCHMARK RESULTS SUMMARY:
═══════════════════════════════════════════════════════════════════

| Scenario                  | map()        | mapPartitions() | Winner           |
|---------------------------|--------------|-----------------|------------------|
| Simple transform          | ~Equal       | ~Equal          | Tie              |
| With 50ms setup per call  | 50,000 sec   | 10 sec          | mapPartitions()  |
| DB connection (real)      | Hours        | Minutes         | mapPartitions()  |
| ML model loading          | Impractical  | Fast            | mapPartitions()  |
| API calls (batched)       | 200K calls   | 2K calls        | mapPartitions()  |

KEY INSIGHT: 
- No setup cost → Use either (map() is simpler)
- Any setup cost → Use mapPartitions() and amortize over partition
"""
```

**Step 8: Common Pitfalls and Best Practices**

```python
# ═══════════════════════════════════════════════════════════════
# PITFALL 1: Not using generators (yield)
# ═══════════════════════════════════════════════════════════════

# ❌ BAD: Collecting into list can cause OOM
def bad_collect_list(iterator):
    results = []
    for row in iterator:
        results.append(process(row))
    return results  # Entire partition in memory!

# ✅ GOOD: Using generator (yield)
def good_use_generator(iterator):
    for row in iterator:
        yield process(row)  # Stream one at a time


# ═══════════════════════════════════════════════════════════════
# PITFALL 2: Not closing resources
# ═══════════════════════════════════════════════════════════════

# ❌ BAD: Resources may leak if exception occurs
def bad_no_cleanup(iterator):
    conn = create_connection()
    for row in iterator:
        yield process(row, conn)
    conn.close()  # Never reached if exception!

# ✅ GOOD: Using try/finally or context manager
def good_with_cleanup(iterator):
    conn = create_connection()
    try:
        for row in iterator:
            yield process(row, conn)
    finally:
        conn.close()  # Always called!


# ═══════════════════════════════════════════════════════════════
# PITFALL 3: Ignoring empty partitions
# ═══════════════════════════════════════════════════════════════

# ❌ BAD: Creates connection even for empty partition
def bad_empty_partition(iterator):
    conn = create_connection()  # Wasteful if partition is empty!
    try:
        for row in iterator:
            yield process(row, conn)
    finally:
        conn.close()

# ✅ GOOD: Check if partition has data first
def good_check_empty(iterator):
    # Peek at first element
    first = next(iterator, None)
    
    if first is None:
        return  # Empty partition, skip connection
    
    conn = create_connection()
    try:
        yield process(first, conn)  # Don't forget first element!
        for row in iterator:
            yield process(row, conn)
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════
# PITFALL 4: Using mapPartitions when map() is simpler
# ═══════════════════════════════════════════════════════════════

# ❌ OVER-ENGINEERED: mapPartitions for simple transform
def over_engineered(iterator):
    for row in iterator:
        yield row.value * 2

# ✅ SIMPLER: Just use map()
rdd.map(lambda row: row.value * 2)  # Cleaner, same performance


# ═══════════════════════════════════════════════════════════════
# BEST PRACTICE: Factory function pattern
# ═══════════════════════════════════════════════════════════════

def create_partition_processor(config):
    """
    Factory function pattern for mapPartitions.
    Allows passing configuration without closure issues.
    """
    # Config is captured in closure (must be serializable!)
    db_host = config['db_host']
    batch_size = config['batch_size']
    
    def process_partition(iterator):
        conn = connect_to_db(db_host)
        try:
            batch = []
            for row in iterator:
                batch.append(row)
                if len(batch) >= batch_size:
                    results = process_batch(conn, batch)
                    for r in results:
                        yield r
                    batch = []
            if batch:
                for r in process_batch(conn, batch):
                    yield r
        finally:
            conn.close()
    
    return process_partition

# Usage
processor = create_partition_processor({
    'db_host': 'db.example.com',
    'batch_size': 1000
})
result = rdd.mapPartitions(processor)
```

#### Result:

| Metric | Using map() | Using mapPartitions() | Improvement |
|--------|-------------|----------------------|-------------|
| DB Connections | 200,000,000 | 200 | 1,000,000x reduction |
| Pipeline Runtime | 8 hours | 45 minutes | 10x faster |
| Connection Pool Errors | Frequent | Zero | Eliminated |
| DB Server Load | 100% (overwhelmed) | 5% | 20x reduction |
| API Calls (batched) | 200M individual | 2M batched | 100x reduction |

### Visual Summary: map() vs mapPartitions()

```
                    WHEN TO USE WHICH?
                    
┌─────────────────────────────────────────────────────────────────┐
│                                                                  │
│                       DECISION TREE                             │
│                                                                  │
│              Does your function need setup?                      │
│              (DB connection, model loading, etc.)                │
│                           │                                      │
│              ┌────────────┴────────────┐                        │
│              │                         │                         │
│              NO                       YES                        │
│              │                         │                         │
│              ▼                         ▼                         │
│        ┌─────────┐              ┌──────────────┐                │
│        │ map()   │              │mapPartitions()│                │
│        │         │              │              │                │
│        │ Simpler │              │ Amortize     │                │
│        │ code    │              │ setup cost   │                │
│        └─────────┘              └──────────────┘                │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘


                    EXECUTION MODEL COMPARISON
                    
  map()                              mapPartitions()
  ─────                              ────────────────
  
  Partition                          Partition
  ┌─────────┐                        ┌─────────────────┐
  │ Row 1 ──┼─► func() ─► Out 1      │ Setup (once)    │
  │ Row 2 ──┼─► func() ─► Out 2      │ ┌─────────────┐ │
  │ Row 3 ──┼─► func() ─► Out 3      │ │ Row 1 ──────┼─┼─► Out 1
  │   ...   │     ...                │ │ Row 2 ──────┼─┼─► Out 2
  │ Row N ──┼─► func() ─► Out N      │ │ Row 3 ──────┼─┼─► Out 3
  └─────────┘                        │ │   ...       │ │
                                     │ │ Row N ──────┼─┼─► Out N
  N function calls                   │ └─────────────┘ │
  N setups (if any)                  │ Cleanup (once)  │
                                     └─────────────────┘
                                     
                                     1 function call
                                     1 setup


                    USE CASES SUMMARY
                    
┌─────────────────────────────────────────────────────────────────┐
│                                                                  │
│  USE map():                    USE mapPartitions():              │
│  ──────────                    ────────────────────              │
│  • x * 2                       • Database lookups                │
│  • str.upper()                 • API calls (batched)             │
│  • Simple transforms           • ML model predictions            │
│  • No external resources       • File I/O operations            │
│  • Pure functions              • Connection pooling              │
│                                • Heavy object initialization    │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘


                    MEMORY PATTERN
                    
  Using yield (GOOD):              Using return list (BAD):
  ───────────────────              ─────────────────────────
  
  Memory: O(1)                     Memory: O(n)
  
  ┌─────┐                          ┌─────────────────────┐
  │  ●  │ One record               │ ● ● ● ● ● ● ● ● ● ● │
  └─────┘ at a time                │ ● ● ● ● ● ● ● ● ● ● │
                                   │ Entire partition    │
                                   └─────────────────────┘
  
  def good(iter):                  def bad(iter):
      for r in iter:                   results = []
          yield process(r)             for r in iter:
                                           results.append(process(r))
                                       return results  # OOM risk!
```

### Interview Answer:

> "I use `mapPartitions()` instead of `map()` when there's expensive setup or teardown per operation - like database connections, API clients, or ML model loading. With `map()`, the function is called once per record, so if I have 1 million records and each needs a database connection, that's 1 million connections. With `mapPartitions()`, the function is called once per partition - I create the connection once, process all records, then close it. For 200 partitions with 1M records each, that's 200 connections instead of 200 million. I also use it for batching - instead of 200M individual API calls, I batch 100 records per call and make 2M calls. The key pattern is: setup resources at partition start, process all records with `yield` (for memory efficiency), and cleanup in a `finally` block. This pattern reduced our enrichment pipeline from 8 hours to 45 minutes and eliminated database connection pool exhaustion. For simple transformations with no setup cost, I stick with `map()` for code simplicity - there's no performance benefit to `mapPartitions()` without setup overhead to amortize."

---

## 21. Designing a PySpark Pipeline for Near-Real-Time Ingestion (STAR Format)

### Question: How do you design a PySpark pipeline for near-real-time ingestion?

### STAR Format Answer:

#### Situation:
"Our analytics platform needed to process clickstream data from 50M daily active users for real-time dashboards and fraud detection. The existing batch pipeline ran every 4 hours, meaning dashboards were always stale and fraud was detected too late - after transactions completed. Business required data freshness under 5 minutes (near-real-time), with exactly-once semantics, fault tolerance, and ability to handle 100K events/second peak load. The data came from Kafka with a schema that evolved frequently."

#### Task:
"Design and implement a near-real-time ingestion pipeline using Spark Structured Streaming that could process events within 5 minutes of generation, handle schema evolution gracefully, ensure exactly-once delivery to Delta Lake, support both streaming analytics and historical batch queries, and scale to 10x current load."

#### Action:

**Step 1: Designed the Architecture**

```
NEAR-REAL-TIME PIPELINE ARCHITECTURE:
                                                                    
┌─────────────────────────────────────────────────────────────────────────┐
│                           DATA SOURCES                                   │
├─────────────────────────────────────────────────────────────────────────┤
│  Mobile App    Web App     IoT Devices    Backend Services              │
│      │            │            │               │                        │
│      └────────────┴────────────┴───────────────┘                        │
│                           │                                              │
│                           ▼                                              │
│              ┌────────────────────────┐                                 │
│              │     Apache Kafka        │  ← Event streaming backbone    │
│              │   (Partitioned Topics)  │    100K events/sec             │
│              └───────────┬────────────┘                                 │
│                          │                                              │
└──────────────────────────┼──────────────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    SPARK STRUCTURED STREAMING                            │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌─────────────┐     ┌─────────────┐     ┌─────────────┐               │
│  │   Bronze    │────▶│   Silver    │────▶│    Gold     │               │
│  │   Layer     │     │   Layer     │     │   Layer     │               │
│  │             │     │             │     │             │               │
│  │ Raw events  │     │ Cleaned,    │     │ Aggregated  │               │
│  │ as-is       │     │ validated   │     │ analytics   │               │
│  └─────────────┘     └─────────────┘     └─────────────┘               │
│         │                   │                   │                       │
│         ▼                   ▼                   ▼                       │
│  ┌─────────────┐     ┌─────────────┐     ┌─────────────┐               │
│  │ Delta Lake  │     │ Delta Lake  │     │ Delta Lake  │               │
│  │ (append)    │     │ (upsert)    │     │ (aggregate) │               │
│  └─────────────┘     └─────────────┘     └─────────────┘               │
│                                                                          │
│  Checkpoints ─────────────────────────────────────────────▶ HDFS/S3    │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                       CONSUMERS                                          │
├─────────────────────────────────────────────────────────────────────────┤
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐    │
│  │ Real-time   │  │   Fraud     │  │   ML        │  │   Batch     │    │
│  │ Dashboards  │  │  Detection  │  │ Training    │  │  Analytics  │    │
│  │ (5 min lag) │  │  (2 min)    │  │ (hourly)    │  │  (daily)    │    │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘    │
└─────────────────────────────────────────────────────────────────────────┘
```

**Step 2: Implemented Bronze Layer (Raw Ingestion)**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

# Initialize Spark with streaming optimizations
spark = SparkSession.builder \
    .appName("NearRealTimeIngestion") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.sql.streaming.schemaInference", "true") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.shuffle.partitions", "auto") \
    .getOrCreate()

# ═══════════════════════════════════════════════════════════════
# BRONZE LAYER: Raw Event Ingestion from Kafka
# ═══════════════════════════════════════════════════════════════

def create_bronze_stream():
    """
    Bronze layer: Ingest raw events with minimal transformation.
    Store exactly as received for full auditability.
    """
    
    # Read from Kafka
    kafka_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka1:9092,kafka2:9092,kafka3:9092") \
        .option("subscribe", "clickstream,transactions,user_events") \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 100000) \
        .option("kafka.security.protocol", "SASL_SSL") \
        .option("kafka.sasl.mechanism", "PLAIN") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Add metadata and preserve raw data
    bronze_df = kafka_stream \
        .withColumn("raw_value", F.col("value").cast("string")) \
        .withColumn("ingestion_timestamp", F.current_timestamp()) \
        .withColumn("kafka_topic", F.col("topic")) \
        .withColumn("kafka_partition", F.col("partition")) \
        .withColumn("kafka_offset", F.col("offset")) \
        .withColumn("kafka_timestamp", F.col("timestamp")) \
        .withColumn("processing_date", F.to_date("ingestion_timestamp")) \
        .select(
            "kafka_topic",
            "kafka_partition", 
            "kafka_offset",
            "kafka_timestamp",
            "raw_value",
            "ingestion_timestamp",
            "processing_date"
        )
    
    return bronze_df


def write_bronze_stream(bronze_df):
    """
    Write bronze layer to Delta Lake with exactly-once semantics.
    """
    
    bronze_query = bronze_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "/checkpoints/bronze") \
        .option("mergeSchema", "true") \
        .partitionBy("processing_date", "kafka_topic") \
        .trigger(processingTime="30 seconds") \
        .start("/delta/bronze/events")
    
    return bronze_query
```

**Step 3: Implemented Silver Layer (Cleaned & Validated)**

```python
# ═══════════════════════════════════════════════════════════════
# SILVER LAYER: Parse, Validate, Clean
# ═══════════════════════════════════════════════════════════════

# Define expected schema (flexible for evolution)
event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("properties", MapType(StringType(), StringType()), True),
    StructField("device", StructType([
        StructField("type", StringType(), True),
        StructField("os", StringType(), True),
        StructField("browser", StringType(), True)
    ]), True),
    StructField("geo", StructType([
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("ip", StringType(), True)
    ]), True)
])


def create_silver_stream():
    """
    Silver layer: Read from Bronze, parse JSON, validate, clean.
    Route bad records to quarantine.
    """
    
    # Read from Bronze Delta table as stream
    bronze_stream = spark.readStream \
        .format("delta") \
        .option("ignoreChanges", "true") \
        .load("/delta/bronze/events")
    
    # Parse JSON with schema, handle malformed records
    parsed_df = bronze_stream \
        .withColumn(
            "parsed_event",
            F.from_json(F.col("raw_value"), event_schema)
        ) \
        .withColumn(
            "is_valid",
            F.col("parsed_event").isNotNull() & 
            F.col("parsed_event.event_id").isNotNull() &
            F.col("parsed_event.user_id").isNotNull()
        )
    
    # Valid records
    valid_df = parsed_df.filter(F.col("is_valid")) \
        .select(
            F.col("parsed_event.event_id").alias("event_id"),
            F.col("parsed_event.user_id").alias("user_id"),
            F.col("parsed_event.event_type").alias("event_type"),
            F.col("parsed_event.event_timestamp").alias("event_timestamp"),
            F.col("parsed_event.properties").alias("properties"),
            F.col("parsed_event.device").alias("device"),
            F.col("parsed_event.geo").alias("geo"),
            F.col("ingestion_timestamp"),
            F.col("kafka_topic"),
            F.col("kafka_offset"),
            F.to_date("parsed_event.event_timestamp").alias("event_date")
        )
    
    # Invalid records to quarantine
    invalid_df = parsed_df.filter(~F.col("is_valid")) \
        .select(
            F.col("raw_value"),
            F.col("ingestion_timestamp"),
            F.col("kafka_topic"),
            F.col("kafka_offset"),
            F.lit("parse_error").alias("error_type")
        )
    
    return valid_df, invalid_df


def write_silver_stream(valid_df, invalid_df):
    """
    Write valid records to Silver, invalid to Quarantine.
    Use Delta Lake MERGE for deduplication.
    """
    
    # Write valid to Silver (with deduplication)
    silver_query = valid_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "/checkpoints/silver") \
        .partitionBy("event_date", "event_type") \
        .trigger(processingTime="30 seconds") \
        .foreachBatch(upsert_to_silver) \
        .start()
    
    # Write invalid to Quarantine
    quarantine_query = invalid_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "/checkpoints/quarantine") \
        .trigger(processingTime="60 seconds") \
        .start("/delta/quarantine/events")
    
    return silver_query, quarantine_query


def upsert_to_silver(batch_df, batch_id):
    """
    Upsert micro-batch to Silver table (deduplication).
    Handles late arrivals and updates.
    """
    
    if batch_df.isEmpty():
        return
    
    silver_table = DeltaTable.forPath(spark, "/delta/silver/events")
    
    # Deduplicate within batch first
    deduped_batch = batch_df.dropDuplicates(["event_id"])
    
    # Upsert to Silver
    silver_table.alias("target") \
        .merge(
            deduped_batch.alias("source"),
            "target.event_id = source.event_id"
        ) \
        .whenMatchedUpdate(
            condition="source.event_timestamp > target.event_timestamp",
            set={
                "event_type": "source.event_type",
                "properties": "source.properties",
                "device": "source.device",
                "geo": "source.geo",
                "ingestion_timestamp": "source.ingestion_timestamp"
            }
        ) \
        .whenNotMatchedInsertAll() \
        .execute()
```

**Step 4: Implemented Gold Layer (Aggregated Analytics)**

```python
# ═══════════════════════════════════════════════════════════════
# GOLD LAYER: Real-Time Aggregations
# ═══════════════════════════════════════════════════════════════

def create_gold_aggregations():
    """
    Gold layer: Real-time aggregations for dashboards.
    Multiple aggregation windows for different use cases.
    """
    
    # Read from Silver as stream
    silver_stream = spark.readStream \
        .format("delta") \
        .option("ignoreChanges", "true") \
        .load("/delta/silver/events")
    
    # Add watermark for late data handling
    events_with_watermark = silver_stream \
        .withWatermark("event_timestamp", "10 minutes")
    
    # ─────────────────────────────────────────────────────────
    # Aggregation 1: Real-time metrics (1-minute tumbling window)
    # ─────────────────────────────────────────────────────────
    
    realtime_metrics = events_with_watermark \
        .groupBy(
            F.window("event_timestamp", "1 minute"),
            "event_type"
        ) \
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.count(F.when(F.col("device.type") == "mobile", 1)).alias("mobile_count"),
            F.count(F.when(F.col("device.type") == "desktop", 1)).alias("desktop_count")
        ) \
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "event_type",
            "event_count",
            "unique_users",
            "mobile_count",
            "desktop_count"
        )
    
    # ─────────────────────────────────────────────────────────
    # Aggregation 2: Sliding window for trend detection
    # ─────────────────────────────────────────────────────────
    
    trend_metrics = events_with_watermark \
        .groupBy(
            F.window("event_timestamp", "5 minutes", "1 minute"),  # Sliding
            "event_type",
            F.col("geo.country").alias("country")
        ) \
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users")
        )
    
    # ─────────────────────────────────────────────────────────
    # Aggregation 3: Session-based metrics
    # ─────────────────────────────────────────────────────────
    
    session_metrics = events_with_watermark \
        .groupBy(
            F.session_window("event_timestamp", "30 minutes"),  # Session window
            "user_id"
        ) \
        .agg(
            F.count("*").alias("events_in_session"),
            F.min("event_timestamp").alias("session_start"),
            F.max("event_timestamp").alias("session_end"),
            F.collect_set("event_type").alias("event_types")
        ) \
        .withColumn(
            "session_duration_seconds",
            F.unix_timestamp("session_end") - F.unix_timestamp("session_start")
        )
    
    return realtime_metrics, trend_metrics, session_metrics


def write_gold_streams(realtime_metrics, trend_metrics, session_metrics):
    """Write aggregations to Gold layer with appropriate output modes."""
    
    # Real-time metrics - Update mode for dashboards
    realtime_query = realtime_metrics.writeStream \
        .format("delta") \
        .outputMode("update") \
        .option("checkpointLocation", "/checkpoints/gold/realtime") \
        .trigger(processingTime="30 seconds") \
        .foreachBatch(upsert_realtime_metrics) \
        .start()
    
    # Trend metrics - Append after watermark
    trend_query = trend_metrics.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "/checkpoints/gold/trends") \
        .partitionBy("country") \
        .trigger(processingTime="1 minute") \
        .start("/delta/gold/trends")
    
    # Session metrics - Append completed sessions
    session_query = session_metrics.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "/checkpoints/gold/sessions") \
        .trigger(processingTime="2 minutes") \
        .start("/delta/gold/sessions")
    
    return realtime_query, trend_query, session_query


def upsert_realtime_metrics(batch_df, batch_id):
    """Upsert real-time metrics for dashboard consumption."""
    
    if batch_df.isEmpty():
        return
    
    metrics_table = DeltaTable.forPath(spark, "/delta/gold/realtime_metrics")
    
    metrics_table.alias("target") \
        .merge(
            batch_df.alias("source"),
            """target.window_start = source.window_start 
               AND target.event_type = source.event_type"""
        ) \
        .whenMatchedUpdateAll() \
        .whenNotMatchedInsertAll() \
        .execute()
```

**Step 5: Implemented Trigger Strategies**

```python
# ═══════════════════════════════════════════════════════════════
# TRIGGER STRATEGIES FOR DIFFERENT LATENCY REQUIREMENTS
# ═══════════════════════════════════════════════════════════════

"""
TRIGGER OPTIONS COMPARISON:
═══════════════════════════════════════════════════════════════════

┌──────────────────────────┬──────────────┬────────────────────────┐
│ Trigger                  │ Latency      │ Use Case               │
├──────────────────────────┼──────────────┼────────────────────────┤
│ processingTime="10 sec"  │ 10-20 sec    │ Near-real-time ETL     │
│ processingTime="1 minute"│ 1-2 min      │ Standard streaming     │
│ availableNow()           │ Batch-like   │ Catch-up processing    │
│ once()                   │ One batch    │ Testing, backfill      │
│ continuous="1 second"    │ ~1 sec       │ Lowest latency*        │
└──────────────────────────┴──────────────┴────────────────────────┘

* Continuous processing has limitations (no aggregations, limited sources)
"""

def configure_streaming_triggers():
    """Different trigger configurations for different SLAs."""
    
    # ─────────────────────────────────────────────────────────
    # Option 1: Micro-batch (most common, reliable)
    # ─────────────────────────────────────────────────────────
    
    # Fixed interval - process every 30 seconds
    query_fixed = df.writeStream \
        .trigger(processingTime="30 seconds") \
        .start()
    
    # ─────────────────────────────────────────────────────────
    # Option 2: As fast as possible (for catch-up)
    # ─────────────────────────────────────────────────────────
    
    # Process as soon as previous batch completes
    query_asap = df.writeStream \
        .trigger(processingTime="0 seconds") \
        .start()
    
    # ─────────────────────────────────────────────────────────
    # Option 3: Available now (for hybrid batch/streaming)
    # ─────────────────────────────────────────────────────────
    
    # Process all available data, then stop
    query_available = df.writeStream \
        .trigger(availableNow=True) \
        .start()
    
    # Wait for completion (useful for orchestrated pipelines)
    query_available.awaitTermination()
    
    # ─────────────────────────────────────────────────────────
    # Option 4: Continuous processing (experimental, lowest latency)
    # ─────────────────────────────────────────────────────────
    
    # ~1 second latency, but limited operations supported
    query_continuous = df.writeStream \
        .trigger(continuous="1 second") \
        .start()
```

**Step 6: Implemented Fault Tolerance & Monitoring**

```python
# ═══════════════════════════════════════════════════════════════
# FAULT TOLERANCE & MONITORING
# ═══════════════════════════════════════════════════════════════

class StreamingMonitor:
    """Monitor streaming queries for health and performance."""
    
    def __init__(self, spark):
        self.spark = spark
        self.queries = {}
    
    def register_query(self, name, query):
        """Register a query for monitoring."""
        self.queries[name] = query
    
    def get_all_metrics(self):
        """Get metrics for all registered queries."""
        metrics = {}
        
        for name, query in self.queries.items():
            if query.isActive:
                progress = query.lastProgress
                if progress:
                    metrics[name] = {
                        "status": "RUNNING",
                        "batch_id": progress.get("batchId"),
                        "input_rows_per_second": progress.get("inputRowsPerSecond"),
                        "processed_rows_per_second": progress.get("processedRowsPerSecond"),
                        "batch_duration_ms": progress.get("batchDuration"),
                        "num_input_rows": progress.get("numInputRows"),
                        "sources": progress.get("sources"),
                        "sink": progress.get("sink")
                    }
                    
                    # Check for processing lag
                    if progress.get("inputRowsPerSecond", 0) > 0:
                        input_rate = progress["inputRowsPerSecond"]
                        process_rate = progress.get("processedRowsPerSecond", 0)
                        if process_rate < input_rate * 0.8:
                            metrics[name]["warning"] = "Processing lag detected!"
            else:
                exception = query.exception()
                metrics[name] = {
                    "status": "STOPPED",
                    "error": str(exception) if exception else None
                }
        
        return metrics
    
    def setup_alerting(self, alert_callback):
        """Setup alerting for query failures."""
        
        def check_queries():
            import time
            while True:
                for name, query in self.queries.items():
                    if not query.isActive:
                        exception = query.exception()
                        alert_callback(
                            f"Query {name} stopped! Error: {exception}"
                        )
                time.sleep(60)
        
        import threading
        monitor_thread = threading.Thread(target=check_queries, daemon=True)
        monitor_thread.start()


# Streaming listener for custom metrics
class CustomStreamingListener:
    """Custom listener for detailed streaming metrics."""
    
    def onQueryStarted(self, event):
        print(f"Query started: {event.id} - {event.name}")
    
    def onQueryProgress(self, event):
        progress = event.progress
        
        # Log metrics to monitoring system
        log_metrics({
            "query_id": str(event.progress.id),
            "batch_id": progress.batchId,
            "input_rows": progress.numInputRows,
            "processing_time_ms": progress.batchDuration,
            "state_rows": sum(
                op.get("numRowsTotal", 0) 
                for op in progress.stateOperators
            )
        })
    
    def onQueryTerminated(self, event):
        if event.exception:
            send_alert(f"Query terminated with error: {event.exception}")


# Graceful shutdown handling
def setup_graceful_shutdown(queries):
    """Setup graceful shutdown for streaming queries."""
    
    import signal
    import sys
    
    def shutdown_handler(signum, frame):
        print("Shutdown signal received. Stopping queries gracefully...")
        
        for name, query in queries.items():
            print(f"Stopping {name}...")
            query.stop()
        
        print("All queries stopped. Exiting.")
        sys.exit(0)
    
    signal.signal(signal.SIGTERM, shutdown_handler)
    signal.signal(signal.SIGINT, shutdown_handler)
```

**Step 7: Optimized for Performance**

```python
# ═══════════════════════════════════════════════════════════════
# PERFORMANCE OPTIMIZATIONS FOR NEAR-REAL-TIME
# ═══════════════════════════════════════════════════════════════

def get_optimized_spark_config():
    """Spark configuration optimized for streaming."""
    
    return {
        # ─────────────────────────────────────────────────────
        # Streaming-specific configs
        # ─────────────────────────────────────────────────────
        "spark.sql.streaming.stateStore.providerClass": 
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled": "true",
        "spark.sql.streaming.minBatchesToRetain": "100",
        "spark.sql.streaming.metricsEnabled": "true",
        
        # ─────────────────────────────────────────────────────
        # Kafka-specific configs
        # ─────────────────────────────────────────────────────
        "spark.sql.streaming.kafka.useDeprecatedOffsetFetching": "false",
        
        # ─────────────────────────────────────────────────────
        # Shuffle and partition configs
        # ─────────────────────────────────────────────────────
        "spark.sql.shuffle.partitions": "auto",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        
        # ─────────────────────────────────────────────────────
        # Memory configs for streaming
        # ─────────────────────────────────────────────────────
        "spark.memory.fraction": "0.6",
        "spark.memory.storageFraction": "0.3",  # Less caching, more execution
        
        # ─────────────────────────────────────────────────────
        # Delta Lake optimizations
        # ─────────────────────────────────────────────────────
        "spark.databricks.delta.optimizeWrite.enabled": "true",
        "spark.databricks.delta.autoCompact.enabled": "true",
        "spark.databricks.delta.schema.autoMerge.enabled": "true",
    }


def optimize_kafka_source(df_reader):
    """Optimize Kafka source for high throughput."""
    
    return df_reader \
        .option("kafka.fetch.min.bytes", "1") \
        .option("kafka.fetch.max.wait.ms", "500") \
        .option("kafka.max.partition.fetch.bytes", "10485760") \
        .option("maxOffsetsPerTrigger", "500000") \
        .option("minPartitions", "100")


def optimize_delta_sink():
    """Best practices for Delta Lake streaming sink."""
    
    # Write optimization: Use optimized writes
    spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
    
    # Auto-compact small files
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
    spark.conf.set("spark.databricks.delta.autoCompact.minNumFiles", "50")
    
    # Enable deletion vectors for faster merges
    spark.conf.set("spark.databricks.delta.merge.enabledDeletionVectors", "true")
```

**Step 8: Implemented Complete Pipeline Orchestration**

```python
# ═══════════════════════════════════════════════════════════════
# COMPLETE PIPELINE ORCHESTRATION
# ═══════════════════════════════════════════════════════════════

class NearRealTimePipeline:
    """
    Complete near-real-time ingestion pipeline.
    Orchestrates Bronze → Silver → Gold layers.
    """
    
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        self.queries = {}
        self.monitor = StreamingMonitor(spark)
    
    def initialize_tables(self):
        """Create Delta tables if they don't exist."""
        
        # Bronze table
        spark.sql("""
            CREATE TABLE IF NOT EXISTS delta.bronze_events (
                kafka_topic STRING,
                kafka_partition INT,
                kafka_offset LONG,
                kafka_timestamp TIMESTAMP,
                raw_value STRING,
                ingestion_timestamp TIMESTAMP,
                processing_date DATE
            )
            USING DELTA
            PARTITIONED BY (processing_date, kafka_topic)
            LOCATION '/delta/bronze/events'
        """)
        
        # Silver table
        spark.sql("""
            CREATE TABLE IF NOT EXISTS delta.silver_events (
                event_id STRING,
                user_id STRING,
                event_type STRING,
                event_timestamp TIMESTAMP,
                properties MAP<STRING, STRING>,
                device STRUCT<type: STRING, os: STRING, browser: STRING>,
                geo STRUCT<country: STRING, city: STRING, ip: STRING>,
                ingestion_timestamp TIMESTAMP,
                event_date DATE
            )
            USING DELTA
            PARTITIONED BY (event_date, event_type)
            LOCATION '/delta/silver/events'
            TBLPROPERTIES (delta.enableChangeDataFeed = true)
        """)
        
        # Gold tables
        spark.sql("""
            CREATE TABLE IF NOT EXISTS delta.gold_realtime_metrics (
                window_start TIMESTAMP,
                window_end TIMESTAMP,
                event_type STRING,
                event_count LONG,
                unique_users LONG,
                mobile_count LONG,
                desktop_count LONG
            )
            USING DELTA
            LOCATION '/delta/gold/realtime_metrics'
        """)
    
    def start(self):
        """Start all streaming queries."""
        
        print("Initializing tables...")
        self.initialize_tables()
        
        print("Starting Bronze layer...")
        bronze_df = create_bronze_stream()
        self.queries["bronze"] = write_bronze_stream(bronze_df)
        
        print("Starting Silver layer...")
        valid_df, invalid_df = create_silver_stream()
        silver_query, quarantine_query = write_silver_stream(valid_df, invalid_df)
        self.queries["silver"] = silver_query
        self.queries["quarantine"] = quarantine_query
        
        print("Starting Gold layer...")
        realtime, trends, sessions = create_gold_aggregations()
        gold_queries = write_gold_streams(realtime, trends, sessions)
        self.queries["gold_realtime"] = gold_queries[0]
        self.queries["gold_trends"] = gold_queries[1]
        self.queries["gold_sessions"] = gold_queries[2]
        
        # Register all for monitoring
        for name, query in self.queries.items():
            self.monitor.register_query(name, query)
        
        print(f"All {len(self.queries)} streaming queries started!")
        
        # Setup graceful shutdown
        setup_graceful_shutdown(self.queries)
        
        return self.queries
    
    def get_status(self):
        """Get status of all queries."""
        return self.monitor.get_all_metrics()
    
    def await_termination(self):
        """Wait for all queries (blocking)."""
        for query in self.queries.values():
            query.awaitTermination()


# Main execution
if __name__ == "__main__":
    config = {
        "kafka_brokers": "kafka1:9092,kafka2:9092",
        "checkpoint_base": "/checkpoints",
        "delta_base": "/delta"
    }
    
    pipeline = NearRealTimePipeline(spark, config)
    queries = pipeline.start()
    
    # Print status every minute
    import time
    while True:
        print("\n" + "="*60)
        print("PIPELINE STATUS")
        print("="*60)
        status = pipeline.get_status()
        for name, metrics in status.items():
            print(f"\n{name}:")
            for k, v in metrics.items():
                print(f"  {k}: {v}")
        time.sleep(60)
```

#### Result:

| Metric | Before (Batch) | After (Streaming) | Improvement |
|--------|---------------|-------------------|-------------|
| Data Freshness | 4 hours | < 2 minutes | 120x faster |
| End-to-End Latency | 4+ hours | 90 seconds | 160x faster |
| Fraud Detection | Post-transaction | Real-time | Prevented $2M/month |
| Dashboard Updates | Every 4 hours | Every minute | Always fresh |
| Throughput | N/A | 150K events/sec | Exceeds requirement |
| Exactly-Once | Manual dedup | Automatic (Delta) | Guaranteed |

### Visual Summary: Near-Real-Time Pipeline

```
                    END-TO-END LATENCY BREAKDOWN
                    
Event Generated ──┬── Kafka (10ms) ──┬── Spark Ingest (100ms) ──┐
                  │                  │                          │
                  │                  │                          ▼
                  │                  │              ┌─────────────────────┐
                  │                  │              │ Trigger Wait        │
                  │                  │              │ (0-30 seconds)      │
                  │                  │              └──────────┬──────────┘
                  │                  │                         │
                  │                  │                         ▼
                  │                  │              ┌─────────────────────┐
                  │                  │              │ Micro-batch Process │
                  │                  │              │ (10-30 seconds)     │
                  │                  │              └──────────┬──────────┘
                  │                  │                         │
                  │                  │                         ▼
                  │                  │              ┌─────────────────────┐
                  │                  │              │ Delta Write         │
                  │                  │              │ (5-10 seconds)      │
                  │                  │              └──────────┬──────────┘
                  │                  │                         │
                  └──────────────────┴─────────────────────────┘
                                    │
                    Total: 45-90 seconds end-to-end


                    MEDALLION ARCHITECTURE
                    
    ┌─────────────────────────────────────────────────────────────┐
    │                                                              │
    │   BRONZE             SILVER              GOLD                │
    │   ┌──────┐           ┌──────┐           ┌──────┐            │
    │   │ Raw  │  Parse    │Clean │  Aggregate│ Agg  │            │
    │   │ JSON │──────────▶│Valid │───────────▶│Ready │            │
    │   │      │  Validate │Dedup │  Window   │      │            │
    │   └──────┘           └──────┘           └──────┘            │
    │      │                  │                  │                 │
    │      ▼                  ▼                  ▼                 │
    │   Append            Upsert             Update               │
    │   Mode              (MERGE)            (MERGE)               │
    │                                                              │
    │   Audit Trail     Single Source      Dashboard-Ready        │
    │   Replay          of Truth           Aggregations           │
    │                                                              │
    └─────────────────────────────────────────────────────────────┘


                    TRIGGER SELECTION GUIDE
                    
    ┌─────────────────────────────────────────────────────────────┐
    │                                                              │
    │   Latency Requirement          Recommended Trigger          │
    │   ────────────────────         ───────────────────          │
    │                                                              │
    │   < 1 second                   continuous (experimental)    │
    │   1-30 seconds                 processingTime="10 seconds"  │
    │   30 sec - 2 min               processingTime="30 seconds"  │ ← Common
    │   2-5 minutes                  processingTime="1 minute"    │
    │   Catch-up/backfill            availableNow=True            │
    │                                                              │
    └─────────────────────────────────────────────────────────────┘
```

### Key Configuration Reference:

| Config | Purpose | Recommended Value |
|--------|---------|-------------------|
| `processingTime` | Micro-batch interval | "30 seconds" for NRT |
| `maxOffsetsPerTrigger` | Batch size control | 100K-500K |
| `watermark` | Late data handling | 2-10 minutes |
| `checkpointLocation` | Fault tolerance | Reliable storage (S3/HDFS) |
| `outputMode` | Result emission | append/update/complete |

### Interview Answer:

> "For near-real-time ingestion, I design a multi-layer streaming pipeline using Spark Structured Streaming with Delta Lake. The architecture follows the medallion pattern: Bronze layer ingests raw Kafka events with minimal transformation, Silver layer parses, validates, and deduplicates using Delta MERGE, and Gold layer computes windowed aggregations for dashboards. I use micro-batch triggers of 30 seconds which gives us end-to-end latency under 2 minutes - fast enough for real-time dashboards but stable enough for production. Key design decisions include: watermarks for late data (typically 10 minutes), RocksDB state store for large stateful operations, foreachBatch with Delta MERGE for exactly-once upserts, and partitioning by date for efficient queries. For fault tolerance, checkpoints on reliable storage enable exactly-once semantics and automatic recovery. I monitor input rate vs processing rate to detect lag, and use auto-scaling based on Kafka consumer lag. This pattern handled 150K events/second with sub-2-minute freshness, enabling real-time fraud detection that prevented $2M/month in losses compared to our old 4-hour batch pipeline."

---

## 22. Measuring Job Performance Using Spark Metrics and Listeners (STAR Format)

### Question: How do you measure job performance using Spark metrics and listeners?

### STAR Format Answer:

#### Situation:
"Our data platform ran 500+ Spark jobs daily, but we had no visibility into performance trends. Jobs would suddenly slow down, and we'd only discover issues when downstream dashboards were stale or SLAs were missed. The Spark UI was only available during job execution, and we had no historical data to identify regression patterns or correlate performance with code changes. Leadership needed weekly performance reports showing job health trends."

#### Task:
"Implement a comprehensive performance monitoring system using Spark's built-in metrics and custom listeners that would capture detailed execution metrics, persist them for historical analysis, enable real-time alerting on anomalies, and provide insights for optimization opportunities."

#### Action:

**Step 1: Understood Spark's Metrics Hierarchy**

```
SPARK METRICS ARCHITECTURE:

┌─────────────────────────────────────────────────────────────────────────────┐
│                          SPARK APPLICATION                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   Application                                                                │
│       │                                                                      │
│       ├── Job 1                          Job = One action() call             │
│       │     ├── Stage 1                  Stage = Set of tasks (shuffle       │
│       │     │     ├── Task 1              boundary)                          │
│       │     │     ├── Task 2             Task = Work on one partition        │
│       │     │     └── Task N                                                 │
│       │     └── Stage 2                                                      │
│       │           ├── Task 1                                                 │
│       │           └── Task N                                                 │
│       │                                                                      │
│       ├── Job 2                                                              │
│       │     └── ...                                                          │
│       └── Job N                                                              │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘


                    METRICS AVAILABLE AT EACH LEVEL:

┌─────────────┬────────────────────────────────────────────────────────────────┐
│ Level       │ Key Metrics                                                    │
├─────────────┼────────────────────────────────────────────────────────────────┤
│ Application │ Total duration, executor count, memory usage                   │
│ Job         │ Job duration, stages count, status (success/failure)           │
│ Stage       │ Input/output bytes, shuffle read/write, records processed      │
│ Task        │ GC time, executor run time, result size, spill metrics         │
└─────────────┴────────────────────────────────────────────────────────────────┘
```

**Step 2: Implemented SparkListener for Real-Time Metrics**

```python
from pyspark import SparkContext
from pyspark.sql import SparkSession
import json
import time
from datetime import datetime
from typing import Dict, List, Any
import threading

# ═══════════════════════════════════════════════════════════════
# CUSTOM SPARK LISTENER (Java/Scala interop via Py4J)
# ═══════════════════════════════════════════════════════════════

class PerformanceMetricsCollector:
    """
    Collects and aggregates Spark performance metrics.
    Uses SparkListener callbacks for real-time metric capture.
    """
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.sc = spark.sparkContext
        self.metrics = {
            "application": {},
            "jobs": {},
            "stages": {},
            "tasks": []
        }
        self.start_time = time.time()
        
    def get_application_metrics(self) -> Dict[str, Any]:
        """
        Collect application-level metrics from SparkContext.
        """
        return {
            "app_id": self.sc.applicationId,
            "app_name": self.sc.appName,
            "spark_version": self.sc.version,
            "master": self.sc.master,
            "start_time": datetime.now().isoformat(),
            "default_parallelism": self.sc.defaultParallelism,
            "executor_memory": self.spark.conf.get("spark.executor.memory", "N/A"),
            "driver_memory": self.spark.conf.get("spark.driver.memory", "N/A"),
            "num_executors": self.spark.conf.get("spark.executor.instances", "dynamic")
        }
    
    def get_status_tracker_metrics(self) -> Dict[str, Any]:
        """
        Get real-time job/stage status using StatusTracker API.
        """
        tracker = self.sc.statusTracker()
        
        # Get all active and completed job IDs
        active_jobs = tracker.getActiveJobIds()
        active_stages = tracker.getActiveStageIds()
        
        job_metrics = []
        for job_id in active_jobs:
            job_info = tracker.getJobInfo(job_id)
            if job_info:
                job_metrics.append({
                    "job_id": job_id,
                    "status": str(job_info.status),
                    "stage_ids": list(job_info.stageIds)
                })
        
        stage_metrics = []
        for stage_id in active_stages:
            stage_info = tracker.getStageInfo(stage_id)
            if stage_info:
                stage_metrics.append({
                    "stage_id": stage_id,
                    "current_attempt": stage_info.currentAttemptId,
                    "num_tasks": stage_info.numTasks,
                    "num_active_tasks": stage_info.numActiveTasks,
                    "num_completed_tasks": stage_info.numCompletedTasks,
                    "num_failed_tasks": stage_info.numFailedTasks
                })
        
        return {
            "active_jobs": job_metrics,
            "active_stages": stage_metrics,
            "total_active_jobs": len(active_jobs),
            "total_active_stages": len(active_stages)
        }
```

**Step 3: Implemented Custom SparkListener in Scala (for full access)**

```scala
// CustomMetricsListener.scala
// Compile and add to Spark classpath for full listener capabilities

import org.apache.spark.scheduler._
import org.apache.spark.executor.TaskMetrics
import scala.collection.mutable
import java.util.concurrent.ConcurrentHashMap
import com.fasterxml.jackson.databind.ObjectMapper

class CustomMetricsListener extends SparkListener {
  
  // Thread-safe storage for metrics
  private val jobMetrics = new ConcurrentHashMap[Int, JobMetrics]()
  private val stageMetrics = new ConcurrentHashMap[Int, StageMetrics]()
  private val taskMetrics = mutable.ArrayBuffer[TaskMetricsSummary]()
  private val mapper = new ObjectMapper()
  
  // ─────────────────────────────────────────────────────────
  // JOB LIFECYCLE EVENTS
  // ─────────────────────────────────────────────────────────
  
  override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
    jobMetrics.put(jobStart.jobId, JobMetrics(
      jobId = jobStart.jobId,
      startTime = jobStart.time,
      stageIds = jobStart.stageIds.toList,
      stageCount = jobStart.stageIds.length,
      properties = Option(jobStart.properties)
        .map(_.getProperty("spark.job.description", "N/A"))
        .getOrElse("N/A")
    ))
  }
  
  override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
    Option(jobMetrics.get(jobEnd.jobId)).foreach { metrics =>
      val duration = jobEnd.time - metrics.startTime
      val status = jobEnd.jobResult match {
        case JobSucceeded => "SUCCESS"
        case JobFailed(e) => s"FAILED: ${e.getMessage}"
      }
      
      // Update with completion info
      jobMetrics.put(jobEnd.jobId, metrics.copy(
        endTime = Some(jobEnd.time),
        duration = Some(duration),
        status = Some(status)
      ))
      
      // Send to monitoring system
      publishMetric("job_completed", metrics.copy(duration = Some(duration)))
    }
  }
  
  // ─────────────────────────────────────────────────────────
  // STAGE LIFECYCLE EVENTS
  // ─────────────────────────────────────────────────────────
  
  override def onStageSubmitted(stageSubmitted: SparkListenerStageSubmitted): Unit = {
    val info = stageSubmitted.stageInfo
    stageMetrics.put(info.stageId, StageMetrics(
      stageId = info.stageId,
      attemptNumber = info.attemptNumber(),
      name = info.name,
      numTasks = info.numTasks,
      submissionTime = info.submissionTime.getOrElse(0L),
      parentIds = info.parentIds.toList
    ))
  }
  
  override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
    val info = stageCompleted.stageInfo
    
    Option(stageMetrics.get(info.stageId)).foreach { metrics =>
      val taskMetrics = info.taskMetrics
      val completedMetrics = metrics.copy(
        completionTime = info.completionTime,
        duration = for {
          start <- info.submissionTime
          end <- info.completionTime
        } yield end - start,
        
        // I/O metrics
        inputBytes = Option(taskMetrics).map(_.inputMetrics.bytesRead).getOrElse(0L),
        inputRecords = Option(taskMetrics).map(_.inputMetrics.recordsRead).getOrElse(0L),
        outputBytes = Option(taskMetrics).map(_.outputMetrics.bytesWritten).getOrElse(0L),
        outputRecords = Option(taskMetrics).map(_.outputMetrics.recordsWritten).getOrElse(0L),
        
        // Shuffle metrics
        shuffleReadBytes = Option(taskMetrics).map(_.shuffleReadMetrics.totalBytesRead).getOrElse(0L),
        shuffleWriteBytes = Option(taskMetrics).map(_.shuffleWriteMetrics.bytesWritten).getOrElse(0L),
        
        // Execution metrics
        executorRunTime = Option(taskMetrics).map(_.executorRunTime).getOrElse(0L),
        executorCpuTime = Option(taskMetrics).map(_.executorCpuTime).getOrElse(0L),
        jvmGcTime = Option(taskMetrics).map(_.jvmGCTime).getOrElse(0L),
        
        // Memory metrics
        peakExecutionMemory = Option(taskMetrics).map(_.peakExecutionMemory).getOrElse(0L),
        memoryBytesSpilled = Option(taskMetrics).map(_.memoryBytesSpilled).getOrElse(0L),
        diskBytesSpilled = Option(taskMetrics).map(_.diskBytesSpilled).getOrElse(0L),
        
        // Failure tracking
        failureReason = info.failureReason
      )
      
      stageMetrics.put(info.stageId, completedMetrics)
      publishMetric("stage_completed", completedMetrics)
    }
  }
  
  // ─────────────────────────────────────────────────────────
  // TASK LIFECYCLE EVENTS (most granular)
  // ─────────────────────────────────────────────────────────
  
  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    val info = taskEnd.taskInfo
    val metrics = taskEnd.taskMetrics
    
    if (info != null && metrics != null) {
      val taskSummary = TaskMetricsSummary(
        stageId = taskEnd.stageId,
        taskId = info.taskId,
        executorId = info.executorId,
        host = info.host,
        
        // Timing breakdown
        launchTime = info.launchTime,
        finishTime = info.finishTime,
        duration = info.finishTime - info.launchTime,
        executorDeserializeTime = metrics.executorDeserializeTime,
        executorDeserializeCpuTime = metrics.executorDeserializeCpuTime,
        executorRunTime = metrics.executorRunTime,
        executorCpuTime = metrics.executorCpuTime,
        resultSerializationTime = metrics.resultSerializationTime,
        jvmGcTime = metrics.jvmGCTime,
        
        // Shuffle metrics
        shuffleFetchWaitTime = metrics.shuffleReadMetrics.fetchWaitTime,
        shuffleWriteTime = metrics.shuffleWriteMetrics.writeTime,
        shuffleReadBytes = metrics.shuffleReadMetrics.totalBytesRead,
        shuffleWriteBytes = metrics.shuffleWriteMetrics.bytesWritten,
        shuffleRecordsRead = metrics.shuffleReadMetrics.recordsRead,
        shuffleRecordsWritten = metrics.shuffleWriteMetrics.recordsWritten,
        
        // Memory
        peakExecutionMemory = metrics.peakExecutionMemory,
        memoryBytesSpilled = metrics.memoryBytesSpilled,
        diskBytesSpilled = metrics.diskBytesSpilled,
        
        // I/O
        bytesRead = metrics.inputMetrics.bytesRead,
        recordsRead = metrics.inputMetrics.recordsRead,
        bytesWritten = metrics.outputMetrics.bytesWritten,
        recordsWritten = metrics.outputMetrics.recordsWritten,
        
        // Status
        successful = info.successful,
        failedReason = Option(taskEnd.reason).map(_.toString)
      )
      
      synchronized {
        taskMetrics += taskSummary
      }
      
      // Detect stragglers (tasks taking > 2x median)
      if (isStraggler(taskSummary)) {
        publishAlert("straggler_detected", taskSummary)
      }
    }
  }
  
  // ─────────────────────────────────────────────────────────
  // EXECUTOR EVENTS
  // ─────────────────────────────────────────────────────────
  
  override def onExecutorAdded(executorAdded: SparkListenerExecutorAdded): Unit = {
    publishMetric("executor_added", Map(
      "executor_id" -> executorAdded.executorId,
      "host" -> executorAdded.executorInfo.executorHost,
      "cores" -> executorAdded.executorInfo.totalCores,
      "time" -> executorAdded.time
    ))
  }
  
  override def onExecutorRemoved(executorRemoved: SparkListenerExecutorRemoved): Unit = {
    publishMetric("executor_removed", Map(
      "executor_id" -> executorRemoved.executorId,
      "reason" -> executorRemoved.reason,
      "time" -> executorRemoved.time
    ))
  }
  
  // Helper to publish metrics to external system
  private def publishMetric(eventType: String, data: Any): Unit = {
    val json = mapper.writeValueAsString(Map(
      "event_type" -> eventType,
      "timestamp" -> System.currentTimeMillis(),
      "data" -> data
    ))
    // Send to Kafka, Prometheus, CloudWatch, etc.
    MetricsSink.publish(json)
  }
}
```

**Step 4: Accessed Metrics via REST API (Spark History Server)**

```python
# ═══════════════════════════════════════════════════════════════
# SPARK REST API FOR HISTORICAL METRICS
# ═══════════════════════════════════════════════════════════════

import requests
from typing import Optional

class SparkMetricsAPI:
    """
    Access Spark metrics via REST API.
    Works with running applications and History Server.
    """
    
    def __init__(self, spark_ui_url: str = "http://localhost:4040"):
        self.base_url = spark_ui_url
        self.api_base = f"{spark_ui_url}/api/v1"
    
    def get_application_info(self) -> dict:
        """Get current application info."""
        response = requests.get(f"{self.api_base}/applications")
        return response.json()
    
    def get_all_jobs(self, app_id: Optional[str] = None) -> list:
        """Get all jobs for an application."""
        if app_id:
            url = f"{self.api_base}/applications/{app_id}/jobs"
        else:
            url = f"{self.api_base}/applications/jobs"  # Current app
        return requests.get(url).json()
    
    def get_job_details(self, job_id: int, app_id: Optional[str] = None) -> dict:
        """Get detailed metrics for a specific job."""
        base = f"{self.api_base}/applications/{app_id}" if app_id else self.api_base
        return requests.get(f"{base}/jobs/{job_id}").json()
    
    def get_all_stages(self, app_id: Optional[str] = None) -> list:
        """Get all stages with metrics."""
        base = f"{self.api_base}/applications/{app_id}" if app_id else self.api_base
        return requests.get(f"{base}/stages").json()
    
    def get_stage_details(self, stage_id: int, attempt_id: int = 0) -> dict:
        """
        Get detailed stage metrics including task distribution.
        """
        url = f"{self.api_base}/stages/{stage_id}/{attempt_id}"
        return requests.get(url).json()
    
    def get_stage_task_summary(self, stage_id: int, attempt_id: int = 0) -> dict:
        """
        Get task metrics summary (quantiles) for a stage.
        Useful for detecting stragglers and skew.
        """
        url = f"{self.api_base}/stages/{stage_id}/{attempt_id}/taskSummary"
        params = {
            "quantiles": "0.05,0.25,0.5,0.75,0.95"  # Percentiles
        }
        return requests.get(url, params=params).json()
    
    def get_executors(self) -> list:
        """Get executor metrics."""
        return requests.get(f"{self.api_base}/executors").json()
    
    def get_environment(self) -> dict:
        """Get Spark configuration and environment."""
        return requests.get(f"{self.api_base}/environment").json()
    
    def get_sql_queries(self) -> list:
        """Get SQL query execution metrics."""
        return requests.get(f"{self.api_base}/sql").json()


# Example: Analyze job performance
api = SparkMetricsAPI("http://spark-master:4040")

# Get all completed stages
stages = api.get_all_stages()
for stage in stages:
    if stage['status'] == 'COMPLETE':
        print(f"Stage {stage['stageId']}: {stage['name']}")
        print(f"  Duration: {stage['executorRunTime']}ms")
        print(f"  Input: {stage['inputBytes'] / 1024**2:.2f} MB")
        print(f"  Shuffle Read: {stage['shuffleReadBytes'] / 1024**2:.2f} MB")
        print(f"  Shuffle Write: {stage['shuffleWriteBytes'] / 1024**2:.2f} MB")
        print(f"  Tasks: {stage['numCompleteTasks']}/{stage['numTasks']}")
```

**Step 5: Built Performance Analysis Dashboard**

```python
# ═══════════════════════════════════════════════════════════════
# PERFORMANCE ANALYSIS UTILITIES
# ═══════════════════════════════════════════════════════════════

class SparkPerformanceAnalyzer:
    """
    Analyze Spark job performance and identify optimization opportunities.
    """
    
    def __init__(self, metrics_api: SparkMetricsAPI):
        self.api = metrics_api
    
    def analyze_shuffle_efficiency(self, stage_id: int) -> dict:
        """
        Analyze shuffle efficiency for a stage.
        High shuffle indicates potential for broadcast joins or repartitioning.
        """
        stage = self.api.get_stage_details(stage_id)
        
        input_bytes = stage.get('inputBytes', 0)
        shuffle_read = stage.get('shuffleReadBytes', 0)
        shuffle_write = stage.get('shuffleWriteBytes', 0)
        output_bytes = stage.get('outputBytes', 0)
        
        # Shuffle amplification: ratio of shuffle to input
        shuffle_amplification = (shuffle_read + shuffle_write) / max(input_bytes, 1)
        
        return {
            "stage_id": stage_id,
            "input_mb": input_bytes / 1024**2,
            "shuffle_read_mb": shuffle_read / 1024**2,
            "shuffle_write_mb": shuffle_write / 1024**2,
            "output_mb": output_bytes / 1024**2,
            "shuffle_amplification": shuffle_amplification,
            "recommendation": self._shuffle_recommendation(shuffle_amplification, shuffle_read)
        }
    
    def _shuffle_recommendation(self, amplification: float, shuffle_bytes: int) -> str:
        """Generate optimization recommendation based on shuffle metrics."""
        if amplification > 5:
            return "HIGH shuffle amplification! Consider broadcast joins or pre-aggregation"
        elif shuffle_bytes > 10 * 1024**3:  # > 10GB
            return "Large shuffle detected. Consider increasing shuffle partitions or repartitioning by join key"
        elif amplification < 0.1:
            return "Efficient - minimal shuffle"
        return "Normal shuffle ratio"
    
    def detect_data_skew(self, stage_id: int) -> dict:
        """
        Detect data skew by analyzing task duration distribution.
        Skew = some tasks take much longer than others.
        """
        summary = self.api.get_stage_task_summary(stage_id)
        
        duration = summary.get('executorRunTime', {})
        shuffle_read = summary.get('shuffleReadBytes', {})
        
        # Check if p95 is much higher than median (p50)
        if duration:
            median = duration.get('50th', 0)
            p95 = duration.get('95th', 0)
            skew_ratio = p95 / max(median, 1)
            
            # Check shuffle read skew
            shuffle_median = shuffle_read.get('50th', 0)
            shuffle_p95 = shuffle_read.get('95th', 0)
            shuffle_skew = shuffle_p95 / max(shuffle_median, 1)
            
            return {
                "stage_id": stage_id,
                "duration_skew_ratio": skew_ratio,
                "shuffle_skew_ratio": shuffle_skew,
                "has_skew": skew_ratio > 3 or shuffle_skew > 5,
                "recommendation": self._skew_recommendation(skew_ratio, shuffle_skew)
            }
        return {"stage_id": stage_id, "has_skew": False}
    
    def _skew_recommendation(self, duration_skew: float, shuffle_skew: float) -> str:
        """Generate recommendation for data skew."""
        if shuffle_skew > 10:
            return "SEVERE data skew! Use salting technique or AQE skew join optimization"
        elif duration_skew > 5:
            return "Task duration skew detected. Check for hot keys in groupBy/join"
        elif duration_skew > 3:
            return "Moderate skew. Consider enabling AQE with skew join handling"
        return "No significant skew"
    
    def analyze_gc_overhead(self, stage_id: int) -> dict:
        """
        Analyze GC overhead for a stage.
        High GC time indicates memory pressure.
        """
        summary = self.api.get_stage_task_summary(stage_id)
        
        gc_time = summary.get('jvmGcTime', {})
        run_time = summary.get('executorRunTime', {})
        
        if gc_time and run_time:
            median_gc = gc_time.get('50th', 0)
            median_run = run_time.get('50th', 0)
            gc_ratio = median_gc / max(median_run, 1)
            
            return {
                "stage_id": stage_id,
                "gc_ratio": gc_ratio,
                "gc_time_median_ms": median_gc,
                "excessive_gc": gc_ratio > 0.1,  # > 10% time in GC
                "recommendation": "Increase executor memory or reduce partition size" if gc_ratio > 0.1 else "GC overhead acceptable"
            }
        return {"stage_id": stage_id, "excessive_gc": False}
    
    def analyze_spill(self, stage_id: int) -> dict:
        """
        Check for memory spill to disk.
        Spill indicates insufficient memory for operations.
        """
        stage = self.api.get_stage_details(stage_id)
        
        memory_spill = stage.get('memoryBytesSpilled', 0)
        disk_spill = stage.get('diskBytesSpilled', 0)
        
        return {
            "stage_id": stage_id,
            "memory_spill_mb": memory_spill / 1024**2,
            "disk_spill_mb": disk_spill / 1024**2,
            "has_spill": disk_spill > 0,
            "recommendation": self._spill_recommendation(memory_spill, disk_spill)
        }
    
    def _spill_recommendation(self, mem_spill: int, disk_spill: int) -> str:
        """Generate recommendation for spill."""
        if disk_spill > 1024**3:  # > 1GB
            return "SIGNIFICANT disk spill! Increase spark.memory.fraction or executor memory"
        elif disk_spill > 0:
            return "Some spill detected. Consider increasing memory or reducing partition size"
        return "No spill - memory usage efficient"
    
    def full_job_analysis(self, job_id: int) -> dict:
        """
        Comprehensive analysis of a complete job.
        """
        job = self.api.get_job_details(job_id)
        stages = self.api.get_all_stages()
        
        job_stages = [s for s in stages if s['stageId'] in job.get('stageIds', [])]
        
        analysis = {
            "job_id": job_id,
            "status": job.get('status'),
            "total_stages": len(job_stages),
            "total_tasks": sum(s.get('numTasks', 0) for s in job_stages),
            "stages": []
        }
        
        for stage in job_stages:
            stage_analysis = {
                "stage_id": stage['stageId'],
                "name": stage['name'],
                "duration_ms": stage.get('executorRunTime', 0),
                "shuffle": self.analyze_shuffle_efficiency(stage['stageId']),
                "skew": self.detect_data_skew(stage['stageId']),
                "gc": self.analyze_gc_overhead(stage['stageId']),
                "spill": self.analyze_spill(stage['stageId'])
            }
            analysis["stages"].append(stage_analysis)
        
        # Overall recommendations
        analysis["recommendations"] = self._generate_recommendations(analysis)
        
        return analysis
    
    def _generate_recommendations(self, analysis: dict) -> list:
        """Generate prioritized list of recommendations."""
        recommendations = []
        
        for stage in analysis.get("stages", []):
            if stage["skew"].get("has_skew"):
                recommendations.append({
                    "priority": "HIGH",
                    "stage": stage["stage_id"],
                    "issue": "Data Skew",
                    "action": stage["skew"]["recommendation"]
                })
            
            if stage["gc"].get("excessive_gc"):
                recommendations.append({
                    "priority": "MEDIUM",
                    "stage": stage["stage_id"],
                    "issue": "High GC Overhead",
                    "action": stage["gc"]["recommendation"]
                })
            
            if stage["spill"].get("has_spill"):
                recommendations.append({
                    "priority": "MEDIUM",
                    "stage": stage["stage_id"],
                    "issue": "Memory Spill",
                    "action": stage["spill"]["recommendation"]
                })
            
            shuffle = stage["shuffle"]
            if shuffle.get("shuffle_amplification", 0) > 5:
                recommendations.append({
                    "priority": "HIGH",
                    "stage": stage["stage_id"],
                    "issue": "High Shuffle",
                    "action": shuffle["recommendation"]
                })
        
        # Sort by priority
        priority_order = {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
        recommendations.sort(key=lambda x: priority_order.get(x["priority"], 3))
        
        return recommendations
```

**Step 6: Configured Metrics Export to Monitoring Systems**

```python
# ═══════════════════════════════════════════════════════════════
# METRICS SINK CONFIGURATION
# ═══════════════════════════════════════════════════════════════

"""
Spark Configuration for Metrics Export:

# Enable metrics system
spark.metrics.conf.*.sink.prometheusServlet.class=org.apache.spark.metrics.sink.PrometheusServlet
spark.metrics.conf.*.sink.prometheusServlet.path=/metrics/prometheus

# Or use Graphite sink
spark.metrics.conf.*.sink.graphite.class=org.apache.spark.metrics.sink.GraphiteSink
spark.metrics.conf.*.sink.graphite.host=graphite-host
spark.metrics.conf.*.sink.graphite.port=2003
spark.metrics.conf.*.sink.graphite.period=10
spark.metrics.conf.*.sink.graphite.unit=seconds

# Enable JMX metrics
spark.metrics.conf.*.sink.jmx.class=org.apache.spark.metrics.sink.JmxSink

# Enable specific metric namespaces
spark.metrics.namespace=my_spark_app
"""

# Python helper to send custom metrics
class MetricsExporter:
    """Export Spark metrics to various monitoring backends."""
    
    def __init__(self, config: dict):
        self.config = config
        self.backend = config.get("backend", "prometheus")
    
    def export_job_metrics(self, job_metrics: dict):
        """Export job-level metrics."""
        if self.backend == "prometheus":
            self._export_to_prometheus(job_metrics)
        elif self.backend == "cloudwatch":
            self._export_to_cloudwatch(job_metrics)
        elif self.backend == "datadog":
            self._export_to_datadog(job_metrics)
    
    def _export_to_prometheus(self, metrics: dict):
        """Push to Prometheus Pushgateway."""
        from prometheus_client import CollectorRegistry, Gauge, push_to_gateway
        
        registry = CollectorRegistry()
        
        # Create gauges for key metrics
        job_duration = Gauge(
            'spark_job_duration_seconds',
            'Job duration in seconds',
            ['job_id', 'app_name'],
            registry=registry
        )
        shuffle_bytes = Gauge(
            'spark_shuffle_bytes_total',
            'Total shuffle bytes',
            ['job_id', 'direction'],
            registry=registry
        )
        
        # Set values
        job_duration.labels(
            job_id=metrics['job_id'],
            app_name=metrics['app_name']
        ).set(metrics['duration_seconds'])
        
        # Push to gateway
        push_to_gateway(
            self.config['prometheus_gateway'],
            job='spark_metrics',
            registry=registry
        )
    
    def _export_to_cloudwatch(self, metrics: dict):
        """Send to AWS CloudWatch."""
        import boto3
        
        cloudwatch = boto3.client('cloudwatch')
        
        cloudwatch.put_metric_data(
            Namespace='Spark/Jobs',
            MetricData=[
                {
                    'MetricName': 'JobDuration',
                    'Value': metrics['duration_seconds'],
                    'Unit': 'Seconds',
                    'Dimensions': [
                        {'Name': 'JobId', 'Value': str(metrics['job_id'])},
                        {'Name': 'AppName', 'Value': metrics['app_name']}
                    ]
                },
                {
                    'MetricName': 'ShuffleReadBytes',
                    'Value': metrics['shuffle_read_bytes'],
                    'Unit': 'Bytes',
                    'Dimensions': [
                        {'Name': 'JobId', 'Value': str(metrics['job_id'])}
                    ]
                }
            ]
        )
```

**Step 7: Created Automated Performance Alerts**

```python
# ═══════════════════════════════════════════════════════════════
# AUTOMATED PERFORMANCE ALERTING
# ═══════════════════════════════════════════════════════════════

class PerformanceAlertManager:
    """
    Monitor Spark jobs and alert on performance anomalies.
    """
    
    def __init__(self, thresholds: dict):
        self.thresholds = thresholds or {
            "job_duration_warning_seconds": 3600,  # 1 hour
            "job_duration_critical_seconds": 7200,  # 2 hours
            "shuffle_bytes_warning": 50 * 1024**3,  # 50GB
            "gc_ratio_warning": 0.15,  # 15% of time in GC
            "skew_ratio_warning": 5,  # p95/p50 > 5
            "spill_warning_bytes": 10 * 1024**3,  # 10GB
            "straggler_ratio": 3  # Task takes 3x median
        }
        self.alerts = []
    
    def check_job_duration(self, job_metrics: dict) -> list:
        """Check if job duration exceeds thresholds."""
        duration = job_metrics.get('duration_seconds', 0)
        job_id = job_metrics.get('job_id')
        
        alerts = []
        if duration > self.thresholds['job_duration_critical_seconds']:
            alerts.append({
                "severity": "CRITICAL",
                "type": "job_duration",
                "job_id": job_id,
                "message": f"Job {job_id} running for {duration/3600:.1f} hours (critical threshold: {self.thresholds['job_duration_critical_seconds']/3600:.1f}h)"
            })
        elif duration > self.thresholds['job_duration_warning_seconds']:
            alerts.append({
                "severity": "WARNING",
                "type": "job_duration",
                "job_id": job_id,
                "message": f"Job {job_id} running for {duration/3600:.1f} hours"
            })
        
        return alerts
    
    def check_stage_health(self, stage_analysis: dict) -> list:
        """Check stage for performance issues."""
        alerts = []
        stage_id = stage_analysis.get('stage_id')
        
        # Check skew
        if stage_analysis.get('skew', {}).get('duration_skew_ratio', 0) > self.thresholds['skew_ratio_warning']:
            alerts.append({
                "severity": "WARNING",
                "type": "data_skew",
                "stage_id": stage_id,
                "message": f"Stage {stage_id}: Data skew detected (ratio: {stage_analysis['skew']['duration_skew_ratio']:.1f}x)"
            })
        
        # Check GC
        if stage_analysis.get('gc', {}).get('gc_ratio', 0) > self.thresholds['gc_ratio_warning']:
            alerts.append({
                "severity": "WARNING",
                "type": "gc_overhead",
                "stage_id": stage_id,
                "message": f"Stage {stage_id}: High GC overhead ({stage_analysis['gc']['gc_ratio']*100:.1f}%)"
            })
        
        # Check spill
        spill_bytes = stage_analysis.get('spill', {}).get('disk_spill_mb', 0) * 1024**2
        if spill_bytes > self.thresholds['spill_warning_bytes']:
            alerts.append({
                "severity": "WARNING",
                "type": "memory_spill",
                "stage_id": stage_id,
                "message": f"Stage {stage_id}: Disk spill {spill_bytes/1024**3:.1f}GB"
            })
        
        return alerts
    
    def send_alert(self, alert: dict):
        """Send alert to notification system."""
        # Integrate with PagerDuty, Slack, email, etc.
        print(f"[{alert['severity']}] {alert['message']}")
        
        # Example: Send to Slack
        # slack_webhook.send({
        #     "text": f":warning: {alert['message']}",
        #     "attachments": [{"color": "danger" if alert['severity'] == 'CRITICAL' else "warning"}]
        # })
```

#### Result:

| Metric | Before | After | Improvement |
|--------|--------|-------|-------------|
| Mean Time to Detect Issues | 4+ hours | < 5 minutes | 50x faster |
| Performance Regression Detection | Manual | Automated | 100% coverage |
| Historical Trend Analysis | None | 90 days retention | Full visibility |
| SLA Breach Prevention | Reactive | Proactive | 75% fewer breaches |
| Optimization Opportunities Found | Ad-hoc | Systematic | 40% job speedup |

### Visual Summary: Spark Metrics Architecture

```
                    SPARK METRICS COLLECTION ARCHITECTURE

┌─────────────────────────────────────────────────────────────────────────────┐
│                           SPARK APPLICATION                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   ┌─────────────┐    ┌─────────────┐    ┌─────────────┐                    │
│   │   Driver    │    │  Executor 1 │    │  Executor N │                    │
│   │             │    │             │    │             │                    │
│   │ ┌─────────┐ │    │ ┌─────────┐ │    │ ┌─────────┐ │                    │
│   │ │Listener │ │    │ │ Task    │ │    │ │ Task    │ │                    │
│   │ │ Bus     │ │    │ │ Metrics │ │    │ │ Metrics │ │                    │
│   │ └────┬────┘ │    │ └────┬────┘ │    │ └────┬────┘ │                    │
│   └──────┼──────┘    └──────┼──────┘    └──────┼──────┘                    │
│          │                  │                  │                            │
│          └──────────────────┴──────────────────┘                            │
│                             │                                               │
│                    ┌────────▼────────┐                                      │
│                    │ Metrics System  │                                      │
│                    │ (Dropwizard)    │                                      │
│                    └────────┬────────┘                                      │
│                             │                                               │
└─────────────────────────────┼───────────────────────────────────────────────┘
                              │
              ┌───────────────┼───────────────┐
              │               │               │
              ▼               ▼               ▼
    ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
    │   REST API  │  │  Prometheus │  │   Graphite  │
    │  (port 4040)│  │   Exporter  │  │    Sink     │
    └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
           │                │                │
           ▼                ▼                ▼
    ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
    │   History   │  │  Grafana    │  │  DataDog    │
    │   Server    │  │  Dashboard  │  │  Dashboard  │
    └─────────────┘  └─────────────┘  └─────────────┘


                    KEY METRICS BY CATEGORY:

┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                              │
│  TIMING METRICS              MEMORY METRICS           I/O METRICS           │
│  ─────────────────          ─────────────────        ─────────────          │
│  • executorRunTime          • peakExecutionMemory   • inputBytes            │
│  • executorCpuTime          • memoryBytesSpilled    • outputBytes           │
│  • executorDeserializeTime  • diskBytesSpilled      • shuffleReadBytes      │
│  • resultSerializationTime  • jvmGCTime             • shuffleWriteBytes     │
│  • schedulerDelay                                   • recordsRead           │
│  • fetchWaitTime                                    • recordsWritten        │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘


                    LISTENER CALLBACK SEQUENCE:

    Application Start
          │
          ▼
    ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
    │ onJobStart   │────▶│onStageSubmit │────▶│ onTaskStart  │
    └──────────────┘     └──────────────┘     └──────┬───────┘
                                                     │
          ┌──────────────────────────────────────────┘
          │
          ▼
    ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
    │  onTaskEnd   │────▶│onStageComplete────▶│  onJobEnd    │
    │  (metrics!)  │     │  (aggregate) │     │  (summary)   │
    └──────────────┘     └──────────────┘     └──────────────┘
```

### Key Metrics Cheat Sheet:

| Metric | What It Measures | Warning Sign |
|--------|-----------------|---------------|
| `executorRunTime` | Actual compute time | High variance = skew |
| `jvmGcTime` | Garbage collection | > 10% of run time |
| `shuffleReadBytes` | Data movement | High ratio to input |
| `memoryBytesSpilled` | Memory overflow | Any value > 0 |
| `diskBytesSpilled` | Severe memory issues | Any value > 0 |
| `fetchWaitTime` | Network bottleneck | High values |
| `peakExecutionMemory` | Max memory used | Near executor limit |

### Interview Answer:

> "I measure Spark job performance using a combination of SparkListeners, the REST API, and the built-in metrics system. SparkListeners give me real-time callbacks for job, stage, and task lifecycle events - I implement `onJobEnd`, `onStageCompleted`, and `onTaskEnd` to capture duration, shuffle bytes, GC time, and spill metrics. The key metrics I track are: executor run time vs GC time (should be < 10%), shuffle read/write bytes (high amplification suggests need for broadcast joins), memory and disk spill (any spill indicates memory pressure), and task duration distribution (p95/p50 > 3 indicates skew). For historical analysis, I use the Spark REST API at port 4040 to query `/api/v1/stages/{id}/taskSummary` which gives percentile distributions. I export these to Prometheus using the built-in sink and visualize in Grafana. I've also built automated alerts for job duration exceeding SLAs, data skew detection, and excessive GC. This system helped us identify a 10x performance regression from a code change within 5 minutes, and systematic analysis of shuffle patterns led to 40% job speedup through better partitioning and broadcast joins."

---

## Quick Reference Card

### Catalyst Optimizer - Key Points:
- 4 Phases: Analysis → Logical Optimization → Physical Planning → Code Generation
- Key optimizations: Predicate Pushdown, Column Pruning, Constant Folding, Join Optimization
- Use `df.explain(True)` to see all optimization phases
- **Caching disables predicate pushdown!**

### DataFilters vs PushedFilters:
- **PushedFilters**: Applied at data source (Parquet), skips row groups using metadata
- **DataFilters**: Applied in Spark after reading, row-by-row filtering
- Both may have same predicates - different layers of filtering

### Row Groups:
- Parquet's unit of parallelism (~128MB each)
- Contains column statistics (min/max) enabling predicate pushdown
- Spark skips entire row groups that can't match filter predicates

### Join Strategies:
- **BroadcastHashJoin**: Small table < 10MB (or use `broadcast()` hint)
- **SortMergeJoin**: Default when statistics unknown or both tables large
- **ShuffledHashJoin**: When one side is much smaller but > broadcast threshold
- Use `broadcast()` for dimension tables, enable AQE for runtime conversion

### Wide vs Narrow Transformations:
| Narrow (No Shuffle) | Wide (Shuffle) |
|---------------------|----------------|
| filter, select, map | groupBy, join |
| withColumn, drop | distinct, orderBy |
| coalesce, union | repartition |

### Optimization Checklist (10 Strategies):
1. ☐ Reduce shuffles with broadcast joins
2. ☐ Right-size partitions (2-4x cores)
3. ☐ Cache strategically
4. ☐ Filter early, select early
5. ☐ coalesce() over repartition()
6. ☐ Handle data skew (salting)
7. ☐ Enable AQE
8. ☐ Tune memory fractions
9. ☐ Use Parquet with snappy compression
10. ☐ Leverage partition pruning

### Tungsten Engine:
- Off-heap memory (4x less memory, no GC)
- Cache-aware computation (10x faster sorting)
- Whole-stage codegen (look for `*` in explain)
- **Avoid Python UDFs** - use Pandas UDFs if needed

### Shuffle Detection:
- `df.explain()` → Look for `Exchange` operators
- Spark UI → SQL Tab → DAG visualization
- Spark UI → Stages Tab → Shuffle Read/Write bytes

### Schema Evolution (7 Strategies):
1. Delta Lake with `mergeSchema`
2. Permissive parsing with quarantine
3. Dynamic schema handling (add missing columns)
4. Union by name with `allowMissingColumns`
5. Schema Registry integration
6. Defensive queries (explicit column selection)
7. CI/CD schema validation

### GroupBy Aggregation Internals:
- **Two-Phase Aggregation**: Partial (map-side) → Shuffle → Final (reduce-side)
- **HashAggregate**: Uses in-memory hash table, O(1) lookup
- **SortAggregate**: Fallback when memory insufficient
- Partial aggregation reduces shuffle data significantly (1000x possible)

### Handling Corrupt Records:
| Mode | Behavior | Production Use |
|------|----------|----------------|
| **PERMISSIVE** | Keeps records, nulls for bad fields | ✅ Recommended |
| **DROPMALFORMED** | Silently drops corrupt records | ❌ Never use |
| **FAILFAST** | Throws exception on first error | ⚠️ Dev/Testing |

**Key Options:**
```python
.option("mode", "PERMISSIVE")
.option("columnNameOfCorruptRecord", "_corrupt_record")
```

**Quarantine Pattern**: Separate valid from corrupt → Route corrupt to quarantine zone → Never lose data!

### Exploding Large Nested Arrays:
| Array Size | Strategy |
|------------|----------|
| < 100K | Direct `explode()` |
| 100K - 1M | Salting + Repartition |
| > 1M | Batch processing with `slice()` |
| Only need aggregates | Higher-order functions (no explode) |

**Key Techniques:**
- Pre-filter before explode (reduce multiplication)
- `posexplode()` for position tracking
- `transform()`, `aggregate()`, `filter()` to avoid explode
- Repartition before AND after explode
- Salt for skewed arrays

### Delta Lake ACID Guarantees:
| Property | Mechanism |
|----------|----------|
| **Atomicity** | Transaction log - all or nothing |
| **Consistency** | Schema enforcement + CHECK constraints |
| **Isolation** | MVCC (Snapshot isolation) |
| **Durability** | Write-ahead log + time travel |

**Key Operations:**
```python
# MERGE (upsert)
deltaTable.merge(source, condition).whenMatchedUpdate().whenNotMatchedInsert().execute()

# Time Travel
spark.read.format("delta").option("versionAsOf", 3).load(path)

# Restore
deltaTable.restoreToVersion(3)

# Maintenance
deltaTable.optimize().executeZOrderBy("col")
deltaTable.vacuum(168)  # 7 days
```

### Tuning Shuffle Partitions:
| Data Size | Partitions | Target Per Partition |
|-----------|------------|---------------------|
| < 1 GB | 20-50 | 20-50 MB |
| 1-100 GB | 200 | 128-256 MB |
| 100 GB-1 TB | 1000-4000 | 128-256 MB |
| > 1 TB | 4000-10000 | 150-250 MB |

**Key Configs:**
```python
# Static setting (tune for workload)
spark.conf.set("spark.sql.shuffle.partitions", "200")

# AQE (BEST - auto-tunes at runtime)
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB")

# For skewed data
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

**Golden Rules:**
- Target: 128-256MB per partition (sweet spot)
- Minimum: 2-4x total executor cores
- Too small (<10MB): Task overhead dominates
- Too large (>500MB): OOM risk, disk spill

### Window Functions Performance:
| Aspect | Impact | Optimization |
|--------|--------|-------------|
| **PARTITION BY** | Full shuffle | Use moderate cardinality keys |
| **ORDER BY** | Sort within partition | Pre-sort if repeated queries |
| **Unbounded Frame** | O(n) memory per partition | Use bounded frames |
| **Multiple Windows** | Multiple shuffles | Consolidate same partition key |

**Performance by Function:**
- ✅ Fast: `row_number()`, `rank()`, `lag()`, `lead()`
- ⚠️ Watch frame: `sum()`, `avg()`, `first_value()`, `last_value()`
- ❌ Avoid: `collect_list()`, `collect_set()` in windows

**Key Optimizations:**
```python
# Bounded frame (memory-efficient)
Window.partitionBy("key").orderBy("date").rowsBetween(-30, 0)

# Pre-partition data to skip shuffle
df.repartition("key").write.partitionBy("key").parquet(path)

# Consolidate windows with same partition key
window = Window.partitionBy("customer_id").orderBy("date")
df.withColumn("rank", F.row_number().over(window)) \
  .withColumn("prev", F.lag("amount").over(window))  # Single shuffle!
```

### CDC (Change Data Capture) Patterns:
| Pattern | Use Case | Captures Deletes |
|---------|----------|------------------|
| **Timestamp CDC** | Source has updated_at | ❌ No |
| **Log-Based (Debezium)** | Real-time CDC | ✅ Yes |
| **Delta CDF** | Delta-to-Delta | ✅ Yes |
| **File Diff** | Legacy systems | ✅ Yes (computed) |

**SCD Types:**
| Type | History | Use Case |
|------|---------|----------|
| **SCD1** | No | Latest value only, simple MERGE |
| **SCD2** | Full | Audit/compliance, effective dates |
| **SCD3** | Previous only | Limited history, prev_ columns |

**Key Code:**
```python
# Delta Lake MERGE for SCD1
deltaTable.alias("t").merge(source.alias("s"), "t.id = s.id") \
    .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# Enable Delta CDF
spark.sql("ALTER TABLE delta.`path` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

# Read CDF changes
spark.read.format("delta").option("readChangeData", "true") \
    .option("startingVersion", 5).load(path)
```

### Watermarking in Structured Streaming:
**Purpose:** Handle late data + bound state growth

**How It Works:**
```
Watermark = max(event_time) - threshold
Events with event_time < watermark are dropped
State for windows < watermark is garbage collected
```

**Key Code:**
```python
# Apply watermark (10 min late tolerance)
df.withWatermark("event_time", "10 minutes") \
  .groupBy(F.window("event_time", "5 minutes")) \
  .count()

# Stream-stream join (both need watermarks)
stream1.withWatermark("time1", "1 hour") \
       .join(stream2.withWatermark("time2", "1 hour"), ...)
```

**Output Modes:**
| Mode | Behavior | State Cleanup |
|------|----------|---------------|
| `append` | Emit final results only | ✅ Yes |
| `update` | Emit partial + updates | ✅ Yes |
| `complete` | Emit entire table | ❌ No |

**Watermark Selection:**
| Delay | Use Case | Completeness |
|-------|----------|--------------|
| 30 sec | Real-time dashboard | ~95% |
| 10 min | Standard ETL | ~99.9% |
| 1 hour | Financial reports | ~99.99% |

### Checkpoint Corruption Recovery:
**Checkpoint Structure:**
```
/checkpoints/query/
├── metadata        # Query ID, config
├── offsets/        # Source offsets per batch
├── commits/        # Batch completion markers
└── state/          # Stateful operation snapshots
```

**Corruption Types & Recovery:**
| Type | Symptom | Recovery Strategy |
|------|---------|-------------------|
| **Metadata** | "Query ID mismatch" | Restore from backup OR fresh start |
| **Offset/Commit** | Gaps, truncated files | Rollback to last good batch |
| **State Store** | Inconsistent snapshots | Rebuild state from source |
| **Complete** | Multiple errors | Fresh start + backfill |

**Recovery Strategies:**
```python
# Strategy B: Rollback to last good batch
commits = sorted([int(f) for f in os.listdir(f"{chkpt}/commits") if f.isdigit()])
last_good = max(commits)  # Verify this is valid
# Remove all offsets/commits > last_good

# Strategy D: Fresh start with safe offsets
# Query target table for last processed timestamp
# Calculate Kafka offsets slightly before that
# Start new checkpoint with those offsets
```

**Prevention Checklist:**
- ☐ Use reliable storage (S3/HDFS, not local disk)
- ☐ Regular checkpoint backups (hourly)
- ☐ Monitor checkpoint health metrics
- ☐ Set up alerts for stuck queries
- ☐ Document recovery runbooks
- ☐ Use idempotent writes (Delta MERGE)
- ☐ Track source offsets in output

**Key Configs:**
```python
spark.sql.streaming.minBatchesToRetain = 100  # Keep more batches for recovery
failOnDataLoss = true  # Detect issues early
```

### Serialization Debugging:
**Common Non-Serializable Objects:**
- SparkSession / SparkContext
- Database connections, sockets
- Logger objects
- File handles
- Thread locks

**Quick Debug Commands:**
```python
import cloudpickle
cloudpickle.dumps(your_function)  # Test serialization
func.__code__.co_freevars  # See captured variables
func.__closure__  # See captured values
```

**Common Fixes:**
| Problem | Solution |
|---------|----------|
| SparkSession in closure | Extract only primitives |
| DB Connection | Use `mapPartitions`, create on worker |
| Logger | Create inside function |
| Module import | Import inside function |
| ML Model | Broadcast variable or lazy loading |
| Complex class | Implement `__getstate__`/`__setstate__` |

**Serialization-Safe Patterns:**
```python
# Bad - captures self.spark
class Bad:
    def __init__(self, spark): self.spark = spark
    def process(self, df):
        return df.rdd.map(lambda x: self.transform(x))  # ❌

# Good - extract only needed values
class Good:
    def __init__(self, config): self.mult = config['mult']
    def process(self, df):
        m = self.mult  # Extract primitive
        return df.rdd.map(lambda x: x * m)  # ✅
```

### map() vs mapPartitions():
**When to use mapPartitions():**
- Database connections (create once per partition)
- API calls (batch requests)
- ML model loading (load once, predict many)
- Any expensive setup/teardown

**Execution Model:**
```
map():           func called N times (once per record)
mapPartitions(): func called P times (once per partition)
```

**Pattern:**
```python
def process_partition(iterator):
    conn = create_connection()  # Setup ONCE
    try:
        for row in iterator:
            yield process(row, conn)  # Use yield!
    finally:
        conn.close()  # Cleanup ONCE

rdd.mapPartitions(process_partition)
```

**Key Points:**
- Use `yield` (generator) for memory efficiency
- Always use `try/finally` for cleanup
- Check for empty partitions before setup
- No benefit for simple transforms - just use `map()`

### Near-Real-Time Ingestion Pipeline:
**Architecture (Medallion Pattern):**
```
Kafka → Bronze (raw) → Silver (clean) → Gold (aggregated)
         append        MERGE/upsert      update
```

**Trigger Selection:**
| Latency Need | Trigger Setting |
|--------------|-----------------|
| < 1 sec | `continuous="1 second"` (experimental) |
| 10-30 sec | `processingTime="10 seconds"` |
| 30s-2min | `processingTime="30 seconds"` ← Common |
| Catch-up | `availableNow=True` |

**Key Components:**
```python
# Kafka Source with optimizations
spark.readStream.format("kafka") \
    .option("maxOffsetsPerTrigger", 100000) \
    .option("minPartitions", 100)

# Watermark for late data
df.withWatermark("event_timestamp", "10 minutes")

# Delta Sink with exactly-once
df.writeStream.format("delta") \
    .option("checkpointLocation", "/checkpoints/stream") \
    .foreachBatch(upsert_function)  # MERGE for dedup
```

**Output Modes:**
| Mode | Use Case | Aggregation? |
|------|----------|--------------|
| `append` | Final results after watermark | Yes |
| `update` | Emit changed rows | Yes |
| `complete` | Emit entire table | Yes |

**Production Checklist:**
- ☐ Checkpoints on reliable storage (S3/HDFS)
- ☐ Watermark set for late data tolerance
- ☐ Monitor input rate vs processing rate
- ☐ Graceful shutdown handling
- ☐ Delta MERGE for exactly-once
- ☐ Quarantine for invalid records

**Performance Configs:**
```python
spark.sql.streaming.stateStore.providerClass = RocksDBStateStoreProvider
spark.sql.adaptive.enabled = true
spark.databricks.delta.optimizeWrite.enabled = true
spark.databricks.delta.autoCompact.enabled = true
```

### Spark Metrics and Listeners:
**Metrics Hierarchy:**
```
Application → Jobs → Stages → Tasks
```

**Key Listener Callbacks:**
| Callback | When Fired | Key Metrics |
|----------|------------|-------------|
| `onJobStart/End` | Action triggered | Duration, stages count |
| `onStageCompleted` | Shuffle boundary | I/O, shuffle, GC time |
| `onTaskEnd` | Each partition | Detailed task metrics |

**Critical Metrics to Monitor:**
| Metric | Warning Sign | Action |
|--------|--------------|--------|
| `jvmGcTime` | > 10% of runtime | Increase memory |
| `shuffleReadBytes` | High amplification | Use broadcast joins |
| `diskBytesSpilled` | Any value > 0 | More memory/smaller partitions |
| Task p95/p50 | > 3x ratio | Data skew - use salting |

**REST API Endpoints:**
```
GET /api/v1/applications           # App info
GET /api/v1/stages                 # All stages
GET /api/v1/stages/{id}/taskSummary # Task percentiles
GET /api/v1/executors              # Executor health
```

**Metrics Export Config:**
```python
# Prometheus
spark.metrics.conf.*.sink.prometheusServlet.class = PrometheusServlet
spark.metrics.conf.*.sink.prometheusServlet.path = /metrics/prometheus

# Graphite
spark.metrics.conf.*.sink.graphite.host = graphite-host
spark.metrics.conf.*.sink.graphite.port = 2003
```

**Performance Analyzer Pattern:**
```python
# Detect data skew
summary = api.get_stage_task_summary(stage_id)
p50 = summary['executorRunTime']['50th']
p95 = summary['executorRunTime']['95th']
skew_ratio = p95 / p50  # > 3 = skew!
```

### Performance Optimizations Summary:
| Do ✅ | Don't ❌ |
|-------|---------|
| `broadcast()` small tables | SortMergeJoin on dimension tables |
| `coalesce()` to reduce partitions | `repartition()` unnecessarily |
| Built-in functions | Python UDFs |
| Filter/select early | Process full dataset |
| Pandas UDFs if needed | Regular Python UDFs |
| Set shuffle partitions = 2-4x cores | Use default 200 partitions |
| Enable AQE | Rely on static plans |
| Parquet + snappy | CSV/JSON for analytics |

### Spark Configs to Remember:
```python
# Shuffle partitions (default 200 - too high for small clusters)
spark.sql.shuffle.partitions = 2-4x cores

# Broadcast threshold (default 10MB)
spark.sql.autoBroadcastJoinThreshold = 10MB

# Adaptive Query Execution
spark.sql.adaptive.enabled = true
spark.sql.adaptive.coalescePartitions.enabled = true
spark.sql.adaptive.skewJoin.enabled = true

# Memory tuning
spark.memory.fraction = 0.6
spark.memory.storageFraction = 0.5

# Delta Lake schema evolution
spark.databricks.delta.schema.autoMerge.enabled = true
```

### STAR Format Template:
```
Situation: [Context - what was the problem, scale, impact]
Task:      [Your specific responsibility/goal]  
Action:    [Detailed steps YOU took - use "I" statements]
Result:    [Quantified outcomes with metrics]
```
