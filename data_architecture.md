# Data Architecture - Senior Data Engineer Interview Preparation

> **Study Strategy:** Focus on Tier 1 first (these come up in 90% of interviews), then Tier 2 for senior-level differentiation. Tier 3-5 demonstrate depth for principal/staff roles.

---

## Table of Contents

- [Tier 1 - Must Know](#tier-1---must-know-focus-first)
- [Tier 2 - Senior Level Differentiators](#tier-2---senior-level-differentiators)
- [Tier 3 - Advanced/Specialized](#tier-3---advancedspecialized)
- [Tier 4 - Emerging & Modern Patterns](#tier-4---emerging--modern-patterns)
- [Tier 5 - Nice to Have](#tier-5---nice-to-have)
- [Interview Tips](#interview-tips)

---

## Tier 1 - Must Know (Focus First)

### Data Processing Patterns
- [ ] **ETL (Extract, Transform, Load)** - Traditional batch processing pattern
- [ ] **ELT (Extract, Load, Transform)** - Modern cloud-native approach
- [ ] **Batch Processing** - Scheduled large-volume data processing
- [ ] **Stream Processing** - Real-time continuous data processing
- [ ] **Real-Time Data Processing** - Low-latency event handling

### Core Architectures
- [ ] **Data Lake** - Raw data storage for analytics
- [ ] **Data Warehouse** - Structured analytical data store
- [ ] **Data Lakehouse** - Unified lake + warehouse (Delta, Iceberg, Hudi)
- [ ] **Lambda Architecture** - Batch + speed layer pattern
- [ ] **Kappa Architecture** - Stream-only simplified pattern

### Data Pipeline Fundamentals
- [ ] **Data Pipeline** - End-to-end data flow design
- [ ] **Orchestration Tools** - Airflow, Dagster, Prefect, dbt
- [ ] **Idempotent Pipelines** - Rerunnable without side effects
- [ ] **Data Partitioning** - Horizontal data division strategies
- [ ] **Data Replication** - Copying data for availability/performance

### Data Governance Essentials
- [ ] **Data Quality Management** - Accuracy, completeness, consistency
- [ ] **Data Lineage** - Tracking data origin and transformations
- [ ] **Data Catalog** - Metadata discovery and documentation
- [ ] **Data Governance** - Policies, standards, compliance

---

## Tier 2 - Senior Level Differentiators

### Advanced Architecture Patterns
- [ ] **Event-Driven Architecture** - Async event-based communication
- [ ] **Event Sourcing** - State as sequence of events
- [ ] **Microservices Architecture** - Distributed service design
- [ ] **CQRS (Command Query Responsibility Segregation)** - Separate read/write models
- [ ] **Saga Pattern** - Distributed transaction management

### Distributed Systems Concepts
- [ ] **CAP Theorem** - Consistency, Availability, Partition tolerance
- [ ] **Consistency Models** - Strong, eventual, causal consistency
- [ ] **Data Sharding** - Distributed data partitioning
- [ ] **Data Federation** - Unified view across sources
- [ ] **Distributed Data Architecture** - Multi-node data systems

### Data Integration & Management
- [ ] **Data Integration Patterns** - CDC, batch, streaming integration
- [ ] **Change Data Capture (CDC)** - Incremental change tracking
- [ ] **Master Data Management (MDM)** - Single source of truth for entities
- [ ] **Data Synchronization** - Keeping data consistent across systems
- [ ] **Data Virtualization** - Query without physical movement

### Security & Compliance
- [ ] **Data Security Architecture** - Defense in depth strategies
- [ ] **Access Control** - RBAC, ABAC, row-level security
- [ ] **Encryption Methods** - At-rest, in-transit, field-level
- [ ] **Data Anonymization** - PII protection techniques
- [ ] **Data Masking** - Dynamic and static masking

---

## Tier 3 - Advanced/Specialized

### Modern Data Paradigms
- [ ] **Data Mesh** - Domain-oriented decentralized architecture
- [ ] **Data Fabric** - AI-driven unified data layer
- [ ] **Data Products** - Self-contained consumable data assets
- [ ] **Data Contracts** - Schema agreements between producers/consumers

### Metadata & Cataloging
- [ ] **Metadata Management** - Technical, business, operational metadata
- [ ] **Active Metadata** - Automated metadata-driven operations
- [ ] **Data Discovery** - Finding and understanding data assets
- [ ] **Schema Registry** - Centralized schema management

### Infrastructure Patterns
- [ ] **Cloud Data Architecture** - AWS, Azure, GCP patterns
- [ ] **Hybrid Data Architecture** - Cloud + on-premises integration
- [ ] **Multi-Cloud Architecture** - Cross-cloud data strategies
- [ ] **Data Clustering** - Co-locating related data
- [ ] **Data Hub** - Centralized data exchange point

### Operational Excellence
- [ ] **DataOps** - DevOps for data pipelines
- [ ] **Data Stewardship** - Data ownership and accountability
- [ ] **Workflow Automation** - CI/CD for data pipelines
- [ ] **Observability** - Monitoring, logging, alerting for data systems

---

## Tier 4 - Emerging & Modern Patterns

### Real-Time & Streaming
- [ ] **Streaming Architectures** - Kafka, Pulsar, Kinesis patterns
- [ ] **Stream-Table Duality** - Streams as unbounded tables
- [ ] **Exactly-Once Semantics** - Guaranteed message processing
- [ ] **Windowing Strategies** - Tumbling, sliding, session windows
- [ ] **Watermarks & Late Data** - Handling out-of-order events

### AI/ML Data Patterns
- [ ] **Feature Store Architecture** - ML feature management
- [ ] **ML Pipeline Architecture** - Training and inference pipelines
- [ ] **Vector Database Architecture** - Embedding storage for AI
- [ ] **RAG Architecture** - Retrieval-Augmented Generation patterns

### Cost & Performance
- [ ] **Cost Optimization Patterns** - Storage tiers, compute scaling
- [ ] **Query Optimization Architecture** - Caching, materialization
- [ ] **Data Tiering** - Hot, warm, cold, archive storage
- [ ] **Compute-Storage Separation** - Independent scaling

### Edge & IoT
- [ ] **Edge Computing Architecture** - Processing at data source
- [ ] **IoT Data Architecture** - Sensor data ingestion patterns
- [ ] **Fog Computing** - Intermediate edge processing layer

---

## Tier 5 - Nice to Have

### Legacy & Specialized
- [ ] **Service-Oriented Architecture (SOA)** - Enterprise service patterns
- [ ] **On-Premises Data Architecture** - Traditional datacenter designs
- [ ] **Mainframe Integration** - Legacy system connectivity

### Emerging Concepts
- [ ] **Data Clean Rooms** - Privacy-preserving data collaboration
- [ ] **Zero-Copy Data Sharing** - Snowflake/Databricks sharing patterns
- [ ] **Reverse ETL** - Pushing data back to operational systems
- [ ] **Semantic Layer** - Business-friendly data abstraction

### Architecture Governance
- [ ] **Data Architecture Best Practices** - Design principles
- [ ] **Scalability Considerations** - Horizontal vs vertical scaling
- [ ] **Architecture Decision Records (ADRs)** - Documenting decisions
- [ ] **Reference Architectures** - Industry-standard patterns

---

## Interview Tips

1. **Know trade-offs:** "Lambda gives low latency but has code duplication; Kappa simplifies but needs powerful streaming"
2. **Draw diagrams:** Sketch architectures during interviews
3. **Mention tools:** "I'd use Kafka for streaming, Airflow for orchestration, Delta Lake for storage"
4. **Discuss scale:** "This works for 1TB/day, but at 100TB we'd need..."
5. **Security first:** Always mention encryption, access control, PII handling
6. **Cost awareness:** "We'd use S3 Glacier for cold data to reduce costs by 80%"

---

## Quick Reference: Architecture Selection Guide

| Scenario | Recommended Architecture |
|----------|-------------------------|
| Analytics on raw data | Data Lake |
| BI/Reporting workloads | Data Warehouse |
| Both analytics + BI | Data Lakehouse |
| Real-time dashboards | Kappa + Streaming |
| Complex batch + real-time | Lambda Architecture |
| Decentralized data ownership | Data Mesh |
| Multi-source integration | Data Fabric / Data Hub |
| ML feature serving | Feature Store |
| Event-driven systems | Event Sourcing + CQRS |
| Cross-cloud strategy | Data Fabric + Virtualization |

---

## 📚 Detailed Explanations

*Detailed explanations with examples, pros/cons, and interview tips below.*

---

## Tier 1: Data Processing Patterns

### ETL (Extract, Transform, Load)

**Definition:** A data integration pattern where data is extracted from source systems, transformed in a staging area, and then loaded into the target data warehouse.

---

**ETL Flow:**
```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Sources   │───▶│   Extract   │───▶│  Transform  │───▶│    Load     │
│  (DB, API)  │    │  (Staging)  │    │  (Cleanse)  │    │    (DW)     │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
```

---

**Example 1: Traditional ETL Pipeline**
```python
# Extract from source database
def extract():
    return spark.read.jdbc(
        url="jdbc:postgresql://source-db:5432/sales",
        table="orders",
        properties={"user": "reader", "password": "***"}
    )

# Transform: clean, aggregate, enrich
def transform(df):
    return df \
        .filter(col("order_date") >= "2025-01-01") \
        .withColumn("order_year", year("order_date")) \
        .withColumn("revenue", col("quantity") * col("unit_price")) \
        .dropDuplicates(["order_id"])

# Load to data warehouse
def load(df):
    df.write.mode("append").parquet("s3://warehouse/fact_orders/")

# Execute ETL
raw_data = extract()
clean_data = transform(raw_data)
load(clean_data)
```

**Example 2: SQL-Based ETL**
```sql
-- Extract & Transform in staging
CREATE TABLE staging.orders_clean AS
SELECT 
    order_id,
    customer_id,
    UPPER(TRIM(product_name)) as product_name,
    quantity * unit_price as revenue,
    COALESCE(order_date, CURRENT_DATE) as order_date
FROM source.raw_orders
WHERE order_date >= '2025-01-01';

-- Load to warehouse
INSERT INTO warehouse.fact_orders
SELECT * FROM staging.orders_clean;
```

---

**✅ Pros:**
| Benefit | Description |
|---------|-------------|
| **Data Quality** | Transform before load ensures clean warehouse |
| **Schema Control** | Enforce schema during transformation |
| **Reduced Load** | Only transformed data hits warehouse |

**❌ Cons:**
| Drawback | Description |
|----------|-------------|
| **Latency** | Transformation adds processing time |
| **Staging Cost** | Requires intermediate storage |
| **Raw Data Loss** | Original data not preserved in warehouse |

**Interview Tip:** "ETL is ideal when you need strict data quality before loading. I use it when the warehouse has limited compute and we need to offload transformation to a separate cluster."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### ELT (Extract, Load, Transform)

**Definition:** A modern pattern where raw data is extracted and loaded directly into the target system, with transformations performed using the target's compute power.

---

**ELT Flow:**
```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Sources   │───▶│  Load Raw   │───▶│  Transform  │
│  (DB, API)  │    │ (Data Lake) │    │  (In-Place) │
└─────────────┘    └─────────────┘    └─────────────┘
                          │                   │
                          └───────────────────┘
                            Same Platform (e.g., Snowflake, Databricks)
```

---

**Example 1: ELT with dbt**
```sql
-- models/staging/stg_orders.sql
-- Raw data already loaded, transform in warehouse
SELECT 
    order_id,
    customer_id,
    UPPER(TRIM(product_name)) as product_name,
    quantity * unit_price as revenue,
    order_date
FROM {{ source('raw', 'orders') }}
WHERE order_date >= '2025-01-01'

-- models/marts/fct_orders.sql
SELECT 
    o.order_id,
    o.customer_id,
    c.customer_segment,
    o.revenue,
    o.order_date
FROM {{ ref('stg_orders') }} o
LEFT JOIN {{ ref('dim_customers') }} c USING (customer_id)
```

**Example 2: Databricks ELT**
```python
# Load raw data directly (no transformation)
spark.read.json("s3://raw/events/") \
    .write.format("delta").saveAsTable("bronze.raw_events")

# Transform using warehouse compute
spark.sql("""
    CREATE TABLE silver.events AS
    SELECT 
        event_id,
        from_json(payload, schema) as parsed,
        event_timestamp
    FROM bronze.raw_events
    WHERE event_type = 'purchase'
""")
```

---

**✅ Pros:**
| Benefit | Description |
|---------|-------------|
| **Faster Ingestion** | Load raw data immediately |
| **Raw Data Retained** | Original data available for reprocessing |
| **Scalable Compute** | Use warehouse's MPP for transforms |

**❌ Cons:**
| Drawback | Description |
|----------|-------------|
| **Storage Costs** | Raw data stored in expensive warehouse |
| **Compute Costs** | Transformation uses warehouse resources |
| **Data Quality** | Bad data reaches warehouse first |

**Interview Tip:** "I prefer ELT with cloud warehouses like Snowflake or Databricks because they have massive compute. Raw data stays in the lakehouse, and I transform with dbt for version control and testing."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Batch Processing

**Definition:** Processing large volumes of data at scheduled intervals, optimized for throughput over latency.

---

**Example 1: Daily Batch Pipeline**
```python
# Airflow DAG for daily processing
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {
    'start_date': datetime(2025, 1, 1),
    'retries': 3,
    'retry_delay': timedelta(minutes=5)
}

with DAG('daily_sales_etl', schedule_interval='0 2 * * *', 
         default_args=default_args) as dag:
    
    extract = PythonOperator(
        task_id='extract_sales',
        python_callable=extract_from_source
    )
    
    transform = PythonOperator(
        task_id='transform_sales',
        python_callable=clean_and_aggregate
    )
    
    load = PythonOperator(
        task_id='load_to_warehouse',
        python_callable=write_to_snowflake
    )
    
    extract >> transform >> load
```

**Example 2: Spark Batch Job**
```python
# Process previous day's data
from pyspark.sql import SparkSession
from datetime import date, timedelta

spark = SparkSession.builder.appName("DailySalesETL").getOrCreate()

yesterday = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")

# Read partition for specific date
df = spark.read.parquet(f"s3://raw/sales/date={yesterday}/")

# Aggregate
summary = df.groupBy("product_id", "region") \
    .agg(
        sum("revenue").alias("total_revenue"),
        count("order_id").alias("order_count")
    )

# Write to warehouse
summary.write.mode("overwrite") \
    .partitionBy("region") \
    .parquet(f"s3://warehouse/daily_sales/date={yesterday}/")
```

---

**✅ Pros:** High throughput, cost-efficient, simple error handling
**❌ Cons:** High latency (hours/days), data freshness issues

**Interview Tip:** "Batch is still the backbone for most analytics. I schedule nightly ETL for reporting and use incremental processing to reduce runtime."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Stream Processing

**Definition:** Continuous processing of data as it arrives, enabling real-time or near-real-time analytics and actions.

---

**Stream Processing Flow:**
```
┌─────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────┐
│ Events  │───▶│   Kafka     │───▶│   Flink/    │───▶│ Sink    │
│ (IoT,   │    │   Kinesis   │    │   Spark     │    │ (DB,    │
│  Apps)  │    │             │    │  Streaming  │    │  Lake)  │
└─────────┘    └─────────────┘    └─────────────┘    └─────────┘
```

---

**Example 1: Spark Structured Streaming**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder.appName("StreamingETL").getOrCreate()

# Read from Kafka
stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "user_events") \
    .load()

# Parse and transform
parsed = stream_df \
    .select(from_json(col("value").cast("string"), schema).alias("data")) \
    .select("data.*") \
    .withWatermark("event_time", "10 minutes")

# Aggregate in 5-minute windows
aggregated = parsed \
    .groupBy(window("event_time", "5 minutes"), "user_id") \
    .agg(count("*").alias("event_count"))

# Write to Delta Lake
query = aggregated.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "/checkpoints/user_events") \
    .toTable("streaming.user_event_counts")
```

**Example 2: Kafka Streams**
```java
StreamsBuilder builder = new StreamsBuilder();

KStream<String, Order> orders = builder.stream("orders");

// Real-time aggregation
KTable<String, Long> orderCounts = orders
    .groupBy((key, order) -> order.getProductId())
    .windowedBy(TimeWindows.of(Duration.ofMinutes(5)))
    .count();

// Output to topic
orderCounts.toStream()
    .to("order-counts", Produced.with(Serdes.String(), Serdes.Long()));
```

---

**✅ Pros:** Low latency, real-time insights, immediate actions
**❌ Cons:** Complex error handling, state management, ordering challenges

**Interview Tip:** "I use streaming for use cases that need sub-minute latency - fraud detection, real-time recommendations, live dashboards. For analytics that can wait hours, batch is simpler and cheaper."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Real-Time Data Processing

**Definition:** Processing data with minimal latency (milliseconds to seconds) for immediate decision-making and actions.

---

**Latency Spectrum:**
```
Real-Time      Near-Real-Time    Micro-Batch       Batch
   │                 │                │              │
   ▼                 ▼                ▼              ▼
  <1s              1-60s           1-15min        Hours+
   │                 │                │              │
Fraud Detection  Dashboards    Aggregations    Reports
```

---

**Example: Real-Time Fraud Detection**
```python
# Flink-style processing
from pyflink.datastream import StreamExecutionEnvironment

env = StreamExecutionEnvironment.get_execution_environment()

# Read transactions in real-time
transactions = env.add_source(
    KafkaSource.builder()
        .set_topics("transactions")
        .build()
)

# Apply fraud rules with <100ms latency
flagged = transactions \
    .key_by(lambda t: t.card_number) \
    .process(FraudDetectionFunction())  # Stateful processing

# Alert immediately
flagged.add_sink(AlertSink())
```

---

**✅ Pros:** Immediate action, competitive advantage
**❌ Cons:** Infrastructure complexity, higher cost, harder debugging

**Interview Tip:** "True real-time (<1 second) requires event-driven architecture with Kafka + Flink. Most 'real-time' dashboards are actually micro-batch (1-5 minutes) which is much simpler."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

## Tier 1: Core Architectures

### Data Lake

**Definition:** A centralized repository that stores raw data at any scale in its native format, enabling flexible analytics and machine learning.

---

**Data Lake Architecture:**
```
┌─────────────────────────────────────────────────────────────┐
│                        DATA LAKE                            │
├─────────────────────────────────────────────────────────────┤
│  ┌───────────┐    ┌───────────┐    ┌───────────┐           │
│  │   Bronze  │───▶│   Silver  │───▶│   Gold    │           │
│  │   (Raw)   │    │ (Cleaned) │    │  (Curated)│           │
│  └───────────┘    └───────────┘    └───────────┘           │
├─────────────────────────────────────────────────────────────┤
│  Storage: S3, ADLS, GCS (Object Storage)                   │
│  Formats: Parquet, ORC, Avro, JSON                         │
│  Catalog: Hive Metastore, AWS Glue, Unity Catalog          │
└─────────────────────────────────────────────────────────────┘
```

---

**Example 1: Medallion Architecture**
```python
# Bronze: Raw ingestion (append-only)
raw_events = spark.read.json("s3://raw/events/")
raw_events.write.format("delta") \
    .mode("append") \
    .saveAsTable("bronze.raw_events")

# Silver: Cleaned and deduplicated
spark.sql("""
    MERGE INTO silver.events t
    USING (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _ingested_at DESC) as rn
        FROM bronze.raw_events
        WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM silver.events)
    ) s
    ON t.event_id = s.event_id
    WHEN MATCHED AND s.rn = 1 THEN UPDATE SET *
    WHEN NOT MATCHED AND s.rn = 1 THEN INSERT *
""")

# Gold: Business-ready aggregates
spark.sql("""
    CREATE OR REPLACE TABLE gold.daily_event_summary AS
    SELECT 
        DATE(event_time) as event_date,
        event_type,
        COUNT(*) as event_count,
        COUNT(DISTINCT user_id) as unique_users
    FROM silver.events
    GROUP BY 1, 2
""")
```

---

**✅ Pros:**
| Benefit | Description |
|---------|-------------|
| **Schema Flexibility** | Store any data format |
| **Cost-Effective** | Object storage is cheap |
| **Raw Data Retention** | Reprocess as needs change |

**❌ Cons:**
| Drawback | Description |
|----------|-------------|
| **Data Swamp Risk** | Without governance, becomes unusable |
| **Query Performance** | Not optimized for SQL analytics |
| **ACID Challenges** | Traditional lakes lack transactions |

**Interview Tip:** "Data lakes store raw data cheaply, but require governance to avoid becoming data swamps. I implement medallion architecture (bronze/silver/gold) to progressively refine data quality."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Data Warehouse

**Definition:** A structured, schema-on-write analytical database optimized for SQL queries and business intelligence.

---

**Example 1: Snowflake Schema Design**
```sql
-- Dimension tables
CREATE TABLE dim_customer (
    customer_key INT PRIMARY KEY,
    customer_id STRING,
    customer_name STRING,
    segment STRING,
    region STRING,
    valid_from DATE,
    valid_to DATE,
    is_current BOOLEAN
);

-- Fact table
CREATE TABLE fact_sales (
    sale_key BIGINT PRIMARY KEY,
    customer_key INT REFERENCES dim_customer,
    product_key INT REFERENCES dim_product,
    date_key INT REFERENCES dim_date,
    quantity INT,
    revenue DECIMAL(12,2),
    cost DECIMAL(12,2)
);

-- Optimized for queries
CREATE TABLE fact_sales
CLUSTER BY (date_key, customer_key);
```

---

**✅ Pros:** Fast SQL queries, strong consistency, mature tooling
**❌ Cons:** Rigid schema, expensive storage, limited to structured data

**Interview Tip:** "I use data warehouses for business-critical reporting where query performance and data consistency matter. For exploratory analytics, I keep raw data in the lake."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Data Lakehouse

**Definition:** A unified architecture combining data lake flexibility with data warehouse reliability, using open table formats (Delta, Iceberg, Hudi).

---

**Lakehouse Architecture:**
```
┌─────────────────────────────────────────────────────────────┐
│                      DATA LAKEHOUSE                         │
├─────────────────────────────────────────────────────────────┤
│  ┌─────────────────────────────────────────────────────┐   │
│  │            Open Table Format (Delta/Iceberg)         │   │
│  │  • ACID Transactions    • Time Travel               │   │
│  │  • Schema Evolution     • Partition Pruning         │   │
│  └─────────────────────────────────────────────────────┘   │
├─────────────────────────────────────────────────────────────┤
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐     │
│  │     BI      │    │     ML      │    │  Streaming  │     │
│  │   (SQL)     │    │  (Python)   │    │   (Kafka)   │     │
│  └─────────────┘    └─────────────┘    └─────────────┘     │
├─────────────────────────────────────────────────────────────┤
│              Object Storage (S3/ADLS/GCS)                   │
└─────────────────────────────────────────────────────────────┘
```

---

**Example 1: Delta Lake Features**
```sql
-- ACID transactions
MERGE INTO customers t
USING updates s ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Time travel
SELECT * FROM customers VERSION AS OF 5;
SELECT * FROM customers TIMESTAMP AS OF '2025-01-01';

-- Schema evolution
ALTER TABLE customers ADD COLUMN loyalty_tier STRING;

-- Optimize and vacuum
OPTIMIZE customers ZORDER BY (region, customer_id);
VACUUM customers RETAIN 168 HOURS;
```

**Example 2: Iceberg Table**
```sql
-- Create Iceberg table
CREATE TABLE orders (
    order_id BIGINT,
    customer_id STRING,
    order_date DATE,
    amount DECIMAL(12,2)
)
USING iceberg
PARTITIONED BY (days(order_date));

-- Hidden partitioning (no partition column in data)
INSERT INTO orders VALUES (1, 'C001', '2025-01-15', 100.00);

-- Snapshot isolation
SELECT * FROM orders.snapshots;
```

---

**✅ Pros:**
| Benefit | Description |
|---------|-------------|
| **Unified Platform** | One copy for BI, ML, streaming |
| **ACID on Lake** | Transactions on object storage |
| **Open Formats** | No vendor lock-in |
| **Cost Effective** | Lake storage, warehouse performance |

**❌ Cons:**
| Drawback | Description |
|----------|-------------|
| **Complexity** | More moving parts than DW |
| **Maturity** | Newer than traditional warehouses |
| **Tuning Required** | OPTIMIZE, VACUUM maintenance |

**Interview Tip:** "Lakehouse is my default recommendation for new projects. Delta Lake or Iceberg gives us warehouse reliability on cheap object storage. We get one copy of data for BI, ML, and streaming."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Lambda Architecture

**Definition:** A data processing architecture with separate batch and speed (streaming) layers to provide both accuracy and low latency.

---

**Lambda Architecture:**
```
                    ┌─────────────────────────┐
                    │      Data Sources       │
                    └───────────┬─────────────┘
                                │
            ┌───────────────────┼───────────────────┐
            ▼                   ▼                   │
    ┌───────────────┐   ┌───────────────┐          │
    │  Batch Layer  │   │  Speed Layer  │          │
    │  (Complete,   │   │  (Real-time,  │          │
    │   Accurate)   │   │   Approximate)│          │
    └───────┬───────┘   └───────┬───────┘          │
            │                   │                   │
            ▼                   ▼                   │
    ┌───────────────┐   ┌───────────────┐          │
    │  Batch Views  │   │ Real-time     │          │
    │  (Historical) │   │ Views         │          │
    └───────┬───────┘   └───────┬───────┘          │
            │                   │                   │
            └─────────┬─────────┘                   │
                      ▼                             │
              ┌───────────────┐                     │
              │ Serving Layer │◀────────────────────┘
              │ (Query Both)  │
              └───────────────┘
```

---

**Example: Pageview Analytics**
```python
# Speed Layer (Kafka Streams) - Real-time counts
# Approximate, updated every second
stream.groupByKey()
    .windowedBy(TimeWindows.of(Duration.ofMinutes(1)))
    .count()
    .toStream()
    .to("realtime-pageviews")

# Batch Layer (Spark) - Daily accurate counts
# Complete, runs nightly
spark.sql("""
    INSERT OVERWRITE TABLE batch_pageviews
    SELECT 
        page_url,
        DATE(event_time) as event_date,
        COUNT(*) as pageviews
    FROM raw_events
    GROUP BY page_url, DATE(event_time)
""")

# Serving Layer - Merge both views
def get_pageviews(page_url, date):
    if date == today:
        return query_realtime(page_url)  # Speed layer
    else:
        return query_batch(page_url, date)  # Batch layer
```

---

**✅ Pros:** Low latency + eventual accuracy, fault tolerant
**❌ Cons:** Code duplication (2 codebases), operational complexity

**Interview Tip:** "Lambda gives you the best of both worlds but at the cost of maintaining two pipelines. I prefer Kappa when our streaming system can handle reprocessing."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Kappa Architecture

**Definition:** A simplified streaming architecture where all data flows through a single stream processing layer, eliminating the batch layer.

---

**Kappa Architecture:**
```
┌─────────────────────────┐
│      Data Sources       │
└───────────┬─────────────┘
            │
            ▼
    ┌───────────────┐
    │  Kafka/Event  │    ◀── Immutable Log (Replayable)
    │     Log       │
    └───────┬───────┘
            │
            ▼
    ┌───────────────┐
    │   Stream      │    ◀── Single Processing Layer
    │  Processing   │
    │ (Flink/Spark) │
    └───────┬───────┘
            │
            ▼
    ┌───────────────┐
    │ Serving Layer │
    │  (DB/Cache)   │
    └───────────────┘
```

---

**Example: Kappa with Kafka + Flink**
```python
# Single stream processor handles both real-time and reprocessing
env = StreamExecutionEnvironment.get_execution_environment()

# Source: Kafka with replay capability
orders = env.add_source(
    FlinkKafkaConsumer(
        "orders",
        OrderSchema(),
        kafka_props
    ).set_start_from_timestamp(reprocess_from)  # Replay from any point
)

# Same processing logic for real-time and reprocessing
aggregated = orders \
    .key_by(lambda o: o.product_id) \
    .window(TumblingEventTimeWindows.of(Time.hours(1))) \
    .aggregate(OrderAggregator())

# Sink: Overwrites on reprocessing
aggregated.add_sink(
    JdbcSink.sink(
        "REPLACE INTO hourly_orders VALUES (?, ?, ?)",
        JdbcConnectionOptions.builder()...
    )
)
```

---

**✅ Pros:** Single codebase, simpler operations, unified logic
**❌ Cons:** Requires powerful streaming, reprocessing can be slow

**Interview Tip:** "Kappa simplifies architecture by using one processing path. The key is having a replayable log like Kafka. When we need to fix logic, we replay from the beginning with the new code."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

## Tier 1: Data Pipeline Fundamentals

### Data Pipeline

**Definition:** An end-to-end system that moves data from sources to destinations through extraction, transformation, and loading stages.

---

**Pipeline Components:**
```
┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐
│  Source  │──▶│  Ingest  │──▶│Transform │──▶│  Quality │──▶│   Sink   │
│ Systems  │   │  Layer   │   │  Layer   │   │  Checks  │   │ (Target) │
└──────────┘   └──────────┘   └──────────┘   └──────────┘   └──────────┘
     │              │              │              │              │
   APIs         Kafka/         dbt/Spark      Great         Warehouse
  Databases    Airbyte                      Expectations     Lake
```

---

**Example 1: Modern Data Stack Pipeline**
```yaml
# Dagster pipeline definition
@asset
def raw_orders(context):
    """Extract orders from API"""
    response = requests.get("https://api.store.com/orders")
    return pd.DataFrame(response.json())

@asset
def stg_orders(raw_orders):
    """Clean and standardize orders"""
    return raw_orders.pipe(clean_nulls).pipe(standardize_columns)

@asset
def fct_orders(stg_orders, dim_customers):
    """Join with dimensions for final fact table"""
    return stg_orders.merge(dim_customers, on='customer_id')
```

**Example 2: Airflow DAG**
```python
with DAG('sales_pipeline', schedule='@daily') as dag:
    
    extract = PythonOperator(
        task_id='extract_from_source',
        python_callable=extract_sales_data
    )
    
    validate = PythonOperator(
        task_id='validate_data',
        python_callable=run_great_expectations
    )
    
    transform = DbtOperator(
        task_id='run_dbt_models',
        select='sales'
    )
    
    notify = SlackOperator(
        task_id='notify_completion',
        message='Sales pipeline complete'
    )
    
    extract >> validate >> transform >> notify
```

---

**✅ Pros:** Automated, repeatable, observable
**❌ Cons:** Complex dependencies, failure handling

**Interview Tip:** "Good pipelines are idempotent, observable, and tested. I build with Airflow or Dagster for orchestration, dbt for transformations, and Great Expectations for data quality."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Orchestration Tools

**Definition:** Systems that schedule, monitor, and manage the execution of data pipeline tasks and their dependencies.

---

**Tool Comparison:**
| Tool | Strengths | Best For |
|------|-----------|----------|
| **Airflow** | Mature, large community, extensive operators | Complex DAGs, enterprise |
| **Dagster** | Asset-centric, great testing, modern UI | Data-aware orchestration |
| **Prefect** | Pythonic, dynamic workflows, cloud-native | Python-heavy teams |
| **dbt Cloud** | SQL transforms, built-in docs/tests | Analytics engineering |

---

**Example 1: Airflow DAG**
```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

with DAG('etl_pipeline', 
         schedule_interval='0 6 * * *',
         catchup=False) as dag:
    
    extract = PythonOperator(
        task_id='extract_api',
        python_callable=extract_from_api,
        retries=3
    )
    
    load = SnowflakeOperator(
        task_id='load_snowflake',
        sql='COPY INTO raw_table FROM @stage'
    )
    
    transform = DbtCloudRunJobOperator(
        task_id='dbt_transform',
        job_id=12345
    )
    
    extract >> load >> transform
```

**Example 2: Dagster Assets**
```python
from dagster import asset, AssetExecutionContext

@asset(compute_kind="python")
def raw_customers(context: AssetExecutionContext):
    """Extract customers from source system"""
    return extract_customers()

@asset(compute_kind="dbt")
def stg_customers(raw_customers):
    """Staged customers with standard schema"""
    return dbt.run(select="stg_customers")

@asset(compute_kind="python")
def customer_metrics(stg_customers):
    """Computed customer metrics"""
    return calculate_metrics(stg_customers)
```

---

**Interview Tip:** "I choose Airflow for complex enterprise DAGs, Dagster for data-aware orchestration with great testing. The key is picking one that matches team skills and use case."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Idempotent Pipelines

**Definition:** Pipelines that produce the same result regardless of how many times they run, enabling safe retries and reprocessing.

---

**Idempotency Patterns:**
```
Non-Idempotent:                    Idempotent:
INSERT INTO table VALUES (1);      MERGE INTO table USING source
INSERT INTO table VALUES (1);      ON table.id = source.id
-- Result: 2 rows                  WHEN MATCHED THEN UPDATE
                                   WHEN NOT MATCHED THEN INSERT;
                                   -- Result: Always 1 row
```

---

**Example 1: Idempotent Overwrites**
```python
# Partition-based overwrite (idempotent)
df.write.mode("overwrite") \
    .partitionBy("date") \
    .option("replaceWhere", f"date = '{process_date}'") \
    .parquet("s3://warehouse/sales/")

# Running twice produces same result
```

**Example 2: MERGE Statement**
```sql
-- Idempotent upsert
MERGE INTO target_table t
USING source_table s
ON t.id = s.id
WHEN MATCHED THEN 
    UPDATE SET t.value = s.value, t.updated_at = CURRENT_TIMESTAMP
WHEN NOT MATCHED THEN 
    INSERT (id, value, created_at) VALUES (s.id, s.value, CURRENT_TIMESTAMP);
```

**Example 3: Idempotent Keys**
```python
# Generate deterministic IDs for idempotency
import hashlib

def generate_idempotent_key(row):
    """Same input always produces same ID"""
    key_string = f"{row['source']}:{row['event_id']}:{row['timestamp']}"
    return hashlib.md5(key_string.encode()).hexdigest()
```

---

**✅ Pros:** Safe retries, easier debugging, backfill support
**❌ Cons:** Requires careful design, MERGE can be slow

**Interview Tip:** "All my pipelines are idempotent. I use MERGE for incremental loads, partition overwrites for batch, and deterministic keys for deduplication. This lets us safely retry failures."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Data Partitioning

**Definition:** Dividing data into smaller, manageable segments based on a key (usually date) to improve query performance and enable incremental processing.

---

**Partitioning Strategies:**
```
Range Partitioning:     Hash Partitioning:      List Partitioning:
├── date=2025-01-01    ├── bucket_0            ├── region=US
├── date=2025-01-02    ├── bucket_1            ├── region=EU
├── date=2025-01-03    ├── bucket_2            ├── region=APAC
└── date=2025-01-04    └── bucket_3            └── region=OTHER
```

---

**Example 1: Time-Based Partitioning**
```sql
-- Delta Lake partitioning
CREATE TABLE fact_orders (
    order_id BIGINT,
    customer_id STRING,
    order_date DATE,
    amount DECIMAL(12,2)
)
USING DELTA
PARTITIONED BY (order_date);

-- Query with partition pruning (scans only 1 partition)
SELECT * FROM fact_orders 
WHERE order_date = '2025-01-15';

-- Show partitions
SHOW PARTITIONS fact_orders;
```

**Example 2: Composite Partitioning**
```python
# Partition by year/month for finer control
df.write.format("delta") \
    .partitionBy("year", "month") \
    .saveAsTable("events")

# Directory structure:
# events/year=2025/month=01/part-00000.parquet
# events/year=2025/month=02/part-00000.parquet
```

---

**✅ Pros:** Query performance (partition pruning), parallel processing
**❌ Cons:** Small file problem, partition management overhead

**Interview Tip:** "I partition by the most common filter column, usually date. Too many partitions cause small files; too few reduce pruning benefit. I aim for 100MB-1GB per partition file."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Data Replication

**Definition:** Copying data across systems or regions for availability, disaster recovery, and performance optimization.

---

**Replication Types:**
```
Synchronous:              Asynchronous:             Logical:
Write ──▶ Primary         Write ──▶ Primary         Write ──▶ Primary
     │                         │                         │
     ▼ (Wait)                  ▼ (Continue)              ▼ (Transform)
  Replica                   Replica                  Different Schema
     │                         │ (Eventually)            │
     ▼                         ▼                         ▼
  Commit                    Commit                    Target System
```

---

**Example 1: Database Replication**
```sql
-- PostgreSQL logical replication
CREATE PUBLICATION sales_pub FOR TABLE orders, customers;

-- On replica
CREATE SUBSCRIPTION sales_sub
CONNECTION 'host=primary dbname=sales'
PUBLICATION sales_pub;
```

**Example 2: Cross-Region Replication**
```python
# S3 cross-region replication via Terraform
resource "aws_s3_bucket_replication_configuration" "replication" {
  bucket = aws_s3_bucket.source.id
  
  rule {
    id     = "replicate-all"
    status = "Enabled"
    
    destination {
      bucket        = aws_s3_bucket.destination.arn
      storage_class = "STANDARD"
    }
  }
}
```

---

**✅ Pros:** High availability, disaster recovery, read scaling
**❌ Cons:** Consistency challenges, storage costs, lag

**Interview Tip:** "I use async replication for analytics (acceptable lag) and sync for transactional systems (consistency required). Cross-region replication is essential for DR."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

## Tier 1: Data Governance Essentials

### Data Quality Management

**Definition:** Practices and tools to measure, monitor, and improve data accuracy, completeness, consistency, and timeliness.

---

**Data Quality Dimensions:**
| Dimension | Definition | Example Check |
|-----------|------------|---------------|
| **Accuracy** | Data reflects reality | email matches regex |
| **Completeness** | No missing values | NULL rate < 1% |
| **Consistency** | Same value everywhere | ID matches across tables |
| **Timeliness** | Data is current | max_date = yesterday |
| **Uniqueness** | No duplicates | PK is unique |
| **Validity** | Values in allowed range | status IN ('A','B','C') |

---

**Example 1: Great Expectations**
```python
import great_expectations as ge

# Create expectations suite
suite = ge.core.ExpectationSuite("orders_suite")

# Define quality checks
suite.add_expectation(
    ge.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "order_id"}
    )
)

suite.add_expectation(
    ge.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "amount", "min_value": 0, "max_value": 1000000}
    )
)

# Run validation
results = context.run_checkpoint(checkpoint_name="orders_checkpoint")
```

**Example 2: dbt Tests**
```yaml
# models/schema.yml
models:
  - name: fct_orders
    columns:
      - name: order_id
        tests:
          - unique
          - not_null
      - name: customer_id
        tests:
          - not_null
          - relationships:
              to: ref('dim_customers')
              field: customer_id
      - name: amount
        tests:
          - dbt_utils.expression_is_true:
              expression: ">= 0"
```

---

**Interview Tip:** "I implement data quality at three levels: schema validation on ingest, dbt tests on transforms, and Great Expectations for comprehensive checks. Failed checks alert and optionally block pipelines."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Data Lineage

**Definition:** Tracking the origin, movement, and transformation of data throughout its lifecycle, enabling impact analysis and debugging.

---

**Lineage Visualization:**
```
┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│  Source API  │───▶│  stg_orders  │───▶│  fct_orders  │
└──────────────┘    └──────────────┘    └──────────────┘
                            │                   │
                            ▼                   ▼
                    ┌──────────────┐    ┌──────────────┐
                    │ dim_products │    │ rpt_sales    │
                    └──────────────┘    └──────────────┘
```

---

**Example 1: dbt Lineage**
```sql
-- dbt automatically tracks lineage via ref()
-- models/fct_orders.sql
SELECT 
    o.order_id,
    o.customer_id,
    c.customer_name,
    p.product_name,
    o.amount
FROM {{ ref('stg_orders') }} o
LEFT JOIN {{ ref('dim_customers') }} c USING (customer_id)
LEFT JOIN {{ ref('dim_products') }} p USING (product_id)

-- dbt docs generate creates visual lineage graph
```

**Example 2: OpenLineage Integration**
```python
# Emit lineage events from Spark
from openlineage.client import OpenLineageClient

client = OpenLineageClient(url="http://marquez:5000")

# On job start
client.emit(
    RunEvent(
        eventType=EventType.START,
        inputs=[Dataset(namespace="s3", name="raw_orders")],
        outputs=[Dataset(namespace="s3", name="clean_orders")]
    )
)
```

---

**✅ Pros:** Impact analysis, debugging, compliance
**❌ Cons:** Implementation effort, keeping lineage current

**Interview Tip:** "I use dbt for SQL lineage and OpenLineage for Spark jobs. When a source schema changes, I can instantly see all downstream impacts before they break."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Data Catalog

**Definition:** A centralized inventory of data assets with metadata, enabling discovery, understanding, and governance of organizational data.

---

**Catalog Components:**
```
┌─────────────────────────────────────────────────────────────┐
│                      DATA CATALOG                           │
├─────────────────────────────────────────────────────────────┤
│  Technical Metadata    │  Business Metadata   │  Operational │
│  ─────────────────     │  ─────────────────   │  ────────── │
│  • Column names        │  • Descriptions      │  • Freshness │
│  • Data types          │  • Business owners   │  • Row counts│
│  • Schema versions     │  • Data domains      │  • Usage     │
│  • Partitioning        │  • Glossary terms    │  • Lineage   │
└─────────────────────────────────────────────────────────────┘
```

---

**Example 1: Unity Catalog**
```sql
-- Create catalog hierarchy
CREATE CATALOG analytics;
CREATE SCHEMA analytics.sales;

-- Add table with metadata
CREATE TABLE analytics.sales.fact_orders (
    order_id BIGINT COMMENT 'Unique order identifier',
    customer_id STRING COMMENT 'Reference to dim_customers',
    amount DECIMAL(12,2) COMMENT 'Order total in USD'
)
COMMENT 'Daily order transactions from e-commerce platform';

-- Set owner
ALTER TABLE analytics.sales.fact_orders SET OWNER TO sales_team;

-- Add tags
ALTER TABLE analytics.sales.fact_orders SET TAGS ('pii' = 'false', 'domain' = 'sales');
```

**Example 2: AWS Glue Catalog**
```python
import boto3

glue = boto3.client('glue')

glue.create_table(
    DatabaseName='analytics',
    TableInput={
        'Name': 'fact_orders',
        'Description': 'Daily order transactions',
        'Owner': 'data-team',
        'Parameters': {
            'classification': 'parquet',
            'has_pii': 'false'
        },
        'StorageDescriptor': {
            'Columns': [
                {'Name': 'order_id', 'Type': 'bigint', 'Comment': 'Unique order ID'},
                {'Name': 'amount', 'Type': 'decimal(12,2)', 'Comment': 'Order amount'}
            ],
            'Location': 's3://data-lake/fact_orders/'
        }
    }
)
```

---

**Interview Tip:** "A catalog is essential at scale. I implement Unity Catalog or AWS Glue for technical metadata, and add business context with descriptions, owners, and tags. This enables self-service discovery."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

### Data Governance

**Definition:** The framework of policies, processes, and standards that ensure data is managed securely, compliantly, and effectively across the organization.

---

**Governance Pillars:**
```
┌─────────────────────────────────────────────────────────────┐
│                    DATA GOVERNANCE                          │
├──────────────┬──────────────┬──────────────┬───────────────┤
│   Security   │   Quality    │  Compliance  │   Lifecycle   │
│   ────────   │   ────────   │  ──────────  │   ─────────   │
│ • Access     │ • Accuracy   │ • GDPR       │ • Retention   │
│ • Encryption │ • Timeliness │ • HIPAA      │ • Archival    │
│ • Masking    │ • Validation │ • SOC2       │ • Deletion    │
│ • Audit      │ • Monitoring │ • PCI-DSS    │ • Versioning  │
└──────────────┴──────────────┴──────────────┴───────────────┘
```

---

**Example 1: Access Control**
```sql
-- Role-based access control
CREATE ROLE sales_analyst;
GRANT SELECT ON TABLE analytics.sales.* TO sales_analyst;
GRANT USAGE ON SCHEMA analytics.sales TO sales_analyst;

-- Row-level security
CREATE ROW ACCESS POLICY region_filter AS (region STRING)
RETURN current_user_region() = region OR is_admin();

ALTER TABLE fact_orders SET ROW ACCESS POLICY region_filter ON (region);

-- Column-level masking
CREATE FUNCTION mask_email(email STRING) 
RETURNS STRING 
RETURN CONCAT(LEFT(email, 2), '***@', SPLIT(email, '@')[1]);

ALTER TABLE customers ALTER COLUMN email SET MASK mask_email;
```

---

**Interview Tip:** "Governance isn't just policies—it's implementation. I enforce access control at the catalog level, implement column masking for PII, and use dbt tests for data quality. Compliance is built into the pipeline."

[↑ Back to Tier 1](#tier-1---must-know-focus-first)

---

## Tier 2: Advanced Architecture Patterns

### Event-Driven Architecture

**Definition:** An architectural pattern where systems communicate through events (state changes), enabling loose coupling and real-time responsiveness.

---

**Event-Driven Flow:**
```
┌─────────────┐    Event     ┌─────────────┐    Event     ┌─────────────┐
│  Producer   │─────────────▶│   Broker    │─────────────▶│  Consumer   │
│  (Source)   │              │   (Kafka)   │              │  (Handler)  │
└─────────────┘              └─────────────┘              └─────────────┘
                                    │
                                    ▼
                             ┌─────────────┐
                             │  Consumer 2 │
                             │  (Analytics)│
                             └─────────────┘
```

---

**Example 1: Kafka Event Architecture**
```python
from confluent_kafka import Producer, Consumer

# Producer: Emit order events
producer = Producer({'bootstrap.servers': 'kafka:9092'})

def on_order_created(order):
    event = {
        'event_type': 'order.created',
        'event_id': str(uuid4()),
        'timestamp': datetime.utcnow().isoformat(),
        'payload': {
            'order_id': order.id,
            'customer_id': order.customer_id,
            'amount': order.amount
        }
    }
    producer.produce('orders', json.dumps(event).encode())

# Consumer: React to events
consumer = Consumer({
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'inventory-service',
    'auto.offset.reset': 'earliest'
})
consumer.subscribe(['orders'])

while True:
    msg = consumer.poll(1.0)
    if msg and msg.value():
        event = json.loads(msg.value())
        if event['event_type'] == 'order.created':
            update_inventory(event['payload'])
```

**Example 2: Event Schema**
```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "order.created",
  "event_time": "2025-01-15T10:30:00Z",
  "source": "order-service",
  "correlation_id": "req-12345",
  "payload": {
    "order_id": 1001,
    "customer_id": "C001",
    "items": [{"sku": "PROD-1", "quantity": 2}],
    "total": 150.00
  },
  "metadata": {
    "version": "1.0",
    "schema_id": "order-created-v1"
  }
}
```

---

**✅ Pros:** Loose coupling, scalability, real-time
**❌ Cons:** Eventual consistency, debugging complexity, ordering challenges

**Interview Tip:** "Event-driven enables independent scaling and loose coupling. I design events as immutable facts with schema versioning. The key challenge is handling out-of-order events and ensuring idempotent consumers."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Event Sourcing

**Definition:** Storing state changes as a sequence of events rather than current state, enabling complete audit trails and temporal queries.

---

**Event Sourcing vs. Traditional:**
```
Traditional:                    Event Sourcing:
┌─────────────────┐            ┌─────────────────────────────────┐
│ Account: $500   │            │ Event 1: Created($1000)         │
│ (Current State) │            │ Event 2: Withdrawal($300)       │
└─────────────────┘            │ Event 3: Deposit($200)          │
                               │ Event 4: Withdrawal($400)       │
                               │ Current State = $500 (computed) │
                               └─────────────────────────────────┘
```

---

**Example 1: Event Store**
```python
# Event store table
"""
CREATE TABLE events (
    stream_id VARCHAR(255),
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(100),
    event_data JSONB,
    event_time TIMESTAMP,
    version INT
);
"""

class EventStore:
    def append(self, stream_id: str, event: Event):
        self.db.execute("""
            INSERT INTO events (stream_id, event_id, event_type, event_data, event_time, version)
            VALUES (?, ?, ?, ?, ?, (SELECT COALESCE(MAX(version), 0) + 1 FROM events WHERE stream_id = ?))
        """, [stream_id, event.id, event.type, json.dumps(event.data), event.time, stream_id])
    
    def get_events(self, stream_id: str, from_version: int = 0):
        return self.db.query("""
            SELECT * FROM events 
            WHERE stream_id = ? AND version > ?
            ORDER BY version
        """, [stream_id, from_version])

# Reconstruct state from events
def get_account_balance(account_id: str) -> float:
    events = event_store.get_events(account_id)
    balance = 0
    for event in events:
        if event.type == 'deposited':
            balance += event.data['amount']
        elif event.type == 'withdrawn':
            balance -= event.data['amount']
    return balance
```

---

**✅ Pros:** Complete audit trail, time travel, debugging
**❌ Cons:** Storage growth, query complexity, eventual consistency

**Interview Tip:** "Event sourcing shines for audit requirements and temporal queries. I pair it with CQRS - events for writes, materialized views for reads. The trade-off is storage growth and query complexity."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Microservices Architecture

**Definition:** Decomposing applications into independently deployable services, each owning its data and communicating via APIs or events.

---

**Microservices Data Patterns:**
```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Order Service  │     │ Customer Service│     │Inventory Service│
│  ┌───────────┐  │     │  ┌───────────┐  │     │  ┌───────────┐  │
│  │ Orders DB │  │     │  │Customers  │  │     │  │ Inventory │  │
│  │ (Postgres)│  │     │  │   DB      │  │     │  │    DB     │  │
│  └───────────┘  │     │  └───────────┘  │     │  └───────────┘  │
└────────┬────────┘     └────────┬────────┘     └────────┬────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 ▼
                    ┌─────────────────────────┐
                    │    Event Bus (Kafka)    │
                    └─────────────────────────┘
                                 │
                                 ▼
                    ┌─────────────────────────┐
                    │   Analytics Data Lake   │
                    │   (Consolidated View)   │
                    └─────────────────────────┘
```

---

**Example: Data Integration Pattern**
```python
# CDC from microservices to data lake
# Each service publishes change events

# Order service publishes
def on_order_change(order, change_type):
    producer.produce('cdc.orders', {
        'op': change_type,  # 'c', 'u', 'd'
        'after': order.to_dict(),
        'ts_ms': int(time.time() * 1000)
    })

# Data platform consumes all CDC topics
spark.readStream \
    .format("kafka") \
    .option("subscribe", "cdc.orders,cdc.customers,cdc.inventory") \
    .load() \
    .writeStream \
    .format("delta") \
    .option("mergeSchema", "true") \
    .start()
```

---

**✅ Pros:** Independent scaling, technology freedom, fault isolation
**❌ Cons:** Distributed data complexity, eventual consistency, joins across services

**Interview Tip:** "In microservices, each service owns its data. For analytics, I use CDC to stream changes to a central data lake where we can join across domains. The API layer handles operational queries."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### CQRS (Command Query Responsibility Segregation)

**Definition:** Separating read and write models, allowing independent optimization and scaling of each.

---

**CQRS Architecture:**
```
        Commands (Writes)                    Queries (Reads)
              │                                    │
              ▼                                    ▼
     ┌─────────────────┐                 ┌─────────────────┐
     │  Command Model  │   ──Sync──▶     │   Query Model   │
     │   (Normalized)  │   Events/CDC    │ (Denormalized)  │
     │   PostgreSQL    │                 │   Elasticsearch │
     └─────────────────┘                 └─────────────────┘
```

---

**Example: Order System CQRS**
```python
# Write side: Normalized for integrity
class OrderCommandHandler:
    def create_order(self, cmd: CreateOrderCommand):
        # Validate and write to normalized tables
        order = Order(
            customer_id=cmd.customer_id,
            items=cmd.items
        )
        self.order_repo.save(order)
        
        # Publish event for read side
        self.event_publisher.publish(OrderCreated(
            order_id=order.id,
            customer_id=order.customer_id,
            items=order.items,
            total=order.total
        ))

# Read side: Denormalized for fast queries
class OrderProjection:
    def on_order_created(self, event: OrderCreated):
        # Update denormalized view
        self.elasticsearch.index('orders', {
            'order_id': event.order_id,
            'customer_name': self.get_customer_name(event.customer_id),
            'product_names': [self.get_product_name(i.product_id) for i in event.items],
            'total': event.total,
            'status': 'created'
        })
```

---

**✅ Pros:** Optimized reads and writes, independent scaling
**❌ Cons:** Eventual consistency, complexity, sync maintenance

**Interview Tip:** "CQRS is powerful when read and write patterns differ significantly. I use normalized PostgreSQL for writes and denormalized Elasticsearch for complex search queries. The sync happens via events."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Saga Pattern

**Definition:** Managing distributed transactions across microservices through a sequence of local transactions coordinated by events or a coordinator.

---

**Saga Types:**
```
Choreography (Event-Based):           Orchestration (Coordinator):
┌─────────┐   event   ┌─────────┐     ┌─────────────┐
│Order Svc│──────────▶│Inventory│     │ Saga        │──▶ Order Svc
└─────────┘           └────┬────┘     │ Orchestrator│──▶ Inventory
                           │event     │             │──▶ Payment
                           ▼          └─────────────┘
                     ┌─────────┐           │
                     │ Payment │           ▼ (Compensate on failure)
                     └─────────┘
```

---

**Example: Order Saga**
```python
# Orchestrator-based saga
class OrderSaga:
    def __init__(self, order_id):
        self.order_id = order_id
        self.state = 'pending'
        self.compensations = []
    
    async def execute(self):
        try:
            # Step 1: Reserve inventory
            await self.inventory_service.reserve(self.order_id)
            self.compensations.append(
                lambda: self.inventory_service.release(self.order_id)
            )
            
            # Step 2: Process payment
            await self.payment_service.charge(self.order_id)
            self.compensations.append(
                lambda: self.payment_service.refund(self.order_id)
            )
            
            # Step 3: Confirm order
            await self.order_service.confirm(self.order_id)
            self.state = 'completed'
            
        except Exception as e:
            # Rollback: Execute compensations in reverse
            self.state = 'compensating'
            for compensation in reversed(self.compensations):
                await compensation()
            self.state = 'failed'
```

---

**✅ Pros:** Distributed consistency, failure recovery
**❌ Cons:** Complexity, debugging difficulty, partial failure states

**Interview Tip:** "Sagas handle distributed transactions without distributed locks. I prefer orchestration for complex flows because it's easier to debug. Each step must be idempotent and have a compensation action."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

## Tier 2: Distributed Systems Concepts

### CAP Theorem

**Definition:** A distributed system can only guarantee two of three properties: Consistency, Availability, and Partition Tolerance.

---

**CAP Trade-offs:**
```
                    Consistency
                         ▲
                        /│\
                       / │ \
                      /  │  \
                     /   │   \
                    / CP │ CA \
                   /     │     \
                  /      │      \
                 /       │       \
                /________|________\
         Partition              Availability
         Tolerance        AP
```

---

**System Classification:**
| System | CAP Choice | Trade-off |
|--------|------------|-----------|
| **PostgreSQL** | CA | No partition tolerance (single node) |
| **Cassandra** | AP | Eventual consistency |
| **MongoDB** | CP | Unavailable during partition |
| **DynamoDB** | AP (default) | Tunable consistency |

---

**Example: Choosing Consistency Model**
```python
# DynamoDB: Tunable consistency
import boto3

dynamodb = boto3.client('dynamodb')

# Eventually consistent read (faster, AP)
response = dynamodb.get_item(
    TableName='orders',
    Key={'order_id': {'S': '12345'}},
    ConsistentRead=False  # Default
)

# Strongly consistent read (slower, CP)
response = dynamodb.get_item(
    TableName='orders',
    Key={'order_id': {'S': '12345'}},
    ConsistentRead=True  # Always latest
)
```

---

**Interview Tip:** "CAP means during a network partition, we choose either consistency or availability. For financial data, I choose CP (reject writes during partition). For analytics, AP with eventual consistency is fine."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Consistency Models

**Definition:** Different guarantees about when and how updates become visible across distributed nodes.

---

**Consistency Spectrum:**
```
Strong                                                    Eventual
Consistency ◀──────────────────────────────────────────▶ Consistency
    │                                                          │
    ▼                                                          ▼
Linearizable > Sequential > Causal > Read-Your-Writes > Eventual
(Slowest)                                               (Fastest)
```

---

**Example: Consistency in Practice**
```python
# Strong consistency: Synchronous replication
class StrongConsistency:
    def write(self, key, value):
        # Wait for all replicas to acknowledge
        acks = [replica.write(key, value) for replica in self.replicas]
        if all(acks):
            return True
        raise WriteFailedException()

# Eventual consistency: Async replication
class EventualConsistency:
    def write(self, key, value):
        # Write to primary only
        self.primary.write(key, value)
        # Background sync to replicas
        for replica in self.replicas:
            self.queue.add(SyncTask(replica, key, value))
        return True
```

---

**Interview Tip:** "I choose consistency based on use case. User-facing writes need read-your-writes consistency. Analytics can use eventual consistency. The key is understanding business requirements."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Data Sharding

**Definition:** Horizontally partitioning data across multiple database instances based on a shard key.

---

**Sharding Strategies:**
```
Hash Sharding:              Range Sharding:            Directory Sharding:
hash(user_id) % N           user_id 1-1M → Shard1      Lookup table maps
                            user_id 1M-2M → Shard2     key → shard
┌───────┐                   ┌───────┐                  ┌───────────┐
│Shard 0│ hash=0,N,2N...    │Shard 1│ 1-1M             │ Directory │
├───────┤                   ├───────┤                  │   Table   │
│Shard 1│ hash=1,N+1...     │Shard 2│ 1M-2M            └─────┬─────┘
├───────┤                   ├───────┤                        │
│Shard 2│ hash=2,N+2...     │Shard 3│ 2M-3M            Lookup → Route
└───────┘                   └───────┘
```

---

**Example: Application-Level Sharding**
```python
class ShardedDatabase:
    def __init__(self, shard_count: int):
        self.shards = [create_connection(i) for i in range(shard_count)]
    
    def get_shard(self, shard_key: str) -> Connection:
        """Consistent hashing for shard selection"""
        shard_id = hash(shard_key) % len(self.shards)
        return self.shards[shard_id]
    
    def query(self, shard_key: str, sql: str):
        shard = self.get_shard(shard_key)
        return shard.execute(sql)
    
    def query_all_shards(self, sql: str):
        """Fan-out query for cross-shard operations"""
        results = []
        for shard in self.shards:
            results.extend(shard.execute(sql))
        return results
```

---

**✅ Pros:** Horizontal scaling, data locality
**❌ Cons:** Cross-shard queries expensive, resharding complexity

**Interview Tip:** "I shard by the key most queries filter on (usually customer_id or tenant_id). The challenge is cross-shard joins - I either denormalize or use a separate analytics database."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Data Federation

**Definition:** Creating a unified view across multiple heterogeneous data sources without physically moving data.

---

**Example: Presto/Trino Federation**
```sql
-- Query across multiple sources in single SQL
SELECT 
    o.order_id,
    o.amount,
    c.customer_name,
    i.stock_level
FROM mysql.sales.orders o
JOIN postgresql.crm.customers c ON o.customer_id = c.id
JOIN mongodb.inventory.products i ON o.product_id = i.product_id
WHERE o.order_date > DATE '2025-01-01';

-- Trino connects to multiple catalogs
# catalogs/mysql.properties
connector.name=mysql
connection-url=jdbc:mysql://mysql-host:3306

# catalogs/postgresql.properties
connector.name=postgresql
connection-url=jdbc:postgresql://pg-host:5432/crm
```

---

**✅ Pros:** No data movement, real-time access, single query interface
**❌ Cons:** Query performance depends on sources, no transformations

**Interview Tip:** "Federation is great for ad-hoc queries across sources. For production analytics, I extract to a lakehouse for better performance and governance."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

## Tier 2: Data Integration & Security

### Change Data Capture (CDC)

**Definition:** Capturing and streaming database changes (inserts, updates, deletes) in real-time for downstream consumption.

---

**CDC Methods:**
```
Log-Based (Recommended):        Trigger-Based:           Query-Based:
┌─────────────┐                ┌─────────────┐          ┌─────────────┐
│ Transaction │                │   Table     │          │   Table     │
│     Log     │──▶ Debezium    │   (Write)   │          │ (Polling)   │
└─────────────┘                └──────┬──────┘          └──────┬──────┘
                                      │Trigger                 │Query
                                      ▼                        ▼
                               ┌─────────────┐          SELECT * WHERE
                               │ Shadow Table│          updated_at > ?
                               └─────────────┘
```

---

**Example 1: Debezium CDC**
```json
// Debezium connector configuration
{
  "name": "postgres-cdc",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "cdc_user",
    "database.password": "***",
    "database.dbname": "sales",
    "table.include.list": "public.orders,public.customers",
    "topic.prefix": "cdc",
    "plugin.name": "pgoutput"
  }
}

// CDC event format
{
  "op": "u",  // c=create, u=update, d=delete
  "before": {"id": 1, "status": "pending"},
  "after": {"id": 1, "status": "shipped"},
  "source": {
    "table": "orders",
    "ts_ms": 1705312800000
  }
}
```

**Example 2: CDC to Delta Lake**
```python
# Stream CDC events to Delta Lake
cdc_stream = spark.readStream \
    .format("kafka") \
    .option("subscribe", "cdc.public.orders") \
    .load()

parsed = cdc_stream.select(
    from_json(col("value").cast("string"), cdc_schema).alias("cdc")
).select("cdc.*")

# Apply CDC operations
def apply_cdc(batch_df, batch_id):
    deletes = batch_df.filter("op = 'd'").select("before.*")
    upserts = batch_df.filter("op IN ('c', 'u')").select("after.*")
    
    # Delete records
    DeltaTable.forName(spark, "orders").delete(
        col("id").isin(deletes.select("id").collect())
    )
    
    # Upsert records
    DeltaTable.forName(spark, "orders").merge(
        upserts, "target.id = source.id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

parsed.writeStream.foreachBatch(apply_cdc).start()
```

---

**✅ Pros:** Real-time, low source impact, complete change history
**❌ Cons:** Setup complexity, schema evolution challenges

**Interview Tip:** "Log-based CDC with Debezium is my go-to for real-time replication. It reads the transaction log, so zero impact on source queries. I stream to Kafka then apply changes to Delta Lake."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Master Data Management (MDM)

**Definition:** Creating a single, authoritative source of truth for core business entities (customers, products, locations) across the organization.

---

**MDM Architecture:**
```
┌─────────────────────────────────────────────────────────────┐
│                    MASTER DATA HUB                          │
├─────────────────────────────────────────────────────────────┤
│  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐  │
│  │Customer │    │ Product │    │Location │    │ Vendor  │  │
│  │ Master  │    │ Master  │    │ Master  │    │ Master  │  │
│  └────┬────┘    └────┬────┘    └────┬────┘    └────┬────┘  │
│       │              │              │              │        │
│       └──────────────┴──────────────┴──────────────┘        │
│                              │                              │
├──────────────────────────────┼──────────────────────────────┤
│  Source    │   Matching &    │   Distribution               │
│  Systems   │   Merging       │   to Systems                 │
│  ──────────│   ───────────   │   ────────────               │
│  CRM       │   Fuzzy Match   │   Data Warehouse             │
│  ERP       │   Golden Record │   Applications               │
│  E-commerce│   Survivorship  │   APIs                       │
└─────────────────────────────────────────────────────────────┘
```

---

**Example: Customer MDM**
```sql
-- Golden record creation with survivorship rules
CREATE TABLE customer_master AS
WITH ranked_sources AS (
    SELECT 
        customer_id,
        email,
        phone,
        name,
        address,
        source_system,
        updated_at,
        -- Rank sources by trust level
        ROW_NUMBER() OVER (
            PARTITION BY customer_id 
            ORDER BY 
                CASE source_system 
                    WHEN 'CRM' THEN 1      -- Most trusted
                    WHEN 'ERP' THEN 2
                    WHEN 'ECOM' THEN 3
                END,
                updated_at DESC
        ) as rn
    FROM all_customer_sources
)
SELECT 
    customer_id,
    -- Survivorship: Take from most trusted source
    MAX(CASE WHEN rn = 1 THEN email END) as email,
    MAX(CASE WHEN rn = 1 THEN name END) as name,
    -- Or: Take most recent non-null
    FIRST_VALUE(phone IGNORE NULLS) OVER (PARTITION BY customer_id ORDER BY updated_at DESC) as phone
FROM ranked_sources
GROUP BY customer_id;
```

---

**Interview Tip:** "MDM is about creating golden records from multiple sources. I define survivorship rules (which source wins), use fuzzy matching for deduplication, and distribute the master to downstream systems."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Access Control

**Definition:** Controlling who can access what data through role-based (RBAC), attribute-based (ABAC), and row/column-level security.

---

**Access Control Layers:**
```
┌─────────────────────────────────────────────────────────────┐
│                    ACCESS CONTROL                           │
├──────────────────┬──────────────────┬───────────────────────┤
│   Table Level    │   Column Level   │    Row Level          │
│   ────────────   │   ────────────   │    ─────────          │
│  GRANT SELECT    │  Column Masking  │  Row Access Policy    │
│  GRANT INSERT    │  Column Redaction│  Dynamic Filtering    │
│  REVOKE DELETE   │  Tokenization    │  Tenant Isolation     │
└──────────────────┴──────────────────┴───────────────────────┘
```

---

**Example: Multi-Level Security**
```sql
-- Role-based access
CREATE ROLE analyst;
GRANT SELECT ON SCHEMA analytics TO analyst;
REVOKE SELECT ON TABLE analytics.sensitive_data FROM analyst;

-- Column masking
CREATE MASKING POLICY mask_ssn AS (val STRING)
RETURNS STRING ->
    CASE 
        WHEN CURRENT_ROLE() = 'admin' THEN val
        ELSE CONCAT('XXX-XX-', RIGHT(val, 4))
    END;

ALTER TABLE employees MODIFY COLUMN ssn SET MASKING POLICY mask_ssn;

-- Row-level security
CREATE ROW ACCESS POLICY region_filter AS (region STRING)
RETURNS BOOLEAN ->
    region = CURRENT_USER_REGION() OR IS_ROLE('global_admin');

ALTER TABLE sales SET ROW ACCESS POLICY region_filter ON (region);

-- Query result (for US analyst):
SELECT * FROM sales;  -- Only returns rows where region = 'US'
```

---

**Interview Tip:** "I implement defense in depth: role-based for table access, column masking for PII, row-level security for tenant isolation. All enforced at the platform level, not application."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Encryption Methods

**Definition:** Protecting data confidentiality through encryption at rest, in transit, and field-level for sensitive data.

---

**Encryption Layers:**
```
At Rest:                 In Transit:              Field Level:
┌─────────────┐         ┌─────────────┐          ┌─────────────┐
│  S3 SSE-KMS │         │  TLS 1.3    │          │  AES-256    │
│  ───────────│         │  ─────────  │          │  ──────────│
│  Files      │         │  API ◀─────▶│          │  SSN: enc() │
│  Encrypted  │         │      HTTPS  │          │  CC: enc()  │
│  with CMK   │         │             │          │  Name: plain│
└─────────────┘         └─────────────┘          └─────────────┘
```

---

**Example: Encryption in Practice**
```python
# Field-level encryption
from cryptography.fernet import Fernet

class FieldEncryptor:
    def __init__(self, key):
        self.cipher = Fernet(key)
    
    def encrypt(self, value: str) -> str:
        return self.cipher.encrypt(value.encode()).decode()
    
    def decrypt(self, encrypted: str) -> str:
        return self.cipher.decrypt(encrypted.encode()).decode()

# At rest: S3 encryption
import boto3
s3 = boto3.client('s3')
s3.put_object(
    Bucket='secure-data',
    Key='data.parquet',
    Body=data,
    ServerSideEncryption='aws:kms',
    SSEKMSKeyId='arn:aws:kms:...'
)

# In transit: Always HTTPS
spark.read \
    .option("url", "https://database:443/") \
    .option("sslmode", "require") \
    .jdbc(...)
```

---

**Interview Tip:** "Encryption at rest is table stakes (enable SSE-KMS on S3). In transit means TLS everywhere. Field-level encryption is for sensitive columns that shouldn't be readable even by DBAs."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

### Data Anonymization

**Definition:** Techniques to protect personal data while maintaining analytical utility: masking, pseudonymization, generalization, and differential privacy.

---

**Anonymization Techniques:**
| Technique | Example | Reversible? |
|-----------|---------|-------------|
| **Masking** | `john@email.com` → `j***@e***.com` | No |
| **Pseudonymization** | `John Smith` → `USER_12345` | Yes (with key) |
| **Generalization** | Age 27 → Age 25-30 | No |
| **Perturbation** | Salary $52,340 → $52,000 | No |
| **K-Anonymity** | Ensure k identical records | No |

---

**Example: Anonymization Pipeline**
```python
import hashlib
from faker import Faker

fake = Faker()

def anonymize_record(record):
    return {
        # Pseudonymize with hash (reversible with lookup)
        'customer_id': hashlib.sha256(record['email'].encode()).hexdigest()[:16],
        
        # Generalize age to buckets
        'age_group': f"{(record['age'] // 10) * 10}-{(record['age'] // 10) * 10 + 9}",
        
        # Mask email
        'email_domain': record['email'].split('@')[1],
        
        # Perturb location (add noise)
        'city': fake.city() if record.get('sensitive') else record['city'],
        
        # Keep analytical fields
        'purchase_amount': record['purchase_amount'],
        'purchase_date': record['purchase_date']
    }

# Apply k-anonymity
def ensure_k_anonymity(df, quasi_identifiers, k=5):
    """Ensure each combination appears at least k times"""
    counts = df.groupby(quasi_identifiers).size()
    valid_combos = counts[counts >= k].index
    return df[df.set_index(quasi_identifiers).index.isin(valid_combos)]
```

---

**Interview Tip:** "I use pseudonymization when we need to join across datasets (keep the hash). For public datasets, I apply k-anonymity ensuring every quasi-identifier combo has 5+ records."

[↑ Back to Tier 2](#tier-2---senior-level-differentiators)

---

## Tier 3: Modern Data Paradigms

### Data Mesh

**Definition:** A decentralized approach where domain teams own their data as products, with federated governance and self-serve infrastructure.

---

**Data Mesh Principles:**
```
┌─────────────────────────────────────────────────────────────────────────┐
│                           DATA MESH                                     │
├─────────────────────────────────────────────────────────────────────────┤
│  1. Domain Ownership     │  2. Data as Product    │  3. Self-Serve     │
│  ──────────────────      │  ─────────────────     │  ──────────────    │
│  Teams own their data    │  Discoverable          │  Platform enables  │
│  End-to-end              │  Addressable           │  domains to build  │
│  responsibility          │  Trustworthy           │  without tickets   │
├─────────────────────────────────────────────────────────────────────────┤
│                    4. Federated Governance                              │
│                    ─────────────────────────                            │
│                    Global standards + Local autonomy                    │
└─────────────────────────────────────────────────────────────────────────┘
```

---

**Example: Domain Data Product**
```yaml
# Data product manifest
name: customer-360
domain: customer-success
owner: customer-success-team@company.com
version: 2.1.0

# Ports: How consumers access
output_ports:
  - name: customer_360_table
    type: delta_table
    location: s3://data-products/customer-success/customer-360/
    schema: schemas/customer_360.json
  
  - name: customer_360_api
    type: rest_api
    endpoint: https://api.internal/customer-360/v2
    
# Quality SLAs
sla:
  freshness: 1_hour
  availability: 99.9%
  
# Lineage
input_ports:
  - crm.customers
  - billing.subscriptions
  - support.tickets
```

---

**✅ Pros:** Scales with organization, domain expertise, reduces bottlenecks
**❌ Cons:** Requires maturity, governance complexity, duplication risk

**Interview Tip:** "Data mesh works for organizations with strong domain teams. I implement it with a platform team providing self-serve infrastructure and federated governance for interoperability."

[↑ Back to Tier 3](#tier-3---advancedspecialized)

---

### Data Fabric

**Definition:** An AI-powered data management architecture that uses metadata and machine learning to automate data integration, governance, and access across hybrid environments.

---

**Data Fabric Components:**
```
┌─────────────────────────────────────────────────────────────────────────┐
│                         DATA FABRIC                                     │
├─────────────────────────────────────────────────────────────────────────┤
│   ┌─────────────────────────────────────────────────────────────────┐   │
│   │                 Active Metadata Layer                           │   │
│   │  Knowledge Graph ─── ML Recommendations ─── Auto-Classification │   │
│   └─────────────────────────────────────────────────────────────────┘   │
├─────────────────────────────────────────────────────────────────────────┤
│   ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐             │
│   │  Data   │    │  Data   │    │  Data   │    │  Data   │             │
│   │ Catalog │    │ Quality │    │ Lineage │    │ Security│             │
│   └─────────┘    └─────────┘    └─────────┘    └─────────┘             │
├─────────────────────────────────────────────────────────────────────────┤
│   ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐             │
│   │On-Prem  │    │  AWS    │    │  Azure  │    │  GCP    │             │
│   │  Data   │    │  Data   │    │  Data   │    │  Data   │             │
│   └─────────┘    └─────────┘    └─────────┘    └─────────┘             │
└─────────────────────────────────────────────────────────────────────────┘
```

---

**Example: Fabric Capabilities**
```python
# Auto-discovery and classification
class DataFabric:
    def discover_assets(self):
        """Crawl all connected sources"""
        for source in self.sources:
            assets = source.scan()
            for asset in assets:
                # AI classifies data
                asset.classification = self.ml_classifier.predict(asset.sample())
                # Auto-detect PII
                asset.pii_columns = self.pii_detector.scan(asset)
                self.catalog.register(asset)
    
    def recommend_dataset(self, query: str):
        """ML-powered data discovery"""
        embeddings = self.embed(query)
        similar = self.knowledge_graph.semantic_search(embeddings)
        return similar
    
    def auto_create_pipeline(self, source, target):
        """AI generates integration code"""
        mapping = self.schema_matcher.match(source.schema, target.schema)
        return self.code_generator.generate_pipeline(mapping)
```

---

**Interview Tip:** "Data fabric differs from mesh: fabric is technology-centric (AI automation), mesh is organization-centric (domain ownership). I use fabric for automation and mesh for ownership."

[↑ Back to Tier 3](#tier-3---advancedspecialized)

---

### Data Products

**Definition:** Self-contained, reusable data assets with clear ownership, SLAs, documentation, and access interfaces designed for consumption.

---

**Data Product Anatomy:**
```
┌─────────────────────────────────────────────────────────────────────────┐
│                     DATA PRODUCT: Customer 360                          │
├─────────────────────────────────────────────────────────────────────────┤
│  Metadata           │  Interfaces          │  Quality                   │
│  ────────           │  ──────────          │  ───────                   │
│  Owner: CS Team     │  SQL: table          │  Freshness: <1hr           │
│  Domain: Customer   │  API: REST           │  Completeness: 99.5%       │
│  Version: 2.1       │  File: Parquet       │  Tests: 45 passing         │
├─────────────────────────────────────────────────────────────────────────┤
│  Documentation      │  Lineage             │  Access                    │
│  ─────────────      │  ───────             │  ──────                    │
│  Schema docs        │  Sources: 5          │  RBAC configured           │
│  Use cases          │  Consumers: 12       │  PII masked                │
│  Sample queries     │  Transformations: 8  │  Audit logging             │
└─────────────────────────────────────────────────────────────────────────┘
```

---

**Example: Product Specification**
```yaml
# data_product.yaml
apiVersion: dataproduct/v1
kind: DataProduct
metadata:
  name: order-events
  domain: e-commerce
  owner: orders-team@company.com
  tier: gold
  
spec:
  description: |
    Real-time and historical order events enriched with 
    customer and product dimensions.
    
  schema:
    type: delta
    path: s3://products/ecommerce/order-events/
    columns:
      - name: order_id
        type: string
        description: Unique order identifier
        pii: false
      - name: customer_email
        type: string
        description: Customer email (masked for non-admin)
        pii: true
        mask: email_domain_only
        
  slo:
    freshness_minutes: 5
    availability_percent: 99.9
    completeness_percent: 99.5
    
  access:
    default_role: reader
    pii_role: pii_viewer
```

---

**Interview Tip:** "A data product has three components: the data itself, the metadata (schema, lineage, docs), and the access layer (APIs, tables). If any is missing, it's just a dataset, not a product."

[↑ Back to Tier 3](#tier-3---advancedspecialized)

---

### Data Contracts

**Definition:** Formal agreements between data producers and consumers specifying schema, quality, and SLAs, enabling reliable data integration.

---

**Example: Data Contract**
```yaml
# orders_contract.yaml
apiVersion: datacontract.com/v0.0.1
kind: DataContract

id: orders-contract-v2
info:
  title: Orders Data Contract
  version: 2.0.0
  owner: orders-team
  contact:
    email: orders-team@company.com
    
servers:
  production:
    type: kafka
    topic: orders.v2

schema:
  type: avro
  specification:
    type: record
    name: Order
    fields:
      - name: order_id
        type: string
        doc: Unique identifier (UUID v4)
        
      - name: customer_id
        type: string
        doc: Reference to customer entity
        
      - name: amount
        type: 
          type: bytes
          logicalType: decimal
          precision: 12
          scale: 2
        doc: Order total in USD
        
      - name: status
        type:
          type: enum
          name: OrderStatus
          symbols: [PENDING, CONFIRMED, SHIPPED, DELIVERED, CANCELLED]
          
quality:
  - type: schema_compliance
    threshold: 100%
  - type: freshness
    max_delay: 5_minutes
  - type: field_not_null
    field: order_id
    threshold: 100%
    
terms:
  usage: Internal analytics and ML only
  retention: 7 years
  billing: Cost allocated to consumer
```

---

**Contract Enforcement:**
```python
# Validate data against contract
from datacontract import DataContract

contract = DataContract.load('orders_contract.yaml')

def validate_order(order):
    result = contract.validate(order)
    if not result.valid:
        # Reject non-compliant data
        raise ContractViolation(result.errors)
    return order

# CI/CD: Check breaking changes
def check_backward_compatibility(old_contract, new_contract):
    breaking = new_contract.breaking_changes(old_contract)
    if breaking:
        raise BreakingChangeError(f"Breaking changes: {breaking}")
```

---

**Interview Tip:** "Data contracts shift schema ownership to producers. Before schema changes, they must check with consumers. I enforce contracts in CI/CD - breaking changes fail the pipeline."

[↑ Back to Tier 3](#tier-3---advancedspecialized)

---

### Schema Registry

**Definition:** A centralized service for managing and evolving schemas with compatibility guarantees, essential for event-driven architectures.

---

**Example: Confluent Schema Registry**
```python
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

# Connect to registry
registry = SchemaRegistryClient({'url': 'http://schema-registry:8081'})

# Register schema (auto-creates subject)
schema = """
{
  "type": "record",
  "name": "Order",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "amount", "type": "double"}
  ]
}
"""

schema_id = registry.register_schema(
    subject='orders-value',
    schema=Schema(schema, 'AVRO')
)

# Set compatibility mode
registry.set_compatibility(
    subject='orders-value',
    level='BACKWARD'  # New schema can read old data
)

# Check compatibility before deploying
is_compatible = registry.test_compatibility(
    subject='orders-value',
    schema=new_schema
)
```

---

**Compatibility Modes:**
| Mode | Description | Safe Changes |
|------|-------------|--------------|
| **BACKWARD** | New can read old | Add optional fields, remove fields |
| **FORWARD** | Old can read new | Add fields, remove optional |
| **FULL** | Both directions | Only optional field changes |
| **NONE** | No checks | Any change |

---

**Interview Tip:** "Schema registry prevents breaking changes in event-driven systems. I use BACKWARD compatibility - new consumers can always read old messages. Adding optional fields is always safe."

[↑ Back to Tier 3](#tier-3---advancedspecialized)

---

## Tier 3: Infrastructure & Operational Excellence

### Cloud Data Architecture

**Definition:** Designing data systems using cloud-native services with elastic scaling, managed services, and pay-per-use pricing.

---

**Cloud Platform Comparison:**
| Capability | AWS | Azure | GCP |
|------------|-----|-------|-----|
| **Object Storage** | S3 | ADLS Gen2 | GCS |
| **Data Warehouse** | Redshift | Synapse | BigQuery |
| **Lakehouse** | S3 + Athena/EMR | ADLS + Databricks | GCS + BigQuery |
| **Streaming** | Kinesis | Event Hubs | Pub/Sub |
| **Orchestration** | Step Functions/MWAA | Data Factory | Cloud Composer |
| **Catalog** | Glue | Purview | Data Catalog |

---

**Example: AWS Modern Data Stack**
```
┌─────────────────────────────────────────────────────────────────────────┐
│                        AWS DATA ARCHITECTURE                            │
├─────────────────────────────────────────────────────────────────────────┤
│  Ingestion          Transform            Serve              Consume     │
│  ─────────          ─────────            ─────              ───────     │
│  ┌───────┐         ┌───────┐           ┌───────┐          ┌───────┐   │
│  │Kinesis│         │ Glue  │           │Redshift│          │QuickSt│   │
│  │  +    │────────▶│  or   │──────────▶│   or   │────────▶│  ight │   │
│  │Firehose         │  EMR  │           │ Athena │          │       │   │
│  └───────┘         └───────┘           └───────┘          └───────┘   │
│      │                 │                   │                   │       │
│      └─────────────────┴───────────────────┴───────────────────┘       │
│                               │                                         │
│                          ┌─────────┐                                   │
│                          │   S3    │  ◀── Delta Lake / Iceberg         │
│                          │ (Lake)  │                                   │
│                          └─────────┘                                   │
└─────────────────────────────────────────────────────────────────────────┘
```

---

**Interview Tip:** "I design cloud architectures with separation of storage and compute. Data lives in object storage (S3/ADLS), compute scales independently. This enables multiple engines on same data."

[↑ Back to Tier 3](#tier-3---advancedspecialized)

---

### DataOps

**Definition:** Applying DevOps practices to data pipelines: CI/CD, version control, testing, monitoring, and automation.

---

**DataOps Practices:**
```
┌─────────────────────────────────────────────────────────────────────────┐
│                           DATAOPS                                       │
├─────────────────────────────────────────────────────────────────────────┤
│  Version Control  │  CI/CD           │  Testing         │  Monitoring  │
│  ───────────────  │  ──────          │  ───────         │  ──────────  │
│  Git for code     │  Auto deploy     │  Unit tests      │  Data quality│
│  Git for schemas  │  Env promotion   │  Integration     │  Pipeline    │
│  dbt docs         │  Blue/green      │  Data validation │  Alerting    │
└─────────────────────────────────────────────────────────────────────────┘
```

---

**Example: dbt CI/CD Pipeline**
```yaml
# .github/workflows/dbt-ci.yml
name: dbt CI/CD

on:
  pull_request:
    branches: [main]
  push:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      - name: Install dbt
        run: pip install dbt-snowflake
        
      - name: Run dbt tests
        run: |
          dbt deps
          dbt build --select state:modified+ --defer --state prod-manifest
        env:
          DBT_TARGET: ci
          
      - name: Check for breaking changes
        run: |
          dbt docs generate
          python scripts/check_breaking_changes.py
          
  deploy:
    needs: test
    if: github.ref == 'refs/heads/main'
    runs-on: ubuntu-latest
    steps:
      - name: Deploy to production
        run: |
          dbt run --target prod
          dbt test --target prod
```

---

**Interview Tip:** "DataOps means treating data pipelines like software: version controlled, tested, deployed through CI/CD, and monitored. dbt + GitHub Actions is my standard stack for SQL transformations."

[↑ Back to Tier 3](#tier-3---advancedspecialized)

---

### Observability

**Definition:** Comprehensive visibility into data systems through metrics, logs, traces, and data quality monitoring.

---

**Observability Pillars:**
```
┌─────────────────────────────────────────────────────────────────────────┐
│                        OBSERVABILITY                                    │
├──────────────────┬──────────────────┬──────────────────┬───────────────┤
│     Metrics      │      Logs        │     Traces       │  Data Quality │
│     ───────      │      ────        │     ──────       │  ─────────── │
│  Pipeline runtime│  Error details   │  Request flow    │  Row counts   │
│  Data freshness  │  Debug context   │  Latency         │  Schema drift │
│  Throughput      │  Audit trail     │  Dependencies    │  Anomalies    │
└──────────────────┴──────────────────┴──────────────────┴───────────────┘
```

---

**Example: Data Observability Stack**
```python
# Custom metrics with OpenTelemetry
from opentelemetry import metrics
from opentelemetry.exporter.prometheus import PrometheusMetricReader

meter = metrics.get_meter("data-pipeline")

# Define metrics
rows_processed = meter.create_counter(
    "rows_processed_total",
    description="Total rows processed"
)

pipeline_duration = meter.create_histogram(
    "pipeline_duration_seconds",
    description="Pipeline execution time"
)

# Use in pipeline
@timer(pipeline_duration)
def run_pipeline():
    df = extract()
    rows_processed.add(df.count(), {"table": "orders"})
    transform_and_load(df)

# Data quality monitoring with Great Expectations
def monitor_data_quality():
    result = context.run_checkpoint("orders_checkpoint")
    
    # Send to monitoring
    for validation in result.results:
        success_rate.record(
            validation.success_percent,
            {"expectation": validation.expectation_type}
        )
        
        if not validation.success:
            alerting.send(f"Data quality failure: {validation}")
```

---

**Interview Tip:** "Observability is more than Airflow task status. I monitor data freshness (when was table last updated), row counts (did we get expected volume), and schema drift (did columns change)."

[↑ Back to Tier 3](#tier-3---advancedspecialized)

---

## Tier 4: Streaming & AI/ML Patterns

### Exactly-Once Semantics

**Definition:** Guaranteeing each message is processed exactly once, even with failures, essential for financial and transactional data.

---

**Delivery Guarantees:**
| Guarantee | Meaning | Use Case |
|-----------|---------|----------|
| **At-Most-Once** | May lose messages | Metrics (acceptable loss) |
| **At-Least-Once** | May duplicate | Idempotent operations |
| **Exactly-Once** | No loss, no duplicates | Transactions, billing |

---

**Example: Kafka Exactly-Once**
```python
from confluent_kafka import Producer, Consumer

# Producer with idempotence
producer = Producer({
    'bootstrap.servers': 'kafka:9092',
    'enable.idempotence': True,
    'acks': 'all',
    'transactional.id': 'my-producer-1'
})

producer.init_transactions()

try:
    producer.begin_transaction()
    producer.produce('topic', value=message)
    producer.commit_transaction()
except Exception:
    producer.abort_transaction()

# Consumer with transactional isolation
consumer = Consumer({
    'bootstrap.servers': 'kafka:9092',
    'isolation.level': 'read_committed',
    'enable.auto.commit': False
})

# Process and commit atomically
msg = consumer.poll()
process(msg)
consumer.commit()
```

---

**Interview Tip:** "Exactly-once requires idempotent producers and transactional commits. For simpler systems, I use at-least-once with idempotent consumers (dedup by message ID)."

[↑ Back to Tier 4](#tier-4---emerging--modern-patterns)

---

### Windowing Strategies

**Definition:** Grouping streaming events by time windows for aggregation: tumbling, sliding, session, and hopping windows.

---

**Window Types:**
```
Tumbling (Fixed, Non-Overlapping):
│ Window 1 │ Window 2 │ Window 3 │
├──────────┼──────────┼──────────┤
0          5          10         15 (minutes)

Sliding (Fixed, Overlapping):
│◀──── Window 1 ────▶│
    │◀──── Window 2 ────▶│
        │◀──── Window 3 ────▶│

Session (Dynamic, Gap-Based):
│◀─Session 1─▶│    │◀──Session 2──▶│
|  events  |  gap   |   events   |
```

---

**Example: Spark Structured Streaming Windows**
```python
from pyspark.sql.functions import window, count, avg

# Tumbling window: 5-minute fixed intervals
tumbling = events \
    .groupBy(window("event_time", "5 minutes"), "user_id") \
    .agg(count("*").alias("event_count"))

# Sliding window: 10-minute window, 5-minute slide
sliding = events \
    .groupBy(window("event_time", "10 minutes", "5 minutes"), "user_id") \
    .agg(avg("value").alias("avg_value"))

# Session window with 30-minute gap
session = events \
    .groupBy(session_window("event_time", "30 minutes"), "user_id") \
    .agg(
        count("*").alias("events_in_session"),
        (max("event_time") - min("event_time")).alias("session_duration")
    )
```

---

**Interview Tip:** "I choose window type based on use case: tumbling for non-overlapping metrics, sliding for moving averages, session for user activity analysis. Watermarks handle late data."

[↑ Back to Tier 4](#tier-4---emerging--modern-patterns)

---

### Feature Store Architecture

**Definition:** A centralized repository for storing, serving, and managing ML features with consistent computation for training and inference.

---

**Feature Store Architecture:**
```
┌─────────────────────────────────────────────────────────────────────────┐
│                       FEATURE STORE                                     │
├─────────────────────────────────────────────────────────────────────────┤
│  Feature Definition    │  Offline Store      │  Online Store            │
│  ─────────────────     │  ─────────────      │  ────────────            │
│  Transformations       │  Historical data    │  Low-latency lookup      │
│  Version control       │  Training data      │  Real-time inference     │
│  Point-in-time         │  (Delta/Parquet)    │  (Redis/DynamoDB)        │
├─────────────────────────────────────────────────────────────────────────┤
│                    Feature Registry                                     │
│                    ────────────────                                     │
│                    Metadata, lineage, monitoring                        │
└─────────────────────────────────────────────────────────────────────────┘
```

---

**Example: Feast Feature Store**
```python
from feast import FeatureStore, Entity, FeatureView, Field
from feast.types import Float32, String

# Define entity
customer = Entity(
    name="customer",
    join_keys=["customer_id"]
)

# Define feature view
customer_features = FeatureView(
    name="customer_features",
    entities=[customer],
    schema=[
        Field(name="total_purchases", dtype=Float32),
        Field(name="avg_order_value", dtype=Float32),
        Field(name="days_since_last_purchase", dtype=Float32),
    ],
    source=BigQuerySource(
        table="project.dataset.customer_features"
    ),
    online=True,  # Materialize to online store
    ttl=timedelta(days=1)
)

# Training: Point-in-time join
store = FeatureStore(repo_path=".")
training_df = store.get_historical_features(
    entity_df=labels_df,  # customer_id + event_timestamp + label
    features=["customer_features:total_purchases", 
              "customer_features:avg_order_value"]
).to_df()

# Inference: Low-latency lookup
features = store.get_online_features(
    features=["customer_features:total_purchases"],
    entity_rows=[{"customer_id": "C001"}]
).to_dict()
```

---

**Interview Tip:** "Feature stores solve training-serving skew - same feature definition used for batch training and real-time inference. Point-in-time joins prevent data leakage in training."

[↑ Back to Tier 4](#tier-4---emerging--modern-patterns)

---

### Vector Database Architecture

**Definition:** Specialized databases optimized for storing and querying high-dimensional embeddings for AI applications like semantic search and RAG.

---

**Vector DB Architecture:**
```
┌─────────────────────────────────────────────────────────────────────────┐
│                      VECTOR DATABASE                                    │
├─────────────────────────────────────────────────────────────────────────┤
│  Ingestion           │  Indexing            │  Query                    │
│  ─────────           │  ────────            │  ─────                    │
│  Text → Embedding    │  HNSW, IVF           │  ANN Search               │
│  Chunking            │  Quantization        │  Similarity Scoring       │
│  Metadata            │  Partitioning        │  Filtering                │
└─────────────────────────────────────────────────────────────────────────┘
```

---

**Example: Pinecone + OpenAI**
```python
import pinecone
from openai import OpenAI

# Initialize
pinecone.init(api_key="...")
index = pinecone.Index("documents")
openai_client = OpenAI()

# Ingest documents
def embed_and_store(documents):
    for doc in documents:
        # Generate embedding
        response = openai_client.embeddings.create(
            model="text-embedding-3-small",
            input=doc.text
        )
        embedding = response.data[0].embedding
        
        # Store in vector DB
        index.upsert([{
            "id": doc.id,
            "values": embedding,
            "metadata": {"title": doc.title, "source": doc.source}
        }])

# Semantic search
def search(query: str, top_k: int = 5):
    query_embedding = openai_client.embeddings.create(
        model="text-embedding-3-small",
        input=query
    ).data[0].embedding
    
    results = index.query(
        vector=query_embedding,
        top_k=top_k,
        include_metadata=True
    )
    return results.matches
```

---

**Interview Tip:** "Vector DBs enable semantic search - finding similar meaning, not just keywords. I use them for RAG systems: embed documents, store in vector DB, retrieve relevant context for LLM prompts."

[↑ Back to Tier 4](#tier-4---emerging--modern-patterns)

---

### Data Tiering

**Definition:** Organizing data across storage tiers based on access frequency and cost, optimizing the balance between performance and expense.

---

**Tiering Strategy:**
```
┌───────────────────────────────────────────────────────────────────────────┐
│                           DATA TIERING                                    │
├───────────────┬───────────────┬───────────────┬──────────────────────────┤
│     Hot       │     Warm      │     Cold      │     Archive              │
│     ───       │     ────      │     ────      │     ───────              │
│  0-30 days    │  30-90 days   │  90-365 days  │  365+ days               │
│  SSD/NVMe     │  Standard SSD │  HDD/S3 Std   │  S3 Glacier              │
│  $$$          │  $$           │  $            │  ¢                       │
│  <10ms        │  <100ms       │  <1s          │  Hours                   │
└───────────────┴───────────────┴───────────────┴──────────────────────────┘
```

---

**Example: S3 Lifecycle Policy**
```json
{
  "Rules": [
    {
      "ID": "TierData",
      "Status": "Enabled",
      "Transitions": [
        {
          "Days": 30,
          "StorageClass": "STANDARD_IA"
        },
        {
          "Days": 90,
          "StorageClass": "GLACIER_IR"
        },
        {
          "Days": 365,
          "StorageClass": "DEEP_ARCHIVE"
        }
      ],
      "Expiration": {
        "Days": 2555
      }
    }
  ]
}
```

---

**Interview Tip:** "Tiering is essential for cost control. I partition by date, apply lifecycle policies for automatic tiering, and keep 'hot' data in fast storage. This can reduce storage costs by 80%."

[↑ Back to Tier 4](#tier-4---emerging--modern-patterns)

---

### Edge Computing Architecture

**Definition:** Processing data at or near the source (IoT devices, edge servers) before sending to central cloud, reducing latency and bandwidth.

---

**Edge Architecture:**
```
┌───────────────────────────────────────────────────────────────────────────┐
│                       EDGE COMPUTING                                      │
├───────────────────────────────────────────────────────────────────────────┤
│   Edge Devices      │   Edge Gateway      │   Cloud                       │
│   ────────────      │   ────────────      │   ─────                       │
│   Sensors, IoT      │   Aggregate         │   Long-term storage           │
│   Local inference   │   Filter            │   Training                    │
│   <10ms latency     │   Pre-process       │   Analytics                   │
│                     │   Buffer            │                               │
└───────────────────────────────────────────────────────────────────────────┘

         │                    │                      │
         ▼                    ▼                      ▼
    Raw sensor          Aggregated              Historical
    readings            summaries               analysis
    (1000/sec)          (1/sec)                 (batch)
```

---

**Example: Edge Processing with AWS IoT**
```python
# Edge function (runs on device)
def edge_processor(sensor_readings):
    """Process locally, send only anomalies"""
    # Local aggregation
    avg = sum(readings) / len(readings)
    
    # Local inference
    if anomaly_model.predict(readings):
        # Only send anomalies to cloud
        iot_client.publish(
            topic='sensors/anomalies',
            payload={'avg': avg, 'readings': readings}
        )
    else:
        # Send just summary
        iot_client.publish(
            topic='sensors/summary',
            payload={'avg': avg, 'count': len(readings)}
        )
```

---

**Interview Tip:** "Edge processing reduces bandwidth 10-100x by filtering and aggregating at the source. I send raw data to cloud only for anomalies or training data collection."

[↑ Back to Tier 4](#tier-4---emerging--modern-patterns)

---

## Tier 5: Specialized Topics

### Reverse ETL

**Definition:** Syncing data from the data warehouse back to operational systems (CRM, marketing tools) to activate analytics insights.

---

**Reverse ETL Flow:**
```
┌───────────────┐    ┌───────────────┐    ┌───────────────┐
│     Data      │───▶│   Reverse     │───▶│  Operational  │
│   Warehouse   │    │     ETL       │    │    Systems    │
│  (Snowflake)  │    │  (Census/     │    │  (Salesforce, │
│               │    │   Hightouch)  │    │   HubSpot)    │
└───────────────┘    └───────────────┘    └───────────────┘
```

---

**Example: Sync Customer Scores to CRM**
```sql
-- Warehouse model: Customer health score
CREATE TABLE analytics.customer_health_score AS
SELECT 
    customer_id,
    customer_email,
    health_score,
    churn_probability,
    recommended_action,
    CASE 
        WHEN health_score < 30 THEN 'At Risk'
        WHEN health_score < 70 THEN 'Healthy'
        ELSE 'Champion'
    END as segment
FROM ml.customer_predictions;

-- Reverse ETL syncs to Salesforce nightly
-- Customer success sees scores in CRM
```

---

**Interview Tip:** "Reverse ETL closes the loop - analytics insights reach the people who can act on them. I sync customer scores to CRM so sales knows which accounts need attention."

[↑ Back to Tier 5](#tier-5---nice-to-have)

---

### Semantic Layer

**Definition:** A business-friendly abstraction over data models that standardizes metrics, dimensions, and relationships for consistent analytics.

---

**Semantic Layer Architecture:**
```
┌───────────────────────────────────────────────────────────────────────────┐
│                        SEMANTIC LAYER                                     │
├───────────────────────────────────────────────────────────────────────────┤
│  Metrics                    │  Dimensions              │  Relationships   │
│  ───────                    │  ──────────              │  ─────────────   │
│  revenue = SUM(amount)      │  date, customer, product │  order HAS product│
│  cac = spend / customers    │  region, category        │  customer IN region│
│  ltv = SUM(lifetime_rev)    │  time hierarchies        │                  │
├───────────────────────────────────────────────────────────────────────────┤
│                       Consumers                                           │
│  ─────────                                                                │
│  BI Tools (Looker, Tableau)  │  SQL (Analysts)  │  APIs (Applications)   │
└───────────────────────────────────────────────────────────────────────────┘
```

---

**Example: dbt Semantic Layer**
```yaml
# models/semantic/revenue_metrics.yml
semantic_models:
  - name: orders
    model: ref('fct_orders')
    entities:
      - name: order
        type: primary
        expr: order_id
      - name: customer
        type: foreign
        expr: customer_id
        
    measures:
      - name: total_revenue
        agg: sum
        expr: amount
        
      - name: order_count
        agg: count
        expr: order_id
        
      - name: average_order_value
        agg: derived
        expr: total_revenue / order_count
        
    dimensions:
      - name: order_date
        type: time
        expr: order_date
        
      - name: status
        type: categorical
        expr: order_status

metrics:
  - name: revenue
    type: simple
    type_params:
      measure: total_revenue
      
  - name: revenue_per_customer
    type: derived
    type_params:
      expr: revenue / unique_customers
```

---

**Interview Tip:** "A semantic layer ensures everyone uses the same metric definitions. 'Revenue' means the same thing in Tableau, Python, and the CEO's dashboard. I implement it in dbt or Looker."

[↑ Back to Tier 5](#tier-5---nice-to-have)

---

### Data Clean Rooms

**Definition:** Secure environments where multiple parties can collaborate on data analysis without exposing raw data to each other.

---

**Clean Room Use Cases:**
```
┌───────────────────────────────────────────────────────────────────────────┐
│                        DATA CLEAN ROOM                                    │
├───────────────────────────────────────────────────────────────────────────┤
│    Company A Data        │    Secure Environment    │    Company B Data   │
│    ──────────────        │    ──────────────────    │    ──────────────   │
│    Customer IDs          │    Only aggregates       │    Purchase data    │
│    Demographics          │    leave the room        │    Campaign data    │
│                          │                          │                     │
│    Raw data stays ◀──────│    JOIN + AGGREGATE ────▶│    Raw data stays   │
│    with Company A        │    Only results shared   │    with Company B   │
└───────────────────────────────────────────────────────────────────────────┘
```

---

**Example: Snowflake Clean Room**
```sql
-- Provider (Advertiser) shares data
CREATE SHARE campaign_share;
GRANT USAGE ON DATABASE campaigns TO SHARE campaign_share;
GRANT SELECT ON TABLE campaigns.ad_impressions TO SHARE campaign_share;

-- Consumer (Publisher) creates clean room
CREATE DATABASE clean_room FROM SHARE advertiser.campaign_share;

-- Join with own data, only get aggregates
SELECT 
    a.campaign_id,
    COUNT(DISTINCT p.user_id) as matched_users,
    AVG(p.purchase_value) as avg_purchase
FROM clean_room.ad_impressions a
JOIN my_db.purchases p ON HASH(a.email) = HASH(p.email)
GROUP BY a.campaign_id
HAVING COUNT(*) >= 100;  -- K-anonymity requirement
```

---

**Interview Tip:** "Clean rooms enable cross-company analytics without sharing raw data. I use them for marketing attribution - matching ad impressions to purchases across company boundaries."

[↑ Back to Tier 5](#tier-5---nice-to-have)

---

### Zero-Copy Data Sharing

**Definition:** Sharing live data across accounts or organizations without physically copying it, enabled by cloud data platforms.

---

**Example: Snowflake Data Sharing**
```sql
-- Provider: Create and populate share
CREATE SHARE analytics_share;
GRANT USAGE ON DATABASE analytics TO SHARE analytics_share;
GRANT SELECT ON TABLE analytics.daily_metrics TO SHARE analytics_share;

-- Add consumer
ALTER SHARE analytics_share ADD ACCOUNTS = consumer_account;

-- Consumer: Access shared data (no copy)
CREATE DATABASE shared_analytics FROM SHARE provider.analytics_share;

SELECT * FROM shared_analytics.daily_metrics;  -- Always current!
```

**Example: Delta Sharing**
```python
# Provider: Share Delta table
sharing_client = SharingClient(...)
sharing_client.share_table(
    table="analytics.daily_metrics",
    recipients=["partner@company.com"],
    permissions=["SELECT"]
)

# Consumer: Read shared table
df = spark.read.format("deltaSharing") \
    .option("shareCredentialsProvider", "io.delta.sharing.client.DeltaSharingProvider") \
    .load("profile#share.schema.table")
```

---

**Interview Tip:** "Zero-copy sharing eliminates data movement costs and ensures consumers always see current data. I use it for cross-department sharing and B2B data products."

[↑ Back to Tier 5](#tier-5---nice-to-have)

---

## Final Quick Reference

### Architecture Decision Matrix

| Question | Consider |
|----------|----------|
| Real-time needed? | Kappa for streaming-first, Lambda for hybrid |
| Team structure? | Data Mesh if strong domain teams, centralized otherwise |
| Data sources? | Lakehouse for unified, warehouse for SQL-heavy |
| Scale? | Cloud-native for elasticity, on-prem for control |
| Compliance? | Clean rooms for cross-org, governance-first design |

### Interview Checklist

- [ ] Can explain Lambda vs Kappa trade-offs
- [ ] Knows CAP theorem implications
- [ ] Understands CDC and event-driven patterns
- [ ] Can design lakehouse architecture
- [ ] Familiar with data quality and governance
- [ ] Can discuss cost optimization strategies
- [ ] Knows streaming patterns (windows, exactly-once)
- [ ] Understands feature stores for ML

---

[↑ Back to Table of Contents](#table-of-contents)
