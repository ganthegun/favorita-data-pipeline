# 🛒 Favorita Data Pipeline

<div align="center">

![Python](https://img.shields.io/badge/Python-3.8+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-12+-316192?style=for-the-badge&logo=postgresql&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Kafka-4.x-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Spark-Streaming-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)

**A comprehensive data engineering pipeline for processing, transforming, and analyzing grocery sales data from Corporación Favorita**

[📊 Dataset](#-dataset) • [🏗️ Architecture](#️-architecture) • [🚀 Getting Started](#-getting-started) • [📈 Features](#-key-features)

</div>

---

## 📊 Dataset

This project uses the **Favorita Grocery Sales Forecasting** dataset from Kaggle:  
🔗 [https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/overview](https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/overview)

The dataset contains sales data from Corporación Favorita, a large Ecuadorian-based grocery retailer:

| Data | Description |
|:-----|:------------|
| 📈 **125M+** | Sales transactions |
| 🏪 **Stores** | Metadata and locations |
| 📦 **Items** | Product information |
| 🛢️ **Oil Prices** | Daily prices (Ecuador is oil-dependent) |
| 🎉 **Holidays** | Event calendars |

---

## 🎯 Project Overview

This project implements a complete **ETL (Extract, Transform, Load)** pipeline for grocery sales forecasting data. It demonstrates data engineering best practices including data cleansing, transformation, aggregation, real-time streaming, and exploratory data analysis.

---

## 🏗️ Architecture

```
╔══════════════════════════════════════════════════════════════════════════════════════════════════════════╗
║                                     FAVORITA DATA PIPELINE                                               ║
║                              End-to-End ETL & Real-Time Streaming Architecture                           ║
╚══════════════════════════════════════════════════════════════════════════════════════════════════════════╝


┏━━━━━━━━━━━━━━━━━━━┓       ┏━━━━━━━━━━━━━━━━━━━┓       ┏━━━━━━━━━━━━━━━━━━━┓       ┏━━━━━━━━━━━━━━━━━━━┓
┃  📂 RAW DATA      ┃       ┃  🧹 CLEANSE      ┃       ┃  🔄 TRANSFORM     ┃      ┃  📊 AGGREGATE     ┃
┃  ─────────────    ┃       ┃  ──────────       ┃       ┃  ──────────       ┃       ┃  ──────────       ┃
┃                   ┃       ┃                   ┃       ┃                   ┃       ┃                   ┃
┃ • train.csv       ┃━━━━━▶┃ cleanse.ipynb     ┃━━━━━━▶┃ transform.ipynb   ┃━━━━━━▶┃ aggregate.ipynb  ┃
┃ • stores.csv      ┃       ┃                   ┃       ┃                   ┃       ┃                   ┃
┃ • items.csv       ┃       ┃ ✓ Validate        ┃       ┃ ⚡ Join & Enrich  ┃      ┃ 📅 Temporal       ┃
┃ • oil.csv         ┃       ┃ ✓ Clean           ┃       ┃ ⚡ Master Tables  ┃      ┃ 📍 Geographical   ┃
┃ • holidays.csv    ┃       ┃ ✓ Deduplicate     ┃       ┃ ⚡ Merge Oil &    ┃      ┃ 🏷️  Categorical   ┃
┃ • transactions    ┃       ┃                   ┃       ┃   Holidays        ┃       ┃                   ┃
┃                   ┃       ┃                   ┃       ┃                   ┃       ┃                   ┃
┗━━━━━━━━━━━━━━━━━━━┛       ┗━━━━━━━━━┳━━━━━━━━━┛       ┗━━━━━━━━━┳━━━━━━━━━┛       ┗━━━━━━━━━┳━━━━━━━━━┛
                                      ┃                           ┃                           ┃
                                      ▼                           ▼                           ▼
                         ╔═══════════════════════╗   ╔═══════════════════════╗   ╔═══════════════════════╗
                         ║   🗄️  PostgreSQL      ║  ║   🗄️  PostgreSQL      ║   ║   🗄️  PostgreSQL      ║
                         ║   Schema: cleansed    ║   ║  Schema: transformed  ║   ║  Schema: aggregated   ║
                         ╠═══════════════════════╣   ╠═══════════════════════╣   ╠═══════════════════════╣
                         ║                       ║   ║                       ║   ║                       ║
                         ║ 📋 sales              ║  ║ 📊 sales_master       ║   ║ 📅 temporal           ║
                         ║ 🏪 stores             ║  ║ 🔄 transactions       ║   ║ 🏷️  categorical       ║
                         ║ 📦 items              ║  ║    _master            ║    ║ 📍 geographical      ║
                         ║ 🛢️  oils              ║  ║                       ║    ║                       ║
                         ║ 🎉 holidays_events    ║  ║                       ║    ║                       ║
                         ║ 💳 transactions       ║  ║                       ║    ║                       ║
                         ║                       ║   ║                       ║   ║                       ║
                         ╚═══════════════════════╝   ╚═══════════┳═══════════╝   ╚═══════════┳═══════════╝
                                                                 ┃                           ┃
                    ╔════════════════════════════════════════════╬                           ┃
                    ┃                                            ┃                           ┃
         ┏━━━━━━━━━━▼━━━━━━━━━━┓                                 ┃                           ┃
         ┃  ⚡ STREAMING       ┃                                 ┃                           ┃                    
         ┃  ─────────────      ┃                                 ┃                           ┃                    
         ┃                     ┃                                 ┃                           ┃                    
         ┃  📨 Kafka Producer  ┃                      ┏━━━━━━━━━━▼━━━━━━━━━┓        ┏━━━━━━━━▼━━━━━━━━┓
         ┃  producer.ipynb     ┃                      ┃  🔬 EDA            ┃        ┃ 📈 VISUALIZE    ┃
         ┃                     ┃                      ┃  ──────            ┃         ┃ ───────────     ┃
         ┃  • Read txn_master  ┃                      ┃                    ┃         ┃                 ┃
         ┃  • Publish Events   ┃                      ┃  eda.ipynb         ┃         ┃ visualization   ┃
         ┗━━━━━━━━━┳━━━━━━━━━━━┛                      ┃                    ┃         ┃ .ipynb          ┃
                   ┃                                  ┃ • Correlation      ┃         ┃                 ┃
                   ┃                                  ┃ • KMeans Cluster   ┃         ┃ • Line Charts   ┃
                   ▼                                  ┃ • Statistical      ┃         ┃ • Bar Charts    ┃
       ┏━━━━━━━━━━━━━━━━━━━━┓                         ┃   Analysis         ┃         ┃ • Insights      ┃
       ┃  📨 Kafka Topic    ┃                         ┃                    ┃        ┃                  ┃
       ┃  ───────────────   ┃                         ┗━━━━━━━━━━━━━━━━━━━━┛         ┗━━━━━━━━━━━━━━━━━┛
       ┃                    ┃
       ┃ transaction-events ┃
       ┗━━━━━━━━━┳━━━━━━━━━━┛
                 ┃
                 ▼
       ┏━━━━━━━━━━━━━━━━━━━━┓
       ┃  ⚡ Spark Stream   ┃
       ┃  ──────────────    ┃
       ┃                    ┃
       ┃  consumer.ipynb    ┃
       ┃                    ┃
       ┃ • Read from Kafka  ┃
       ┃ • Process Stream   ┃
       ┃ • Monitor Metrics  ┃
       ┗━━━━━━━━━┳━━━━━━━━━━┛
                 ┃
                 ▼
       ┏━━━━━━━━━━━━━━━━━━━━┓
       ┃  🚨 ALERTS         ┃
       ┃  ────────          ┃
       ┃                    ┃
       ┃ Threshold:         ┃
       ┃ 7,500+ txns/store  ┃
       ┗━━━━━━━━━━━━━━━━━━━━┛
```

---

## 📁 Project Structure

```
favorita-data-pipeline/
├── cleanse.ipynb           # Data cleansing and loading to PostgreSQL
├── transform.ipynb         # Data transformation and master table creation
├── aggregate.ipynb         # Data aggregation (temporal, categorical, geographical)
├── eda.ipynb               # Exploratory Data Analysis with ML clustering
├── visualization.ipynb     # Data visualization and charts
├── producer.ipynb          # Kafka producer for streaming events
├── consumer.ipynb          # Spark Structured Streaming consumer
├── random.ipynb            # Utility/experimental notebook
├── dependency.txt          # Python package dependencies
├── README.md               # Project documentation
└── favorita-grocery-sales-forecasting/
    ├── train.csv           # Sales training data (~125M records)
    ├── stores.csv          # Store information
    ├── items.csv           # Item/product details
    ├── transactions.csv    # Daily transaction counts
    ├── oil.csv             # Daily oil prices
    ├── holidays_events.csv # Holiday and event calendar
    ├── test.csv            # Test dataset
    └── sample_submission.csv
```

## 🛠️ Technology Stack

| Category | Technology |
|----------|------------|
| **Language** | Python 3.x |
| **Database** | PostgreSQL |
| **ORM** | SQLAlchemy |
| **Data Processing** | Pandas, NumPy |
| **Streaming** | Apache Kafka, PySpark |
| **ML/Analytics** | Scikit-learn (KMeans clustering) |
| **Visualization** | Matplotlib, Seaborn |
| **Environment** | Jupyter Notebooks |

## 📊 Data Pipeline Stages

### 1. Data Cleansing (`cleanse.ipynb`)
- Load raw CSV files from the Kaggle dataset
- Handle missing values and data type conversions
- Remove duplicates and validate data integrity
- Store cleansed data in PostgreSQL `cleansed` schema

**Tables created:**
- `cleansed.sales` - Cleaned sales transactions
- `cleansed.stores` - Store metadata
- `cleansed.items` - Product information
- `cleansed.transactions` - Daily transaction counts
- `cleansed.oils` - Oil price data
- `cleansed.holidays_events` - Holiday calendar

### 2. Data Transformation (`transform.ipynb`)
- Create master tables by joining related datasets
- Merge sales with items, stores, oil prices, and holidays
- Handle local, regional, and national holiday hierarchies
- Store in PostgreSQL `transformed` schema

**Tables created:**
- `transformed.sales_master` - Denormalized sales fact table
- `transformed.transactions_master` - Enriched transactions

### 3. Data Aggregation (`aggregate.ipynb`)
- **Temporal Aggregation**: Monthly summaries of sales, oil prices, and holiday events
- **Categorical Aggregation**: Sales by product family and category
- **Geographical Aggregation**: Sales by city and state
- Store in PostgreSQL `aggregated` schema

**Tables created:**
- `aggregated.temporal` - Time-based aggregations
- `aggregated.categorical` - Product category metrics
- `aggregated.geographical` - Location-based metrics

### 4. Exploratory Data Analysis (`eda.ipynb`)
- Correlation analysis between sales, oil prices, and holidays
- KMeans clustering to identify sales patterns
- Statistical summaries and distribution analysis
- Elbow method for optimal cluster selection

### 5. Visualization (`visualization.ipynb`)
- Sales trend visualizations
- Geographic distribution charts
- Category performance comparisons

### 6. Real-Time Streaming

#### Producer (`producer.ipynb`)
- Reads transaction data from PostgreSQL
- Publishes events to Kafka topic `transaction-events`
- JSON serialization for message payload

#### Consumer (`consumer.ipynb`)
- Spark Structured Streaming application
- Consumes from Kafka topic in real-time
- Monitors transactions and triggers alerts (threshold: 7,500+ transactions)
- Memory sink for interactive querying

## 🚀 Getting Started

### Prerequisites

- Python 3.8+
- PostgreSQL 12+
- Docker (for Kafka)
- Jupyter Notebook/Lab

### Installation

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd favorita-data-pipeline
   ```

2. **Install dependencies**
   ```bash
   pip install -r dependency.txt
   ```

3. **Setup PySpark on Windows (without Hadoop)**
   
   PySpark requires Hadoop binaries on Windows. Download the following files:
   - **winutils.exe** - [Download from GitHub](https://github.com/cdarlint/winutils)
   - **hadoop.dll** - (included in the same repository)
   
   Setup steps:
   ```powershell
   # Create Hadoop directory
   mkdir C:\hadoop\bin

   # Copy winutils.exe and hadoop.dll to C:\hadoop\bin

   # Set environment variables (add to system environment or run before starting notebooks)
   $env:HADOOP_HOME = "C:\hadoop"
   $env:PATH += ";C:\hadoop\bin"
   ```

4. **Setup PostgreSQL**
   - Create a database named `DE`
   - Create schemas: `cleansed`, `transformed`, `aggregated`
   ```sql
   CREATE DATABASE "DE";
   \c "DE"
   CREATE SCHEMA cleansed;
   CREATE SCHEMA transformed;
   CREATE SCHEMA aggregated;
   ```

5. **Configure database connection**
   Update the connection parameters in notebooks:
   ```python
   DB_USER = 'postgres'
   DB_PASSWORD = 'your_password'
   DB_HOST = 'localhost'
   DB_PORT = '5432'
   DB_NAME = 'DE'
   ```

6. **Download the dataset**
   - Download from [Kaggle: Favorita Grocery Sales Forecasting](https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting)
   - Extract to `favorita-grocery-sales-forecasting/` directory

7. **Start Kafka using Docker (for streaming)**
   
   ```bash
   # Pull the official Apache Kafka Docker image
   docker pull apache/kafka:4.1.1

   # Start Kafka container
   docker run -d --name kafka -p 9092:9092 apache/kafka:4.1.1

   # Create the topic for transaction events
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic transaction-events --bootstrap-server localhost:9092
   ```

   > Note: Kafka 4.x uses KRaft mode and no longer requires Zookeeper.

8. **Run notebooks in order**
   1. `cleanse.ipynb` - Load and clean data
   2. `transform.ipynb` - Create master tables
   3. `aggregate.ipynb` - Generate aggregations
   4. `eda.ipynb` - Explore and analyze
   5. `visualization.ipynb` - Create visualizations
   6. `producer.ipynb` - Start streaming producer
   7. `consumer.ipynb` - Start streaming consumer

## 📈 Key Features

| Feature | Description |
|:--------|:------------|
| 🚀 **Scalable Processing** | Chunk-based processing for large datasets |
| ✅ **Data Quality** | Comprehensive cleansing and validation |
| ⚡ **Real-Time Analytics** | Kafka + Spark streaming pipeline |
| 🤖 **ML Integration** | Clustering for pattern recognition |
| 📦 **Modular Design** | Separate notebooks for each pipeline stage |

---

## 📦 Dependencies

Key packages (see `dependency.txt` for full list):
- `pandas` - Data manipulation
- `sqlalchemy` - Database ORM
- `psycopg2` - PostgreSQL adapter
- `pyspark` - Distributed processing
- `kafka-python` - Kafka client
- `scikit-learn` - Machine learning
- `matplotlib` / `seaborn` - Visualization

## 📝 License

This project is for educational and demonstration purposes.

---

## 🙏 Acknowledgments

- Dataset: [Corporación Favorita Grocery Sales Forecasting](https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting) from Kaggle

---

<div align="center">

**Made with ❤️ for Data Engineering**

</div>
