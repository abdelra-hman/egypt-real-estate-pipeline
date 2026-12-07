# 🏢 Egypt Real Estate Intelligence Pipeline (Property Finder)

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-3.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-Medallion-00ADD8?style=for-the-badge&logo=databricks&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-Star_Schema-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)

An end-to-end **Medallion Architecture** data engineering pipeline that extracts real estate listings (Buy & Rent) across **17 Egyptian governorates** from Property Finder, ingests raw snapshots into **Databricks Delta Lake** using **Auto Loader**, processes historical changes via **SCD Type 2** in the **Silver** layer, and builds an analytics-ready **Star Schema & One Big Table (OBT)** in the **Gold** layer.

---

## 🏗️ End-to-End Architecture

```mermaid
flowchart LR
    classDef source fill:#1e293b,stroke:#38bdf8,stroke-width:2px,color:#f8fafc
    classDef bronze fill:#451a03,stroke:#f59e0b,stroke-width:2px,color:#fef3c7
    classDef silver fill:#1e293b,stroke:#94a3b8,stroke-width:2px,color:#f1f5f9
    classDef gold fill:#422006,stroke:#eab308,stroke-width:2px,color:#fef08a
    classDef bi fill:#1e1b4b,stroke:#a855f7,stroke-width:2px,color:#f3e8ff

    subgraph S ["🌐 1. Extraction Layer"]
        direction TB
        PF["Property Finder Egypt<br/>(__NEXT_DATA__ JSON)"]:::source
        SC["Python Scraper<br/>(curl_cffi + BeautifulSoup)"]:::source
        CSV["Atomic CSV Snapshots<br/>(Listings + Price History)"]:::source
        PF --> SC --> CSV
    end

    subgraph B ["🥉 2. Bronze Layer (Raw)"]
        direction TB
        VOL["Unity Catalog Volume<br/>(/landing/)"]:::bronze
        AL["Databricks Auto Loader<br/>(cloudFiles + availableNow)"]:::bronze
        BT[("real_estate.bronze<br/>(Delta Tables + _rescued_data)")]:::bronze
        VOL --> AL --> BT
    end

    subgraph V ["🥈 3. Silver Layer (Cleaned & SCD2)"]
        direction TB
        DD["Deduplication & Cleansing<br/>(Window Rank + try_cast)"]:::silver
        FLT["Outlier & Shift Filtering<br/>(area >= 30, is_shifted)"]:::silver
        SCD["SCD Type 2 Merge<br/>(is_current, effective_from/to)"]:::silver
        ST[("real_estate.silver.pf_listings<br/>real_estate.silver.pf_price_history")]:::silver
        DD --> FLT --> SCD --> ST
    end

    subgraph G ["🥇 4. Gold Layer (Star Schema & OBT)"]
        direction TB
        DIM["10 Conformed Dimensions<br/>(SKs + Unknown Member -1)"]:::gold
        FACT[("fact_listing (SCD2)<br/>fact_price_change")]:::gold
        OBT[("obt_listings<br/>(74-Column Analytics OBT)")]:::gold
        VAL["Automated Data Quality Gate<br/>(0 Orphans, 0 Count Mismatch)"]:::gold
        DIM --> FACT --> OBT --> VAL
    end

    subgraph P ["📊 5. BI & Consumption"]
        direction TB
        BI["Power BI Semantic Model<br/>(Time Intelligence & Market KPIs)"]:::bi
    end

    CSV --> VOL
    BT --> DD
    ST --> DIM
    FACT --> BI
    OBT -.-> BI