# Modern Data Pipeline Architecture

End-to-end data engineering pipeline covering real-time Change Data Capture (CDC) ingestion from **PostgreSQL** into **Databricks Delta Lake**, orchestrated by **Apache Airflow**, and transformed with **dbt** into a **Star Schema**.

---

## Architecture Diagram

```mermaid
flowchart LR
    subgraph SOURCE["DATA SOURCE"]
        direction TB
        PG[("<b>PostgreSQL</b><br/>Agentic DB<br/><i>OLTP Operational Source</i>")]
    end

    PG -- "<b>CDC</b><br/><i>(Change Data Capture)</i>" --> INC

    subgraph AIRFLOW["Apache Airflow (Orchestration)"]
        direction LR

        subgraph BRONZE["1. BRONZE · INGESTION"]
            INC["<b>Incremental</b><br/>Databricks Delta Lake<br/><i>Raw CDC Append / Merge</i>"]
        end

        subgraph DBT["dbt Transformations"]
            direction LR

            subgraph SILVER["2. SILVER · CURATED"]
                direction TB
                OBT["<b>One-Big Table</b><br/><i>Staging & Intermediate<br/>Standardized & Denormalized</i>"]
                QC["<b>Quality Checks</b><br/>• Uniqueness & Not Null<br/>• Referential Integrity<br/>• Automated dbt Tests"]
                OBT --- QC
            end

            subgraph GOLD["3. GOLD · DATA MARTS"]
                direction TB
                STAR["<b>Star Schema</b><br/><i>Fact & Dimension Tables<br/>(fct_ / dim_)</i>"]
                DIM1["DIM"] --- FACT["<b>FACT</b>"]
                DIM2["DIM"] --- FACT
                FACT --- DIM3["DIM"]
                FACT --- DIM4["DIM"]
            end

            OBT --> STAR
        end

        INC --> OBT
    end

    style SOURCE fill:#f8fafc,stroke:#94a3b8,stroke-width:1.5px
    style PG fill:#eff6ff,stroke:#2563eb,stroke-width:2px,color:#0f172a
    style AIRFLOW fill:#ffffff,stroke:#0f172a,stroke-width:2px
    style BRONZE fill:#fffbeb,stroke:#d97706,stroke-width:1.5px
    style INC fill:#ffffff,stroke:#f59e0b,stroke-width:1.5px,color:#0f172a
    style DBT fill:#f0fdfa,stroke:#0d9488,stroke-width:2px
    style SILVER fill:#ffffff,stroke:#0d9488,stroke-width:1.5px
    style OBT fill:#f8fafc,stroke:#334155,stroke-width:1.5px,color:#0f172a
    style QC fill:#eff6ff,stroke:#2563eb,stroke-width:1.5px,color:#1e3a8a
    style GOLD fill:#ffffff,stroke:#0d9488,stroke-width:1.5px
    style STAR fill:#fefce8,stroke:#ca8a04,stroke-width:1.5px,color:#0f172a
    style FACT fill:#dcfce7,stroke:#15803d,stroke-width:2px,color:#14532d
    style DIM1 fill:#f1f5f9,stroke:#475569,stroke-width:1px
    style DIM2 fill:#f1f5f9,stroke:#475569,stroke-width:1px
    style DIM3 fill:#f1f5f9,stroke:#475569,stroke-width:1px
    style DIM4 fill:#f1f5f9,stroke:#475569,stroke-width:1px
```

---

## Pipeline Stages Overview

| Stage / Component | Technology & Mechanism | Role in Architecture |
| :--- | :--- | :--- |
| **Source · Agentic DB** | PostgreSQL + CDC | Continuously captures row-level changes (`INSERT`, `UPDATE`, `DELETE`) from the operational database with minimal overhead. |
| **1. Bronze · Incremental** | Databricks Delta Lake / Airflow | Incrementally loads CDC change events into raw Delta tables, preserving full historical fidelity. |
| **2. Silver · One-Big Table** | dbt (`staging` & `intermediate`) | Cleans, deduplicates, and consolidates data into a denormalized structure validated by automated **Quality Checks**. |
| **3. Gold · Star Schema** | dbt (`marts`) | Models curated data into **Fact** (`fct_`) and **Dimension** (`dim_`) tables optimized for BI tools and analytical queries. |