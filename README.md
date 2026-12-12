# End-to-End Big Data Analytics: NYC Yellow Taxi Trip Records (2024)

**Course:** Big Data Analytics (Fall 2026)  
**Institution:** Faculty of Computers and Data Science, Alexandria University  
**Submission Deadline:** Monday, December 14, 2026

---

## 1. Project Overview

This repository contains the end-to-end distributed data engineering and analytics pipeline for analyzing **41,169,720** NYC Yellow Taxi trip records from 2024 (~660.90 MB compressed Apache Parquet)[cite: 1, 3]. Using **Hadoop HDFS**, **Apache Spark (PySpark DataFrames, Spark SQL, MLlib / Structured Streaming)**, and **Hadoop MapReduce (Python Streaming)**, the project investigates urban mobility demand, spatial corridors, fare and tipping behavior, airport vs. intra-city economics, and traffic congestion bottlenecks[cite: 1, 2].

---

## 2. Repository Structure

```text
BigDataProject/
├── data/                                   # Local Parquet files (ignored in Git; uploaded to HDFS)
├── documentation/
│   ├── problem_definition.md               # Real-world problem statement & significance
│   ├── analytical_questions.md             # 5 core analytical questions & target attributes
│   ├── dataset_profile.md                  # Dataset metadata, monthly breakdown & 19-column schema
│   ├── five_Vs_of_NYC_yellow_taxi_dataset.md # Big Data Five Vs analysis
│   └── hdfs_structure.md                   # HDFS directory hierarchy, block layout & fsck report
├── logs/
│   └── hdfs_upload_verification.log        # Terminal verification logs (hdfs dfs -ls & hdfs fsck)
├── notebooks/
│   ├── 01_dataset_verification.ipynb       # Parquet metadata verification (12 files, 41.17M rows)
│   └── 02_dataset_exploration.ipynb        # Initial schema, missing value & anomaly profiling
├── .gitignore
└── README.md