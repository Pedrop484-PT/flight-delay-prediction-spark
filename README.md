# Flight Delay Prediction with PySpark

Spark pipeline over 3 million US flight records (2019-2023): ETL to partitioned Parquet, SQL analysis of delay patterns, and MLlib models to predict delays. Group project for the Big Data Analytics course, MSc Data Science and Advanced Analytics, NOVA IMS, 2025/26.

## Notebooks

| Notebook | Content |
|---|---|
| `01_flights_etl_sql` | Schema enforcement, cleaning, partitioned Parquet storage |
| `02_sparksql` | Delay patterns by route, airline and hour of day. Benchmark of the same aggregation in DataFrames vs the RDD API: 74x faster with DataFrames, a gap that comes from the Catalyst query optimiser |
| `03_flights_ml_dl` | Gradient Boosted Trees optimised for PR-AUC on an imbalanced target (82.5% in a single class), evaluated on later years to measure how COVID shifted the data distribution. MLlib MLP comparison |
| `04_graphframes_copurchasing` | PageRank, motifs and community detection on the Amazon co-purchasing graph (Stanford SNAP) |
| `05_streaming_bonus` | Structured Streaming aggregations over a simulated continuous feed |
| `06_spotify_clustering` | K-Means on ~600k Spotify tracks |

## Layout

- `src/` reusable modules: schemas, SparkSession factory, DataFrame transforms
- `tests/` pytest suite for the transforms
- `data/DATASETS_LINKS.md` official dataset links (raw data is not committed)
- `docs/presentation.pdf` management-oriented summary of the results

## Run

```bash
pip install -r requirements.txt
```

Run `01_flights_etl_sql.ipynb` first; it builds the Parquet files the other notebooks read. Requires Spark 3.5 and Java 17.

## Team

Group 20: Pedro Carrasqueira, Maria Ribeiro, Henrique Serrão, Gonçalo Torrão.
