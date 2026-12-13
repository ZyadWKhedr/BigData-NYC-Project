# Phase 4 — Advanced Analytics: NYC Taxi Fare Prediction with PySpark MLlib (Person 7)

**Track:** Machine Learning using **PySpark MLlib**  
**Notebook:** [`notebooks/07_mllib_advanced_analytics.ipynb`](../notebooks/07_mllib_advanced_analytics.ipynb)

---

## 1. Machine Learning Problem Definition

* **Objective:** Predict the metered trip fare (`fare_amount`, USD) for valid 2024 NYC Yellow Taxi trips using pre-settlement trip features (distance, trip duration, temporal attributes, passenger count, rate code, and pickup/drop-off boroughs).
* **Leakage Prevention:** Post-trip settlement columns (`tip_amount`, `tolls_amount`, `extra`, `congestion_surcharge`, `Airport_fee`, `total_amount`) are excluded from the feature vector (`Airport_fee` is used only as a binary pickup-airport indicator `is_airport`).
* **Dataset & Sampling:** From all 12 monthly 2024 Parquet files (`41,169,720` raw trips), records satisfying Phase 2 validity + ML regression bounds (`2.50 <= fare_amount <= 300`, `0 < trip_distance <= 100`, `1 <= duration_min <= 180`, `speed_mph <= 80`) were sampled at **5%** (`seed=42`), yielding **`1,972,807` clean trips** split **80% train (`1,578,156`)** / **20% test (`394,651`)**.

---

## 2. Feature Engineering & MLlib Pipeline (`pyspark.ml`)

1. **Categorical Encoding:** `ratecode_str`, `PU_Borough`, and `DO_Borough` encoded via `StringIndexer(handleInvalid="keep")` → `OneHotEncoder(dropLast=False)`.
2. **Numeric & Indicator Features:** `trip_distance`, `duration_min`, `passenger_count`, `pickup_hour`, `pickup_month`, `pickup_dow`, `is_weekend`, `is_rush_hour`, `is_airport`.
3. **Assembly & Scaling:** `VectorAssembler` outputs `raw_features` (**34 features**, used by tree models) and `StandardScaler(withStd=True, withMean=False)` outputs `scaled_features` (used by Linear Regression).

---

## 3. Model Comparison & Evaluation (`RegressionEvaluator`)

| Model | Test RMSE (USD) | Test MAE (USD) | Test R² | Training Time (s) |
| :--- | ---: | ---: | ---: | ---: |
| **Linear Regression** (`maxIter=50, regParam=0.1`) | **$4.175** | **$1.937** | **0.9416** | **1.7 s** |
| **Random Forest Regressor** (`30 trees, maxDepth=8`) | **$3.373** | **$1.377** | **0.9619** | **19.0 s** |
| **Gradient-Boosted Trees (GBT)** (`30 iter, maxDepth=5`) | **$3.286** | **$1.330** | **0.9638** | **36.2 s** |

![MLlib Model Comparison](../ml_outputs/model_comparison.png)

---

## 4. Feature Importance & Residual Analysis

Top features from Random Forest and Gradient-Boosted Trees (`ml_outputs/mllib_feature_importances.csv`):

| Feature | Random Forest Importance | GBT Importance |
| :--- | ---: | ---: |
| `trip_distance` | 0.4641 | 0.6576 |
| `duration_min` | 0.2232 | 0.1612 |
| `DO_Borough_ohe_N/A` (out-of-city) | 0.0215 | 0.0429 |
| `ratecode_str_ohe_5` (negotiated) | 0.0071 | 0.0347 |
| `ratecode_str_ohe_1` (standard) | 0.0200 | 0.0301 |
| `ratecode_str_ohe_2` (JFK flat rate) | 0.0254 | 0.0214 |
| `DO_Borough_ohe_EWR` (Newark) | 0.0070 | 0.0139 |
| `PU_Borough_ohe_Queens` (airports) | 0.0849 | 0.0044 |

![MLlib Feature Importance](../ml_outputs/feature_importance.png)

![GBT Actual vs Predicted and Residuals](../ml_outputs/pred_vs_actual.png)

---

## 5. Interpretation & Practical Insights

1. **GBT Captures Non-Linear Fare Regimes:** GBT reduces test MAE by **31.3%** (`$1.937 → $1.330`) and RMSE by **21.3%** (`$4.175 → $3.286`) compared to Linear Regression by modeling JFK/Newark flat fares, negotiated fares (`RatecodeID = 5`), and congestion-driven idle-time increments non-linearly.
2. **Distance + Duration Dominate (`>81%` of GBT importance):** Directly reflects NYC TLC's dual meter tariff (`$0.70` per 1/5 mile or per 60 seconds in slow traffic).
3. **Production Trade-Off:** Linear Regression trains in `1.7 s` (`R² = 0.9416`) as a lightweight baseline, whereas GBT (`36.2 s`, `R² = 0.9638`, `MAE = $1.33`) is preferable for accurate upfront fare quotes when paired with a routing ETA estimate for `duration_min`.
