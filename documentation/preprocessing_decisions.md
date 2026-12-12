# Data Cleaning & Preprocessing Decisions

## 1. Missing Values
Identify missing values and decide how to handle them
based on each column's meaning.


#### 1. Missing Values Analysis

- Dataset contains 41,169,720 records.
- Missing values were checked using PySpark.
- Both NULL and NaN values were included.
- Missing percentages were calculated for every column.
- No values were removed during this analysis.
- Treatment decisions will be based on the analysis results.

## 2. Duplicates
Detect and remove exact duplicate records.

## 3. Invalid Records
Identify invalid timestamps, negative distances,
invalid passenger counts, and incorrect financial values.

## 4. Inconsistencies
Check inconsistent data types and invalid category values.

## 5. Outliers
Detect extreme values in trip distance, fare,
trip duration, and other numerical columns.

## 6. Feature Engineering
Create useful features such as:
- Trip Duration
- Pickup Hour
- Pickup Day
- Pickup Month
- Average Trip Speed

## 7. Preprocessing Results
Document the number of records before and after cleaning.