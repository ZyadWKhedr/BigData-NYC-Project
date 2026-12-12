# Analytical Questions

To guide the exploratory data analysis, distributed processing benchmarks, and advanced analytics phases of this project, five core analytical questions were formulated around urban mobility, revenue dynamics, and operational efficiency in New York City:

## 1. Temporal Demand Patterns & Peak Surges
* **Question:** How does yellow taxi trip volume vary across hours of the day, days of the week, and months of 2024, and when do peak demand surges occur?
* **Target Attributes:** `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `passenger_count`
* **Analytical Objective:** Identify diurnal commuting peaks, weekend nightlife surges, and seasonal ridership shifts (comparing high-volume autumn months like October against winter/summer lows) to inform dynamic fleet scheduling.

## 2. Spatial Hotspots & Origin–Destination Corridors
* **Question:** Which NYC Taxi Zones (`PULocationID` and `DOLocationID`) generate the highest pickup and drop-off volumes, and what are the most frequent origin–destination corridors?
* **Target Attributes:** `PULocationID`, `DOLocationID`, `trip_distance`, `total_amount`
* **Analytical Objective:** Map spatial demand concentration across Manhattan, outer boroughs, and transit hubs to identify underserved zones and high-frequency commuter corridors.

## 3. Fare Composition & Tipping Dynamics
* **Question:** How do payment methods (`payment_type`), trip distances, and time-of-day surcharges influence tip percentages and total fare amounts?
* **Target Attributes:** `payment_type`, `fare_amount`, `tip_amount`, `extra`, `congestion_surcharge`, `total_amount`
* **Analytical Objective:** Quantify the contrast between credit card and cash tipping behavior (since cash tips are typically unrecorded in meter telemetry) and measure how surcharges affect total rider cost.

## 4. Airport Transit vs. Intra-City Trip Economics
* **Question:** How do airport trips (identified via `Airport_fee` and `RatecodeID`) compare to standard metered city trips in terms of average trip distance, duration, tolls, and revenue per trip?
* **Target Attributes:** `RatecodeID`, `Airport_fee`, `trip_distance`, `tolls_amount`, `fare_amount`, `total_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`
* **Analytical Objective:** Evaluate the revenue premium and operational time commitment of JFK/LaGuardia airport runs versus short, high-turnover intra-Manhattan trips.

## 5. Traffic Congestion & Travel Speed Efficiency
* **Question:** How does average travel speed (derived from `trip_distance` and trip duration) fluctuate across hours of the day and pickup zones, and where do severe traffic bottlenecks occur?
* **Target Attributes:** `trip_distance`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `PULocationID`, `DOLocationID`, `congestion_surcharge`
* **Analytical Objective:** Detect spatial-temporal congestion bottlenecks during weekday rush hours and evaluate travel efficiency across high-density zones.