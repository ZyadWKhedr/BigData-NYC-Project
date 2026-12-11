### Big Data Characteristics: The Five Vs

**Volume:** The NYC Yellow Taxi dataset contains 41,169,720 trip records collected throughout 2024. It consists of 12 monthly Parquet files with a combined compressed size of approximately 0.65 GB. The dataset exceeds the recommended project requirements and provides a suitable workload for evaluating distributed data processing technologies.

**Velocity:** Taxi trip information is generated continuously as trips take place. However, this project uses historical records from 2024, downloaded as monthly files. Therefore, the analysis will be performed in batch mode rather than real-time streaming.

**Variety:** The dataset contains structured tabular information with different data types, including integers, floating-point numbers, timestamps, and strings. Its attributes describe trip times, pickup and drop-off locations, distances, passenger counts, and payment information.

**Veracity:** Initial exploration identified data-quality concerns, including missing values, unusual timestamps, negative financial values, and extreme trip distances. These observations indicate the need for data validation and preprocessing before conducting the main analysis.

**Value:** Analyzing the dataset can reveal temporal and geographical taxi demand patterns, trip duration and distance trends, and relationships between trip characteristics and fare amounts. These findings may help improve understanding of urban taxi activity and support transportation planning and resource allocation.