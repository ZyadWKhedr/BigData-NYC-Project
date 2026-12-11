# Problem Definition

Urban transportation systems generate large volumes of data through daily taxi trips. Analyzing this data can help identify transportation demand patterns, understand travel behavior, and support better transportation planning.

This project focuses on analyzing New York City Yellow Taxi trip records collected throughout 2024. The dataset contains millions of individual trip records, including pickup and drop-off timestamps, geographical zone identifiers, trip distances, passenger counts, and fare information.

The main problem addressed by this project is understanding how taxi transportation demand varies across time and locations, and identifying patterns in trip duration, distance, and fares.

Traditional single-machine data processing approaches may become inefficient when handling datasets containing millions of records. Therefore, this project uses distributed data processing technologies, including Hadoop MapReduce and Apache Spark, to process and analyze the dataset efficiently.

## Project Objectives

1. Analyze taxi transportation demand across different hours, days, and months.
2. Identify geographical areas with high taxi pickup and drop-off activity.
3. Investigate trip duration and distance patterns.
4. Explore relationships between trip characteristics and fare amounts.
5. Apply distributed processing techniques and evaluate their performance.
6. Extract meaningful insights that can support transportation planning and decision-making.

## Project Significance

Understanding taxi transportation patterns can help transportation planners identify areas and periods with high demand, improve resource allocation, and better understand urban mobility behavior. The project also demonstrates how distributed computing technologies can process and analyze large-scale transportation datasets.