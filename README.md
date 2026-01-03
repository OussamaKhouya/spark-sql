# Lab 04: Spark SQL - Big Data

code:  [https://github.com/OussamaKhouya/spark-sql.git](https://github.com/OussamaKhouya/spark-sql.git)

---
### Situation: 
A city wants to analyze the usage of its public bike-sharing system. You are given a dataset of bike
rental transactions. Your task is to use Spark SQL to extract insights about user behavior, station
popularity, peak hours, and overall system performance.

Dataset (bike_sharing.csv)

The structure of Dataset is as follow:

`rental_id,user_id,age,gender,start_time,end_time,start_station,end_station,duration_minutes,price`

Column Descriptions

- `rental_id` – unique ID for each rental
- `user_id` – unique ID of the user
- `age` – user’s age
- `gender` – M or F
- `start_time` – rental start timestamp
- `end_time` – rental end timestamp
- `start_station` – where the bike was picked up
- `end_station` – where the bike was returned
- `duration_minutes` – length of the trip
- `price` – rental cost in dollars

![alt text](screenshots/dataset.png)

## Setup environment
1. Start containers (hdfs, spark master,...)

![alt text](screenshots/image-4.png)

2. Copy dataset

![alt text](screenshots/image-5.png)

![alt text](screenshots/image-6.png)

![alt text](screenshots/image-7.png)

3. Génerer le Jar 

![alt text](screenshots/image-21.png)
4. Run jar on spark master container

![alt text](screenshots/image-8.png)

## 1. Data Loading & Exploration

### 1.1 Load the CSV file into a Spark DataFrame.

![alt text](screenshots/image.png)

the dataset loads successfully (60 rows in the provided sample file).

### 1.2 Display the schema.

```python
bike_df.printSchema()
```
![alt text](screenshots/image-1.png)

### 1.3 Show the first 5 rows.

```python
bike_df.show(5, truncate=False)
```
![alt text](screenshots/image-2.png)

### 1.4 How many rentals are in the dataset?

```python
bike_df.count()
```
![alt text](screenshots/image-3.png)



## 2. Create a Temporary View

Create the SQL view: `bike_rentals_view`

```python
bike_df.createOrReplaceTempView("bike_rentals_view")
```

## 3. Basic SQL Queries

### 3.1 List all rentals longer than 30 minutes.

```sql
SELECT *
FROM bike_rentals_view
WHERE duration_minutes > 30;
```

![alt text](screenshots/image-9.png)

### 3.2 Show all rentals starting at "Station A".

```sql
SELECT *
FROM bike_rentals_view
WHERE start_station = 'Station A';
```
![alt text](screenshots/image-10.png)

### 3.3 Calculate the total revenue (sum of the column price).

```sql
SELECT SUM(price) AS total_revenue
FROM bike_rentals_view;
```

![alt text](screenshots/image-11.png)

## 4. Aggregation Queries

### 4.1 Count how many rentals were made from each start station.

```sql
SELECT start_station, COUNT(*) AS rental_count
FROM bike_rentals_view
GROUP BY start_station
ORDER BY rental_count DESC;
```
![alt text](screenshots/image-12.png)

### 4.2 Compute the average rental duration per start station.

```sql
SELECT start_station, ROUND(AVG(duration_minutes), 2) AS avg_duration_minutes
FROM bike_rentals_view
GROUP BY start_station
ORDER BY avg_duration_minutes DESC;
```
![alt text](screenshots/image-13.png)

### 4.3 Identify the station with the highest number of rentals.

```sql
SELECT start_station, COUNT(*) AS rental_count
FROM bike_rentals_view
GROUP BY start_station
ORDER BY rental_count DESC
LIMIT 1;
```

![alt text](screenshots/image-14.png)

## 5. Time-Based Analysis

### 5.1 Extract the hour from start_time.

```sql
SELECT rental_id, start_time, HOUR(start_time) AS rental_hour
FROM bike_rentals_view;
```
![alt text](screenshots/image-15.png)

### 5.2 Count how many bikes were rented per hour (identify peak hours).

```sql
SELECT HOUR(start_time) AS hour, COUNT(*) AS rental_count
FROM bike_rentals_view
GROUP BY HOUR(start_time)
ORDER BY hour;
```
![alt text](screenshots/image-16.png)


### 5.3 Determine the most popular start station during the morning (7–12).

```sql
SELECT start_station, COUNT(*) AS rental_count
FROM bike_rentals_view
WHERE HOUR(start_time) >= 7 AND HOUR(start_time) <= 12
GROUP BY start_station
ORDER BY rental_count DESC
LIMIT 1;
```

![alt text](screenshots/image-17.png)

## 6. User Behavior Analysis

### 6.1 Compute the average age of users.

```sql
SELECT ROUND(AVG(age), 2) AS average_age
FROM bike_rentals_view;
```

![alt text](screenshots/image-18.png)

### 6.2 Count users by gender.

```sql
SELECT gender, COUNT(*) AS user_count
FROM bike_rentals_view
GROUP BY gender;
```

![alt text](screenshots/image-19.png)

### 6.3 Find which age group rents bicycles the most:

- 18–30
- 31–40
- 41–50
- 51+

```sql
SELECT
  CASE
    WHEN age BETWEEN 18 AND 30 THEN '18-30'
    WHEN age BETWEEN 31 AND 40 THEN '31-40'
    WHEN age BETWEEN 41 AND 50 THEN '41-50'
    WHEN age >= 51 THEN '51+'
    ELSE 'Other'
  END AS age_group,
  COUNT(*) AS rental_count
FROM bike_rentals_view
GROUP BY age_group
ORDER BY rental_count DESC;
```

the top group is `18-30` with `rental_count = 26`.

![alt text](screenshots/image-20.png)

## Run the project (Docker + Spark Standalone + HDFS)

From the repo root:

1. Build the shaded JAR:

```bash
cd lab4-spark-sql
mvn -DskipTests package
```

2. Start the stack (includes an `hdfs-init` service that uploads `data/bike_sharing.csv` into HDFS at `/input-data/`):

```bash
docker compose up -d
```

3. Submit the Spark job:

```bash
docker exec -it spark-master-bike /opt/spark/bin/spark-submit \
  --class ma.bigdata.BikeRentalAnalysis \
  --master spark://spark-master-bike:7077 \
  /opt/spark-apps/spark-sql-1.0-SNAPSHOT.jar
```

Containers UIs:

- HDFS NameNode: `http://localhost:9870`
- YARN: `http://localhost:8088`
- Spark Master: `http://localhost:8086`
