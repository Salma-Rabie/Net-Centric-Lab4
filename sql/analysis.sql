-- 1. Battery distribution per station
SELECT station_id, battery_status, COUNT(*) AS messages,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY station_id), 2) AS percentage
FROM weather_readings
GROUP BY station_id, battery_status
ORDER BY station_id, battery_status;

-- 2. Expected vs received. Run after measuring elapsed seconds.
-- Replace :seconds with the number of seconds the stations were running.
SELECT station_id, :seconds AS expected_messages,
       COUNT(*) AS received_messages,
       :seconds - COUNT(*) AS dropped_messages,
       ROUND(100.0 * COUNT(*) / :seconds, 2) AS received_percent
FROM weather_readings
GROUP BY station_id
ORDER BY station_id;

-- 3. Latest weather status per station
SELECT DISTINCT ON (station_id) station_id, sequence_number, timestamp,
       battery_status, humidity, temperature, wind_speed
FROM weather_readings
ORDER BY station_id, timestamp DESC, sequence_number DESC;

-- 4. Rain readings (humidity > 70)
SELECT * FROM weather_readings WHERE humidity > 70 ORDER BY timestamp DESC;
