CREATE TABLE IF NOT EXISTS weather_readings (
 id BIGSERIAL PRIMARY KEY,
 station_id BIGINT NOT NULL,
 sequence_number BIGINT NOT NULL,
 battery_status VARCHAR(10) NOT NULL CHECK (battery_status IN ('low','medium','high')),
 timestamp BIGINT NOT NULL,
 humidity INT NOT NULL CHECK (humidity BETWEEN 0 AND 100),
 temperature INT NOT NULL,
 wind_speed INT NOT NULL,
 UNIQUE(station_id, sequence_number)
);
