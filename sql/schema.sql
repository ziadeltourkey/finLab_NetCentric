-- Weather Monitoring System - Database Schema
-- Net Centric Computing - Lab 4

CREATE TABLE IF NOT EXISTS weather_readings (
    id BIGSERIAL PRIMARY KEY,
    station_id BIGINT NOT NULL,
    sequence_number BIGINT NOT NULL,
    battery_status VARCHAR(10) NOT NULL,
    timestamp BIGINT NOT NULL,
    humidity INT NOT NULL,
    temperature INT NOT NULL,
    wind_speed INT NOT NULL,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_weather_readings_station_id ON weather_readings(station_id);
CREATE INDEX IF NOT EXISTS idx_weather_readings_timestamp ON weather_readings(timestamp);

CREATE TABLE IF NOT EXISTS raining_alerts (
    id BIGSERIAL PRIMARY KEY,
    station_id BIGINT NOT NULL,
    humidity INT NOT NULL,
    detected_at TIMESTAMP DEFAULT NOW()
);
