package com.aucse.centralstation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

public class PostgresBatchWriter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(PostgresBatchWriter.class);

    private static final String INSERT_SQL =
            "INSERT INTO weather_readings " +
            "(station_id, sequence_number, battery_status, timestamp, humidity, temperature, wind_speed) " +
            "VALUES (?, ?, ?, ?, ?, ?, ?)";

    private final Connection connection;

    public PostgresBatchWriter(String url, String user, String password) throws SQLException {
        this.connection = DriverManager.getConnection(url, user, password);
        this.connection.setAutoCommit(false);
        log.info("Connected to PostgreSQL at {}", url);
    }

    public void writeBatch(List<WeatherReading> readings) {
        if (readings.isEmpty()) {
            return;
        }
        try (PreparedStatement stmt = connection.prepareStatement(INSERT_SQL)) {
            for (WeatherReading r : readings) {
                stmt.setLong(1, r.getStationId());
                stmt.setLong(2, r.getSequenceNumber());
                stmt.setString(3, r.getBatteryStatus());
                stmt.setLong(4, r.getTimestamp());
                stmt.setInt(5, r.getHumidity());
                stmt.setInt(6, r.getTemperature());
                stmt.setInt(7, r.getWindSpeed());
                stmt.addBatch();
            }
            stmt.executeBatch();
            connection.commit();
            log.info("Persisted batch of {} readings to weather_readings", readings.size());
        } catch (SQLException e) {
            log.error("Batch insert failed, rolling back", e);
            try {
                connection.rollback();
            } catch (SQLException rollbackEx) {
                log.error("Rollback also failed", rollbackEx);
            }
        }
    }

    @Override
    public void close() {
        try {
            connection.close();
        } catch (SQLException e) {
            log.warn("Error closing DB connection", e);
        }
    }
}
