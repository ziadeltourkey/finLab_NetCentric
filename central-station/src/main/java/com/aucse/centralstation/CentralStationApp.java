package com.aucse.centralstation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.KafkaStreams;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

public class CentralStationApp {

    private static final Logger log = LoggerFactory.getLogger(CentralStationApp.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws SQLException {
        String bootstrapServers = getEnv("KAFKA_BOOTSTRAP", "127.0.0.1:9092");
        String inputTopic = getEnv("INPUT_TOPIC", "weather-readings");
        String alertTopic = getEnv("ALERT_TOPIC", "raining-alerts");
        String dbUrl = getEnv("DB_URL", "jdbc:postgresql://127.0.0.1:5432/weatherdb");
        String dbUser = getEnv("DB_USER", "weather");
        String dbPassword = getEnv("DB_PASSWORD", "weatherpass");
        int batchSize = Integer.parseInt(getEnv("BATCH_SIZE", "5000"));
        long batchFlushMs = Long.parseLong(getEnv("BATCH_FLUSH_MS", "10000"));

        log.info("Starting Central Station: bootstrap={} input={} db={} batchSize={}",
                bootstrapServers, inputTopic, dbUrl, batchSize);

        KafkaStreams rainingAlertStreams =
                RainingAlertProcessor.build(bootstrapServers, inputTopic, alertTopic);
        Runtime.getRuntime().addShutdownHook(new Thread(rainingAlertStreams::close));
        rainingAlertStreams.start();

        try (PostgresBatchWriter writer = new PostgresBatchWriter(dbUrl, dbUser, dbPassword)) {
            runConsumerLoop(bootstrapServers, inputTopic, writer, batchSize, batchFlushMs);
        }
    }

    private static void runConsumerLoop(String bootstrapServers, String topic,
                                         PostgresBatchWriter writer, int batchSize, long batchFlushMs) {
        Properties props = new Properties();
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "central-station-db-writer");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        List<WeatherReading> buffer = new ArrayList<>(batchSize);
        long lastFlush = System.currentTimeMillis();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            log.info("Central Station consumer subscribed to topic '{}'", topic);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    WeatherReading reading = parse(record.value());
                    if (reading != null) {
                        buffer.add(reading);
                    }
                }

                boolean sizeThresholdReached = buffer.size() >= batchSize;
                boolean timeThresholdReached =
                        !buffer.isEmpty() && (System.currentTimeMillis() - lastFlush) >= batchFlushMs;

                if (sizeThresholdReached || timeThresholdReached) {
                    writer.writeBatch(buffer);
                    buffer.clear();
                    consumer.commitSync();
                    lastFlush = System.currentTimeMillis();
                }
            }
        }
    }

    private static WeatherReading parse(String json) {
        try {
            JsonNode node = MAPPER.readTree(json);
            long stationId = node.path("station_id").asLong();
            long sequenceNumber = node.path("s_no").asLong();
            String batteryStatus = node.path("battery_status").asText();
            long timestamp = node.path("status_timestamp").asLong();
            JsonNode weather = node.path("weather");
            int humidity = weather.path("humidity").asInt();
            int temperature = weather.path("temperature").asInt();
            int windSpeed = weather.path("wind_speed").asInt();

            return new WeatherReading(stationId, sequenceNumber, batteryStatus,
                    timestamp, humidity, temperature, windSpeed);
        } catch (Exception e) {
            log.error("Failed to parse weather reading: {}", json, e);
            return null;
        }
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value;
    }
}
