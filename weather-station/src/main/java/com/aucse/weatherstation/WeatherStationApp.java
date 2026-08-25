package com.aucse.weatherstation;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;

/**
 * Simulates a single weather station.
 * Configuration is read from environment variables so the same jar can be
 * reused for all 10 stations (station_id changes per container/pod).
 *
 * Env vars:
 *   STATION_ID        - required, long, unique per station (e.g. 1..10)
 *   KAFKA_BOOTSTRAP    - default "127.0.0.1:9092"
 *   KAFKA_TOPIC        - default "weather-readings"
 *   EMIT_INTERVAL_MS   - default 1000 (one message per second, per the lab spec)
 */
public class WeatherStationApp {

    private static final Logger log = LoggerFactory.getLogger(WeatherStationApp.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Random RANDOM = new Random();

    // battery_status distribution required by the lab: low 30%, medium 40%, high 30%
    private static final double LOW_THRESHOLD = 0.30;
    private static final double MEDIUM_THRESHOLD = 0.70; // 0.30 + 0.40

    // 10% of messages are dropped (simulated) instead of being sent to Kafka
    private static final double DROP_RATE = 0.10;

    public static void main(String[] args) {
        long stationId = Long.parseLong(getEnv("STATION_ID", "1"));
        String bootstrapServers = getEnv("KAFKA_BOOTSTRAP", "127.0.0.1:9092");
        String topic = getEnv("KAFKA_TOPIC", "weather-readings");
        long intervalMs = Long.parseLong(getEnv("EMIT_INTERVAL_MS", "1000"));

        log.info("Starting Weather Station id={} bootstrap={} topic={} interval={}ms",
                stationId, bootstrapServers, topic, intervalMs);

        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.RETRIES_CONFIG, "5");
        properties.setProperty(ProducerConfig.ACKS_CONFIG, "all");

        long sequenceNumber = 0;

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> log.info("Weather Station {} shutting down", stationId)));

            while (true) {
                sequenceNumber++; // increments even for dropped messages, so DB vs expected counts diverge correctly

                boolean dropped = RANDOM.nextDouble() < DROP_RATE;

                if (dropped) {
                    log.debug("Station {}: message s_no={} dropped (simulated)", stationId, sequenceNumber);
                } else {
                    WeatherStatusMessage message = buildMessage(stationId, sequenceNumber);
                    sendMessage(producer, topic, message);
                }

                Thread.sleep(intervalMs);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Weather Station {} interrupted, stopping.", stationId);
        }
    }

    private static WeatherStatusMessage buildMessage(long stationId, long sequenceNumber) {
        String batteryStatus = randomBatteryStatus();
        long timestamp = System.currentTimeMillis() / 1000L; // unix seconds

        int humidity = 20 + RANDOM.nextInt(61);       // 20-80 %
        int temperature = 50 + RANDOM.nextInt(71);     // 50-120 F
        int windSpeed = RANDOM.nextInt(41);            // 0-40 km/h

        WeatherStatusMessage.WeatherData weatherData =
                new WeatherStatusMessage.WeatherData(humidity, temperature, windSpeed);

        return new WeatherStatusMessage(stationId, sequenceNumber, batteryStatus, timestamp, weatherData);
    }

    private static String randomBatteryStatus() {
        double r = RANDOM.nextDouble();
        if (r < LOW_THRESHOLD) {
            return "low";
        } else if (r < MEDIUM_THRESHOLD) {
            return "medium";
        } else {
            return "high";
        }
    }

    private static void sendMessage(KafkaProducer<String, String> producer, String topic,
                                     WeatherStatusMessage message) {
        try {
            String json = MAPPER.writeValueAsString(message);
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, String.valueOf(message.getStation_id()), json);

            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send message for station {}: {}",
                            message.getStation_id(), exception.getMessage());
                } else {
                    log.debug("Sent station={} s_no={} -> partition={} offset={}",
                            message.getStation_id(), message.getS_no(),
                            metadata.partition(), metadata.offset());
                }
            });
        } catch (Exception e) {
            log.error("Error serializing/sending message", e);
        }
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value;
    }
}
