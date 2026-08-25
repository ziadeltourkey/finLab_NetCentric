package com.aucse.centralstation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class RainingAlertProcessor {

    private static final Logger log = LoggerFactory.getLogger(RainingAlertProcessor.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int HUMIDITY_THRESHOLD = 70;

    public static KafkaStreams build(String bootstrapServers, String inputTopic, String alertTopic) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "raining-alert-processor");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> readings = builder.stream(inputTopic);

        KStream<String, String> rainingAlerts = readings
                .filter((key, value) -> isRaining(value))
                .mapValues(RainingAlertProcessor::buildAlertMessage);

        rainingAlerts.to(alertTopic);
        rainingAlerts.foreach((key, value) -> log.info("Raining alert emitted: {}", value));

        Topology topology = builder.build();
        return new KafkaStreams(topology, props);
    }

    private static boolean isRaining(String jsonValue) {
        try {
            JsonNode node = MAPPER.readTree(jsonValue);
            int humidity = node.path("weather").path("humidity").asInt(-1);
            return humidity > HUMIDITY_THRESHOLD;
        } catch (Exception e) {
            log.warn("Could not parse message for raining check: {}", e.getMessage());
            return false;
        }
    }

    private static String buildAlertMessage(String jsonValue) {
        try {
            JsonNode node = MAPPER.readTree(jsonValue);
            long stationId = node.path("station_id").asLong();
            int humidity = node.path("weather").path("humidity").asInt();
            long timestamp = node.path("status_timestamp").asLong();

            return String.format(
                    "{\"station_id\":%d,\"humidity\":%d,\"status_timestamp\":%d,\"alert\":\"RAINING\"}",
                    stationId, humidity, timestamp);
        } catch (Exception e) {
            log.error("Error building alert message", e);
            return "{\"alert\":\"RAINING\"}";
        }
    }

    public static void main(String[] args) {
        String bootstrapServers = getEnv("KAFKA_BOOTSTRAP", "127.0.0.1:9092");
        String inputTopic = getEnv("INPUT_TOPIC", "weather-readings");
        String alertTopic = getEnv("ALERT_TOPIC", "raining-alerts");

        log.info("Starting Raining Alert Processor: bootstrap={} input={} alert={}",
                bootstrapServers, inputTopic, alertTopic);

        KafkaStreams streams = build(bootstrapServers, inputTopic, alertTopic);

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value;
    }
}
