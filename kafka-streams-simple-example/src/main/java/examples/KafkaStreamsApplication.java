package examples;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.concurrent.CountDownLatch;


import java.time.Duration;
import java.util.*;
import java.io.*;
import java.nio.file.*;

public class KafkaStreamsApplication {

    private final ObjectMapper mapper = new ObjectMapper();
    private final Serde<String> stringSerde = Serdes.String();

    private static final Logger LOG = LoggerFactory.getLogger(KafkaStreamsApplication.class);
    public static final String INPUT_TOPIC = "topic_0";
    public static final String OUTPUT_TOPIC = "topic_0";
    public static final Duration FIVE_SECOND_SHUTDOWN_TIMEOUT = Duration.ofSeconds(5);
    public static final int NUM_COUNTS = 1;

    public Topology buildTopology(Properties allProps) {
        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(INPUT_TOPIC, Consumed.with(stringSerde, stringSerde))
                .peek((k, v) -> LOG.info("Received raw event: {}", v))
                .mapValues(value -> transformJsonEvent(value))
                .peek((k, v) -> LOG.info("Transformed event: {}", v))
                .to(OUTPUT_TOPIC, Produced.with(stringSerde, stringSerde));

        return builder.build(allProps);
    }



    private String transformJsonEvent(String inputJson) {
        try {
            // Parse input JSON
            JsonNode root = mapper.readTree(inputJson);
            ObjectNode event = (ObjectNode) root;

            // Update timestamp
            event.put("timestamp", System.currentTimeMillis());

            // Enrich customer data if present
            if (event.has("customer")) {
                ObjectNode customer = (ObjectNode) event.get("customer");
                String address = customer.path("address").asText(null);
                if (address != null) {
                    customer.put("address", address + " (Verified)");
                }
            }

            return mapper.writeValueAsString(event);
        } catch (Exception e) {
            LOG.error("Error transforming event", e);
            return inputJson; // Return original on error
        }
    }



    public static void main(String[] args) throws IOException {
        final Properties props = loadConfig("config.properties", ".env");

        KafkaStreamsApplication kafkaStreamsApplication = new KafkaStreamsApplication();

        Topology topology = kafkaStreamsApplication.buildTopology(props);

        try (KafkaStreams kafkaStreams = new KafkaStreams(topology, props)) {
            CountDownLatch countDownLatch = new CountDownLatch(NUM_COUNTS);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                kafkaStreams.close(FIVE_SECOND_SHUTDOWN_TIMEOUT);
                countDownLatch.countDown();
            }));
            kafkaStreams.start();
            countDownLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Properties loadConfig(final String configFile, final String secretsFile) throws IOException {
        // Check if config file exists
        if (!Files.exists(Paths.get(configFile))) {
            throw new IOException(configFile + " not found.");
        }

        // Load main configuration
        final Properties cfg = new Properties();
        try (InputStream configInputStream = new FileInputStream(configFile)) {
            cfg.load(configInputStream);
        }

        // Load secrets if available
        if (secretsFile != null && !secretsFile.isEmpty()) {
            if (!Files.exists(Paths.get(secretsFile))) {
                LOG.warn("Secrets file {} not found, continuing with base configuration",
                        secretsFile);
            } else {
                try (InputStream secretsInputStream = new FileInputStream(secretsFile)) {
                    Properties secrets = new Properties();
                    secrets.load(secretsInputStream);

                    // Merge secrets into config
                    secrets.forEach((key, value) -> cfg.put(key, value));

                    LOG.info("Loaded {} secrets from {}", secrets.size(), secretsFile);
                }
            }
        }

        return cfg;
    }

}
