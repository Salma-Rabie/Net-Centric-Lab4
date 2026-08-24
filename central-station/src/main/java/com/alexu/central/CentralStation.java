package com.alexu.central;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

public class CentralStation {

    static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {

        String kafka = env(
                "KAFKA_BOOTSTRAP_SERVERS",
                "kafka:9092"
        );

        String topic = env(
                "WEATHER_TOPIC",
                "weather-readings"
        );

        String alertTopic = env(
                "RAIN_TOPIC",
                "rain-alerts"
        );

        String url = env(
                "DB_URL",
                "jdbc:postgresql://postgres:5432/weatherdb"
        );

        String user = env(
                "DB_USER",
                "weather"
        );

        String pass = env(
                "DB_PASSWORD",
                "weatherpass"
        );

        // Create the database table if it does not already exist.
        init(url, user, pass);

        Properties p = new Properties();

        p.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka
        );

        p.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                "central-station"
        );

        p.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName()
        );

        p.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName()
        );

        p.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"
        );

        p.put(
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                "true"
        );

        try (KafkaConsumer<String, String> c =
                     new KafkaConsumer<>(p)) {

            c.subscribe(List.of(topic, alertTopic));

            List<Reading> batch =
                    new ArrayList<>(5000);

            while (true) {

                ConsumerRecords<String, String> rs =
                        c.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> r : rs) {

                    // Rain alert messages are simply printed.
                    if (r.topic().equals(alertTopic)) {
                        System.out.println(
                                "RAIN ALERT: " + r.value()
                        );
                        continue;
                    }

                    // Parse weather JSON.
                    JsonNode n = MAPPER.readTree(r.value());

                    JsonNode w = n.get("weather");

                    Reading reading = new Reading(
                            n.get("station_id").asLong(),
                            n.get("s_no").asLong(),
                            n.get("battery_status").asText(),
                            n.get("status_timestamp").asLong(),
                            w.get("humidity").asInt(),
                            w.get("temperature").asInt(),
                            w.get("wind_speed").asInt()
                    );

                    batch.add(reading);
                }

                // Insert once we have 5000 readings.
                if (batch.size() >= 5000) {
                    insert(batch, url, user, pass);
                }
            }
        }
    }

    static void init(
            String url,
            String user,
            String pass
    ) throws Exception {

        try (
                Connection x =
                        DriverManager.getConnection(
                                url,
                                user,
                                pass
                        );

                Statement s = x.createStatement()
        ) {

            String sql = """
                    CREATE TABLE IF NOT EXISTS weather_readings (
                        id BIGSERIAL PRIMARY KEY,
                        station_id BIGINT NOT NULL,
                        sequence_number BIGINT NOT NULL,
                        battery_status VARCHAR(10) NOT NULL,
                        timestamp BIGINT NOT NULL,
                        humidity INT NOT NULL,
                        temperature INT NOT NULL,
                        wind_speed INT NOT NULL,
                        UNIQUE(station_id, sequence_number)
                    )
                    """;

            s.executeUpdate(sql);
        }
    }

    static void insert(
            List<Reading> batch,
            String url,
            String user,
            String pass
    ) throws Exception {

        String sql =
                "INSERT INTO weather_readings " +
                "(station_id, sequence_number, battery_status, " +
                "timestamp, humidity, temperature, wind_speed) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?) " +
                "ON CONFLICT DO NOTHING";

        try (
                Connection x =
                        DriverManager.getConnection(
                                url,
                                user,
                                pass
                        );

                PreparedStatement s =
                        x.prepareStatement(sql)
        ) {

            x.setAutoCommit(false);

            for (Reading r : batch) {

                s.setLong(1, r.sid);
                s.setLong(2, r.seq);
                s.setString(3, r.battery);
                s.setLong(4, r.ts);
                s.setInt(5, r.h);
                s.setInt(6, r.t);
                s.setInt(7, r.wind);

                s.addBatch();
            }

            s.executeBatch();

            x.commit();

            System.out.println(
                    "Inserted batch=" + batch.size()
            );

        } finally {
            batch.clear();
        }
    }

    record Reading(
            long sid,
            long seq,
            String battery,
            long ts,
            int h,
            int t,
            int wind
    ) {
    }

    static String env(String key, String defaultValue) {

        String value = System.getenv(key);

        return value == null || value.isBlank()
                ? defaultValue
                : value;
    }
}
