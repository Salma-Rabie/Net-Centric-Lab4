package com.alexu.weather;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import java.time.Instant;
import java.util.*;

public class WeatherStation {
    static final ObjectMapper MAPPER = new ObjectMapper();
    static final Random R = new Random();
    public static void main(String[] args) throws Exception {
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String topic = env("WEATHER_TOPIC", "weather-readings");
        int stationId = stationId();
        Properties p = new Properties();
        p.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<String,String> producer = new KafkaProducer<>(p)) {
            long sNo = 1;
            while (true) {
                if (R.nextDouble() >= 0.10) {
                    Map<String,Object> weather = new LinkedHashMap<>();
                    weather.put("humidity", R.nextInt(101));
                    weather.put("temperature", 32 + R.nextInt(100));
                    weather.put("wind_speed", R.nextInt(81));
                    Map<String,Object> msg = new LinkedHashMap<>();
                    msg.put("station_id", stationId);
                    msg.put("s_no", sNo);
                    msg.put("battery_status", battery());
                    msg.put("status_timestamp", Instant.now().getEpochSecond());
                    msg.put("weather", weather);
                    String json = MAPPER.writeValueAsString(msg);
                    producer.send(new ProducerRecord<>(topic, String.valueOf(stationId), json)).get();
                    System.out.printf("station=%d sent s_no=%d%n", stationId, sNo);
                } else {
                    System.out.printf("station=%d DROPPED s_no=%d%n", stationId, sNo);
                }
                sNo++;
                Thread.sleep(1000);
            }
        }
    }
    static String battery() {
        double x=R.nextDouble();
        return x < .30 ? "low" : x < .70 ? "medium" : "high";
    }
    static int stationId() {
        String h = System.getenv("HOSTNAME");
        if (h != null && h.matches("weather-station-\\d+"))
            return Integer.parseInt(h.substring(h.lastIndexOf('-')+1))+1;
        return Integer.parseInt(env("STATION_ID","1"));
    }
    static String env(String k,String d){String v=System.getenv(k);return v==null||v.isBlank()?d:v;}
}
