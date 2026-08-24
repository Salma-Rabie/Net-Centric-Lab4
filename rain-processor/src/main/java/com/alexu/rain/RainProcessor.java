package com.alexu.rain;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import com.fasterxml.jackson.databind.*;
import java.util.*;

public class RainProcessor {
 public static void main(String[] args) throws InterruptedException {
  Properties p=new Properties(); p.put(StreamsConfig.APPLICATION_ID_CONFIG,"rain-processor");
  p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,env("KAFKA_BOOTSTRAP_SERVERS","kafka:9092"));
  p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,Serdes.String().getClass());
  p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,Serdes.String().getClass());
  StreamsBuilder b=new StreamsBuilder(); ObjectMapper m=new ObjectMapper();
  b.stream(env("WEATHER_TOPIC","weather-readings"),Consumed.with(Serdes.String(),Serdes.String()))
   .filter((k,v)->{try{return m.readTree(v).path("weather").path("humidity").asInt()>70;}catch(Exception e){return false;}})
   .mapValues(v->"RAIN ALERT: humidity > 70% | "+v)
   .to(env("RAIN_TOPIC","rain-alerts"),Produced.with(Serdes.String(),Serdes.String()));
   KafkaStreams ks=new KafkaStreams(b.build(),p);
   ks.setStateListener((newState, oldState) ->
     System.out.println("Rain Processor state: " + oldState + " -> " + newState));
   Runtime.getRuntime().addShutdownHook(new Thread(ks::close));
   ks.start();
   Thread.currentThread().join();
 }
 static String env(String k,String d){String v=System.getenv(k);return v==null||v.isBlank()?d:v;}
}
