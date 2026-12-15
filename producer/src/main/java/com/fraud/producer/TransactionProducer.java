package com.fraud.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fraud.common.Topics;
import com.fraud.common.Transaction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/** Fake card traffic, with some fraud mixed in so the rules have something to catch. */
public class TransactionProducer {
    private static final List<String> CARDS = List.of("card-1001", "card-1002", "card-1003", "card-1004", "card-1005",
            "card-1006", "card-1007", "card-1008", "card-1009", "card-1010");
    private static final List<String> MERCHANTS = List.of("Amazon", "Walmart", "Starbucks", "Shell", "Uber", "Netflix", "Target");
    private static final List<String> COUNTRIES = List.of("US", "CA", "GB", "DE", "FR", "JP", "BR");

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String bootstrap = args.length > 0 ? args[0] : "localhost:9092";

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.println("Producing transactions to " + bootstrap + " (Ctrl+C to stop)");
            while (true) {
                String card = pick(CARDS, rnd);
                double roll = rnd.nextDouble();
                if (roll < 0.03) {
                    // quick burst on one card (velocity)
                    for (int i = 0; i < 6; i++) {
                        send(producer, tx(card, round(rnd.nextDouble(5, 60)), "US"));
                        Thread.sleep(200);
                    }
                } else if (roll < 0.06) {
                    // big purchase
                    send(producer, tx(card, round(rnd.nextDouble(6000, 15000)), "US"));
                } else if (roll < 0.09) {
                    // US then JP a few hundred ms later (geo hop)
                    send(producer, tx(card, round(rnd.nextDouble(10, 200)), "US"));
                    Thread.sleep(300);
                    send(producer, tx(card, round(rnd.nextDouble(10, 200)), "JP"));
                } else {
                    send(producer, tx(card, round(rnd.nextDouble(3, 250)), "US"));
                }
                Thread.sleep(rnd.nextInt(100, 600));
            }
        }
    }

    private static Transaction tx(String card, double amount, String country) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        return new Transaction(UUID.randomUUID().toString(), card, amount, pick(MERCHANTS, rnd), country, System.currentTimeMillis());
    }

    private static void send(KafkaProducer<String, String> producer, Transaction t) throws Exception {
        // key by cardId so each card's txns stay in order on one partition
        producer.send(new ProducerRecord<>(Topics.TRANSACTIONS, t.cardId, MAPPER.writeValueAsString(t)));
        System.out.printf("sent %s %s %.2f %s%n", t.cardId, t.country, t.amount, t.merchant);
    }

    private static <T> T pick(List<T> list, ThreadLocalRandom rnd) {
        return list.get(rnd.nextInt(list.size()));
    }

    private static double round(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
