package com.fraud.alert;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;

/** Reads alerts off Kafka and saves them to Postgres. */
@Component
public class AlertConsumer {
    private static final Logger log = LoggerFactory.getLogger(AlertConsumer.class);

    private final AlertRepository repository;
    private final ObjectMapper mapper = new ObjectMapper();

    public AlertConsumer(AlertRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(topics = "fraud-alerts")
    public void onAlert(String json) throws Exception {
        JsonNode n = mapper.readTree(json);
        String txId = n.get("transactionId").asText();
        String rule = n.get("rule").asText();

        // sink is at-least-once, so duplicates can show up
        if (repository.existsByTransactionIdAndRule(txId, rule)) {
            return;
        }

        FraudAlertEntity e = new FraudAlertEntity();
        e.setTransactionId(txId);
        e.setCardId(n.get("cardId").asText());
        e.setAmount(n.get("amount").asDouble());
        e.setMerchant(n.path("merchant").asText(null));
        e.setCountry(n.path("country").asText(null));
        e.setRule(rule);
        e.setReason(n.path("reason").asText(null));
        e.setTxTimestamp(Instant.ofEpochMilli(n.get("txTimestamp").asLong()));
        repository.save(e);
        log.info("Stored {} alert for {}", rule, e.getCardId());
    }
}
