# Real-Time Payment Fraud Detection

A streaming pipeline that watches card payments as they happen and flags ones that look like fraud.

A producer generates fake card transactions and sends them to Kafka. A Flink job checks each one against three rules, and anything suspicious goes to a second Kafka topic. A Spring Boot service picks those alerts up, stores them in Postgres, and serves them over a small REST API.

**Status:** still in progress. I haven't built or run the whole pipeline end to end yet.

```
TransactionProducer --> Kafka[transactions] --> Flink job --> Kafka[fraud-alerts] --> alert-service --> PostgreSQL
                                                                                          |
                                                                                    REST /api/alerts
```

## Prerequisites
- JDK 17 (Flink 1.20 supports 11 and 17. Newer JDKs break it.)
- Maven 3.9+
- Docker Desktop

## Running it
Start Docker, build everything, then run each service in its own terminal:
```
docker compose up -d
mvn clean package -DskipTests

# 1. alert service (needs Kafka + Postgres up)
java -jar alert-service/target/alert-service-1.0.0.jar

# 2. Flink job (runs in a local mini-cluster; it needs these --add-opens flags on JDK 17)
java --add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED ^
     --add-opens java.base/java.net=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED ^
     --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED ^
     --add-opens java.base/java.util.concurrent=ALL-UNNAMED ^
     -jar flink-job/target/flink-job-1.0.0.jar

# 3. fake transactions
java -jar producer/target/producer-1.0.0.jar
```

## Checking the alerts
Once it's running for a bit:
```
curl http://localhost:8080/api/alerts
curl "http://localhost:8080/api/alerts?rule=VELOCITY"
curl http://localhost:8080/api/alerts/stats
```

## Rules
| Rule | Fires when |
|---|---|
| HIGH_AMOUNT | single transaction > 5000 |
| VELOCITY | 5 transactions on one card within 60s |
| GEO_HOP | same card, different country, within 10 min |
