package com.fraud.alert;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

import java.time.Instant;

// (transaction_id, rule) is unique so a redelivered alert doesn't get saved twice
@Entity
@Table(name = "fraud_alerts",
        uniqueConstraints = @UniqueConstraint(columnNames = {"transaction_id", "rule"}),
        indexes = @Index(columnList = "card_id"))
public class FraudAlertEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "transaction_id", nullable = false)
    private String transactionId;

    @Column(name = "card_id", nullable = false)
    private String cardId;

    private double amount;
    private String merchant;
    private String country;

    @Column(nullable = false)
    private String rule;

    private String reason;

    @Column(name = "tx_timestamp")
    private Instant txTimestamp;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    public Long getId() { return id; }
    public String getTransactionId() { return transactionId; }
    public void setTransactionId(String transactionId) { this.transactionId = transactionId; }
    public String getCardId() { return cardId; }
    public void setCardId(String cardId) { this.cardId = cardId; }
    public double getAmount() { return amount; }
    public void setAmount(double amount) { this.amount = amount; }
    public String getMerchant() { return merchant; }
    public void setMerchant(String merchant) { this.merchant = merchant; }
    public String getCountry() { return country; }
    public void setCountry(String country) { this.country = country; }
    public String getRule() { return rule; }
    public void setRule(String rule) { this.rule = rule; }
    public String getReason() { return reason; }
    public void setReason(String reason) { this.reason = reason; }
    public Instant getTxTimestamp() { return txTimestamp; }
    public void setTxTimestamp(Instant txTimestamp) { this.txTimestamp = txTimestamp; }
    public Instant getCreatedAt() { return createdAt; }
}
