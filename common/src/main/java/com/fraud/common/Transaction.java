package com.fraud.common;

// public fields + empty constructor so Flink can treat this as a POJO
public class Transaction {
    public String transactionId;
    public String cardId;
    public double amount;
    public String merchant;
    public String country;
    public long timestamp; // epoch ms

    public Transaction() {}

    public Transaction(String transactionId, String cardId, double amount, String merchant, String country, long timestamp) {
        this.transactionId = transactionId;
        this.cardId = cardId;
        this.amount = amount;
        this.merchant = merchant;
        this.country = country;
        this.timestamp = timestamp;
    }
}
