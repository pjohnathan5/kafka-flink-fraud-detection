package com.fraud.common;

/** What the Flink job sends out when a rule matches. */
public class FraudAlert {
    public String transactionId;
    public String cardId;
    public double amount;
    public String merchant;
    public String country;
    public long txTimestamp;
    public String rule;   // HIGH_AMOUNT | VELOCITY | GEO_HOP
    public String reason;

    public FraudAlert() {}

    public static FraudAlert of(Transaction t, String rule, String reason) {
        FraudAlert a = new FraudAlert();
        a.transactionId = t.transactionId;
        a.cardId = t.cardId;
        a.amount = t.amount;
        a.merchant = t.merchant;
        a.country = t.country;
        a.txTimestamp = t.timestamp;
        a.rule = rule;
        a.reason = reason;
        return a;
    }
}
