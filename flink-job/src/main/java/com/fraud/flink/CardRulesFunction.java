package com.fraud.flink;

import com.fraud.common.FraudAlert;
import com.fraud.common.Transaction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;

/**
 * Per-card rules (stream is keyed by cardId).
 * VELOCITY = 5 txns within 60s, GEO_HOP = different country within 10 min.
 */
public class CardRulesFunction extends KeyedProcessFunction<String, Transaction, FraudAlert> {
    static final long VELOCITY_WINDOW_MS = 60_000;
    static final int VELOCITY_LIMIT = 5;
    static final long GEO_WINDOW_MS = 10 * 60_000;

    private transient ListState<Long> recentTimestamps;
    private transient ValueState<String> lastCountry;
    private transient ValueState<Long> lastSeen;

    @Override
    public void open(Configuration parameters) {
        recentTimestamps = getRuntimeContext().getListState(new ListStateDescriptor<>("recent-ts", Types.LONG));
        lastCountry = getRuntimeContext().getState(new ValueStateDescriptor<>("last-country", Types.STRING));
        lastSeen = getRuntimeContext().getState(new ValueStateDescriptor<>("last-seen", Types.LONG));
    }

    @Override
    public void processElement(Transaction t, Context ctx, Collector<FraudAlert> out) throws Exception {
        // velocity: drop timestamps older than 60s, then add this one
        List<Long> window = new ArrayList<>();
        for (Long ts : recentTimestamps.get()) {
            if (t.timestamp - ts <= VELOCITY_WINDOW_MS) window.add(ts);
        }
        window.add(t.timestamp);
        recentTimestamps.update(window);
        if (window.size() == VELOCITY_LIMIT) { // == not >=, otherwise a long burst alerts on every swipe
            out.collect(FraudAlert.of(t, "VELOCITY",
                    VELOCITY_LIMIT + " transactions in " + VELOCITY_WINDOW_MS / 1000 + "s on " + t.cardId));
        }

        // geo hop
        String prevCountry = lastCountry.value();
        Long prevTs = lastSeen.value();
        if (prevCountry != null && prevTs != null
                && !prevCountry.equals(t.country)
                && t.timestamp - prevTs <= GEO_WINDOW_MS) {
            out.collect(FraudAlert.of(t, "GEO_HOP",
                    "Card used in " + prevCountry + " then " + t.country + " within "
                            + (t.timestamp - prevTs) / 1000 + "s"));
        }
        lastCountry.update(t.country);
        lastSeen.update(t.timestamp);
    }
}
