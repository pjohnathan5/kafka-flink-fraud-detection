package com.fraud.alert;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;

public interface AlertRepository extends JpaRepository<FraudAlertEntity, Long> {
    boolean existsByTransactionIdAndRule(String transactionId, String rule);

    Page<FraudAlertEntity> findByCardId(String cardId, Pageable pageable);

    Page<FraudAlertEntity> findByRule(String rule, Pageable pageable);

    Page<FraudAlertEntity> findByCardIdAndRule(String cardId, String rule, Pageable pageable);

    @Query("select a.rule, count(a) from FraudAlertEntity a group by a.rule")
    List<Object[]> countByRule();
}
