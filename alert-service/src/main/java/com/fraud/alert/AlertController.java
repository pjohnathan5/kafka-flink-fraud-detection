package com.fraud.alert;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/alerts")
public class AlertController {
    private final AlertRepository repository;

    public AlertController(AlertRepository repository) {
        this.repository = repository;
    }

    // e.g. /api/alerts?cardId=card-1001&rule=VELOCITY - filters are optional
    @GetMapping
    public Page<FraudAlertEntity> list(@RequestParam(required = false) String cardId,
                                       @RequestParam(required = false) String rule,
                                       @RequestParam(defaultValue = "0") int page,
                                       @RequestParam(defaultValue = "20") int size) {
        PageRequest p = PageRequest.of(page, Math.min(size, 100), Sort.by(Sort.Direction.DESC, "createdAt"));
        if (cardId != null && rule != null) return repository.findByCardIdAndRule(cardId, rule, p);
        if (cardId != null) return repository.findByCardId(cardId, p);
        if (rule != null) return repository.findByRule(rule, p);
        return repository.findAll(p);
    }

    @GetMapping("/{id}")
    public ResponseEntity<FraudAlertEntity> get(@PathVariable Long id) {
        return repository.findById(id).map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
    }

    // alert count per rule
    @GetMapping("/stats")
    public Map<String, Long> stats() {
        Map<String, Long> result = new LinkedHashMap<>();
        for (Object[] row : repository.countByRule()) {
            result.put((String) row[0], (Long) row[1]);
        }
        return result;
    }
}
