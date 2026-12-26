package de.pranav.api;

import de.pranav.api.Dtos.Anomaly;
import de.pranav.api.Dtos.EditorStat;
import de.pranav.api.Dtos.Freshness;
import de.pranav.api.Dtos.MinuteStat;
import de.pranav.api.Dtos.WikiStat;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.List;

@RestController
@RequestMapping("/api/v1")
public class StatsController {

    private final StatsRepository repository;
    private final FreshnessService freshnessService;

    public StatsController(StatsRepository repository, FreshnessService freshnessService) {
        this.repository = repository;
        this.freshnessService = freshnessService;
    }

    @GetMapping("/stats/events-per-minute")
    public List<MinuteStat> eventsPerMinute(
            @RequestParam(defaultValue = "60") @Min(1) @Max(1440) int minutes) {
        return repository.eventsPerMinute(minutes);
    }

    @GetMapping("/stats/top-wikis")
    public List<WikiStat> topWikis(
            @RequestParam(defaultValue = "60") @Min(1) @Max(1440) int minutes,
            @RequestParam(defaultValue = "10") @Min(1) @Max(100) int limit,
            @RequestParam(defaultValue = "true") boolean includeBots) {
        return repository.topWikis(minutes, limit, includeBots);
    }

    @GetMapping("/stats/anomalies")
    public List<Anomaly> anomalies(
            @RequestParam(defaultValue = "180") @Min(1) @Max(1440) int minutes,
            @RequestParam(defaultValue = "3.0") @DecimalMin("1.0") @DecimalMax("10.0") BigDecimal threshold) {
        return repository.anomalies(minutes, threshold);
    }

    @GetMapping("/events/top-editors")
    public List<EditorStat> topEditors(
            @RequestParam(defaultValue = "60") @Min(1) @Max(1440) int minutes,
            @RequestParam(defaultValue = "10") @Min(1) @Max(100) int limit) {
        return repository.topEditors(minutes, limit);
    }

    @GetMapping("/pipeline/freshness")
    public Freshness freshness() {
        return freshnessService.current();
    }
}