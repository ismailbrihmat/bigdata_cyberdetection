package com.cyber.dashboard;

import java.util.List;
import java.util.regex.Pattern;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.dao.DataAccessException;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@Controller
public class AlertController {
    enum Severity { HIGH, MEDIUM }
    enum Status { NEW, IN_PROGRESS, RESOLVED }
    enum Result { BENIGN, ATTACK }

    private static final int SIZE = 50;
    private final MongoTemplate mongo;
    private final AlertRepository repository;

    public AlertController(MongoTemplate mongo, AlertRepository repository) {
        this.mongo = mongo;
        this.repository = repository;
    }

    @GetMapping("/")
    public String index(@RequestParam(defaultValue = "") String q,
                        @RequestParam(required = false) Severity severity,
                        @RequestParam(required = false) Status status,
                        @RequestParam(required = false) Result result,
                        @RequestParam(defaultValue = "0") int page, Model model) {
        if (q.length() > 100 || page < 0) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        Criteria filters = buildFilters(q, severity, status, result);

        model.addAttribute("q", q);
        model.addAttribute("severity", severity);
        model.addAttribute("status", status);
        model.addAttribute("result", result);
        long total = 0, high = 0, benign = 0, fresh = 0;
        long[] clusters = new long[5];
        List<Alert> alerts = List.of();
        List<Alert> priorityAlerts = List.of();
        try {
            var pipeline = Aggregation.newAggregation(Aggregation.match(filters),
                Aggregation.group("severity", "status", "cluster", "true_label").count().as("n"));
            for (Document row : mongo.aggregate(pipeline, "alerts", Document.class)) {
                Document key = row.get("_id", Document.class);
                long n = ((Number) row.get("n")).longValue();
                total += n;
                if ("HIGH".equals(key.get("severity"))) high += n;
                if ("BENIGN".equals(key.get("true_label"))) benign += n;
                if ("NEW".equals(key.get("status"))) fresh += n;
                if (key.get("cluster") instanceof Number c && c.intValue() >= 0 && c.intValue() < 5)
                    clusters[c.intValue()] += n;
            }
            if (result != Result.BENIGN && (total - benign) > 0) {
                Criteria priorityFilters = buildFilters(q, severity, status, Result.ATTACK);
                Query priorityQuery = Query.query(priorityFilters)
                    .with(Sort.by(Sort.Direction.DESC, "timestamp", "_id")).limit(20);
                priorityAlerts = mongo.find(priorityQuery, Alert.class);
            }
            page = (int) Math.min(page, Math.max(0, total - 1) / SIZE);
            if (total > 0) {
                Query query = Query.query(filters).with(Sort.by(Sort.Direction.DESC, "timestamp", "_id"))
                    .skip((long) page * SIZE).limit(SIZE);
                alerts = mongo.find(query, Alert.class);
            }
        } catch (DataAccessException | com.mongodb.MongoException e) {
            model.addAttribute("offline", true);
        }
        model.addAttribute("priorityAlerts", priorityAlerts);
        model.addAttribute("alerts", alerts);
        model.addAttribute("page", page);
        model.addAttribute("pages", Math.max(1, (total + SIZE - 1) / SIZE));
        model.addAttribute("total", total);
        model.addAttribute("high", high);
        model.addAttribute("benign", benign);
        model.addAttribute("fresh", fresh);
        model.addAttribute("clusters", clusters);
        return "index";
    }

    private Criteria buildFilters(String q, Severity severity, Status status, Result result) {
        Criteria filters = new Criteria();
        if (severity != null) filters.and("severity").is(severity.name());
        if (status != null) filters.and("status").is(status.name());
        if (result == Result.BENIGN) filters.and("true_label").is("BENIGN");
        if (result == Result.ATTACK) filters.and("true_label").ne("BENIGN");
        if (!q.isBlank()) {
            Pattern literal = Pattern.compile(Pattern.quote(q.strip()), Pattern.CASE_INSENSITIVE);
            filters.orOperator(Criteria.where("true_label").regex(literal),
                Criteria.where("timestamp").regex(literal), Criteria.where("status").regex(literal),
                Criteria.where("severity").regex(literal));
        }
        return filters;
    }

    @PostMapping(value = "/alerts/{id}/status", headers = "X-Requested-With=Dashboard")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void update(@PathVariable String id, @RequestParam Status status) {
        if (!ObjectId.isValid(id)) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        repository.changeStatus(id, status.name());
    }
}
