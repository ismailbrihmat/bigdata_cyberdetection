package com.cyber.dashboard;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

@Document(collection = "alerts")
public record Alert(@Id String id, String timestamp, int cluster,
                    @Field("isolation_forest") int isolationForest, String severity,
                    @Field("true_label") String trueLabel, String status) {
    public String time() {
        try {
            return OffsetDateTime.parse(timestamp).toInstant().atOffset(java.time.ZoneOffset.UTC)
                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd  HH:mm:ss"));
        } catch (DateTimeParseException e) {
            return timestamp;
        }
    }
}
