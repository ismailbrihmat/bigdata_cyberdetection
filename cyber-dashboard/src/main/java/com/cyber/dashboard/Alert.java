package com.cyber.dashboard;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

@Document(collection = "alerts")
public record Alert(@Id String id, String timestamp, int cluster,
                    @Field("isolation_forest") int isolationForest, String severity,
                    @Field("true_label") String trueLabel, String status,
                    @Field("destination_port") Integer destinationPort,
                    @Field("total_fwd_packets") Integer totalFwdPackets,
                    @Field("flow_bytes_per_sec") Double flowBytesPerSec) {
    public Alert(String id, String timestamp, int cluster, int isolationForest,
                 String severity, String trueLabel, String status) {
        this(id, timestamp, cluster, isolationForest, severity, trueLabel, status, null, null, null);
    }

    public String time() {
        try {
            return OffsetDateTime.parse(timestamp).toInstant().atOffset(java.time.ZoneOffset.UTC)
                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd  HH:mm:ss"));
        } catch (DateTimeParseException e) {
            return timestamp;
        }
    }

    public boolean isFalsePositive() {
        return "BENIGN".equalsIgnoreCase(trueLabel);
    }

    public boolean isRealAttack() {
        return trueLabel != null && !isFalsePositive() && !"UNKNOWN".equalsIgnoreCase(trueLabel);
    }

    public String diagnosis() {
        if (cluster == 2 && isolationForest == -1) {
            return "Critical anomaly: massive traffic + unusual behavior";
        }
        if (cluster == 2) {
            return "High-volume traffic pattern (K-Means Cluster 2)";
        }
        if (isolationForest == -1) {
            return "Unusual network behavior (Isolation Forest)";
        }
        return "Flagged traffic (Cluster " + cluster + ")";
    }

    public String attackDescription() {
        if (trueLabel == null || "UNKNOWN".equalsIgnoreCase(trueLabel)) {
            return "Unclassified suspicious network flow";
        }
        String label = trueLabel.toLowerCase(Locale.ROOT);
        if ("benign".equals(label)) return "Normal legitimate traffic (false alarm)";
        if ("ddos".equals(label)) return "Distributed Denial of Service — coordinated traffic flood";
        if ("portscan".equals(label)) return "Port scanning — probing open services and vulnerabilities";
        if (label.startsWith("dos")) return "Denial of Service — overwhelming server resources";
        if (label.contains("patator")) return "Brute-force login attack against authentication service";
        if ("bot".equals(label)) return "Botnet activity — compromised host contacting C2 server";
        if (label.contains("web attack")) return "Application-layer attack targeting a web server";
        if ("infiltration".equals(label)) return "Internal compromise — lateral movement or exfiltration";
        if ("heartbleed".equals(label)) return "OpenSSL Heartbleed exploit (memory leak attack)";
        return "Confirmed malicious activity (" + trueLabel + ")";
    }

    public String targetSummary() {
        if (destinationPort == null) return "Port not recorded";
        String service = switch (destinationPort) {
            case 21 -> "FTP";
            case 22 -> "SSH";
            case 23 -> "Telnet";
            case 25 -> "SMTP";
            case 53 -> "DNS";
            case 80 -> "HTTP";
            case 443 -> "HTTPS";
            case 445 -> "SMB";
            case 3306 -> "MySQL";
            case 3389 -> "RDP";
            case 8080 -> "HTTP-Alt";
            default -> null;
        };
        return service != null ? "Port " + destinationPort + " (" + service + ")" : "Port " + destinationPort;
    }

    public String flowSummary() {
        if (totalFwdPackets == null && flowBytesPerSec == null) return "Legacy record";
        String pkts = totalFwdPackets != null ? totalFwdPackets + " pkts" : "";
        String rate = "";
        if (flowBytesPerSec != null) {
            rate = flowBytesPerSec >= 1024
                ? String.format(Locale.US, "%.1f kB/s", flowBytesPerSec / 1024.0)
                : String.format(Locale.US, "%.0f B/s", flowBytesPerSec);
        }
        if (!pkts.isEmpty() && !rate.isEmpty()) return pkts + " · " + rate;
        return !pkts.isEmpty() ? pkts : rate;
    }
}
