package com.cyber.dashboard;

import de.bwaldvogel.mongo.MongoServer;
import de.bwaldvogel.mongo.backend.memory.MemoryBackend;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class AlertIntegrationTest {
    static final MongoServer server = new MongoServer(new MemoryBackend());

    @DynamicPropertySource
    static void config(DynamicPropertyRegistry registry) {
        String uri = server.bindAndGetConnectionString();
        registry.add("spring.data.mongodb.uri", () -> uri);
        registry.add("spring.data.mongodb.database", () -> "dashboard_test");
    }

    @AfterAll static void close() { server.shutdownNow(); }

    @Test void filterAndUpdate(@Autowired MockMvc mvc, @Autowired MongoTemplate mongo) throws Exception {
        assertEquals("dashboard_test", mongo.getDb().getName());
        var collection = mongo.getCollection("alerts");
        ObjectId id = new ObjectId();
        Document alert = new Document("_id", id).append("cluster", 1).append("isolation_forest", -1)
            .append("severity","MEDIUM").append("true_label","BENIGN").append("status","NEW")
            .append("timestamp","2026-12-28T02:28:24.475260+00:00");
        collection.insertOne(alert);
        mvc.perform(get("/?q=ben&severity=MEDIUM&status=&result=BENIGN"))
            .andExpect(status().isOk()).andExpect(model().attribute("benign", 1L))
            .andExpect(model().attribute("fresh", 1L));
        mvc.perform(post("/alerts/"+id+"/status").header("X-Requested-With","Dashboard")
            .param("status","IN_PROGRESS")).andExpect(status().isNoContent());
        assertEquals(alert.append("status","IN_PROGRESS"), collection.find().first());
        mvc.perform(get("/?result=ATTACK")).andExpect(model().attribute("total", 0L));
    }

    @Test void prioritizesRealAttacksAndCountsFiveClusters(@Autowired MockMvc mvc, @Autowired MongoTemplate mongo) throws Exception {
        var collection = mongo.getCollection("alerts");
        collection.deleteMany(new Document());
        collection.insertOne(new Document("_id", new ObjectId()).append("cluster", 3).append("isolation_forest", -1)
            .append("severity","MEDIUM").append("true_label","BENIGN").append("status","NEW")
            .append("timestamp","2026-12-28T03:00:00+00:00"));
        collection.insertOne(new Document("_id", new ObjectId()).append("cluster", 2).append("isolation_forest", -1)
            .append("severity","HIGH").append("true_label","DDoS").append("status","NEW")
            .append("timestamp","2026-12-28T02:00:00+00:00")
            .append("destination_port", 80).append("total_fwd_packets", 120).append("flow_bytes_per_sec", 45000.0));

        mvc.perform(get("/"))
            .andExpect(status().isOk())
            .andExpect(model().attribute("total", 2L))
            .andExpect(model().attribute("benign", 1L))
            .andExpect(model().attribute("clusters", new long[]{0L, 0L, 1L, 1L, 0L}))
            .andExpect(content().string(org.hamcrest.Matchers.containsString("Priority threats")))
            .andExpect(content().string(org.hamcrest.Matchers.containsString("Distributed Denial of Service")))
            .andExpect(content().string(org.hamcrest.Matchers.containsString("Port 80 (HTTP)")))
            .andExpect(content().string(org.hamcrest.Matchers.containsString("120 pkts")))
            .andExpect(content().string(org.hamcrest.Matchers.containsString("Critical anomaly: massive traffic + unusual behavior")))
            .andExpect(content().string(org.hamcrest.Matchers.containsString("False positive (BENIGN)")));
    }
}
