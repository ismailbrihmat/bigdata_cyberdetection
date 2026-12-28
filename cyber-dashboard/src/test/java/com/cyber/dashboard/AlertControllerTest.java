package com.cyber.dashboard;

import java.util.List;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.aggregation.AggregationResults;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static org.hamcrest.Matchers.containsString;

@WebMvcTest(AlertController.class)
class AlertControllerTest {
    @Autowired MockMvc mvc;
    @MockitoBean MongoTemplate mongo;
    @MockitoBean AlertRepository repository;
    static final String ID = "123456789012345678901234";

    @Test void rendersFilteredPage() throws Exception {
        var key = new Document("severity","HIGH").append("cluster",2)
            .append("true_label","DDoS").append("status","NEW");
        when(mongo.aggregate(any(Aggregation.class),eq("alerts"),eq(Document.class)))
            .thenReturn(new AggregationResults<>(List.of(new Document("_id",key).append("n",51)),new Document()));
        when(mongo.find(any(Query.class),eq(Alert.class))).thenReturn(List.of(
            new Alert(ID,"2026-12-28T02:28:24.475260+00:00",2,-1,"HIGH","DDoS","NEW")));
        mvc.perform(get("/?severity=HIGH&result=ATTACK&status=NEW&q=DDoS"))
            .andExpect(status().isOk()).andExpect(content().string(containsString("51 alerts found!")))
            .andExpect(content().string(containsString("2026-12-28  02:28:24")))
            .andExpect(content().string(containsString("page=1")));
        mvc.perform(get("/?page=1")).andExpect(status().isOk());
        verify(mongo).find(argThat((Query q) -> q.getSkip()==50 && q.getLimit()==50
            && q.getSortObject().getInteger("timestamp")==-1),eq(Alert.class));
    }

    @Test void updatesOnlyValidStatus() throws Exception {
        for (String value : List.of("RESOLVED","INVALID")) {
            mvc.perform(post("/alerts/"+ID+"/status").header("X-Requested-With","Dashboard")
                .param("status",value)).andExpect(status().is(value.equals("INVALID") ? 400 : 204));
        }
        verify(repository).changeStatus(ID,"RESOLVED");
        verifyNoMoreInteractions(repository);
    }
}
