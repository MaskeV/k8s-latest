package com.apmosys.kubernetes.service.table;

import com.apmosys.kubernetes.util.Scope;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.apmosys.kubernetes.util.CommonUtils;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.TableHelper.tableQuery;

@Service
@RequiredArgsConstructor
public class LogTableService {

    private static final int DEFAULT_SIZE = 100;
    private static final int MAX_SIZE = 1000;

    private final ElasticsearchClient client;

    @Value("${elasticsearch.logindex}")
    private String index;

    /** Newest log lines first, for the whole selected time range. */
    @SuppressWarnings("rawtypes")
    public List<Map<String, Object>> getLogs(Scope scope, String st, String et, List<String> namespaces,
                                             List<String> pods, Integer size) throws IOException {

        Query query = tableQuery(scope, CommonUtils.parseInstant(st), CommonUtils.parseInstant(et),
                "kubernetes.container_logs", namespaces, pods);
        int limit = size == null || size < 1 ? DEFAULT_SIZE : Math.min(size, MAX_SIZE);

        SearchResponse<Map> response = client.search(s -> s.index(index)
                .query(query)
                .size(limit)
                .sort(o -> o.field(f -> f.field("@timestamp").order(SortOrder.Desc))), Map.class);

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Hit<Map> hit : response.hits().hits()) {
            Map<?, ?> source = hit.source();
            if (source == null) continue;

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("timestamp", read(source, "@timestamp"));
            row.put("message", read(source, "message"));
            row.put("stream", read(source, "stream"));
            row.put("namespace", read(source, "kubernetes", "namespace"));
            row.put("pod", read(source, "kubernetes", "pod", "name"));
            row.put("container", read(source, "kubernetes", "container", "name"));
            rows.add(row);
        }
        return rows;
    }

    private Object read(Map<?, ?> source, String... path) {
        Object value = source;
        for (String key : path) {
            if (!(value instanceof Map<?, ?> map)) return null;
            value = map.get(key);
        }
        return value;
    }
}