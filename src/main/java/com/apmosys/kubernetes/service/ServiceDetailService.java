package com.apmosys.kubernetes.service;




import com.apmosys.kubernetes.util.Scope;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.apmosys.kubernetes.service.table.ServiceTableService;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.EsLatest;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static com.apmosys.kubernetes.util.EsLatest.path;
import static com.apmosys.kubernetes.util.EsLatest.str;
import static com.apmosys.kubernetes.util.TableHelper.capitalize;
import static com.apmosys.kubernetes.util.TableHelper.tableQuery;

/** Service details page: the service row plus the pods its selector matches (pod labels are in state_pod). */
@Service
@RequiredArgsConstructor
public class ServiceDetailService {

    private static final int MAX_DOCS = 1000;

    private final ElasticsearchClient client;
    private final ServiceTableService serviceTableService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public Map<String, Object> getServiceDetails(Scope scope, String st, String et, String namespace,
                                                 String service) throws IOException {
        List<String> namespaces = List.of(namespace);
        Map<String, Object> row = serviceTableService.getServices(scope, st, et, namespaces).stream()
                .filter(r -> service.equals(r.get("name"))).findFirst().orElse(null);

        Instant end = CommonUtils.parseInstant(et);
        Instant start = CommonUtils.parseInstant(st);
        Instant latest = end.minus(Duration.ofMinutes(5));
        Instant from = start.isAfter(latest) ? start : latest;

        // selector of the service (kubernetes.selectors.<label> = value)
        Map<String, Map<String, Object>> serviceDocs = EsLatest.latestDocsByKey(client, index,
                tableQuery(scope, from, end, "kubernetes.state_service", namespaces, null),
                "kubernetes.service.name", MAX_DOCS);
        Map<String, String> selectors = new LinkedHashMap<>();
        if (path(serviceDocs.get(service), "kubernetes.selectors") instanceof Map<?, ?> found) {
            found.forEach((k, v) -> selectors.put(String.valueOf(k), String.valueOf(v)));
        }

        // pods whose labels contain every selector entry
        List<Map<String, Object>> pods = null;
        if (!selectors.isEmpty()) {
            pods = new ArrayList<>();
            Map<String, Map<String, Object>> podDocs = EsLatest.latestDocsByKey(client, index,
                    tableQuery(scope, from, end, "kubernetes.state_pod", namespaces, null),
                    "kubernetes.pod.name", MAX_DOCS);
            for (Map<String, Object> doc : podDocs.values()) {
                if (path(doc, "kubernetes.labels") instanceof Map<?, ?> labels && matches(selectors, labels)) {
                    pods.add(podRow(doc));
                }
            }
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("service", row);
        result.put("selectors", selectors.isEmpty() ? null : selectors);
        result.put("pods", pods);
        result.put("podCount", pods == null ? null : pods.size());
        result.put("endpoints", pods == null ? null : pods.stream().map(p -> p.get("ip")).filter(Objects::nonNull).toList());
        result.put("ports", null);          // not collected
        result.put("traffic", null);        // not collected
        result.put("connections", null);    // not collected
        result.put("requestRate", null);    // not collected
        result.put("events", null);         // not collected
        return result;
    }

    private boolean matches(Map<String, String> selectors, Map<?, ?> labels) {
        for (Map.Entry<String, String> s : selectors.entrySet()) {
            if (!labels.containsKey(s.getKey()) || !s.getValue().equals(String.valueOf(labels.get(s.getKey())))) {
                return false;
            }
        }
        return true;
    }

    private Map<String, Object> podRow(Map<String, Object> doc) {
        Map<String, Object> pod = new LinkedHashMap<>();
        pod.put("name", str(path(doc, "kubernetes.pod.name")));
        pod.put("ip", str(path(doc, "kubernetes.pod.ip")));
        pod.put("node", str(path(doc, "kubernetes.node.name")));
        pod.put("status", capitalize(str(path(doc, "kubernetes.pod.status.phase"))));
        pod.put("ready", str(path(doc, "kubernetes.pod.status.ready")));
        return pod;
    }
}
