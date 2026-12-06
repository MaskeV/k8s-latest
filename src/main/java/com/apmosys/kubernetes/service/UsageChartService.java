package com.apmosys.kubernetes.service;

import com.apmosys.kubernetes.util.Scope;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchResponse;

import com.apmosys.kubernetes.service.table.ContainerTableService;
import com.apmosys.kubernetes.service.table.NodeTableService;
import com.apmosys.kubernetes.service.table.PodTableService;
import com.apmosys.kubernetes.service.table.WorkloadTableService;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.EsLatest;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static com.apmosys.kubernetes.util.EsQueryService.cardinality;
import static com.apmosys.kubernetes.util.EsQueryService.dateHistrogram;
import static com.apmosys.kubernetes.util.TableHelper.*;

/**
 * Chart data, one method per page. Every method returns { series: [ {time_bucket, ...} ], ...extras }.
 * Values are raw (nanocores, bytes, bytes per second); the frontend formats them.
 * CPU / memory % is of allocatable on the cluster, nodes, node and namespace pages and of the containers'
 * requests on the pod and workload pages.
 */
@Service
@RequiredArgsConstructor
public class UsageChartService {

    private static final int TOP = 5;
    private static final String NODE = "kubernetes.node.name";
    private static final String POD = "kubernetes.pod.name";
    private static final String RESTARTS = "kubernetes.container.status.restarts";

    private final ElasticsearchClient client;
    private final NodeTableService nodeTableService;
    private final PodTableService podTableService;
    private final ContainerTableService containerTableService;
    private final WorkloadTableService workloadTableService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    private record Window(Instant start, Instant end, String interval, double seconds, String aggregation) {
    }

    private record Allocation(Double cpuCores, Double memoryBytes, Double pods) {
    }

    private record Requests(Double cpuCores, Double cpuLimitCores, Double memoryBytes, Double memoryLimitBytes) {
    }

    /* ================= cluster overview ================= */

    /** CPU %, memory %, pod restarts per bucket, plus the top pods by CPU and memory. */
    public Map<String, Object> getClusterUsage(Scope scope, String st, String et, String resolution, String aggregation)
            throws IOException {
        Window w = window(st, et, resolution, aggregation);
        Allocation allocation = allocation(scope, st, et);

        Map<String, Map<String, Object>> points = new TreeMap<>();
        addNodeUsage(points, scope, w);
        Query containers = tableQuery(scope, w.start(), w.end(), "kubernetes.state_container", null, null);
        add(points, "pod_restarts", deltas(sums(containers, "container.id", RESTARTS, w)));
        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_allocatable", allocation.cpuCores() == null ? null : allocation.cpuCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_allocatable", allocation.memoryBytes());

        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, null, null);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", finish(points, w, List.of("cpu_usage_nanocores", "cpu_pct_of_allocatable",
                "memory_working_set_bytes", "memory_pct_of_allocatable", "pod_restarts")));
        result.put("topCpuPods", top(pods, "cpuMillicores", "cpuCores", 1000));
        result.put("topMemoryPods", top(pods, "memoryBytes", "memoryBytes", 1));
        return result;
    }

    /* ================= nodes page (resource analysis) ================= */

    /** Usage, requests and limits as % of allocatable, plus pods against pod capacity. */
    public Map<String, Object> getNodesUsage(Scope scope, String st, String et, String resolution, String aggregation)
            throws IOException {
        Window w = window(st, et, resolution, aggregation);
        Allocation allocation = allocation(scope, st, et);

        Map<String, Map<String, Object>> points = new TreeMap<>();
        addNodeUsage(points, scope, w);
        Query containers = tableQuery(scope, w.start(), w.end(), "kubernetes.state_container", null, null);
        add(points, "cpu_requests_cores", sums(containers, "container.id", "kubernetes.container.cpu.request.cores", w));
        add(points, "cpu_limits_cores", sums(containers, "container.id", "kubernetes.container.cpu.limit.cores", w));
        add(points, "memory_requests_bytes", sums(containers, "container.id", "kubernetes.container.memory.request.bytes", w));
        add(points, "memory_limits_bytes", sums(containers, "container.id", "kubernetes.container.memory.limit.bytes", w));
        add(points, "pods", distinctPerBucket(tableQuery(scope, w.start(), w.end(), "kubernetes.pod", null, null), POD, w));

        Double cpuNano = allocation.cpuCores() == null ? null : allocation.cpuCores() * 1e9;
        percentOf(points, "cpu_usage_nanocores", "cpu_usage_pct", cpuNano);
        percentOf(points, "cpu_requests_cores", "cpu_requests_pct", allocation.cpuCores());
        percentOf(points, "cpu_limits_cores", "cpu_limits_pct", allocation.cpuCores());
        percentOf(points, "memory_working_set_bytes", "memory_usage_pct", allocation.memoryBytes());
        percentOf(points, "memory_requests_bytes", "memory_requests_pct", allocation.memoryBytes());
        percentOf(points, "memory_limits_bytes", "memory_limits_pct", allocation.memoryBytes());

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", finish(points, w, List.of("cpu_usage_pct", "cpu_requests_pct", "cpu_limits_pct",
                "memory_usage_pct", "memory_requests_pct", "memory_limits_pct", "pods")));
        result.put("podCapacity", allocation.pods());
        return result;
    }

    /* ================= node details ================= */

    public Map<String, Object> getNodeUsage(Scope scope, String st, String et, String resolution, String aggregation)
            throws IOException {
        Window w = window(st, et, resolution, aggregation);
        Allocation allocation = allocation(scope, st, et);

        Map<String, Map<String, Object>> points = new TreeMap<>();
        addNodeUsage(points, scope, w);
        Query nodeQuery = tableQuery(scope, w.start(), w.end(), "kubernetes.node", null, null);
        add(points, "filesystem_used_bytes", sums(nodeQuery, NODE, "kubernetes.node.fs.used.bytes", w));
        add(points, "filesystem_capacity_bytes", sums(nodeQuery, NODE, "kubernetes.node.fs.capacity.bytes", w));
        add(points, "network_rx_bytes_per_sec", rates(sums(nodeQuery, NODE, "kubernetes.node.network.rx.bytes", w), w.seconds()));
        add(points, "network_tx_bytes_per_sec", rates(sums(nodeQuery, NODE, "kubernetes.node.network.tx.bytes", w), w.seconds()));
        add(points, "pods", distinctPerBucket(tableQuery(scope, w.start(), w.end(), "kubernetes.pod", null, null), POD, w));

        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_allocatable", allocation.cpuCores() == null ? null : allocation.cpuCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_allocatable", allocation.memoryBytes());
        for (Map<String, Object> p : points.values()) {
            p.put("filesystem_used_pct", percent(number(p.get("filesystem_used_bytes")), number(p.get("filesystem_capacity_bytes"))));
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", finish(points, w, List.of("cpu_usage_nanocores", "cpu_pct_of_allocatable",
                "memory_working_set_bytes", "memory_pct_of_allocatable", "filesystem_used_bytes",
                "filesystem_capacity_bytes", "filesystem_used_pct", "network_rx_bytes_per_sec",
                "network_tx_bytes_per_sec", "pods")));
        result.put("podCapacity", allocation.pods());
        return result;
    }

    /* ================= namespace details ================= */

    public Map<String, Object> getNamespaceUsage(Scope scope, String st, String et, String resolution, String aggregation,
                                                 String namespace) throws IOException {
        Window w = window(st, et, resolution, aggregation);
        Allocation allocation = allocation(scope, st, et);

        Query q = tableQuery(scope, w.start(), w.end(), "kubernetes.pod", List.of(namespace), null);
        Map<String, Map<String, Object>> points = new TreeMap<>();
        add(points, "cpu_usage_nanocores", gauges(q, POD, "kubernetes.pod.cpu.usage.nanocores", w));
        add(points, "memory_working_set_bytes", gauges(q, POD, "kubernetes.pod.memory.working_set.bytes", w));
        add(points, "network_rx_bytes_per_sec", rates(sums(q, POD, "kubernetes.pod.network.rx.bytes", w), w.seconds()));
        add(points, "network_tx_bytes_per_sec", rates(sums(q, POD, "kubernetes.pod.network.tx.bytes", w), w.seconds()));
        add(points, "pods", distinctPerBucket(q, POD, w));
        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_allocatable", allocation.cpuCores() == null ? null : allocation.cpuCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_allocatable", allocation.memoryBytes());

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", finish(points, w, List.of("cpu_usage_nanocores", "cpu_pct_of_allocatable",
                "memory_working_set_bytes", "memory_pct_of_allocatable", "network_rx_bytes_per_sec",
                "network_tx_bytes_per_sec", "pods")));
        return result;
    }

    /* ================= workload details ================= */

    public Map<String, Object> getWorkloadUsage(Scope scope, String st, String et, String resolution, String aggregation,
                                                String namespace, String name, String type) throws IOException {
        List<String> podNames = workloadTableService.getWorkloadPods(scope, st, et, namespace, name, type).stream()
                .map(p -> String.valueOf(p.get("name"))).toList();
        return podCharts(scope, st, et, resolution, aggregation, namespace, podNames);
    }

    /* ================= pod details ================= */

    public Map<String, Object> getPodUsage(Scope scope, String st, String et, String resolution, String aggregation,
                                           String namespace, String pod) throws IOException {
        return podCharts(scope, st, et, resolution, aggregation, namespace, List.of(pod));
    }

    /** Usage summed over the given pods, as % of the requests of their containers. */
    private Map<String, Object> podCharts(Scope scope, String st, String et, String resolution, String aggregation, String namespace,
                                          List<String> pods) throws IOException {
        Map<String, Object> result = new LinkedHashMap<>();
        if (pods.isEmpty()) {       // an empty pod list would select the whole namespace
            result.put("series", List.of());
            return result;
        }
        Window w = window(st, et, resolution, aggregation);
        Requests requests = requests(containerTableService.getContainers(scope, st, et, List.of(namespace), pods));

        Query q = tableQuery(scope, w.start(), w.end(), "kubernetes.pod", List.of(namespace), pods);
        Map<String, Map<String, Object>> points = new TreeMap<>();
        add(points, "cpu_usage_nanocores", gauges(q, POD, "kubernetes.pod.cpu.usage.nanocores", w));
        add(points, "memory_working_set_bytes", gauges(q, POD, "kubernetes.pod.memory.working_set.bytes", w));
        add(points, "network_rx_bytes_per_sec", rates(sums(q, POD, "kubernetes.pod.network.rx.bytes", w), w.seconds()));
        add(points, "network_tx_bytes_per_sec", rates(sums(q, POD, "kubernetes.pod.network.tx.bytes", w), w.seconds()));
        add(points, "pods", distinctPerBucket(q, POD, w));
        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_request", requests.cpuCores() == null ? null : requests.cpuCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_request", requests.memoryBytes());

        result.put("series", finish(points, w, List.of("cpu_usage_nanocores", "cpu_pct_of_request",
                "memory_working_set_bytes", "memory_pct_of_request", "network_rx_bytes_per_sec",
                "network_tx_bytes_per_sec", "pods")));
        result.put("cpuRequestCores", requests.cpuCores());
        result.put("cpuLimitCores", requests.cpuLimitCores());
        result.put("memoryRequestBytes", requests.memoryBytes());
        result.put("memoryLimitBytes", requests.memoryLimitBytes());
        // reference lines of the charts: request = 100 %, limit = limit / request
        result.put("cpuLimitLinePct", percent(requests.cpuLimitCores(), requests.cpuCores()));
        result.put("memoryLimitLinePct", percent(requests.memoryLimitBytes(), requests.memoryBytes()));
        return result;
    }

    /* ================= helpers ================= */

    private Window window(String st, String et, String resolution, String aggregation) {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        String interval = CommonUtils.getInterval(Duration.between(start, end), resolution).getFixedInterval();
        return new Window(start, end, interval, EsLatest.intervalSeconds(interval), normalize(aggregation));
    }

    /** none (default) = latest value in the bucket, avg = average, max = maximum. */
    private static String normalize(String aggregation) {
        if (aggregation == null) return "none";
        String a = aggregation.trim().toLowerCase();
        if (a.startsWith("avg") || a.startsWith("average")) return "avg";
        if (a.startsWith("max")) return "max";
        return "none";
    }

    private Allocation allocation(Scope scope, String st, String et) throws IOException {
        List<Map<String, Object>> states = nodeTableService.nodeStates(scope, st, et);
        return new Allocation(sum(states, "cpuAllocatable"), sum(states, "memoryAllocatable"), sum(states, "podsAllocatable"));
    }

    /** Requests of the containers (init containers left out); a limit only counts when every container has one. */
    private Requests requests(List<Map<String, Object>> containers) {
        List<Map<String, Object>> own = containers.stream().filter(c -> !"init".equals(c.get("type"))).toList();
        return new Requests(sum(own, "cpuRequestCores"), sumIfAll(own, "cpuLimitCores"),
                sum(own, "memoryRequestBytes"), sumIfAll(own, "memoryLimitBytes"));
    }

    private Double sumIfAll(List<Map<String, Object>> rows, String name) {
        if (rows.isEmpty()) return null;
        for (Map<String, Object> row : rows) {
            if (number(row.get(name)) == null) return null;
        }
        return sum(rows, name);
    }

    private Map<String, Double> sums(Query query, String entity, String field, Window w) throws IOException {
        return EsLatest.sumLatestPerBucket(client, index, query, entity, field, w.start(), w.end(), w.interval());
    }

    /** Gauges (CPU, memory) honour the aggregation of the page; counters always use the latest value. */
    private Map<String, Double> gauges(Query query, String entity, String field, Window w) throws IOException {
        return EsLatest.sumPerBucket(client, index, query, entity, field, w.start(), w.end(), w.interval(), w.aggregation());
    }

    private void addNodeUsage(Map<String, Map<String, Object>> points, Scope scope, Window w) throws IOException {
        Query q = tableQuery(scope, w.start(), w.end(), "kubernetes.node", null, null);
        add(points, "cpu_usage_nanocores", gauges(q, NODE, "kubernetes.node.cpu.usage.nanocores", w));
        add(points, "memory_working_set_bytes", gauges(q, NODE, "kubernetes.node.memory.workingset.bytes", w));
    }

    /** Adds one named value to the point of every bucket in "values". */
    private void add(Map<String, Map<String, Object>> points, String name, Map<String, ? extends Number> values) {
        values.forEach((bucket, value) -> {
            Map<String, Object> point = points.computeIfAbsent(bucket, b -> {
                Map<String, Object> p = new HashMap<>();
                p.put("time_bucket", b);
                return p;
            });
            point.put(name, value);
        });
    }

    /** point[target] = point[source] / total * 100, for every point that has the source value. */
    private void percentOf(Map<String, Map<String, Object>> points, String source, String target, Double total) {
        for (Map<String, Object> p : points.values()) {
            p.put(target, percent(number(p.get(source)), total));
        }
    }

    /** Cumulative counter -> bytes per second (null for the first bucket or after a counter reset). */
    private Map<String, Double> rates(Map<String, Double> cumulative, double seconds) {
        Map<String, Double> result = new TreeMap<>();
        Double previous = null;
        for (Map.Entry<String, Double> e : new TreeMap<>(cumulative).entrySet()) {
            Double current = e.getValue();
            if (previous != null && current != null && current >= previous && seconds > 0) {
                result.put(e.getKey(), round((current - previous) / seconds));
            }
            previous = current;
        }
        return result;
    }

    /** Cumulative counter -> increase per bucket (never negative). */
    private Map<String, Double> deltas(Map<String, Double> cumulative) {
        Map<String, Double> result = new TreeMap<>();
        Double previous = null;
        for (Map.Entry<String, Double> e : new TreeMap<>(cumulative).entrySet()) {
            Double current = e.getValue();
            if (previous != null && current != null) {
                result.put(e.getKey(), Math.max(0.0, current - previous));
            }
            previous = current;
        }
        return result;
    }

    private Map<String, Long> distinctPerBucket(Query query, String field, Window w) throws IOException {
        SearchResponse<Void> response = client.search(s -> s.index(index).ignoreUnavailable(true).size(0)
                .query(query)
                .aggregations("by_time", dateHistrogram(w.interval(), w.start(), w.end(), Map.of("d", cardinality(field)))),
                Void.class);
        Map<String, Long> result = new TreeMap<>();
        if (response.aggregations().containsKey("by_time")) {
            for (DateHistogramBucket b : response.aggregations().get("by_time").dateHistogram().buckets().array()) {
                result.put(CommonUtils.bucketKey(b.key(), w.interval()), b.aggregations().get("d").cardinality().value());
            }
        }
        return result;
    }

    /** Top pods by one column; "outputName" is the key used in the response. */
    private List<Map<String, Object>> top(List<Map<String, Object>> pods, String column, String outputName, double divisor) {
        return pods.stream()
                .filter(p -> number(p.get(column)) != null)
                .sorted((a, b) -> Double.compare(number(b.get(column)), number(a.get(column))))
                .limit(TOP)
                .map(p -> {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("namespace", p.get("namespace"));
                    row.put("pod", p.get("name"));
                    row.put(outputName, round(number(p.get(column)) / divisor));
                    return row;
                }).toList();
    }

    private List<Map<String, Object>> finish(Map<String, Map<String, Object>> points, Window w, List<String> names) {
        List<Map<String, Object>> series = CommonUtils.fillMissingBuckets(new ArrayList<>(points.values()),
                w.start(), w.end(), w.interval());
        series.forEach(p -> names.forEach(n -> p.putIfAbsent(n, null)));
        return series;
    }
}
