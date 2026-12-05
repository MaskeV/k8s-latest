package com.apmosys.kubernetes.service;

import static com.apmosys.kubernetes.util.EsQueryService.cardinality;
import static com.apmosys.kubernetes.util.EsQueryService.datasetFilter;
import static com.apmosys.kubernetes.util.EsQueryService.dateHistrogram;
import static com.apmosys.kubernetes.util.EsQueryService.hostFilter;
import static com.apmosys.kubernetes.util.EsQueryService.terms;
import static com.apmosys.kubernetes.util.EsQueryService.timerangeFilter;
import static com.apmosys.kubernetes.util.EsQueryService.termsFilter;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ServiceResponse;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetrics;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import lombok.RequiredArgsConstructor;

/**
 * Cluster overview metrics (replaces ClusterOverviewService of the old aks service).
 *
 * Every endpoint is built from the same few blocks:
 *   query(...)            host + dataset(s) + time range (+ namespace)
 *   latestPerEntity(...)  latest values of some fields for every pod / node / deployment ...
 *   sumLatestPerBucket()  per time bucket: sum of the latest value of every container / node
 */
@Service
@RequiredArgsConstructor
public class ClusterMetricsService {

    private static final int MAX_BUCKETS = 10000;
    private static final int TOP_N = 5;
    /** "Current state" endpoints (status counts) look at the last 5 minutes of the requested range. */
    private static final Duration STATUS_WINDOW = Duration.ofMinutes(5);

    private static final String DS_CONTAINER = "kubernetes.container";
    private static final String DS_POD = "kubernetes.pod";
    private static final String DS_STATE_NODE = "kubernetes.state_node";
    private static final String DS_STATE_POD = "kubernetes.state_pod";
    private static final String DS_STATE_DEPLOYMENT = "kubernetes.state_deployment";
    private static final String DS_STATE_DAEMONSET = "kubernetes.state_daemonset";
    private static final String DS_STATE_REPLICASET = "kubernetes.state_replicaset";
    private static final String DS_STATE_SERVICE = "kubernetes.state_service";
    private static final String DS_STATE_STATEFULSET = "kubernetes.state_statefulset";
    private static final String DS_STATE_PV = "kubernetes.state_persistentvolume";
    private static final String DS_STATE_PVC = "kubernetes.state_persistentvolumeclaim";
    private static final String DS_VOLUME = "kubernetes.volume";

    private static final String POD_NAME = "kubernetes.pod.name";
    private static final String POD_PHASE = "kubernetes.pod.status.phase";
    private static final String NAMESPACE = "kubernetes.namespace";
    private static final String NODE_NAME = "kubernetes.node.name";
    private static final String NODE_READY = "kubernetes.node.status.ready";

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex:metrics-*}")
    private String index;

    @Value("${elasticsearch.logindex:logs-*}")
    private String logIndex;

    // ================================================================ public API

    public ServiceResponse getMemoryUsage(String hostName, String namespace, String st, String et, String resolution)
            throws IOException {
        return ok(usageOverTime(hostName, namespace, st, et, resolution,
                "kubernetes.container.memory.usage.bytes", "memory_used_bytes",
                "kubernetes.node.memory.allocatable.bytes", "total_memory_bytes", true));
    }

    public ServiceResponse getCoresUsage(String hostName, String namespace, String st, String et, String resolution)
            throws IOException {
        return ok(usageOverTime(hostName, namespace, st, et, resolution,
                "kubernetes.container.cpu.usage.nanocores", "cores_used_nanocores",
                "kubernetes.node.cpu.allocatable.cores", "total_cores_allocatable", false));
    }

    public ServiceResponse getRunningPodsPerNamespace(String hostName, String namespace, String st, String et)
            throws IOException {
        Range r = range(st, et);
        Map<String, Map<String, FieldValue>> pods = latestPerEntity(
                query(hostName, r.statusFrom(), r.end(), namespace, DS_STATE_POD), POD_NAME, POD_PHASE, NAMESPACE);

        Map<String, Long> runningByNamespace = new HashMap<>();
        for (Map<String, FieldValue> pod : pods.values()) {
            String ns = asString(pod.get(NAMESPACE));
            if (ns != null && "running".equalsIgnoreCase(asString(pod.get(POD_PHASE)))) {
                runningByNamespace.merge(ns, 1L, Long::sum);
            }
        }
        List<Map<String, Object>> rows = runningByNamespace.entrySet().stream()
                .sorted((a, b) -> {
                    int byCount = Long.compare(b.getValue(), a.getValue());
                    return byCount != 0 ? byCount : a.getKey().compareTo(b.getKey());
                })
                .limit(TOP_N)
                .map(e -> {
                    Map<String, Object> row = new HashMap<>();
                    row.put("namespace", e.getKey());
                    row.put("running_pods_count", e.getValue());
                    return row;
                })
                .toList();
        return ok(rows);
    }

    public ServiceResponse getPodStatusCounts(String hostName, String namespace, String st, String et)
            throws IOException {
        return ok(podStatus(hostName, namespace, range(st, et)));
    }

    public ServiceResponse getDeploymentStatusCounts(String hostName, String namespace, String st, String et)
            throws IOException {
        return ok(deploymentStatus(hostName, namespace, range(st, et)));
    }

    public ServiceResponse getDaemonSetStatusCounts(String hostName, String namespace, String st, String et)
            throws IOException {
        return ok(daemonSetStatus(hostName, namespace, range(st, et)));
    }

    public ServiceResponse getReplicaSetStatusCounts(String hostName, String namespace, String st, String et)
            throws IOException {
        return ok(replicaSetStatus(hostName, namespace, range(st, et)));
    }

    public ServiceResponse getNodeStatusCounts(String hostName, String st, String et) throws IOException {
        return ok(nodeStatus(hostName, range(st, et)));
    }

    public ServiceResponse getTopCpuPods(String hostName, String namespace, String st, String et) throws IOException {
        return ok(topPods(hostName, namespace, range(st, et), "kubernetes.pod.cpu.usage.node.pct"));
    }

    public ServiceResponse getTopMemoryPods(String hostName, String namespace, String st, String et)
            throws IOException {
        return ok(topPods(hostName, namespace, range(st, et), "kubernetes.pod.memory.usage.node.pct"));
    }

    public ServiceResponse getTopCpuPodsPerLimit(String hostName, String namespace, String st, String et)
            throws IOException {
        return ok(topPods(hostName, namespace, range(st, et), "kubernetes.pod.cpu.usage.limit.pct"));
    }

    public ServiceResponse getTopMemoryPodsPerLimit(String hostName, String namespace, String st, String et)
            throws IOException {
        return ok(topPods(hostName, namespace, range(st, et), "kubernetes.pod.memory.usage.limit.pct"));
    }

    public ServiceResponse getClusterNodeOverview(String hostName, String st, String et) throws IOException {
        Range r = range(st, et);

        Map<String, Long> nodes = nodeStatus(hostName, r);
        Map<String, Long> pods = podStatus(hostName, null, r);
        Map<String, Long> deployments = deploymentStatus(hostName, null, r);
        Map<String, Long> daemonSets = daemonSetStatus(hostName, null, r);
        Map<String, Long> replicaSets = replicaSetStatus(hostName, null, r);
        Map<String, Long> counts = distinctCounts(hostName, r);
        Map<String, Long> logs = logLevelCounts(hostName, r);

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("totalNodes", total(nodes));
        summary.put("totalPods", total(pods));
        summary.put("totalDeployments", total(deployments));
        summary.put("totalDaemonSets", total(daemonSets));
        summary.put("totalReplicaSets", total(replicaSets));
        summary.put("totalServices", counts.get("services"));
        summary.put("totalStatefulSets", counts.get("statefulSets"));
        summary.put("totalVolumes", counts.get("volumes"));
        summary.put("totalPVs", counts.get("persistentVolumes"));
        summary.put("totalPVCs", counts.get("persistentVolumeClaims"));
        summary.put("infoLogs", logs.get("info"));
        summary.put("warnLogs", logs.get("warn"));
        summary.put("errorLogs", logs.get("error"));

        Map<String, Object> nodeOverview = new LinkedHashMap<>();
        nodeOverview.put("nodeName", hostName);
        nodeOverview.put("runningPods", pods.getOrDefault("Running", 0L));
        nodeOverview.put("deployments", total(deployments));
        nodeOverview.put("daemonSets", total(daemonSets));
        nodeOverview.put("replicaSets", total(replicaSets));
        nodeOverview.putAll(summary);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("nodeName", hostName);
        result.put("nodeOverviews", List.of(nodeOverview));
        result.putAll(summary);
        return ok(result);
    }

    public ServiceResponse getUniqueNamespaces(String hostName, String st, String et) throws IOException {
        Range r = range(st, et);
        SearchResponse<Void> response = search(index, hostAndTime(hostName, r.start(), r.end()), "namespaces",
                terms(NAMESPACE, MAX_BUCKETS, Map.of()));

        List<Map<String, Object>> result = new ArrayList<>();
        if (response.aggregations().containsKey("namespaces")) {
            for (StringTermsBucket bucket : response.aggregations().get("namespaces").sterms().buckets().array()) {
                Map<String, Object> row = new HashMap<>();
                row.put("key", bucket.key().stringValue());
                row.put("doc_count", bucket.docCount());
                result.add(row);
            }
        }
        return ok(result);
    }

    // ================================================================ status counts

    private Map<String, Long> podStatus(String hostName, String namespace, Range r) throws IOException {
        Map<String, Map<String, FieldValue>> pods = latestPerEntity(
                query(hostName, r.statusFrom(), r.end(), namespace, DS_STATE_POD), POD_NAME, POD_PHASE);
        Map<String, Long> counts = new LinkedHashMap<>();
        pods.values().forEach(pod -> counts.merge(normalizePhase(asString(pod.get(POD_PHASE))), 1L, Long::sum));
        return counts;
    }

    private Map<String, Long> deploymentStatus(String hostName, String namespace, Range r) throws IOException {
        return workloadStatus(hostName, namespace, r, DS_STATE_DEPLOYMENT, "kubernetes.deployment.name",
                "kubernetes.deployment.replicas.desired", "kubernetes.deployment.replicas.available");
    }

    private Map<String, Long> daemonSetStatus(String hostName, String namespace, Range r) throws IOException {
        return workloadStatus(hostName, namespace, r, DS_STATE_DAEMONSET, "kubernetes.daemonset.name",
                "kubernetes.daemonset.replicas.desired", "kubernetes.daemonset.replicas.ready");
    }

    private Map<String, Long> replicaSetStatus(String hostName, String namespace, Range r) throws IOException {
        return workloadStatus(hostName, namespace, r, DS_STATE_REPLICASET, "kubernetes.replicaset.name",
                "kubernetes.replicaset.replicas.desired", "kubernetes.replicaset.replicas.ready");
    }

    private Map<String, Long> nodeStatus(String hostName, Range r) throws IOException {
        Map<String, Map<String, FieldValue>> nodes = latestPerEntity(
                query(hostName, r.statusFrom(), r.end(), null, DS_STATE_NODE), NODE_NAME, NODE_READY);
        return readyCounts(nodes.values(), node -> "true".equalsIgnoreCase(asString(node.get(NODE_READY))));
    }

    /** Ready = desired replicas equal ready/available replicas (latest document of each workload). */
    private Map<String, Long> workloadStatus(String hostName, String namespace, Range r, String dataset,
                                             String nameField, String desiredField, String readyField) throws IOException {
        Map<String, Map<String, FieldValue>> workloads = latestPerEntity(
                query(hostName, r.statusFrom(), r.end(), namespace, dataset), nameField, desiredField, readyField);
        return readyCounts(workloads.values(),
                w -> orZero(asDouble(w.get(desiredField))) == orZero(asDouble(w.get(readyField))));
    }

    private static Map<String, Long> readyCounts(Collection<Map<String, FieldValue>> entities,
                                                 Predicate<Map<String, FieldValue>> isReady) {
        long ready = entities.stream().filter(isReady).count();
        Map<String, Long> counts = new LinkedHashMap<>();
        counts.put("Ready", ready);
        counts.put("NotReady", entities.size() - ready);
        return counts;
    }

    // ================================================================ top pods

    /** Top 5 pods by the latest value of a *.pct field, returned as percent. */
    private Map<String, Double> topPods(String hostName, String namespace, Range r, String pctField)
            throws IOException {
        Map<String, Map<String, FieldValue>> pods = latestPerEntity(
                query(hostName, r.start(), r.end(), namespace, DS_POD), POD_NAME, pctField);

        Map<String, Double> top = new LinkedHashMap<>();
        pods.entrySet().stream()
                .map(e -> Map.entry(e.getKey(), round2(orZero(asDouble(e.getValue().get(pctField))) * 100)))
                .sorted((a, b) -> Double.compare(b.getValue(), a.getValue()))
                .limit(TOP_N)
                .forEach(e -> top.put(e.getKey(), e.getValue()));
        return top;
    }

    // ================================================================ memory / cores over time

    private List<Map<String, Object>> usageOverTime(String hostName, String namespace, String st, String et,
                                                    String resolution, String usedField, String usedKey, String totalField, String totalKey,
                                                    boolean totalIsWholeNumber) throws IOException {

        Range r = range(st, et);
        String interval = CommonUtils.getInterval(Duration.between(r.start(), r.end()), resolution).getFixedInterval();

        Map<String, Double> used = sumLatestPerBucket(
                query(hostName, r.start(), r.end(), namespace, DS_CONTAINER), "container.id", usedField, r, interval);

        Query readyNodes = Query.of(q -> q.bool(b -> b
                .filter(query(hostName, r.start(), r.end(), null, DS_STATE_NODE))
                .filter(termsFilter(NODE_READY, List.of("true")))));
        Map<String, Double> total = sumLatestPerBucket(readyNodes, NODE_NAME, totalField, r, interval);

        Set<String> buckets = new TreeSet<>(used.keySet());
        buckets.addAll(total.keySet());

        List<Map<String, Object>> series = new ArrayList<>();
        for (String bucket : buckets) {
            Map<String, Object> point = new HashMap<>();
            point.put("time_bucket", bucket);
            point.put(usedKey, number(used.get(bucket), true));
            point.put(totalKey, number(total.get(bucket), totalIsWholeNumber));
            series.add(point);
        }
        List<Map<String, Object>> filled = CommonUtils.fillMissingBuckets(series, r.start(), r.end(), interval);
        filled.forEach(p -> {
            p.putIfAbsent(usedKey, number(null, true));
            p.putIfAbsent(totalKey, number(null, totalIsWholeNumber));
        });
        return filled;
    }

    /** time bucket -> sum over entities of the latest value of valueField inside that bucket. */
    private Map<String, Double> sumLatestPerBucket(Query query, String entityField, String valueField, Range r,
                                                   String interval) throws IOException {

        Aggregation byEntity = terms(entityField, MAX_BUCKETS, Map.of("by_time",
                dateHistrogram(interval, r.start(), r.end(), Map.of("latest", latest(valueField)))));
        SearchResponse<Void> response = search(index, query, "entities", byEntity);

        Map<String, Double> sums = new TreeMap<>();
        if (!response.aggregations().containsKey("entities")) {
            return sums;
        }
        for (StringTermsBucket entity : response.aggregations().get("entities").sterms().buckets().array()) {
            for (DateHistogramBucket bucket : entity.aggregations().get("by_time").dateHistogram().buckets().array()) {
                Map<String, FieldValue> latest = latestOf(bucket.aggregations().get("latest"));
                Double value = latest == null ? null : asDouble(latest.get(valueField));
                if (value != null) {
                    sums.merge(CommonUtils.bucketKey(bucket.key(), interval), value, Double::sum);
                }
            }
        }
        return sums;
    }

    // ================================================================ counts and logs

    /** Distinct services / statefulsets / volumes / PVs / PVCs seen in the range - one request. */
    private Map<String, Long> distinctCounts(String hostName, Range r) throws IOException {
        Map<String, Aggregation> aggs = new LinkedHashMap<>();
        aggs.put("services", distinctIn(DS_STATE_SERVICE, "kubernetes.service.name"));
        aggs.put("statefulSets", distinctIn(DS_STATE_STATEFULSET, "kubernetes.statefulset.name"));
        aggs.put("volumes", distinctIn(DS_VOLUME, "kubernetes.volume.name"));
        aggs.put("persistentVolumes", distinctIn(DS_STATE_PV, "kubernetes.persistentvolume.name"));
        aggs.put("persistentVolumeClaims", distinctIn(DS_STATE_PVC, "kubernetes.persistentvolumeclaim.name"));

        Query q = hostAndTime(hostName, r.start(), r.end());
        SearchResponse<Void> response = client.search(SearchRequest.of(s -> s.index(index).ignoreUnavailable(true)
                .size(0).query(q).aggregations(aggs)), Void.class);

        Map<String, Long> counts = new LinkedHashMap<>();
        for (String key : aggs.keySet()) {
            Aggregate agg = response.aggregations().get(key);
            counts.put(key, agg == null ? 0L : agg.filter().aggregations().get("distinct").cardinality().value());
        }
        return counts;
    }

    private static Aggregation distinctIn(String dataset, String field) {
        return Aggregation.of(a -> a.filter(datasetFilter(dataset))
                .aggregations(Map.of("distinct", cardinality(field))));
    }

    private Map<String, Long> logLevelCounts(String hostName, Range r) throws IOException {
        Map<String, Query> levels = new LinkedHashMap<>();
        levels.put("info", levelQuery(List.of("info", "INFO"), "stdout"));
        levels.put("warn", levelQuery(List.of("warn", "warning", "WARN", "WARNING"), null));
        levels.put("error", levelQuery(List.of("error", "err", "ERROR", "ERR"), "stderr"));

        Query q = hostAndTime(hostName, r.start(), r.end());
        SearchResponse<Void> response = client.search(SearchRequest.of(s -> s.index(logIndex).ignoreUnavailable(true)
                .size(0).query(q)
                .aggregations("levels", a -> a.filters(f -> f.filters(b -> b.keyed(levels))))), Void.class);

        Map<String, Long> counts = new LinkedHashMap<>();
        levels.keySet().forEach(k -> counts.put(k, 0L));
        if (response.aggregations().containsKey("levels")) {
            var buckets = response.aggregations().get("levels").filters().buckets().keyed();
            levels.keySet().forEach(k -> {
                if (buckets.containsKey(k)) {
                    counts.put(k, buckets.get(k).docCount());
                }
            });
        }
        return counts;
    }

    private static Query levelQuery(List<String> levelValues, String stream) {
        return Query.of(q -> q.bool(b -> {
            b.should(termsFilter("log.level", levelValues));
            if (stream != null) {
                b.should(s -> s.term(t -> t.field("stream").value(stream)));
            }
            return b.minimumShouldMatch("1");
        }));
    }

    // ================================================================ shared building blocks

    /** host + dataset(s) + time range, plus an optional namespace filter. */
    private static Query query(String hostName, Instant from, Instant to, String namespace, String... datasets) {
        Query namespaceFilter = termsFilter(NAMESPACE, namespace == null ? null : List.of(namespace));
        return Query.of(q -> q.bool(b -> {
            b.filter(hostFilter(hostName)).filter(datasetFilter(datasets)).filter(timerangeFilter(from, to));
            if (namespaceFilter != null) {
                b.filter(namespaceFilter);
            }
            return b;
        }));
    }

    private static Query hostAndTime(String hostName, Instant from, Instant to) {
        return Query.of(q -> q.bool(b -> b.filter(hostFilter(hostName)).filter(timerangeFilter(from, to))));
    }

    /** Filter(all fields exist) -> top_metrics(latest document by @timestamp). Sub-aggregation name is "m". */
    private static Aggregation latest(String... fields) {
        return Aggregation.of(a -> a
                .filter(f -> f.bool(b -> {
                    for (String field : fields) {
                        b.filter(x -> x.exists(e -> e.field(field)));
                    }
                    return b;
                }))
                .aggregations("m", m -> m.topMetrics(tm -> {
                    for (String field : fields) {
                        tm.metrics(mv -> mv.field(field));
                    }
                    return tm.size(1).sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc)));
                })));
    }

    /** entity name -> latest values of fields. Entities without a document containing all fields are skipped. */
    private Map<String, Map<String, FieldValue>> latestPerEntity(Query query, String entityField, String... fields)
            throws IOException {
        SearchResponse<Void> response = search(index, query, "entities",
                terms(entityField, MAX_BUCKETS, Map.of("latest", latest(fields))));

        Map<String, Map<String, FieldValue>> result = new LinkedHashMap<>();
        if (!response.aggregations().containsKey("entities")) {
            return result;
        }
        for (StringTermsBucket bucket : response.aggregations().get("entities").sterms().buckets().array()) {
            Map<String, FieldValue> values = latestOf(bucket.aggregations().get("latest"));
            if (values != null) {
                result.put(bucket.key().stringValue(), values);
            }
        }
        return result;
    }

    private static Map<String, FieldValue> latestOf(Aggregate filterAggregate) {
        if (filterAggregate == null || !filterAggregate.isFilter()) {
            return null;
        }
        Aggregate m = filterAggregate.filter().aggregations().get("m");
        if (m == null || !m.isTopMetrics()) {
            return null;
        }
        List<TopMetrics> top = m.topMetrics().top();
        return top.isEmpty() ? null : top.get(0).metrics();
    }

    private SearchResponse<Void> search(String indexName, Query query, String aggName, Aggregation aggregation)
            throws IOException {
        return client.search(SearchRequest.of(s -> s.index(indexName).ignoreUnavailable(true).size(0)
                .query(query).aggregations(aggName, aggregation)), Void.class);
    }

    // ================================================================ small helpers

    private record Range(Instant start, Instant end) {
        Instant statusFrom() {
            Instant windowStart = end.minus(STATUS_WINDOW);
            return windowStart.isBefore(start) ? start : windowStart;
        }
    }

    private static Range range(String st, String et) {
        return new Range(CommonUtils.parseInstant(st), CommonUtils.parseInstant(et));
    }

    private static Double asDouble(FieldValue v) {
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isDouble()) {
            return v.doubleValue();
        }
        if (v.isLong()) {
            return (double) v.longValue();
        }
        if (v.isString()) {
            try {
                return Double.parseDouble(v.stringValue());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    private static String asString(FieldValue v) {
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isString()) {
            return v.stringValue();
        }
        if (v.isBoolean()) {
            return String.valueOf(v.booleanValue());
        }
        if (v.isLong()) {
            return String.valueOf(v.longValue());
        }
        if (v.isDouble()) {
            return String.valueOf(v.doubleValue());
        }
        return null;
    }

    private static double orZero(Double value) {
        return value == null ? 0.0 : value;
    }

    private static Number number(Double value, boolean wholeNumber) {
        double v = orZero(value);
        return wholeNumber ? (Number) Math.round(v) : (Number) v;
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private static long total(Map<String, Long> counts) {
        return counts.values().stream().mapToLong(Long::longValue).sum();
    }

    private static String normalizePhase(String phase) {
        if (phase == null || phase.isBlank()) {
            return "Unknown";
        }
        return phase.substring(0, 1).toUpperCase() + phase.substring(1).toLowerCase();
    }

    private static ServiceResponse ok(Object data) {
        return new ServiceResponse(data, null, ServiceResponse.STATUS_SUCCESS);
    }
}