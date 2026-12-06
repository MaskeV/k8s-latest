package com.apmosys.kubernetes.service.table;


import com.apmosys.kubernetes.util.Scope;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;
import java.util.regex.Pattern;

import static com.apmosys.kubernetes.util.TableHelper.*;

/** Workloads list (Deployment, DaemonSet, standalone ReplicaSet) and the pods of one workload. */
@Service
@RequiredArgsConstructor
public class WorkloadTableService {

    private final ElasticsearchClient client;
    private final PodTableService podTableService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public List<Map<String, Object>> getWorkloads(Scope scope, String st, String et,
                                                  List<String> namespaces) throws IOException {
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, namespaces, null);
        List<Map<String, Object>> replicaSets = replicaSets(scope, st, et, namespaces);
        List<Map<String, Object>> rows = new ArrayList<>();

        for (Map<String, Object> d : latestRows(client, index, scope, st, et,
                "kubernetes.state_deployment", namespaces, null,
                keys("namespace", "kubernetes.namespace", "name", "kubernetes.deployment.name"),
                Map.of("desired", "kubernetes.deployment.replicas.desired",
                        "ready", "kubernetes.deployment.replicas.available",
                        "updated", "kubernetes.deployment.replicas.updated"))) {
            rows.add(workload("Deployment", d, podsOf("Deployment", d, pods, replicaSets)));
        }

        for (Map<String, Object> d : latestRows(client, index, scope, st, et,
                "kubernetes.state_daemonset", namespaces, null,
                keys("namespace", "kubernetes.namespace", "name", "kubernetes.daemonset.name"),
                Map.of("desired", "kubernetes.daemonset.replicas.desired",
                        "ready", "kubernetes.daemonset.replicas.ready"))) {
            rows.add(workload("DaemonSet", d, podsOf("DaemonSet", d, pods, replicaSets)));
        }

        for (Map<String, Object> r : replicaSets) {          // only ReplicaSets that no Deployment owns
            if (r.get("deployment") == null) {
                rows.add(workload("ReplicaSet", r, podsOf("ReplicaSet", r, pods, replicaSets)));
            }
        }

        rows.sort(Comparator.comparing((Map<String, Object> r) -> String.valueOf(r.get("namespace")))
                .thenComparing(r -> String.valueOf(r.get("name"))));
        return rows;
    }

    /** Pods of one workload. type: Deployment (default), DaemonSet or ReplicaSet. */
    public List<Map<String, Object>> getWorkloadPods(Scope scope, String st, String et, String namespace,
                                                     String name, String type) throws IOException {
        List<String> namespaces = List.of(namespace);
        String workloadType = normalizeType(type);
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, namespaces, null);
        List<Map<String, Object>> replicaSets = "DaemonSet".equals(workloadType)
                ? List.of() : replicaSets(scope, st, et, namespaces);
        Map<String, Object> workload = new HashMap<>();
        workload.put("namespace", namespace);
        workload.put("name", name);
        return podsOf(workloadType, workload, pods, replicaSets);
    }

    /* ---------- helpers ---------- */

    private List<Map<String, Object>> replicaSets(Scope scope, String st, String et,
                                                  List<String> namespaces) throws IOException {
        return latestRows(client, index, scope, st, et,
                "kubernetes.state_replicaset", namespaces, null,
                keys("namespace", "kubernetes.namespace", "name", "kubernetes.replicaset.name"),
                Map.of("deployment", "kubernetes.deployment.name",
                        "desired", "kubernetes.replicaset.replicas.desired",
                        "ready", "kubernetes.replicaset.replicas.ready"));
    }

    private List<Map<String, Object>> podsOf(String type, Map<String, Object> workload,
                                             List<Map<String, Object>> pods,
                                             List<Map<String, Object>> replicaSets) {
        Object namespace = workload.get("namespace");
        String name = String.valueOf(workload.get("name"));

        if ("Deployment".equals(type)) {
            Set<Object> owned = new HashSet<>();
            for (Map<String, Object> rs : replicaSets) {
                if (namespace.equals(rs.get("namespace")) && name.equals(rs.get("deployment"))) owned.add(rs.get("name"));
            }
            return pods.stream()
                    .filter(p -> namespace.equals(p.get("namespace")) && owned.contains(p.get("replicaSet")))
                    .toList();
        }
        if ("ReplicaSet".equals(type)) {
            return pods.stream()
                    .filter(p -> namespace.equals(p.get("namespace")) && name.equals(p.get("replicaSet")))
                    .toList();
        }
        // DaemonSet: pods carry no owner field, so match "<daemonset>-<5 chars>" among pods without a ReplicaSet
        Pattern pattern = Pattern.compile("^" + Pattern.quote(name) + "-[a-z0-9]{5}$");
        return pods.stream()
                .filter(p -> namespace.equals(p.get("namespace")) && p.get("replicaSet") == null
                        && pattern.matcher(String.valueOf(p.get("name"))).matches())
                .toList();
    }

    private Map<String, Object> workload(String type, Map<String, Object> w, List<Map<String, Object>> pods) {
        Double desired = number(w.get("desired"));
        Double ready = number(w.get("ready"));
        Double updated = number(w.get("updated"));
        Double restarts = sum(pods, "restarts");

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("namespace", w.get("namespace"));
        row.put("name", w.get("name"));
        row.put("type", type);
        row.put("desired", desired);
        row.put("ready", ready);
        row.put("readyText", desired == null || ready == null ? null : ready.longValue() + "/" + desired.longValue());
        row.put("status", status(desired, ready));
        row.put("updating", desired == null || updated == null ? null : updated < desired);
        row.put("pods", pods.size());
        row.put("cpuMillicores", round(sum(pods, "cpuMillicores")));
        row.put("memoryBytes", sum(pods, "memoryBytes"));
        row.put("restarts", restarts == null ? null : restarts.longValue());
        row.put("age", null);       // creation time of the workload is not collected
        row.put("version", null);   // image tag: use the containers table of a pod
        return row;
    }

    private String status(Double desired, Double ready) {
        if (desired == null || ready == null) return null;
        if (desired == 0) return "Scaled to 0";
        return ready.equals(desired) ? "Running" : "Degraded";
    }

    private String normalizeType(String type) {
        if (type == null) return "Deployment";
        return switch (type.toLowerCase()) {
            case "daemonset" -> "DaemonSet";
            case "replicaset" -> "ReplicaSet";
            default -> "Deployment";
        };
    }
}