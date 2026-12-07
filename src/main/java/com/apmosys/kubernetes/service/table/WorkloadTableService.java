package com.apmosys.kubernetes.service.table;

import com.apmosys.kubernetes.service.WorkloadStateService;
import com.apmosys.kubernetes.util.Scope;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;
import java.util.regex.Pattern;

import static com.apmosys.kubernetes.util.TableHelper.*;

/**
 * Workloads table and the pods of one workload.
 * The list of workloads and their status come from WorkloadStateService, the same source as the count cards,
 * so the table and the cards always agree. Pods are matched to a workload by their owner (podOwners).
 */
@Service
@RequiredArgsConstructor
public class WorkloadTableService {

    private final PodTableService podTableService;
    private final ContainerTableService containerTableService;
    private final WorkloadStateService workloadStateService;

    /** One row per workload (Deployment, DaemonSet, StatefulSet, standalone ReplicaSet, Job, CronJob). */
    public List<Map<String, Object>> getWorkloads(Scope scope, String st, String et,
                                                  List<String> namespaces) throws IOException {
        List<Map<String, Object>> states = workloadStateService.getWorkloads(scope, st, et, namespaces);
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, namespaces, null);
        Map<String, String> owners = workloadStateService.podOwners(scope, st, et, namespaces);
        Map<String, List<Map<String, Object>>> containersByPod = containersByPod(scope, st, et, namespaces);

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> w : states) {
            rows.add(row(w, podsOf(String.valueOf(w.get("kind")), String.valueOf(w.get("namespace")),
                    String.valueOf(w.get("name")), pods, owners), containersByPod));
        }
        rows.sort(Comparator.comparing((Map<String, Object> r) -> String.valueOf(r.get("namespace")))
                .thenComparing(r -> String.valueOf(r.get("name"))));
        return rows;
    }

    /** Pods of one workload. kind: Deployment (default), DaemonSet, StatefulSet, ReplicaSet or Job. */
    public List<Map<String, Object>> getWorkloadPods(Scope scope, String st, String et, String namespace,
                                                     String name, String kind) throws IOException {
        List<String> namespaces = List.of(namespace);
        return podsOf(normalizeKind(kind), namespace, name,
                podTableService.getPods(scope, st, et, namespaces, null),
                workloadStateService.podOwners(scope, st, et, namespaces));
    }

    /* ---------- helpers ---------- */

    /** Pods whose owner is "Kind/name". A DaemonSet pod without an owner is matched by "<name>-<5 chars>". */
    private List<Map<String, Object>> podsOf(String kind, String namespace, String name,
                                             List<Map<String, Object>> pods, Map<String, String> owners) {
        String wanted = kind + "/" + name;
        List<Map<String, Object>> result = new ArrayList<>();
        for (Map<String, Object> pod : pods) {
            if (namespace.equals(pod.get("namespace")) && wanted.equals(owners.get(id(pod, "namespace", "name")))) {
                result.add(pod);
            }
        }
        if (result.isEmpty() && "DaemonSet".equals(kind)) {
            Pattern pattern = Pattern.compile("^" + Pattern.quote(name) + "-[a-z0-9]{5}$");
            for (Map<String, Object> pod : pods) {
                if (namespace.equals(pod.get("namespace")) && !owners.containsKey(id(pod, "namespace", "name"))
                        && pattern.matcher(String.valueOf(pod.get("name"))).matches()) {
                    result.add(pod);
                }
            }
        }
        return result;
    }

    private Map<String, Object> row(Map<String, Object> w, List<Map<String, Object>> pods,
                                    Map<String, List<Map<String, Object>>> containersByPod) {
        Object desired = w.get("desired");
        Object ready = w.get("ready");
        Double restarts = sum(pods, "restarts");

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("namespace", w.get("namespace"));
        row.put("name", w.get("name"));
        row.put("type", w.get("kind"));
        row.put("desired", desired);
        row.put("ready", ready);
        row.put("readyText", desired == null || ready == null ? null : ready + "/" + desired);
        row.put("status", w.get("status"));           // Healthy | Degraded | Updating | Completed
        row.put("statusReason", w.get("statusReason"));
        row.put("updating", "Updating".equals(w.get("status")));
        row.put("pods", pods.size());
        row.put("cpuMillicores", round(sum(pods, "cpuMillicores")));
        row.put("memoryBytes", sum(pods, "memoryBytes"));
        row.put("restarts", restarts == null ? null : restarts.longValue());
        row.put("age", null);       // creation time of the workload is not collected
        row.put("version", version(String.valueOf(w.get("name")), pods, containersByPod));
        return row;
    }

    /** Containers of the pods, keyed by id(namespace, pod); init containers left out. */
    private Map<String, List<Map<String, Object>>> containersByPod(Scope scope, String st, String et,
                                                                   List<String> namespaces) throws IOException {
        Map<String, List<Map<String, Object>>> map = new HashMap<>();
        for (Map<String, Object> c : containerTableService.getContainers(scope, st, et, namespaces, null)) {
            if (!"init".equals(c.get("type"))) {
                map.computeIfAbsent(id(c, "namespace", "pod"), k -> new ArrayList<>()).add(c);
            }
        }
        return map;
    }

    /** Version of a workload = image tag of its main container (the one named like the workload, else the first). */
    private String version(String workloadName, List<Map<String, Object>> pods,
                           Map<String, List<Map<String, Object>>> containersByPod) {
        String first = null;
        for (Map<String, Object> pod : pods) {
            for (Map<String, Object> c : containersByPod.getOrDefault(id(pod, "namespace", "name"), List.of())) {
                String tag = imageTag(c.get("image"));
                if (tag == null) continue;
                if (workloadName.equals(c.get("name"))) return tag;
                if (first == null) first = tag;
            }
        }
        return first;
    }

    /** repo/app:1.2.3 -> 1.2.3, repo/app -> latest, repo/app@sha256:abc... -> sha256:<12 chars> */
    private String imageTag(Object image) {
        if (image == null) return null;
        String s = image.toString();
        int at = s.indexOf('@');
        if (at >= 0) return s.substring(at + 1, Math.min(s.length(), at + 1 + "sha256:".length() + 12));
        int colon = s.indexOf(':', s.lastIndexOf('/') + 1);
        return colon < 0 ? "latest" : s.substring(colon + 1);
    }

    /** Case-insensitive match against the known kinds; Deployment when empty or unknown. */
    private String normalizeKind(String kind) {
        if (kind == null) return "Deployment";
        for (String known : WorkloadStateService.KINDS) {
            if (known.equalsIgnoreCase(kind.trim())) return known;
        }
        return "Deployment";
    }
}
