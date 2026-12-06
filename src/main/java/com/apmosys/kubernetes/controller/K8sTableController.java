package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.ClusterResolver;
import com.apmosys.kubernetes.service.ServiceDetailService;
import com.apmosys.kubernetes.service.table.*;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

import static com.apmosys.kubernetes.util.RequestParams.one;

/**
 * Table APIs, all GET. st / et = time range.
 * Cluster pages send "cluster". Node pages send "node" (the node name). Pages below them add their own single values.
 */
@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/table")
@RequiredArgsConstructor
public class K8sTableController {

    private final ClusterResolver resolver;
    private final PvcTableService pvcTableService;
    private final ContainerTableService containerTableService;
    private final PodTableService podTableService;
    private final NodeTableService nodeTableService;
    private final NamespaceTableService namespaceTableService;
    private final ServiceTableService serviceTableService;
    private final LogTableService logTableService;
    private final WorkloadTableService workloadTableService;
    private final ServiceDetailService serviceDetailService;

    /* ---------- cluster pages ---------- */

    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(nodeTableService.getNodes(resolver.cluster(cluster), st, et));
    }

    @GetMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(namespaceTableService.getNamespaces(resolver.cluster(cluster), st, et, null));
    }

    /** Workloads page (no namespace) or namespace details > Workloads. */
    @GetMapping("/workloads")
    public ResponseEntity<ServiceResponse> workloads(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String namespace) throws IOException {
        return ok(workloadTableService.getWorkloads(resolver.cluster(cluster), st, et, one(namespace)));
    }

    /** Workload details > Pods. kind: Deployment (default), DaemonSet, ReplicaSet. */
    @GetMapping("/workloadPods")
    public ResponseEntity<ServiceResponse> workloadPods(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String name,
            @RequestParam(required = false) String kind) throws IOException {
        return ok(workloadTableService.getWorkloadPods(resolver.cluster(cluster), st, et, namespace, name, kind));
    }

    /** Namespace details > Services. */
    @GetMapping("/services")
    public ResponseEntity<ServiceResponse> services(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace) throws IOException {
        return ok(serviceTableService.getServices(resolver.cluster(cluster), st, et, one(namespace)));
    }

    @GetMapping("/serviceDetails")
    public ResponseEntity<ServiceResponse> serviceDetails(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String service)
            throws IOException {
        return ok(serviceDetailService.getServiceDetails(resolver.cluster(cluster), st, et, namespace, service));
    }

    /** Namespace details > PVCs. */
    @GetMapping("/pvcs")
    public ResponseEntity<ServiceResponse> pvcs(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace) throws IOException {
        return ok(pvcTableService.getPvcs(resolver.cluster(cluster), st, et, one(namespace)));
    }

    /** Pod details > Containers. */
    @GetMapping("/containers")
    public ResponseEntity<ServiceResponse> containers(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String pod) throws IOException {
        return ok(containerTableService.getContainers(resolver.cluster(cluster), st, et, one(namespace), one(pod)));
    }

    /** Pod details > Volume mounts. */
    @GetMapping("/podVolumes")
    public ResponseEntity<ServiceResponse> podVolumes(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String pod) throws IOException {
        return ok(podTableService.getPodVolumes(resolver.cluster(cluster), st, et, one(namespace), one(pod)));
    }

    /** Logs of a pod (namespace + pod) or of a namespace (namespace only). */
    @GetMapping("/logs")
    public ResponseEntity<ServiceResponse> logs(@RequestParam String cluster, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam(required = false) String pod,
            @RequestParam(required = false) Integer size) throws IOException {
        return ok(logTableService.getLogs(resolver.cluster(cluster), st, et, one(namespace), one(pod), size));
    }

    /* ---------- node pages ---------- */

    /** Node details > Pods. namespace is an optional filter. */
    @GetMapping("/pods")
    public ResponseEntity<ServiceResponse> pods(@RequestParam String node, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String namespace) throws IOException {
        return ok(podTableService.getPods(resolver.node(node), st, et, one(namespace), null));
    }

    /** Node details > Conditions. */
    @GetMapping("/nodeConditions")
    public ResponseEntity<ServiceResponse> nodeConditions(@RequestParam String node, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(nodeTableService.getConditions(resolver.node(node), st, et));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}
