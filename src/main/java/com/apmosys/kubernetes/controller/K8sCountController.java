package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.K8sCountService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

import static com.apmosys.kubernetes.util.RequestParams.one;

/**
 * Count / summary cards of the Kubernetes pages. All GET: hostName, st, et plus the single values of the page.
 */
@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/count")
@RequiredArgsConstructor
public class K8sCountController {

    private final K8sCountService countService;

    /** Cluster overview tiles. */
    @GetMapping("/cluster")
    public ResponseEntity<ServiceResponse> cluster(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(countService.getClusterCounts(hostName, st, et));
    }

    /** Nodes page cards, node health and node conditions. */
    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(countService.getNodesCounts(hostName, st, et));
    }

    /** Node details KPI cards (hostName = the node). */
    @GetMapping("/node")
    public ResponseEntity<ServiceResponse> node(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(countService.getNodeCounts(hostName, st, et));
    }

    /** Namespaces page stat tiles. */
    @GetMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(countService.getNamespacesCounts(hostName, st, et, null));
    }

    /** Namespace details stat cards. */
    @GetMapping("/namespace")
    public ResponseEntity<ServiceResponse> namespace(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace) throws IOException {
        return ok(countService.getNamespaceCounts(hostName, st, et, one(namespace)));
    }

    /** Workloads page cards (no namespace) or the same cards for one namespace. */
    @GetMapping("/workloads")
    public ResponseEntity<ServiceResponse> workloads(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String namespace) throws IOException {
        return ok(countService.getWorkloadsCounts(hostName, st, et, one(namespace)));
    }

    /** Workload details KPI cards. kind: Deployment, DaemonSet, StatefulSet, ReplicaSet, Job, CronJob. */
    @GetMapping("/workload")
    public ResponseEntity<ServiceResponse> workload(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String kind,
            @RequestParam String name) throws IOException {
        return ok(countService.getWorkloadCounts(hostName, st, et, one(namespace), kind, name));
    }

    /** Pod details summary. */
    @GetMapping("/pod")
    public ResponseEntity<ServiceResponse> pod(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String pod) throws IOException {
        return ok(countService.getPodCounts(hostName, st, et, one(namespace), one(pod)));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}