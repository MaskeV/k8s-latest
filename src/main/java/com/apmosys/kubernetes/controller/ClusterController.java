package com.apmosys.kubernetes.controller;

import java.io.IOException;

import com.apmosys.kubernetes.service.ClusterService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.apmosys.kubernetes.service.ClusterMetricsService;
import com.apmosys.kubernetes.util.ServiceResponse;

import lombok.RequiredArgsConstructor;

/** Same paths as the old ClusterOverviewController, so the frontend URLs do not change. */
@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/cluster/overview")
@RequiredArgsConstructor
public class ClusterController {

    private final ClusterService service;

    @GetMapping("/memory")
    public ResponseEntity<ServiceResponse> memory(@RequestParam String hostName,
                                                  @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et,
                                                  @RequestParam(required = false) String resolution) throws IOException {
        return ResponseEntity.ok(service.getMemoryUsage(hostName, namespace, st, et, resolution));
    }

    @GetMapping("/cores")
    public ResponseEntity<ServiceResponse> cores(@RequestParam String hostName,
                                                 @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et,
                                                 @RequestParam(required = false) String resolution) throws IOException {
        return ResponseEntity.ok(service.getCoresUsage(hostName, namespace, st, et, resolution));
    }

    @GetMapping("/pods/namespace")
    public ResponseEntity<ServiceResponse> runningPodsPerNamespace(@RequestParam String hostName,
                                                                   @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getRunningPodsPerNamespace(hostName, namespace, st, et));
    }

    @GetMapping("/pods/status")
    public ResponseEntity<ServiceResponse> podStatus(@RequestParam String hostName,
                                                     @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getPodStatusCounts(hostName, namespace, st, et));
    }

    @GetMapping("/deployments/status")
    public ResponseEntity<ServiceResponse> deploymentStatus(@RequestParam String hostName,
                                                            @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getDeploymentStatusCounts(hostName, namespace, st, et));
    }

    @GetMapping("/daemonsets/status")
    public ResponseEntity<ServiceResponse> daemonSetStatus(@RequestParam String hostName,
                                                           @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getDaemonSetStatusCounts(hostName, namespace, st, et));
    }

    @GetMapping("/replicasets/status")
    public ResponseEntity<ServiceResponse> replicaSetStatus(@RequestParam String hostName,
                                                            @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getReplicaSetStatusCounts(hostName, namespace, st, et));
    }

    @GetMapping("/pods/top-cpu")
    public ResponseEntity<ServiceResponse> topCpu(@RequestParam String hostName,
                                                  @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getTopCpuPods(hostName, namespace, st, et));
    }

    @GetMapping("/pods/top-memory")
    public ResponseEntity<ServiceResponse> topMemory(@RequestParam String hostName,
                                                     @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getTopMemoryPods(hostName, namespace, st, et));
    }

    @GetMapping("/pods/top-cpu-limit")
    public ResponseEntity<ServiceResponse> topCpuLimit(@RequestParam String hostName,
                                                       @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getTopCpuPodsPerLimit(hostName, namespace, st, et));
    }

    @GetMapping("/pods/top-memory-limit")
    public ResponseEntity<ServiceResponse> topMemoryLimit(@RequestParam String hostName,
                                                          @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getTopMemoryPodsPerLimit(hostName, namespace, st, et));
    }

    @GetMapping("/pods/restarts")
    public ResponseEntity<ServiceResponse> podRestarts(@RequestParam String hostName,
                                                       @RequestParam(required = false) String namespace, @RequestParam String st, @RequestParam String et)
            throws IOException {
        return ResponseEntity.ok(service.getPodRestarts(hostName, namespace, st, et));
    }

    @GetMapping("/nodes/status")
    public ResponseEntity<ServiceResponse> nodeStatus(@RequestParam String hostName, @RequestParam String st,
                                                      @RequestParam String et) throws IOException {
        return ResponseEntity.ok(service.getNodeStatusCounts(hostName, st, et));
    }

    @GetMapping("/node-overview")
    public ResponseEntity<ServiceResponse> nodeOverview(@RequestParam String hostName, @RequestParam String st,
                                                        @RequestParam String et) throws IOException {
        return ResponseEntity.ok(service.getClusterNodeOverview(hostName, st, et));
    }

    @GetMapping("/namespaces/unique")
    public ResponseEntity<ServiceResponse> uniqueNamespaces(@RequestParam String hostName, @RequestParam String st,
                                                            @RequestParam String et) throws IOException {
        return ResponseEntity.ok(service.getUniqueNamespaces(hostName, st, et));
    }
}