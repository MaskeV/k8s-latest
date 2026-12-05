package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.UsageChartService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

/**
 * Chart APIs. All GET, hostName / st / et as everywhere.
 * resolution (optional): chart step. aggregation (optional): none (default) | avg | max, applied to CPU and memory.
 */
@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/chart")
@RequiredArgsConstructor
public class K8sChartController {

    private final UsageChartService charts;

    @GetMapping("/cluster")
    public ResponseEntity<ServiceResponse> cluster(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String resolution,
            @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getClusterUsage(hostName, st, et, resolution, aggregation));
    }

    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String resolution,
            @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getNodesUsage(hostName, st, et, resolution, aggregation));
    }

    @GetMapping("/node")
    public ResponseEntity<ServiceResponse> node(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String resolution,
            @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getNodeUsage(hostName, st, et, resolution, aggregation));
    }

    @GetMapping("/namespace")
    public ResponseEntity<ServiceResponse> namespace(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace,
            @RequestParam(required = false) String resolution,
            @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getNamespaceUsage(hostName, st, et, resolution, aggregation, namespace));
    }

    /** kind: Deployment (default), DaemonSet, ReplicaSet. */
    @GetMapping("/workload")
    public ResponseEntity<ServiceResponse> workload(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String name,
            @RequestParam(required = false) String kind, @RequestParam(required = false) String resolution,
            @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getWorkloadUsage(hostName, st, et, resolution, aggregation, namespace, name, kind));
    }

    @GetMapping("/pod")
    public ResponseEntity<ServiceResponse> pod(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String pod,
            @RequestParam(required = false) String resolution,
            @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getPodUsage(hostName, st, et, resolution, aggregation, namespace, pod));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}