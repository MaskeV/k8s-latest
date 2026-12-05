package com.apmosys.kubernetes.controller;

import java.io.IOException;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.apmosys.kubernetes.service.NamespaceMetricsService;
import com.apmosys.kubernetes.util.ServiceResponse;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/namespace-metrics")
@RequiredArgsConstructor
public class NamespaceMetricsController {

    private final NamespaceMetricsService service;

    /** Namespaces list page: one row per namespace. */
    @GetMapping("/list")
    public ResponseEntity<ServiceResponse> list(@RequestParam String hostName, @RequestParam String st,
                                                @RequestParam String et) throws IOException {
        return ResponseEntity.ok(service.getNamespaceList(hostName, st, et));
    }

    /** Namespace details page: header, cards, breakdowns and the workloads / services / PVC tables. */
    @GetMapping("/overview")
    public ResponseEntity<ServiceResponse> overview(@RequestParam String hostName, @RequestParam String namespace,
                                                    @RequestParam String st, @RequestParam String et) throws IOException {
        return ResponseEntity.ok(service.getNamespaceOverview(hostName, namespace, st, et));
    }

    /** Namespace details charts: CPU %, memory %, pods and network per time bucket. */
    @GetMapping("/usage")
    public ResponseEntity<ServiceResponse> usage(@RequestParam String hostName, @RequestParam String namespace,
                                                 @RequestParam String st, @RequestParam String et, @RequestParam(required = false) String resolution)
            throws IOException {
        return ResponseEntity.ok(service.getNamespaceUsage(hostName, namespace, st, et, resolution));
    }
}