package com.apmosys.kubernetes.controller;


import java.io.IOException;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.apmosys.kubernetes.service.PodDetailsService;
import com.apmosys.kubernetes.util.ServiceResponse;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/pod-details")
@RequiredArgsConstructor
public class PodDetailsController {

    private final PodDetailsService service;

    /** Header, cards, containers, memory, filesystem, volumes. Missing fields are null. */
    @GetMapping("/overview")
    public ResponseEntity<ServiceResponse> overview(@RequestParam String hostName, @RequestParam String namespace,
                                                    @RequestParam String pod, @RequestParam String st, @RequestParam String et) throws IOException {
        return ResponseEntity.ok(service.getPodOverview(hostName, namespace, pod, st, et));
    }

    /** CPU %, memory % (of request), network in/out per time bucket plus the request/limit lines. */
    @GetMapping("/usage")
    public ResponseEntity<ServiceResponse> usage(@RequestParam String hostName, @RequestParam String namespace,
                                                 @RequestParam String pod, @RequestParam String st, @RequestParam String et,
                                                 @RequestParam(required = false) String resolution) throws IOException {
        return ResponseEntity.ok(service.getPodUsage(hostName, namespace, pod, st, et, resolution));
    }
}