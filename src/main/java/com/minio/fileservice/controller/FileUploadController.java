package com.minio.fileservice.controller;

import com.minio.fileservice.service.KafkaProducerService;
import com.minio.fileservice.service.MinioService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;

/**
 * REST Controller with 2 endpoints for file upload testing
 */
@Slf4j
@RestController
@RequestMapping("/api/minio")
@RequiredArgsConstructor
public class FileUploadController {

    private final MinioService minioService;
    private final KafkaProducerService kafkaProducerService;

    /**
     * Endpoint 1: Upload data in a SINGLE request (small files)
     *
     * Example:
     * curl -X POST http://localhost:8080/api/minio/single-data \
     *   -H "Content-Type: application/json" \
     *   -d '{
     *     "customerId": "cust-001",
     *     "agentId": "agent-001",
     *     "manifestId": "manifest-001",
     *     "commandId": "cmd-001",
     *     "data": "SGVsbG8gV29ybGQh"
     *   }'
     */
    @PostMapping("/single-data")
    public ResponseEntity<Map<String, Object>> uploadSingleData(
            @RequestBody Map<String, String> request) {

        log.info("Received single-data upload request");

        try {
            // Extract parameters
            String customerId = request.get("customerId");
            String agentId = request.get("agentId");
            String manifestId = request.get("manifestId");
            String commandId = request.get("commandId");
            String base64Data = request.get("data");

            // Validate
            if (customerId == null || agentId == null || base64Data == null) {
                return ResponseEntity.badRequest()
                        .body(Map.of("error", "Missing required fields: customerId, agentId, data"));
            }

            // Decode base64 data to bytes
            byte[] fileData = Base64.getDecoder().decode(base64Data);

            // Generate object name (similar to minio doc pattern)
            String objectName = String.format(
                    "cloudagent/customer/%s/agent/%s/manifest/%s/command/%s/file.bin",
                    customerId, agentId,
                    manifestId != null ? manifestId : "default",
                    commandId != null ? commandId : UUID.randomUUID().toString()
            );

            log.info("Uploading single file: objectName={}, size={} bytes", objectName, fileData.length);

            // Step 1: Upload to MinIO
            minioService.uploadSingleFile(objectName, fileData);

            // Step 2: Publish Kafka event
            kafkaProducerService.publishSuccessEvent(
                    objectName,
                    "SINGLE",
                    fileData.length,
                    1,
                    customerId,
                    agentId,
                    manifestId,
                    commandId
            );

            // Step 3: Return response
            Map<String, Object> response = new HashMap<>();
            response.put("status", "SUCCESS");
            response.put("message", "File uploaded successfully");
            response.put("objectName", objectName);
            response.put("sizeBytes", fileData.length);
            response.put("uploadType", "SINGLE");

            log.info("Single-data upload completed successfully");
            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("Single-data upload failed", e);

            // Publish failure event
            kafkaProducerService.publishFailureEvent(
                    "unknown",
                    "SINGLE",
                    e.getMessage(),
                    request.getOrDefault("customerId", "unknown"),
                    request.getOrDefault("agentId", "unknown"),
                    request.getOrDefault("manifestId", "unknown"),
                    request.getOrDefault("commandId", "unknown")
            );

            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Endpoint 2: Upload data in MULTIPLE fragments (large files)
     *
     * Step 1 - Upload fragments:
     * curl -X POST http://localhost:8080/api/minio/multi-data \
     *   -H "Content-Type: application/json" \
     *   -d '{
     *     "customerId": "cust-001",
     *     "agentId": "agent-001",
     *     "manifestId": "manifest-001",
     *     "commandId": "cmd-002",
     *     "fragmentNumber": 1,
     *     "data": "Rmlyc3QgZnJhZ21lbnQ=",
     *     "finalize": false
     *   }'
     *
     * Step 2 - Finalize:
     * curl -X POST http://localhost:8080/api/minio/multi-data \
     *   -H "Content-Type: application/json" \
     *   -d '{
     *     "customerId": "cust-001",
     *     "agentId": "agent-001",
     *     "manifestId": "manifest-001",
     *     "commandId": "cmd-002",
     *     "fragmentNumber": 2,
     *     "data": "U2Vjb25kIGZyYWdtZW50",
     *     "finalize": true
     *   }'
     */
    @PostMapping("/multi-data")
    public ResponseEntity<Map<String, Object>> uploadMultiData(
            @RequestBody Map<String, Object> request) {

        log.info("Received multi-data upload request");

        try {
            // Extract parameters
            String customerId = (String) request.get("customerId");
            String agentId = (String) request.get("agentId");
            String manifestId = (String) request.get("manifestId");
            String commandId = (String) request.get("commandId");
            Integer fragmentNumber = (Integer) request.get("fragmentNumber");
            String base64Data = (String) request.get("data");
            Boolean finalize = (Boolean) request.getOrDefault("finalize", false);

            // Validate
            if (customerId == null || agentId == null || fragmentNumber == null || base64Data == null) {
                return ResponseEntity.badRequest()
                        .body(Map.of("error", "Missing required fields: customerId, agentId, fragmentNumber, data"));
            }

            // Decode base64 data
            byte[] fragmentData = Base64.getDecoder().decode(base64Data);

            // Generate object name
            String objectName = String.format(
                    "cloudagent/customer/%s/agent/%s/manifest/%s/command/%s/file.bin",
                    customerId, agentId,
                    manifestId != null ? manifestId : "default",
                    commandId != null ? commandId : "multi-upload"
            );

            log.info("Processing fragment: objectName={}, fragmentNumber={}, size={} bytes, finalize={}",
                    objectName, fragmentNumber, fragmentData.length, finalize);

            // Step 1: Store fragment
            minioService.storeFragment(objectName, fragmentNumber, fragmentData);

            Map<String, Object> response = new HashMap<>();

            if (finalize) {
                // This is the last fragment - combine and upload
                log.info("Finalizing multipart upload: {}", objectName);

                minioService.finalizeMultipartUpload(objectName);

                // Publish success event
                int totalFragments = fragmentNumber; // Last fragment number = total count
                kafkaProducerService.publishSuccessEvent(
                        objectName,
                        "MULTI",
                        fragmentData.length, // This is just last fragment size, in real app track total
                        totalFragments,
                        customerId,
                        agentId,
                        manifestId,
                        commandId
                );

                response.put("status", "SUCCESS");
                response.put("message", "Multipart upload finalized successfully");
                response.put("objectName", objectName);
                response.put("totalFragments", totalFragments);
                response.put("uploadType", "MULTI");

                log.info("Multi-data upload completed successfully");
            } else {
                // Fragment stored, waiting for more
                int currentFragmentCount = minioService.getFragmentCount(objectName);

                response.put("status", "FRAGMENT_RECEIVED");
                response.put("message", "Fragment stored, waiting for finalize");
                response.put("fragmentNumber", fragmentNumber);
                response.put("totalFragmentsReceived", currentFragmentCount);
                response.put("objectName", objectName);

                log.info("Fragment stored. Total fragments so far: {}", currentFragmentCount);
            }

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("Multi-data upload failed", e);

            kafkaProducerService.publishFailureEvent(
                    "unknown",
                    "MULTI",
                    e.getMessage(),
                    (String) request.getOrDefault("customerId", "unknown"),
                    (String) request.getOrDefault("agentId", "unknown"),
                    (String) request.getOrDefault("manifestId", "unknown"),
                    (String) request.getOrDefault("commandId", "unknown")
            );

            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Health check endpoint
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "UP",
                "service", "minio-file-service"
        ));
    }
}