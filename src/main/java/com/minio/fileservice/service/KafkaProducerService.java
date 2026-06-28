package com.minio.fileservice.service;

import com.minio.fileservice.model.FileUploadEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Service to send events to Kafka
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaProducerService {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topic.file-upload}")
    private String fileUploadTopic;

    /**
     * Publish a file upload event to Kafka
     *
     * Think of this as "pinning a note on the message board"
     */
    public void publishFileUploadEvent(FileUploadEvent event) {
        log.info("Publishing event to Kafka: topic={}, eventId={}", fileUploadTopic, event.getEventId());

        // The "key" is used for partitioning - messages with same key go to same partition
        // We use fileName as key
        String key = event.getFileName();

        // Send message to Kafka (this is async - doesn't block)
        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(fileUploadTopic, key, event);

        // Add callback to know when message is sent
        future.whenComplete((result, exception) -> {
            if (exception == null) {
                // Success!
                log.info("✓ Event published successfully: topic={}, partition={}, offset={}",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                // Failed!
                log.error("✗ Failed to publish event: {}", event.getEventId(), exception);
            }
        });
    }

    /**
     * Create and publish a success event
     */
    public void publishSuccessEvent(String fileName, String uploadType,
                                    long fileSizeBytes, Integer totalFragments,
                                    String customerId, String agentId,
                                    String manifestId, String commandId) {

        FileUploadEvent event = FileUploadEvent.builder()
                .eventId(java.util.UUID.randomUUID().toString())
                .fileName(fileName)
                .bucketName("minio-bucket")
                .fileSizeBytes(fileSizeBytes)
                .totalFragments(totalFragments)
                .uploadType(uploadType)
                .status("SUCCESS")
                .message("File uploaded successfully")
                .timestamp(System.currentTimeMillis())
                .customerId(customerId)
                .agentId(agentId)
                .manifestId(manifestId)
                .commandId(commandId)
                .build();

        publishFileUploadEvent(event);
    }

    /**
     * Create and publish a failure event
     */
    public void publishFailureEvent(String fileName, String uploadType, String errorMessage,
                                    String customerId, String agentId,
                                    String manifestId, String commandId) {

        FileUploadEvent event = FileUploadEvent.builder()
                .eventId(java.util.UUID.randomUUID().toString())
                .fileName(fileName)
                .bucketName("minio-bucket")
                .fileSizeBytes(0L)
                .totalFragments(0)
                .uploadType(uploadType)
                .status("FAILED")
                .message(errorMessage)
                .timestamp(System.currentTimeMillis())
                .customerId(customerId)
                .agentId(agentId)
                .manifestId(manifestId)
                .commandId(commandId)
                .build();

        publishFileUploadEvent(event);
    }
}