package com.minio.fileservice.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * This is the message/event that will be sent to Kafka
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FileUploadEvent {

    private String eventId;           // Unique ID for this event
    private String fileName;          // Name of file in MinIO
    private String bucketName;        // MinIO bucket name
    private Long fileSizeBytes;       // File size
    private Integer totalFragments;   // How many fragments (1 for single, >1 for multi)
    private String uploadType;        // "SINGLE" or "MULTI"
    private String status;            // "SUCCESS" or "FAILED"
    private String message;           // Success/error message
    private Long timestamp;           // When this happened

    // Metadata (similar to minio doc)
    private String customerId;
    private String agentId;
    private String manifestId;
    private String commandId;
}