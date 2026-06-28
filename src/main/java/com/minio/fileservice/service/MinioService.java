package com.minio.fileservice.service;

import io.minio.*;
import io.minio.errors.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/**
 * Service to handle MinIO (S3-compatible) operations
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MinioService {

    private final MinioClient minioClient;

    @Value("${minio.bucket-name}")
    private String bucketName;

    // Store multipart upload info in memory (in real app, use Redis/Database)
    private final Map<String, List<byte[]>> multipartStore = new HashMap<>();

    /**
     * Upload a single file to MinIO
     */
    public void uploadSingleFile(String objectName, byte[] data) throws Exception {
        log.info("Uploading single file to MinIO: bucket={}, objectName={}, size={} bytes",
                bucketName, objectName, data.length);

        try {
            // Ensure bucket exists
            ensureBucketExists();

            // Upload file
            minioClient.putObject(
                    PutObjectArgs.builder()
                            .bucket(bucketName)
                            .object(objectName)
                            .stream(new ByteArrayInputStream(data), data.length, -1)
                            .contentType("application/octet-stream")
                            .build()
            );

            log.info("Successfully uploaded file: {}", objectName);

        } catch (Exception e) {
            log.error("Failed to upload file to MinIO: {}", objectName, e);
            throw new RuntimeException("MinIO upload failed: " + e.getMessage(), e);
        }
    }

    /**
     * Store a fragment for multipart upload
     */
    public void storeFragment(String objectName, int fragmentNumber, byte[] data) {
        log.info("Storing fragment: objectName={}, fragmentNumber={}, size={} bytes",
                objectName, fragmentNumber, data.length);

        // Initialize list if first fragment
        multipartStore.putIfAbsent(objectName, new ArrayList<>());

        List<byte[]> fragments = multipartStore.get(objectName);

        // Ensure list is large enough
        while (fragments.size() < fragmentNumber) {
            fragments.add(null);
        }

        // Store fragment (0-indexed, so fragmentNumber-1)
        fragments.set(fragmentNumber - 1, data);

        log.info("Fragment stored. Total fragments for {}: {}", objectName, fragments.size());
    }

    /**
     * Finalize multipart upload - combine all fragments and upload
     */
    public void finalizeMultipartUpload(String objectName) throws Exception {
        log.info("Finalizing multipart upload: {}", objectName);

        List<byte[]> fragments = multipartStore.get(objectName);

        if (fragments == null || fragments.isEmpty()) {
            throw new RuntimeException("No fragments found for: " + objectName);
        }

        // Check all fragments are present
        for (int i = 0; i < fragments.size(); i++) {
            if (fragments.get(i) == null) {
                throw new RuntimeException("Missing fragment " + (i + 1) + " for: " + objectName);
            }
        }

        // Calculate total size
        int totalSize = fragments.stream()
                .mapToInt(f -> f.length)
                .sum();

        log.info("Combining {} fragments, total size: {} bytes", fragments.size(), totalSize);

        // Combine all fragments
        byte[] completeFile = new byte[totalSize];
        int position = 0;

        for (byte[] fragment : fragments) {
            System.arraycopy(fragment, 0, completeFile, position, fragment.length);
            position += fragment.length;
        }

        // Upload complete file
        uploadSingleFile(objectName, completeFile);

        // Cleanup
        multipartStore.remove(objectName);

        log.info("Multipart upload finalized: {}", objectName);
    }

    /**
     * Ensure bucket exists, create if not
     */
    private void ensureBucketExists() throws Exception {
        boolean exists = minioClient.bucketExists(
                BucketExistsArgs.builder().bucket(bucketName).build()
        );

        if (!exists) {
            log.info("Bucket doesn't exist, creating: {}", bucketName);
            minioClient.makeBucket(
                    MakeBucketArgs.builder().bucket(bucketName).build()
            );
            log.info("Bucket created: {}", bucketName);
        }
    }

    /**
     * Get current fragment count for debugging
     */
    public int getFragmentCount(String objectName) {
        List<byte[]> fragments = multipartStore.get(objectName);
        return fragments == null ? 0 : (int) fragments.stream().filter(Objects::nonNull).count();
    }
}