package com.example.sqslistener.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.LocalDateTime;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {
    private String orderId;
    private String customerId;
    private String status;
    private Double totalAmount;
    private LocalDateTime timestamp;
    private Map<String, Object> metadata;
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class UserActivityEvent {
    private String userId;
    private String activityType;
    private String sessionId;
    private String ipAddress;
    private LocalDateTime timestamp;
    private Map<String, String> properties;
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class NotificationEvent {
    private String notificationId;
    private String recipientId;
    private String type;
    private String channel; // EMAIL, SMS, PUSH
    private String content;
    private LocalDateTime scheduledAt;
    private Map<String, Object> data;
}