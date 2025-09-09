package com.example.sqslistener.service;

import com.example.sqslistener.model.OrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.services.eventbridge.EventBridgeClient;
import software.amazon.awssdk.services.eventbridge.model.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class EventBridgeService {
    
    private final EventBridgeClient eventBridgeClient;
    private final ObjectMapper objectMapper;
    
    @Value("${eventbridge.bus-name:app-111811-omnichannel-sqs-event-bus}")
    private String eventBusName;
    
    @Value("${eventbridge.source:net.jpmchase.omnichannel}")
    private String eventSource;
    
    /**
     * Publish a single event to EventBridge
     */
    public void publishEvent(String detailType, Object eventData) {
        try {
            String eventJson = objectMapper.writeValueAsString(eventData);
            
            PutEventsRequestEntry eventEntry = PutEventsRequestEntry.builder()
                    .eventBusName(eventBusName)
                    .source(eventSource)
                    .detailType(detailType)
                    .detail(eventJson)
                    .time(Instant.now())
                    .build();
            
            PutEventsRequest request = PutEventsRequest.builder()
                    .entries(eventEntry)
                    .build();
            
            PutEventsResponse response = eventBridgeClient.putEvents(request);
            
            if (response.failedEntryCount() > 0) {
                log.error("Failed to publish {} events", response.failedEntryCount());
                response.entries().forEach(entry -> {
                    if (entry.errorCode() != null) {
                        log.error("Event failed: {} - {}", entry.errorCode(), entry.errorMessage());
                    }
                });
            } else {
                log.info("Successfully published event: {} with detailType: {}", 
                        response.entries().get(0).eventId(), detailType);
            }
            
        } catch (Exception e) {
            log.error("Error publishing event to EventBridge: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to publish event", e);
        }
    }
    
    /**
     * Publish multiple events in batch (up to 10 events per request)
     */
    public void publishBatchEvents(Map<String, Object> events) {
        try {
            List<PutEventsRequestEntry> entries = new ArrayList<>();
            
            for (Map.Entry<String, Object> entry : events.entrySet()) {
                String eventJson = objectMapper.writeValueAsString(entry.getValue());
                
                PutEventsRequestEntry eventEntry = PutEventsRequestEntry.builder()
                        .eventBusName(eventBusName)
                        .source(eventSource)
                        .detailType(entry.getKey())
                        .detail(eventJson)
                        .time(Instant.now())
                        .build();
                
                entries.add(eventEntry);
                
                // EventBridge allows max 10 entries per request
                if (entries.size() == 10) {
                    sendBatch(entries);
                    entries.clear();
                }
            }
            
            // Send remaining entries
            if (!entries.isEmpty()) {
                sendBatch(entries);
            }
            
        } catch (Exception e) {
            log.error("Error publishing batch events: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to publish batch events", e);
        }
    }
    
    /**
     * Publish event asynchronously
     */
    public CompletableFuture<String> publishEventAsync(String detailType, Object eventData) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                String eventJson = objectMapper.writeValueAsString(eventData);
                
                PutEventsRequestEntry eventEntry = PutEventsRequestEntry.builder()
                        .eventBusName(eventBusName)
                        .source(eventSource)
                        .detailType(detailType)
                        .detail(eventJson)
                        .time(Instant.now())
                        .build();
                
                PutEventsRequest request = PutEventsRequest.builder()
                        .entries(eventEntry)
                        .build();
                
                PutEventsResponse response = eventBridgeClient.putEvents(request);
                
                if (response.failedEntryCount() == 0) {
                    String eventId = response.entries().get(0).eventId();
                    log.info("Async event published successfully: {}", eventId);
                    return eventId;
                } else {
                    throw new RuntimeException("Failed to publish event: " + 
                            response.entries().get(0).errorMessage());
                }
            } catch (Exception e) {
                log.error("Error in async event publishing: {}", e.getMessage(), e);
                throw new RuntimeException("Failed to publish event asynchronously", e);
            }
        });
    }
    
    /**
     * Publish an order event (specific example)
     */
    public void publishOrderEvent(OrderEvent orderEvent) {
        String detailType = "Order." + orderEvent.getStatus();
        publishEvent(detailType, orderEvent);
    }
    
    /**
     * Create a custom event bus (one-time setup)
     */
    public void createEventBusIfNotExists() {
        try {
            CreateEventBusRequest request = CreateEventBusRequest.builder()
                    .name(eventBusName)
                    .build();
            
            CreateEventBusResponse response = eventBridgeClient.createEventBus(request);
            log.info("Event bus created: {}", response.eventBusArn());
            
        } catch (ResourceAlreadyExistsException e) {
            log.info("Event bus already exists: {}", eventBusName);
        } catch (Exception e) {
            log.error("Error creating event bus: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Create a rule to route events to SQS (one-time setup)
     */
    public void createSQSRule(String ruleName, String sqsQueueArn, String pattern) {
        try {
            // Create the rule
            PutRuleRequest ruleRequest = PutRuleRequest.builder()
                    .name(ruleName)
                    .eventBusName(eventBusName)
                    .eventPattern(pattern)
                    .state(RuleState.ENABLED)
                    .description("Route events to SQS queue")
                    .build();
            
            PutRuleResponse ruleResponse = eventBridgeClient.putRule(ruleRequest);
            log.info("Rule created: {}", ruleResponse.ruleArn());
            
            // Add SQS as target
            Target sqsTarget = Target.builder()
                    .id("1")
                    .arn(sqsQueueArn)
                    .build();
            
            PutTargetsRequest targetsRequest = PutTargetsRequest.builder()
                    .rule(ruleName)
                    .eventBusName(eventBusName)
                    .targets(sqsTarget)
                    .build();
            
            PutTargetsResponse targetsResponse = eventBridgeClient.putTargets(targetsRequest);
            
            if (targetsResponse.failedEntryCount() == 0) {
                log.info("Successfully added SQS target to rule: {}", ruleName);
            } else {
                log.error("Failed to add SQS target: {}", 
                        targetsResponse.failedEntries().get(0).errorMessage());
            }
            
        } catch (Exception e) {
            log.error("Error creating SQS rule: {}", e.getMessage(), e);
        }
    }
    
    private void sendBatch(List<PutEventsRequestEntry> entries) {
        PutEventsRequest request = PutEventsRequest.builder()
                .entries(entries)
                .build();
        
        PutEventsResponse response = eventBridgeClient.putEvents(request);
        
        log.info("Batch sent: {} successful, {} failed", 
                entries.size() - response.failedEntryCount(), 
                response.failedEntryCount());
        
        if (response.failedEntryCount() > 0) {
            response.entries().forEach(entry -> {
                if (entry.errorCode() != null) {
                    log.error("Batch event failed: {} - {}", 
                            entry.errorCode(), entry.errorMessage());
                }
            });
        }
    }
}