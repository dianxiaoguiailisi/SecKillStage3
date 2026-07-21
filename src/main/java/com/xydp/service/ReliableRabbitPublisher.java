package com.xydp.service;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * RabbitMQ 可靠发布器。
 *
 * Publisher Confirm 只证明交换机收到消息；mandatory return 用于判断
 * 消息是否因无法路由而被退回。只有 ACK 且没有 returned message 才视为发布成功。
 */
@Service
public class ReliableRabbitPublisher {

    @Resource
    private RabbitTemplate rabbitTemplate;

    public void publish(String exchange, String routingKey, Object payload,
                        String correlationId, long timeoutMillis) {
        PublishResult result = publishBatch(
                Collections.singletonList(new PublishRequest(exchange, routingKey, payload, correlationId)),
                timeoutMillis
        ).get(0);
        if (!result.isSuccess()) {
            throw result.getError();
        }
    }

    /**
     * 先连续发出整批消息，再按相关ID等待各自Confirm，避免“发一条等一次”的队头阻塞。
     */
    public List<PublishResult> publishBatch(List<PublishRequest> requests, long timeoutMillis) {
        if (requests == null || requests.isEmpty()) {
            return Collections.emptyList();
        }
        List<PendingPublish> pending = new ArrayList<>(requests.size());
        for (PublishRequest request : requests) {
            CorrelationData correlationData = new CorrelationData(request.getCorrelationId());
            try {
                rabbitTemplate.convertAndSend(
                        request.getExchange(), request.getRoutingKey(), request.getPayload(), correlationData);
                pending.add(new PendingPublish(request, correlationData, null));
            } catch (RuntimeException e) {
                pending.add(new PendingPublish(request, correlationData,
                        new IllegalStateException("RabbitMQ发布异常, correlationId="
                                + request.getCorrelationId(), e)));
            }
        }

        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(1L, timeoutMillis));
        List<PublishResult> results = new ArrayList<>(pending.size());
        for (PendingPublish item : pending) {
            if (item.getImmediateError() != null) {
                results.add(PublishResult.failed(item.getRequest(), item.getImmediateError()));
                continue;
            }
            try {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    throw new TimeoutException("batch confirm deadline exceeded");
                }
                CorrelationData.Confirm confirm = item.getCorrelationData().getFuture()
                        .get(remainingNanos, TimeUnit.NANOSECONDS);
                assertConfirmedAndRouted(item.getRequest(), item.getCorrelationData(), confirm);
                results.add(PublishResult.success(item.getRequest()));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                results.add(PublishResult.failed(item.getRequest(),
                        new IllegalStateException("RabbitMQ发布确认等待被中断, correlationId="
                                + item.getRequest().getCorrelationId(), e)));
            } catch (TimeoutException e) {
                results.add(PublishResult.failed(item.getRequest(),
                        new IllegalStateException("RabbitMQ发布确认超时, correlationId="
                                + item.getRequest().getCorrelationId(), e)));
            } catch (ExecutionException e) {
                results.add(PublishResult.failed(item.getRequest(),
                        new IllegalStateException("RabbitMQ发布确认异常, correlationId="
                                + item.getRequest().getCorrelationId(), e.getCause() == null ? e : e.getCause())));
            } catch (RuntimeException e) {
                results.add(PublishResult.failed(item.getRequest(), e));
            }
        }
        return results;
    }

    private void assertConfirmedAndRouted(PublishRequest request, CorrelationData correlationData,
                                           CorrelationData.Confirm confirm) {
        if (confirm == null || !confirm.isAck()) {
            String reason = confirm == null ? null : confirm.getReason();
            throw new IllegalStateException("RabbitMQ Broker NACK, correlationId=" + request.getCorrelationId()
                    + ", reason=" + reason);
        }

        // Spring AMQP 会在 confirm future 完成前把 mandatory return 写入 CorrelationData。
        Message returned = correlationData.getReturnedMessage();
        if (returned != null) {
            throw new IllegalStateException("RabbitMQ消息无法路由到队列, correlationId="
                    + request.getCorrelationId() + ", exchange=" + request.getExchange()
                    + ", routingKey=" + request.getRoutingKey());
        }
    }

    public static class PublishRequest {
        private final String exchange;
        private final String routingKey;
        private final Object payload;
        private final String correlationId;

        public PublishRequest(String exchange, String routingKey, Object payload, String correlationId) {
            this.exchange = exchange;
            this.routingKey = routingKey;
            this.payload = payload;
            this.correlationId = correlationId;
        }

        public String getExchange() { return exchange; }
        public String getRoutingKey() { return routingKey; }
        public Object getPayload() { return payload; }
        public String getCorrelationId() { return correlationId; }
    }

    public static class PublishResult {
        private final PublishRequest request;
        private final RuntimeException error;

        private PublishResult(PublishRequest request, RuntimeException error) {
            this.request = request;
            this.error = error;
        }

        static PublishResult success(PublishRequest request) {
            return new PublishResult(request, null);
        }

        static PublishResult failed(PublishRequest request, RuntimeException error) {
            return new PublishResult(request, error);
        }

        public PublishRequest getRequest() { return request; }
        public RuntimeException getError() { return error; }
        public boolean isSuccess() { return error == null; }
    }

    private static class PendingPublish {
        private final PublishRequest request;
        private final CorrelationData correlationData;
        private final RuntimeException immediateError;

        private PendingPublish(PublishRequest request, CorrelationData correlationData,
                               RuntimeException immediateError) {
            this.request = request;
            this.correlationData = correlationData;
            this.immediateError = immediateError;
        }

        PublishRequest getRequest() { return request; }
        CorrelationData getCorrelationData() { return correlationData; }
        RuntimeException getImmediateError() { return immediateError; }
    }
}
