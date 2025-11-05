package com.vinodh.grpc;

import com.vinodh.NotificationServiceGrpc;
import com.vinodh.ProcessStatus;
import com.vinodh.SNMPNotification;
import com.vinodh.service.NotificationProcessorService;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.grpc.server.service.GrpcService;

@GrpcService
public class NotificationGrpcService extends NotificationServiceGrpc.NotificationServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(NotificationGrpcService.class);

    private  boolean isClosed = false;

    @Autowired
    private NotificationProcessorService processorService;

    @Override
    public StreamObserver<SNMPNotification> streamNotifications(StreamObserver<ProcessStatus> responseObserver) {

        log.info("🚀 gRPC streamNotifications() method called — waiting for incoming SNMP notifications...");

        return new StreamObserver<>() {
            @Override
            public void onNext(SNMPNotification request) {

                if (isClosed) return;

                log.info("📩 Received SNMP notification: deviceId={}, oid={}, value={}, timestamp={}",
                        request.getDeviceId(), request.getOid(), request.getValue(), request.getTimestamp());

                try {
                    request.getDeviceId();
                    if (request.getDeviceId().isBlank()) {
                        throw new IllegalArgumentException("Device ID is required");
                    }

                    if ("1.3.6.1.2.1.22".equals(request.getOid())) {
                        throw new RuntimeException("Simulated database failure");
                    }

                    // Save to MongoDB via your service
                    processorService.processNotification(
                            request.getDeviceId(),
                            request.getOid(),
                            request.getValue(),
                            request.getTimestamp()
                    );

                    log.info("✅ Successfully processed notification for device: {}", request.getDeviceId());

                    responseObserver.onNext(ProcessStatus.newBuilder()
                            .setSuccess(true)
                            .setMessage("Processed: " + request.getDeviceId())
                            .build());

                } catch (IllegalArgumentException e) {
                    log.warn("⚠️ Validation failed for deviceId={}, reason={}", request.getDeviceId(), e.getMessage());

                    processorService.handleError(
                            request.getDeviceId(),
                            request.getOid(),
                            request.getValue(),
                            request.getTimestamp(),
                            e.getMessage()
                    );

                    responseObserver.onNext(ProcessStatus.newBuilder()
                            .setSuccess(false)
                            .setErrorCode("VALIDATION_ERROR")
                            .setMessage(e.getMessage())
                            .build());
                } catch (Exception e) {
                    log.error("❌ Internal error while processing deviceId={}: {}", request.getDeviceId(), e.getMessage(), e);

                    processorService.handleError(
                            request.getDeviceId(),
                            request.getOid(),
                            request.getValue(),
                            request.getTimestamp(),
                            "Internal error: " + e.getMessage()
                    );

                    if (!isClosed) {
                        isClosed = true;
                        responseObserver.onError(
                                Status.INTERNAL
                                        .withDescription("Internal server error: " + e.getMessage())
                                        .asRuntimeException()
                        );
                    }
                }
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("❌ Client stream error: " + t.getMessage());
                isClosed = true;
            }

            @Override
            public void onCompleted() {
                if (!isClosed) {
                    System.out.println("✅ Client stream completed");
                    responseObserver.onCompleted();
                    isClosed = true;
                }
            }
        };
    }
}
