package com.vinodh.service;

import com.vinodh.entity.SNMPNotificationEntity;
import com.vinodh.repository.SNMPNotificationRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class NotificationProcessorService {

    @Autowired
    private SNMPNotificationRepository repository;

    public void processNotification(String deviceId, String oid, String value, String timestamp) {
        // Here you can add custom validation, transformation, etc.
        SNMPNotificationEntity entity = new SNMPNotificationEntity(
                deviceId, oid, value, timestamp, true, null
        );
        repository.save(entity);
    }

    public void handleError(String deviceId, String oid, String value, String timestamp, String error) {
        SNMPNotificationEntity entity = new SNMPNotificationEntity(
                deviceId, oid, value, timestamp, false, error
        );
        repository.save(entity);
    }
}
