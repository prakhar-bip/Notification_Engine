package com.notificationengine.repository;

import com.notificationengine.model.entity.Suppression;
import com.notificationengine.model.enums.NotificationChannel;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface SuppressionRepository extends JpaRepository<Suppression, Long> {

    boolean existsByUserIdAndChannel(String userId, NotificationChannel channel);

    Optional<Suppression> findByUserIdAndChannel(String userId, NotificationChannel channel);
}
