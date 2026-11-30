// Copyright 2025 Deutsche Telekom IT GmbH
//
// SPDX-License-Identifier: Apache-2.0

package notify

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"pubsub-horizon-golaris/internal/cache"
	"pubsub-horizon-golaris/internal/config"
	"pubsub-horizon-golaris/internal/utils"
	"strings"
	"time"

	"github.com/hazelcast/hazelcast-go-client"
	"github.com/rs/zerolog/log"
	"github.com/telekom/galileo-client-go/options"
	"github.com/telekom/pubsub-horizon-go/enum"
	"github.com/telekom/pubsub-horizon-go/message"
	"github.com/telekom/pubsub-horizon-go/resource"
)

type NotificationListener struct{}

func (n NotificationListener) OnAdd(event *hazelcast.EntryNotified, obj message.CircuitBreakerMessage) {
	notificationConfig := config.Current.Notifications
	circuitBreakerOpen := obj.Status == enum.CircuitBreakerStatusOpen

	// Circuit breaker initialized
	if obj.LoopCounter == 0 && circuitBreakerOpen {
		lockAcquired, unlock := n.lockKey(event.Key, "add", 30*time.Second)
		if !lockAcquired {
			return
		}
		defer unlock()

		template := notificationConfig.Mail.Templates.OpenCircuitBreaker
		if err := notifyConsumer(&obj, notificationConfig.Mail.Subject.OpenCircuitBreaker, template); err != nil {
			log.Error().
				Str("subscriptionId", obj.SubscriptionId).
				Err(err).
				Msg("Failed to send notification when circuit-breaker was created")
		}
	}
}

func (n NotificationListener) OnUpdate(event *hazelcast.EntryNotified, obj message.CircuitBreakerMessage, oldObj message.CircuitBreakerMessage) {
	notificationConfig := config.Current.Notifications
	circuitBreakerOpen := obj.Status == enum.CircuitBreakerStatusOpen

	// Circuit-breaker reset
	if circuitBreakerOpen && (obj.LoopCounter == 0 && oldObj.LoopCounter > 0) {
		lockAcquired, unlock := n.lockKey(event.Key, "update", 30*time.Second)
		if !lockAcquired {
			return
		}
		defer unlock()

		template := notificationConfig.Mail.Templates.OpenCircuitBreaker
		if err := notifyConsumer(&obj, notificationConfig.Mail.Subject.OpenCircuitBreaker, template); err != nil {
			log.Error().
				Str("event", "openCircuitBreaker").
				Str("subscriptionId", obj.SubscriptionId).
				Err(err).
				Msg("Failed to send notification when circuit-breaker was updated")
		}

		return
	}

	// Loop detected
	if circuitBreakerOpen && (obj.LoopCounter > oldObj.LoopCounter && obj.LoopCounter%notificationConfig.LoopModulo == 0) {
		lockAcquired, unlock := n.lockKey(event.Key, "update", 30*time.Second)
		if !lockAcquired {
			return
		}
		defer unlock()

		template := notificationConfig.Mail.Templates.LoopDetected
		if err := notifyConsumer(&obj, notificationConfig.Mail.Subject.LoopDetected, template); err != nil {
			log.Error().
				Str("event", "loop").
				Str("subscriptionId", obj.SubscriptionId).
				Err(err).
				Msg("Failed to send notification when circuit-breaker was updated")
		}
	}
}

func (n NotificationListener) OnDelete(event *hazelcast.EntryNotified) {
	// Nothing to do here
}

func (n NotificationListener) OnError(event *hazelcast.EntryNotified, err error) {
	log.Error().
		Err(err).
		Msg("Could not listen for circuit breaker changes")
}

func (n NotificationListener) lockKey(key any, action string, leaseDuration time.Duration) (bool, func()) {
	lockCache := cache.NotificationSender
	lockCtx := lockCache.NewLockContext(context.Background())
	acquired, _ := lockCache.TryLockWithLease(lockCtx, key, leaseDuration)
	if !acquired {
		log.Debug().Str("subscriptionId", key.(string)).Str("trigger", action).Msg("Could not acquire notification-lock")
		return false, nil
	}
	log.Debug().Str("subscriptionId", key.(string)).Str("trigger", action).Msg("Acquired notification-lock")

	return true, func() {
		_ = lockCache.Unlock(lockCtx, key)
	}
}

func notifyConsumer(cbMessage *message.CircuitBreakerMessage, subject string, template string) error {
	log.Debug().
		Str("subscriptionId", cbMessage.SubscriptionId).
		Msg("Sending notification for open circuit-breaker")
	subscription, err := cache.SubscriptionCache.Get(config.Current.Hazelcast.Caches.SubscriptionCache, cbMessage.SubscriptionId)
	if err != nil {
		return err
	}

	if subscription != nil {
		label, ok := teamLabel(subscription)

		if !ok {
			log.Warn().
				Str("subscriptionId", cbMessage.SubscriptionId).
				Str("subscriberId", subscription.Spec.Subscription.SubscriberId).
				Msg("Skipping notification: could not determine team of subscriber")
		}

		if ok {
			mailConfig := config.Current.Notifications.Mail

			callbackUrl := callbackTarget(subscription.Spec.Subscription.Callback)

			subject := utils.ReplaceWithMap(subject, map[string]string{
				"$environment": cbMessage.Environment,
				"$application": strings.Replace(subscription.Spec.Subscription.SubscriberId, label+"--", "", 1),
			})

			if cbMessage.LastOpened == nil {
				return errors.New("lastOpened field of circuit breaker is nil")
			}

			notifyOpts := options.Notify().
				SetParameters([]string{label}).
				SetData(map[string]any{
					"display": map[string]any{
						"english": true,
						"german":  true,
					},
					"cb": map[string]any{
						"environment": cbMessage.Environment,
						"callbackUrl": callbackUrl,
						"eventType":   subscription.Spec.Subscription.Type,
						"lastOpened":  cbMessage.LastOpened.ToTime().Format(time.RFC3339),
						"loopCounter": cbMessage.LoopCounter,
						"status":      cbMessage.Status.String(),
					},
				}).
				SetSender(mailConfig.Sender).
				SetSenderName(mailConfig.SenderName).
				SetTemplate(template).
				SetSubject(subject)

			if err := CurrentSender.SendNotification(context.Background(), notifyOpts); err != nil {
				return fmt.Errorf("could not send notification for subscription %s: %w", cbMessage.SubscriptionId, err)
			}
		}
	}

	return nil
}

// teamLabel returns the team that Galileo's TEAMS resolver uses.
// The old controlplane sets the origin.namespace annotation. The new one does not,
// so fall back to "<group>--<team>" from the subscriberId "<group>--<team>--<app>".
func teamLabel(subscription *resource.SubscriptionResource) (string, bool) {
	if label, ok := subscription.Metadata.Annotations["ei.telekom.de/origin.namespace"].(string); ok {
		return label, true
	}

	parts := strings.SplitN(subscription.Spec.Subscription.SubscriberId, "--", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", false
	}

	return parts[0] + "--" + parts[1], true
}

// callbackTarget returns the subscriber's own callback URL. Proxied callbacks carry it in the
// "url=" parameter. The new controlplane query-encodes that value, the old one does not.
func callbackTarget(callback string) string {
	_, target, found := strings.Cut(callback, "url=")
	if !found {
		return callback
	}

	if decoded, err := url.QueryUnescape(target); err == nil {
		return decoded
	}

	return target
}
