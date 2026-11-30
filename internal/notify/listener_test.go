// Copyright 2025 Deutsche Telekom IT GmbH
//
// SPDX-License-Identifier: Apache-2.0

package notify

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"pubsub-horizon-golaris/internal/cache"
	"pubsub-horizon-golaris/internal/config"
	"pubsub-horizon-golaris/internal/test"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/telekom/galileo-client-go/options"
	"github.com/telekom/pubsub-horizon-go/message"
	"github.com/telekom/pubsub-horizon-go/resource"
	"github.com/telekom/pubsub-horizon-go/types"
)

func TestTeamLabel(t *testing.T) {
	tests := []struct {
		name         string
		annotations  map[string]any
		subscriberId string
		wantLabel    string
		wantOk       bool
	}{
		{"annotation wins", map[string]any{"ei.telekom.de/origin.namespace": "group--team"}, "x--y--z", "group--team", true},
		{"no annotation", nil, "group--team--myapp", "group--team", true},
		{"app name contains separator", nil, "group--team--my--app", "group--team", true},
		{"empty subscriberId", nil, "", "", false},
		{"no separator", nil, "myapp", "", false},
		{"missing app", nil, "group--team", "", false},
		{"empty group", nil, "--team--app", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			subscription := &resource.SubscriptionResource{}
			subscription.Metadata.Annotations = tt.annotations
			subscription.Spec.Subscription.SubscriberId = tt.subscriberId

			label, ok := teamLabel(subscription)
			assert.Equal(t, tt.wantLabel, label)
			assert.Equal(t, tt.wantOk, ok)
		})
	}
}

func TestNotifyConsumer_SubscriptionWithoutOriginAnnotation(t *testing.T) {
	var resolver string
	var body options.NotifyOptions
	galileo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resolver = r.URL.Query().Get("resolver")
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("{}"))
	}))
	defer galileo.Close()

	config.Current = test.BuildTestConfig()
	config.Current.Notifications.BaseUrl = galileo.URL
	CurrentSender = newNotificationSender(config.Current.Notifications.Options())
	CurrentSender.SetRetryConfig(RetryConfig{})

	subscription := &resource.SubscriptionResource{}
	subscription.Spec.Subscription.SubscriberId = "group--team--myapp"
	subscription.Spec.Subscription.Callback = "https://gateway/horizon-zone/callback/v1?url=https%3A%2F%2Fmy-callback%2Fv1%2Fpost%3Fa%3D1"
	subCache := new(test.SubscriptionMockCache)
	subCache.On("Get", config.Current.Hazelcast.Caches.SubscriptionCache, "sub-id").Return(subscription, nil)
	cache.SubscriptionCache = subCache

	cbMessage := &message.CircuitBreakerMessage{
		SubscriptionId: "sub-id",
		Environment:    "test",
		LastOpened:     types.NewTimestamp(time.Now()),
	}

	err := notifyConsumer(cbMessage, "Circuit breaker open for $application", "open-cb-template")

	assert.NoError(t, err)
	assert.Equal(t, "TEAMS", resolver)
	assert.Equal(t, []string{"group--team"}, body.Parameters)
	assert.Equal(t, "Circuit breaker open for myapp", body.Subject)
	assert.Equal(t, "https://my-callback/v1/post?a=1", body.Data["cb"].(map[string]any)["callbackUrl"])
}

func TestCallbackTarget(t *testing.T) {
	tests := []struct {
		name     string
		callback string
		want     string
	}{
		{"encoded proxy url", "https://gw/cb/v1?url=https%3A%2F%2Fmy-callback%2Fv1%2Fpost%3Fa%3D1", "https://my-callback/v1/post?a=1"},
		{"plain proxy url", "https://gw/cb/v1?url=https://my-callback/v1/post", "https://my-callback/v1/post"},
		{"direct callback", "https://my-callback/v1/post", "https://my-callback/v1/post"},
		{"empty", "", ""},
		{"invalid escape", "https://gw/cb/v1?url=https://my-callback/%zz", "https://my-callback/%zz"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, callbackTarget(tt.callback))
		})
	}
}
