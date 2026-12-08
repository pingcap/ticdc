// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"cmp"
	"context"
	"net/url"
	"strings"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	pulsarutil "github.com/pingcap/ticdc/pkg/sink/pulsar"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

// pulsarReader consumes messages from a Pulsar topic and maps partition names
// to dense zero-based partition indices.
type pulsarReader struct {
	client     pulsar.Client
	consumer   pulsar.Consumer
	partitions map[string]int32
}

func newPulsarReader(opts Options) *pulsarReader {
	upstreamURI := opts.UpstreamURI
	consumerID := opts.ConsumerID
	replicaConfig := opts.ReplicaConfig
	topic := strings.Trim(upstreamURI.Path, "/")
	if strings.Contains(topic, ",") {
		log.Panic("consumer accepts one Pulsar topic", zap.String("topic", topic))
	}

	query := upstreamURI.Query()
	pulsarConfig := config.PulsarConfig{}
	if replicaConfig.Sink.PulsarConfig != nil {
		pulsarConfig = *replicaConfig.Sink.PulsarConfig
	}

	tlsTrustCerts := cmp.Or(query.Get("ca"), opts.TLS.CA, util.GetOrZero(pulsarConfig.TLSTrustCertsFilePath))
	tlsCert := cmp.Or(query.Get("cert"), opts.TLS.Cert, util.GetOrZero(pulsarConfig.TLSCertificateFile))
	tlsKey := cmp.Or(query.Get("key"), opts.TLS.Key, util.GetOrZero(pulsarConfig.TLSKeyFilePath))
	if (tlsCert == "") != (tlsKey == "") {
		log.Panic("pulsar TLS certificate and key must be configured together")
	}

	authentication, useTLS := pulsarAuthentication(query, pulsarConfig, opts.PulsarAuth)

	brokerScheme := upstreamURI.Scheme
	switch brokerScheme {
	case config.PulsarHTTPScheme:
		brokerScheme = "http"
	case config.PulsarHTTPSScheme:
		brokerScheme = "https"
	}
	if useTLS || cmp.Or(tlsTrustCerts, tlsCert, tlsKey) != "" {
		switch brokerScheme {
		case config.PulsarScheme:
			brokerScheme = config.PulsarSSLScheme
		case "http":
			brokerScheme = "https"
		}
	}

	clientOptions := pulsar.ClientOptions{
		URL:                   brokerScheme + "://" + upstreamURI.Host,
		ConnectionTimeout:     5 * time.Second,
		OperationTimeout:      5 * time.Second,
		Authentication:        authentication,
		TLSValidateHostname:   true,
		TLSTrustCertsFilePath: tlsTrustCerts,
		TLSCertificateFile:    tlsCert,
		TLSKeyFilePath:        tlsKey,
		Logger:                pulsarutil.NewPulsarLogger(log.L()),
		MemoryLimitBytes:      64 << 20,
	}

	client, err := pulsar.NewClient(clientOptions)
	if err != nil {
		log.Panic("pulsar client initialization failed", zap.Error(err))
	}

	topics, err := client.TopicPartitions(topic)
	if err != nil {
		log.Panic("pulsar partition discovery failed", zap.String("topic", topic), zap.Error(err))
	}

	consumer, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:                             topic,
		SubscriptionName:                  consumerID,
		Type:                              pulsar.Exclusive,
		SubscriptionInitialPosition:       pulsar.SubscriptionPositionEarliest,
		ReceiverQueueSize:                 64,
		MessageChannel:                    make(chan pulsar.ConsumerMessage, 64),
		EnableAutoScaledReceiverQueueSize: true,
		AckWithResponse:                   true,
		MaxPendingChunkedMessage:          1,
	})
	if err != nil {
		log.Panic("pulsar topic subscription failed", zap.String("topic", topic), zap.String("consumerID", consumerID), zap.Error(err))
	}

	partitions := make(map[string]int32, len(topics))
	for id, partitionTopic := range topics {
		partitions[partitionTopic] = int32(id)
	}

	log.Info("pulsar consumer initialized", zap.String("topic", topic), zap.Int("partitions", len(partitions)))
	return &pulsarReader{
		client:     client,
		consumer:   consumer,
		partitions: partitions,
	}
}

func (c *pulsarReader) Partitions() int32 {
	return int32(len(c.partitions))
}

func (c *pulsarReader) Read(ctx context.Context) ([]*Payload, error) {
	msg, err := c.consumer.Receive(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}

	batch := make([]*Payload, 1, min(len(c.consumer.Chan())+1, readBatchRows))
	batch[0] = c.toPayload(msg)

	for len(batch) < readBatchRows {
		select {
		case cm := <-c.consumer.Chan():
			batch = append(batch, c.toPayload(cm.Message))
		default:
			return batch, nil
		}
	}

	return batch, nil
}

func (c *pulsarReader) toPayload(message pulsar.Message) *Payload {
	id := message.ID()
	key := []byte(message.Key())
	value := message.Payload()

	return &Payload{
		Partition: c.partitions[message.Topic()],
		Key:       key,
		Value:     value,
		Ack: func(ctx context.Context) error {
			if err := context.Cause(ctx); err != nil {
				return err
			}

			if err := c.consumer.AckIDCumulative(id); err != nil {
				return errors.WrapError(errors.ErrInternalCheckFailed, err, "confirm Pulsar messages")
			}

			return nil
		},
	}
}

func (c *pulsarReader) Close() {
	c.consumer.Close()
	c.client.Close()
}

func pulsarAuthentication(query url.Values, pulsarConfig config.PulsarConfig, authOpts PulsarAuthOptions) (pulsar.Authentication, bool) {
	oauth2 := config.OAuth2{}
	if pulsarConfig.OAuth2 != nil {
		oauth2 = *pulsarConfig.OAuth2
	}
	oauth2.OAuth2IssuerURL = cmp.Or(authOpts.OAuth2IssuerURL, oauth2.OAuth2IssuerURL)
	oauth2.OAuth2PrivateKey = cmp.Or(authOpts.OAuth2PrivateKey, oauth2.OAuth2PrivateKey)
	oauth2.OAuth2ClientID = cmp.Or(authOpts.OAuth2ClientID, oauth2.OAuth2ClientID)
	oauth2.OAuth2Scope = cmp.Or(authOpts.OAuth2Scope, oauth2.OAuth2Scope)
	oauth2.OAuth2Audience = cmp.Or(authOpts.OAuth2Audience, oauth2.OAuth2Audience)
	for name, dst := range map[string]*string{
		"oauth2-issuer-url":  &oauth2.OAuth2IssuerURL,
		"oauth2-private-key": &oauth2.OAuth2PrivateKey,
		"oauth2-client-id":   &oauth2.OAuth2ClientID,
		"oauth2-scope":       &oauth2.OAuth2Scope,
		"oauth2-audience":    &oauth2.OAuth2Audience,
	} {
		if query.Has(name) {
			*dst = query.Get(name)
		}
	}

	token := cmp.Or(query.Get("authentication-token"), util.GetOrZero(pulsarConfig.AuthenticationToken))
	tokenFile := cmp.Or(query.Get("token-from-file"), util.GetOrZero(pulsarConfig.TokenFromFile))
	basicUser := cmp.Or(query.Get("basic-user-name"), util.GetOrZero(pulsarConfig.BasicUserName))
	basicPass := cmp.Or(query.Get("basic-password"), util.GetOrZero(pulsarConfig.BasicPassword))
	if (basicUser == "") != (basicPass == "") {
		log.Panic("pulsar basic username and password must be configured together")
	}
	certificate := cmp.Or(query.Get("auth-tls-certificate-path"), authOpts.TLSCertificatePath, util.GetOrZero(pulsarConfig.AuthTLSCertificatePath))
	key := cmp.Or(query.Get("auth-tls-private-key-path"), authOpts.TLSPrivateKeyPath, util.GetOrZero(pulsarConfig.AuthTLSPrivateKeyPath))
	if (certificate == "") != (key == "") {
		log.Panic("pulsar authentication certificate and key must be configured together")
	}

	useOAuth2 := cmp.Or(oauth2.OAuth2IssuerURL, oauth2.OAuth2ClientID, oauth2.OAuth2PrivateKey, oauth2.OAuth2Audience, oauth2.OAuth2Scope) != ""
	var authCount int
	for _, enabled := range []bool{token != "", tokenFile != "", basicUser != "", certificate != "", useOAuth2} {
		if enabled {
			authCount++
		}
	}
	if authCount > 1 {
		log.Panic("configure only one Pulsar authentication method")
	}

	var authCfg config.PulsarConfig
	switch {
	case token != "":
		authCfg.AuthenticationToken = &token
	case tokenFile != "":
		authCfg.TokenFromFile = &tokenFile
	case basicUser != "":
		authCfg.BasicUserName = &basicUser
		authCfg.BasicPassword = &basicPass
	case certificate != "":
		authCfg.AuthTLSCertificatePath = &certificate
		authCfg.AuthTLSPrivateKeyPath = &key
	case useOAuth2:
		if oauth2.OAuth2IssuerURL == "" || oauth2.OAuth2ClientID == "" || oauth2.OAuth2PrivateKey == "" || oauth2.OAuth2Audience == "" {
			log.Panic("pulsar OAuth2 requires issuer, client ID, private key and audience")
		}
		authCfg.OAuth2 = &oauth2
	}

	useTLS, authentication, err := pulsarutil.SetupAuthentication(&authCfg)
	if err != nil {
		log.Panic("pulsar authentication initialization failed", zap.Error(err))
	}
	return authentication, useTLS
}
