// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package challenges

import (
	"context"
	"fmt"
	"log/slog"

	auditclient "go.microcore.dev/audit-sdk/client"
	challengeservicev1 "go.microcore.dev/challenge-contract/gen/microcore/challenge/service/v1"
	"go.microcore.dev/challenge-service/pkg/port/inbound/challenges"
	"google.golang.org/protobuf/types/known/emptypb"
)

type (
	// AdapterConfig contains the gRPC challenge adapter configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     challenges.Challenges
		AuditClient auditclient.Client
	}

	// Adapter adapts the challenge service to the gRPC API.
	Adapter struct {
		challengeservicev1.UnimplementedChallengesServiceServer
		logger      *slog.Logger
		service     challenges.Challenges
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new challenge gRPC adapter.
func NewAdapter(config *AdapterConfig) challengeservicev1.ChallengesServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateChallenge validates and stores a new challenge request.
func (a *Adapter) CreateChallenge(
	ctx context.Context,
	req *challengeservicev1.CreateChallengeRequest,
) (*challengeservicev1.CreateChallengeResponse, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"action":      req.GetAction(),
		"resource":    req.GetResource(),
		"idempotency": req.GetIdempotency(),
	}

	// Set notifications
	notification := challenges.ChallengeNotification{
		Destinations: challenges.ChallengeNotificationDestinations{},
	}

	//nolint:nestif // notification destinations require nested checks
	if req.GetNotification() != nil {
		notification.TemplateID = req.GetNotification().GetTemplateId()
		notification.Variables = req.GetNotification().GetVariables().AsMap()

		if req.GetNotification().GetDestinations() != nil {
			if req.GetNotification().GetDestinations().GetEmail() != nil {
				notification.Destinations.Email = &challenges.ChallengeNotificationDestinationsEmail{
					ToEmail: req.GetNotification().GetDestinations().GetEmail().GetToEmail(),
				}
			}

			if req.GetNotification().GetDestinations().GetTelegram() != nil {
				notification.Destinations.Telegram = &challenges.ChallengeNotificationDestinationsTelegram{
					ChatID: req.GetNotification().GetDestinations().GetTelegram().GetChatId(),
				}
			}
		}
	}

	auditmd["template_id"] = notification.TemplateID

	if notification.Destinations.Email != nil {
		auditmd["destination_email_address"] = notification.Destinations.Email.ToEmail
	}

	if notification.Destinations.Telegram != nil {
		auditmd["destination_telegram_chat_id"] = notification.Destinations.Telegram.ChatID
	}

	// Set TTL

	ttl := challenges.ChallengeTTL{}

	if req.GetTtl() != nil {
		ttl.Challenge = req.GetTtl().GetChallenge().AsDuration()
		ttl.Confirmed = req.GetTtl().GetConfirmed().AsDuration()
	}

	auditmd["ttl_challenge"] = ttl.Challenge.String()
	auditmd["ttl_confirmed"] = ttl.Confirmed.String()

	// Set max attempts

	maxAttempts := challenges.ChallengeMaxAttempts{}

	if req.GetMaxAttempts() != nil {
		maxAttempts.Verify = req.GetMaxAttempts().GetVerify()
		maxAttempts.Resend = req.GetMaxAttempts().GetResend()
	}

	auditmd["max_attempts_verify"] = maxAttempts.Verify
	auditmd["max_attempts_resend"] = maxAttempts.Resend

	// Create challenge
	challenge, err := a.service.CreateChallenge(
		ctx,
		challenges.CreateChallengeData{
			Action:       req.GetAction(),
			Resource:     req.GetResource(),
			Payload:      req.GetPayload(),
			Notification: notification,
			TTL:          ttl,
			MaxAttempts:  maxAttempts,
			Idempotency:  req.GetIdempotency(),
		},
	)
	if err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("create challenge: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"challenge_id": challenge.ID,
			},
		},
	)

	return &challengeservicev1.CreateChallengeResponse{
		Id: challenge.ID,
	}, nil
}

// ResendChallenge resends the verification code for an existing challenge.
func (a *Adapter) ResendChallenge(
	ctx context.Context,
	req *challengeservicev1.ResendChallengeRequest,
) (*emptypb.Empty, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"id": req.GetId(),
	}

	// Resend challenge
	if err := a.service.ResendChallenge(
		ctx,
		req.GetId(),
	); err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("resend challenge: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result:    nil,
		},
	)

	return &emptypb.Empty{}, nil
}

// VerifyChallenge checks the supplied code against a stored challenge.
func (a *Adapter) VerifyChallenge(
	ctx context.Context,
	req *challengeservicev1.VerifyChallengeRequest,
) (*emptypb.Empty, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"id": req.GetId(),
	}

	var code uint32

	if d := req.GetData(); d != nil {
		code = d.GetCode()
	}

	// Verify challenge
	if err := a.service.VerifyChallenge(
		ctx,
		req.GetId(),
		code,
	); err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("verify challenge: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result:    nil,
		},
	)

	return &emptypb.Empty{}, nil
}

// ConsumeChallenge returns the confirmed challenge payload after verification.
func (a *Adapter) ConsumeChallenge(
	ctx context.Context,
	req *challengeservicev1.ConsumeChallengeRequest,
) (*challengeservicev1.ConsumeChallengeResponse, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"id": req.GetId(),
	}

	// Consume challenge
	challenge, err := a.service.ConsumeChallenge(
		ctx,
		req.GetId(),
	)
	if err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("consume challenge: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result:    nil,
		},
	)

	return &challengeservicev1.ConsumeChallengeResponse{
		Action:  challenge.Action,
		Payload: challenge.Payload,
	}, nil
}
