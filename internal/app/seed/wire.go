//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package seed

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/wire"
	authservicev1 "go.microcore.dev/auth-contract/gen/microcore/auth/service/v1"
	authsdkpoliciesp "go.microcore.dev/auth-sdk/policies"
	authservicepoliciesp "go.microcore.dev/auth-service/pkg/port/inbound/policies"
	authservicepoliciess "go.microcore.dev/auth-service/pkg/services/policies"
	notificationservicev1 "go.microcore.dev/notification-contract/gen/microcore/notification/service/v1"
	"go.microcore.dev/runtime/log"
	"go.microcore.dev/runtime/telemetry"
	grpcclient "go.microcore.dev/runtime/transport/grpc/client"
	grpcclientcore "go.microcore.dev/runtime/transport/grpc/client/core"
	"google.golang.org/grpc/credentials/insecure"
)

type authServiceGRPCClientManager struct {
	grpcclient.Manager
}

type notificationServiceGRPCClientManager struct {
	grpcclient.Manager
}

func Init(ctx context.Context, opts *Options) (*Seed, error) {
	wire.Build(
		NewConfig,
		newLogger,
		newTelemetryManager,
		// Auth
		newAuthServicePolicies,
		newAuthSDKPolicies,
		// GRPC clients
		newAuthServiceGRPCClientManager,
		newNotificationServiceGRPCClientManager,

		newSeed,
	)
	return nil, nil
}

func newLogger(
	cfg *Config,
) *slog.Logger {
	return log.New(cfg.Service.Name)
}

func newTelemetryManager(
	ctx context.Context,
	cfg *Config,
) (telemetry.Manager, error) {
	if cfg.Telemetry.Enabled {
		manager, err := telemetry.NewDefaultInsecureOtlpGrpc(
			ctx,
			cfg.Telemetry.Server,
			cfg.Service.Name,
		)
		if err != nil {
			return nil, fmt.Errorf("init telemetry manager: %w", err)
		}
		return manager, nil
	}
	return nil, nil
}

// Auth

func newAuthServicePolicies() (authservicepoliciesp.Policies, error) {
	adapter, err := authservicepoliciess.Init(
		&authservicepoliciess.Options{
			Repository:       nil,
			Projection:       nil,
			Sync:             nil,
			MessagingManager: nil,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth service policies service: %w", err)
	}
	return adapter, nil
}

func newAuthSDKPolicies(
	service authservicepoliciesp.Policies,
) (authsdkpoliciesp.Policies, error) {
	policies, err := authsdkpoliciesp.Init(
		&authsdkpoliciesp.Options{
			Service: service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth sdk policies: %w", err)
	}
	return policies, nil
}

func newAuthServiceGRPCClientManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (*authServiceGRPCClientManager, error) {
	manager, err := grpcclient.New(
		cfg.Auth.ServiceServer,
		grpcclient.WithCoreOptions(
			grpcclientcore.WithTransportCredentials(insecure.NewCredentials()),
			grpcclientcore.WithChainUnaryInterceptor(
				grpcclient.UnaryTelemetryInterceptor(telemetryManager),
			),
			grpcclientcore.WithChainStreamInterceptor(
				grpcclient.StreamTelemetryInterceptor(telemetryManager),
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("new auth service grpc client manager: %w", err)
	}

	return &authServiceGRPCClientManager{manager}, nil
}

func newNotificationServiceGRPCClientManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (*notificationServiceGRPCClientManager, error) {
	manager, err := grpcclient.New(
		cfg.Notifications.ServiceServer,
		grpcclient.WithCoreOptions(
			grpcclientcore.WithTransportCredentials(insecure.NewCredentials()),
			grpcclientcore.WithChainUnaryInterceptor(
				grpcclient.UnaryTelemetryInterceptor(telemetryManager),
			),
			grpcclientcore.WithChainStreamInterceptor(
				grpcclient.StreamTelemetryInterceptor(telemetryManager),
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("new notification service grpc client manager: %w", err)
	}

	return &notificationServiceGRPCClientManager{manager}, nil
}

func newSeed(
	options *Options,
	config *Config,
	logger *slog.Logger,
	authServiceGRPCClientManager *authServiceGRPCClientManager,
	notificationServiceGRPCClientManager *notificationServiceGRPCClientManager,
	authsdkpolicies authsdkpoliciesp.Policies,
) *Seed {
	return &Seed{
		Options: options,
		Config:  config,
		Logger:  logger,
		AuthService: &AuthService{
			Roles:    authservicev1.NewRolesServiceClient(authServiceGRPCClientManager.Core()),
			Tokens:   authservicev1.NewTokensServiceClient(authServiceGRPCClientManager.Core()),
			Policies: authservicev1.NewPoliciesServiceClient(authServiceGRPCClientManager.Core()),
		},
		NotificationService: &NotificationService{
			Templates: notificationservicev1.NewTemplatesServiceClient(notificationServiceGRPCClientManager.Core()),
		},
		AuthSDKPolicies: authsdkpolicies,
	}
}
