//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/google/uuid"
	"github.com/google/wire"
	natsgo "github.com/nats-io/nats.go"
	auditclient "go.microcore.dev/audit-sdk/client"
	authauthorizer "go.microcore.dev/auth-sdk/authorizer"
	authpolicies "go.microcore.dev/auth-sdk/authorizer/policies"
	authroles "go.microcore.dev/auth-sdk/authorizer/roles"
	authgrpcinterceptor "go.microcore.dev/auth-sdk/grpc/interceptor"
	tokensprojectionoa "go.microcore.dev/auth-sdk/tokens/projection"
	tokenscachedistributedoa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/cache/distributed/redis"
	tokenscachelocaloa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/cache/local/lru"
	tokensvalidatorjwtoa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/validator/jwt"
	tokenscachedistributedop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/cache/distributed"
	tokenscachelocalop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/cache/local"
	tokensprojectionop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/projection"
	tokensvalidatorop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/validator"
	challengeservicev1 "go.microcore.dev/challenge-contract/gen/microcore/challenge/service/v1"
	challengesgrpcv1a "go.microcore.dev/challenge-instance/internal/adapter/inbound/grpc/handler/v1/challenges"
	challengesredisoa "go.microcore.dev/challenge-service/pkg/adapter/outbound/challenges/repository/redis"
	challengesip "go.microcore.dev/challenge-service/pkg/port/inbound/challenges"
	challengesrepoop "go.microcore.dev/challenge-service/pkg/port/outbound/challenges/repository"
	challengess "go.microcore.dev/challenge-service/pkg/services/challenges"
	controllerclientworker "go.microcore.dev/controller-sdk/client/worker"
	controllergrpcinterceptor "go.microcore.dev/controller-sdk/grpc/interceptor"
	controllergrpcinterceptormethods "go.microcore.dev/controller-sdk/grpc/interceptor/methods"
	"go.microcore.dev/runtime/db/redis"
	redisclient "go.microcore.dev/runtime/db/redis/client"
	"go.microcore.dev/runtime/log"
	"go.microcore.dev/runtime/messaging"
	kafkapub "go.microcore.dev/runtime/messaging/publisher/kafka"
	natspub "go.microcore.dev/runtime/messaging/publisher/nats"
	redispub "go.microcore.dev/runtime/messaging/publisher/redis"
	kafkasub "go.microcore.dev/runtime/messaging/subscriber/kafka"
	natssub "go.microcore.dev/runtime/messaging/subscriber/nats"
	redissub "go.microcore.dev/runtime/messaging/subscriber/redis"
	"go.microcore.dev/runtime/telemetry"
	grpcclient "go.microcore.dev/runtime/transport/grpc/client"
	grpcclientcore "go.microcore.dev/runtime/transport/grpc/client/core"
	grpcserver "go.microcore.dev/runtime/transport/grpc/server"
	grpcservercore "go.microcore.dev/runtime/transport/grpc/server/core"
	grpcserverlistener "go.microcore.dev/runtime/transport/grpc/server/listener"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type (
	messmanager struct {
		service    messaging.Manager
		auth       messaging.Manager
		controller messaging.Manager
	}
)

func Init(ctx context.Context, opts *Options) (*Server, error) {
	wire.Build(
		NewConfig,
		newLogger,
		newTelemetryManager,
		newRedisManager,
		newMessagingManager,
		newGRPCServerManager,
		newGRPCHealthServer,
		// Controller
		newControllerClientWorker,
		newControllerInterceptorMethods,
		// Audit
		newAuditClient,
		// Auth
		newAuthTokensLocalCache,
		newAuthTokensDistributedCache,
		newAuthTokensProjection,
		newAuthTokensValidator,
		newAuthAuthorizerRoles,
		newAuthAuthorizerPolicies,
		newAuthAuthorizer,
		// Outbound adapter
		newChallengesRepositoryOutboundAdapter,
		// Service
		newChallengesService,
		// GRPC handler
		newChallengesGRPCHandler,
		// GRPC interceptor
		newAuthGRPCInterceptor,
		newControllerGRPCInterceptor,

		newServer,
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

func newRedisManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (redis.Manager, error) {
	manager := redis.New(
		redis.WithClientOptions(
			redisclient.WithAddr(cfg.Redis.Addr),
			redisclient.WithPassword(cfg.Redis.Password),
			redisclient.WithDB(cfg.Redis.DB),
		),
	)
	if cfg.Telemetry.Enabled {
		if err := manager.SetTelemetryManager(telemetryManager); err != nil {
			return nil, fmt.Errorf("init redis manager: set telemetry manager: %w", err)
		}
	}
	return manager, nil
}

func newMessagingManager(
	ctx context.Context,
	opts *Options,
	cfg *Config,
	telemetryManager telemetry.Manager,
) (*messmanager, error) {
	var (
		servicesubscriber    message.Subscriber
		authsubscriber       message.Subscriber
		controllersubscriber message.Subscriber
		servicepublisher     message.Publisher
		authpublisher        message.Publisher
		controllerpublisher  message.Publisher
		err                  error
	)

	switch cfg.Messaging.Transport {
	case "_kafka":
		servicesubscriber, err = kafkasub.New(
			opts.Name,
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka service subscriber: %w", err)
		}

		saramaSubscriberConfig := kafka.DefaultSaramaSubscriberConfig()
		saramaSubscriberConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
		saramaSubscriberConfig.Consumer.Offsets.AutoCommit.Enable = false

		authsubscriber, err = kafkasub.New(
			uuid.NewString(),
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
			kafkasub.WithSaramaConfig(saramaSubscriberConfig),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka auth subscriber: %w", err)
		}

		controllersubscriber, err = kafkasub.New(
			uuid.NewString(),
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
			kafkasub.WithSaramaConfig(saramaSubscriberConfig),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka controller subscriber: %w", err)
		}

		servicepublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka service publisher: %w", err)
		}

		authpublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka auth publisher: %w", err)
		}

		controllerpublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka controller publisher: %w", err)
		}
	case "_nats":
		servicesubscriber, err = natssub.New(
			opts.Name,
			natssub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats service subscriber: %w", err)
		}

		authgroup := uuid.NewString()
		authsubscriber, err = natssub.New(
			authgroup,
			natssub.WithURL(cfg.Nats.URL),
			natssub.WithJetStream(
				nats.JetStreamConfig{
					Disabled:      false,
					AutoProvision: true,
					SubscribeOptions: []natsgo.SubOpt{
						natsgo.AckExplicit(),
						natsgo.DeliverNew(),
						natsgo.InactiveThreshold(1 * time.Minute),
					},
					AckAsync:      false,
					DurablePrefix: authgroup,
				},
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats auth subscriber: %w", err)
		}

		controllergroup := uuid.NewString()
		controllersubscriber, err = natssub.New(
			controllergroup,
			natssub.WithURL(cfg.Nats.URL),
			natssub.WithJetStream(
				nats.JetStreamConfig{
					Disabled:      false,
					AutoProvision: true,
					SubscribeOptions: []natsgo.SubOpt{
						natsgo.AckExplicit(),
						natsgo.DeliverNew(),
						natsgo.InactiveThreshold(1 * time.Minute),
					},
					AckAsync:      false,
					DurablePrefix: controllergroup,
				},
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats controller subscriber: %w", err)
		}

		servicepublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats service publisher: %w", err)
		}

		authpublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats auth publisher: %w", err)
		}

		controllerpublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats controller publisher: %w", err)
		}
	case "redis":
		serviceSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		authSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		controllerSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		servicePublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		authPublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		controllerPublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		if cfg.Telemetry.Enabled {
			if err := serviceSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging service subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := authSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging auth subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := controllerSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging controller subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := servicePublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging service publisher redis manager: set telemetry manager: %w", err)
			}
			if err := authPublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging auth publisher redis manager: set telemetry manager: %w", err)
			}
			if err := controllerPublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging controller publisher redis manager: set telemetry manager: %w", err)
			}
		}

		servicesubscriber, err = redissub.New(
			opts.Name,
			redissub.WithClient(
				serviceSubscriberManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis service subscriber: %w", err)
		}

		authsubscriber, err = redissub.New(
			uuid.NewString(),
			redissub.WithClient(
				authSubscriberManager.Client(),
			),
			redissub.WithOldestId("$"),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis auth subscriber: %w", err)
		}

		controllersubscriber, err = redissub.New(
			uuid.NewString(),
			redissub.WithClient(
				controllerSubscriberManager.Client(),
			),
			redissub.WithOldestId("$"),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis controller subscriber: %w", err)
		}

		servicepublisher, err = redispub.New(
			redispub.WithClient(
				servicePublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis service publisher: %w", err)
		}

		authpublisher, err = redispub.New(
			redispub.WithClient(
				authPublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis auth publisher: %w", err)
		}

		controllerpublisher, err = redispub.New(
			redispub.WithClient(
				controllerPublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis controller publisher: %w", err)
		}
	default:
		return nil, fmt.Errorf("messaging transport not implemented: %s", cfg.Messaging.Transport)
	}

	service, err := messaging.New(
		messaging.WithSubscriber(servicesubscriber),
		messaging.WithPublisher(servicepublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging service manager: %w", err)
	}

	auth, err := messaging.New(
		messaging.WithSubscriber(authsubscriber),
		messaging.WithPublisher(authpublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging auth manager: %w", err)
	}

	controller, err := messaging.New(
		messaging.WithSubscriber(controllersubscriber),
		messaging.WithPublisher(controllerpublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging controller manager: %w", err)
	}

	if cfg.Telemetry.Enabled {
		service.SetTelemetryManager(telemetryManager)
		auth.SetTelemetryManager(telemetryManager)
		controller.SetTelemetryManager(telemetryManager)
	}

	return &messmanager{
		service:    service,
		auth:       auth,
		controller: controller,
	}, nil
}

func newGRPCServerManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
	authInterceptor authgrpcinterceptor.Interceptor,
	controllerInterceptor controllergrpcinterceptor.Interceptor,
) (grpcserver.Manager, error) {
	manager, err := grpcserver.New(
		grpcserver.WithListenerOptions(
			grpcserverlistener.WithHostname(cfg.GRPCServer.Host),
			grpcserverlistener.WithPort(cfg.GRPCServer.Port),
		),
		grpcserver.WithCoreOptions(
			grpcservercore.WithSharedWriteBuffer(cfg.GRPCServer.SharedWriteBuffer),
			grpcservercore.WithWriteBufferSize(cfg.GRPCServer.WriteBufferSize),
			grpcservercore.WithReadBufferSize(cfg.GRPCServer.ReadBufferSize),
			grpcservercore.WithInitialWindowSize(cfg.GRPCServer.InitialWindowSize),
			grpcservercore.WithInitialConnWindowSize(cfg.GRPCServer.InitialConnWindowSize),
			grpcservercore.WithKeepaliveParams(
				keepalive.ServerParameters{
					MaxConnectionIdle:     cfg.GRPCServer.KeepaliveMaxConnectionIdle,
					MaxConnectionAge:      cfg.GRPCServer.KeepaliveMaxConnectionAge,
					MaxConnectionAgeGrace: cfg.GRPCServer.KeepaliveMaxConnectionAgeGrace,
					Time:                  cfg.GRPCServer.KeepaliveTime,
					Timeout:               cfg.GRPCServer.KeepaliveTimeout,
				},
			),
			grpcservercore.WithKeepaliveEnforcementPolicy(
				keepalive.EnforcementPolicy{
					MinTime:             cfg.GRPCServer.KeepaliveEnforcementPolicyMinTime,
					PermitWithoutStream: cfg.GRPCServer.KeepaliveEnforcementPolicyPermitWithoutStream,
				},
			),
			grpcservercore.WithMaxRecvMsgSize(cfg.GRPCServer.MaxRecvMsgSize),
			grpcservercore.WithMaxSendMsgSize(cfg.GRPCServer.MaxSendMsgSize),
			grpcservercore.WithMaxConcurrentStreams(cfg.GRPCServer.MaxConcurrentStreams),
			grpcservercore.WithChainUnaryInterceptor(
				grpcserver.UnaryRecoveryInterceptor,
				grpcserver.UnaryClientInfoInterceptor,
				grpcserver.UnaryDomainInterceptor(cfg.Service.Name),
				grpcserver.UnaryTelemetryInterceptor(telemetryManager),
				grpcserver.UnaryLoggingInterceptor,
				grpcserver.UnaryErrorsInterceptor,
				controllerInterceptor.UnaryHandle,
				authInterceptor.UnaryHandle,
			),
			grpcservercore.WithChainStreamInterceptor(
				grpcserver.StreamRecoveryInterceptor,
				grpcserver.StreamContextInterceptor,
				grpcserver.StreamDomainInterceptor(cfg.Service.Name),
				grpcserver.StreamTelemetryInterceptor(telemetryManager),
				grpcserver.StreamLoggingInterceptor,
				grpcserver.StreamErrorsInterceptor,
				controllerInterceptor.StreamHandle,
				authInterceptor.StreamHandle,
			),
			grpcservercore.WithConnectionTimeout(cfg.GRPCServer.ConnectionTimeout),
			grpcservercore.WithMaxHeaderListSize(DefaultGRPCServerMaxHeaderListSize),
			grpcservercore.WithHeaderTableSize(cfg.GRPCServer.HeaderTableSize),
			grpcservercore.WithNumStreamWorkers(cfg.GRPCServer.NumStreamWorkers),
			grpcservercore.WithWaitForHandlers(DefaultGRPCServerWaitForHandlers),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init grpc server: %w", err)
	}

	// Enable reflection
	if cfg.GRPCServer.Reflection {
		manager.EnableReflection()
	}

	return manager, nil
}

func newGRPCHealthServer(
	grpcServerManager grpcserver.Manager,
) (*health.Server, error) {
	server := health.NewServer()

	healthpb.RegisterHealthServer(
		grpcServerManager.Core(),
		server,
	)

	server.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)

	return server, nil
}

// Controller

func newControllerClientWorker(
	cfg *Config,
	opts *Options,
	telemetryManager telemetry.Manager,
) (controllerclientworker.Worker, error) {
	// Create client manager
	clientManager, err := grpcclient.New(
		cfg.Controller.Server,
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
		return nil, fmt.Errorf("new controller instances grpc client manager: %w", err)
	}

	// Create client worker
	clientWorker, err := controllerclientworker.Init(
		&controllerclientworker.Options{
			ClientManager: clientManager,
			Token:         cfg.Controller.Token,
			Name:          opts.Name,
			Version:       opts.Version,
			ServiceDescriptors: []protoreflect.FileDescriptor{
				challengeservicev1.File_microcore_challenge_service_v1_challenges_proto,
			},
			Host:     cfg.Controller.InstranceAdverise.Host,
			Port:     cfg.Controller.InstranceAdverise.Port,
			System:   false,
			Platform: true,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init controller client worker: %w", err)
	}

	return clientWorker, nil
}

func newControllerInterceptorMethods(
	ctx context.Context,
	messmanager *messmanager,
) (controllergrpcinterceptormethods.Methods, error) {
	methods, err := controllergrpcinterceptormethods.Init(
		ctx,
		&controllergrpcinterceptormethods.Options{
			MessagingManager: messmanager.controller,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init controller grpc interceptor methods: %w", err)
	}

	return methods, nil
}

// Audit

func newAuditClient(
	cfg *Config,
	messmanager *messmanager,
) (auditclient.Client, error) {
	client, err := auditclient.Init(
		&auditclient.Options{
			MessagingManager: messmanager.service,
			ServiceToken:     cfg.Service.Token,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init audit client %w", err)
	}

	return client, nil
}

// Auth

func newAuthTokensLocalCache(
	redisManager redis.Manager,
) (tokenscachelocalop.Local, error) {
	adapter, err := tokenscachelocaloa.Init(
		&tokenscachelocaloa.Options{},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens local cache outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthTokensDistributedCache(
	redisManager redis.Manager,
) (tokenscachedistributedop.Distributed, error) {
	adapter, err := tokenscachedistributedoa.Init(
		&tokenscachedistributedoa.Options{
			RedisManager: redisManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens distributed cache outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthTokensProjection(
	ctx context.Context,
	messmanager *messmanager,
) (tokensprojectionop.Projection, error) {
	repository, err := tokensprojectionoa.Init(
		ctx,
		&tokensprojectionoa.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth tokens projection: %w", err)
	}
	return repository, nil
}

func newAuthTokensValidator(
	localCache tokenscachelocalop.Local,
	distrCache tokenscachedistributedop.Distributed,
	projection tokensprojectionop.Projection,
) (tokensvalidatorop.Validator, error) {
	adapter, err := tokensvalidatorjwtoa.Init(
		&tokensvalidatorjwtoa.Options{
			LocalCache: localCache,
			DistrCache: distrCache,
			Projection: projection,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens validator outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthAuthorizerRoles(
	ctx context.Context,
	messmanager *messmanager,
) (authroles.Roles, error) {
	roles, err := authroles.Init(
		ctx,
		&authroles.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer roles: %w", err)
	}
	return roles, nil
}

func newAuthAuthorizerPolicies(
	ctx context.Context,
	messmanager *messmanager,
) (authpolicies.Policies, error) {
	policies, err := authpolicies.Init(
		ctx,
		&authpolicies.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer policies: %w", err)
	}
	return policies, nil
}

func newAuthAuthorizer(
	validator tokensvalidatorop.Validator,
	authroles authroles.Roles,
	authpolicies authpolicies.Policies,
	telemetryManager telemetry.Manager,
) (authauthorizer.Authorizer, error) {
	authorizer, err := authauthorizer.Init(
		&authauthorizer.Options{
			Validator: validator,
			Roles:     authroles,
			Policies:  authpolicies,
			Telemetry: telemetryManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer: %w", err)
	}

	return authorizer, nil
}

// Outbound adapter

func newChallengesRepositoryOutboundAdapter(
	redisManager redis.Manager,
) (challengesrepoop.Repository, error) {
	adapter, err := challengesredisoa.Init(
		&challengesredisoa.Options{
			RedisManager: redisManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init challenges repository outbound adapter: %w", err)
	}
	return adapter, nil
}

// Service

func newChallengesService(
	cfg *Config,
	repository challengesrepoop.Repository,
	messmanager *messmanager,
) (challengesip.Challenges, error) {
	service, err := challengess.Init(
		&challengess.Options{
			Repository:   repository,
			Messaging:    messmanager.service,
			ServiceToken: cfg.Service.Token,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init challenges service: %w", err)
	}
	return service, nil
}

// GRPC handler

func newChallengesGRPCHandler(
	auditClient auditclient.Client,
	service challengesip.Challenges,
) (challengeservicev1.ChallengesServiceServer, error) {
	h, err := challengesgrpcv1a.Init(
		&challengesgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init challenges grpc handler: %w", err)
	}
	return h, nil
}

// GRPC interceptor

func newAuthGRPCInterceptor(
	authorizer authauthorizer.Authorizer,
) (authgrpcinterceptor.Interceptor, error) {
	interceptor, err := authgrpcinterceptor.Init(
		&authgrpcinterceptor.Options{
			Authorizer: authorizer,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth grpc interceptor: %w", err)
	}

	return interceptor, nil
}

func newControllerGRPCInterceptor(
	methods controllergrpcinterceptormethods.Methods,
) (controllergrpcinterceptor.Interceptor, error) {
	interceptor, err := controllergrpcinterceptor.Init(
		&controllergrpcinterceptor.Options{
			Methods: methods,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init controller grpc interceptor: %w", err)
	}

	return interceptor, nil
}

func newServer(
	config *Config,
	opts *Options,
	logger *slog.Logger,
	grpcServerManager grpcserver.Manager,
	grpcHealthServer *health.Server,
	controllerWorker controllerclientworker.Worker,
	// GRPC handlers
	challengesGRPCHandler challengeservicev1.ChallengesServiceServer,
) *Server {
	return &Server{
		Config:  config,
		Options: opts,
		Logger:  logger,
		Controller: &Controller{
			Worker: controllerWorker,
		},
		Transport: &Transport{
			GRPC: &GRPCTransport{
				ServerManager: grpcServerManager,
				HealthServer:  grpcHealthServer,
				Handler: &GRPCTransportHandler{
					Challenges: challengesGRPCHandler,
				},
			},
		},
	}
}
