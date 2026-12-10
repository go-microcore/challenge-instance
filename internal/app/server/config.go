// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"strings"
	"time"

	"go.microcore.dev/runtime/config/env"
	"go.microcore.dev/runtime/shutdown"
)

const (
	// DefaultServiceName is the default name of the service.
	DefaultServiceName = "microcore.dev/service/challenge/server"

	// DefaultControllerInstanceAdvertisePort is the default controller instance advertise port.
	DefaultControllerInstanceAdvertisePort = 8080

	// Telemetry

	// DefaultTelemetryEnabled is the default value for enabling telemetry.
	DefaultTelemetryEnabled = false

	// DefaultTelemetryServer is the default telemetry server address.
	DefaultTelemetryServer = "localhost:4317"

	// Messaging

	// DefaultMessagingTransport is the default messaging transport.
	DefaultMessagingTransport = "redis"

	// Kafka

	// DefaultKafkaBrokers is the default Kafka brokers.
	DefaultKafkaBrokers = "localhost:9092"

	// Nats

	// DefaultNatsURL is the default NATS URL.
	DefaultNatsURL = "localhost:4222"

	// Redis

	// DefaultRedisAddr is the default Redis address.
	DefaultRedisAddr = "localhost:6379"

	// DefaultRedisPassword is the default Redis password.
	DefaultRedisPassword = "password"

	// DefaultRedisDB is the default Redis database number.
	DefaultRedisDB = 0

	// GRPC server

	// DefaultGRPCServerHost is the default host to bind the server.
	DefaultGRPCServerHost = "0.0.0.0"

	// DefaultGRPCServerPort is the default port to bind the server.
	DefaultGRPCServerPort = "8080"

	// DefaultGRPCServerReflection is the default reflection state.
	DefaultGRPCServerReflection = false

	// DefaultGRPCServerSharedWriteBuffer is the default shared write buffer
	// state.
	DefaultGRPCServerSharedWriteBuffer = true

	// DefaultGRPCServerWriteBufferSize is the default write buffer size in
	// bytes.
	DefaultGRPCServerWriteBufferSize = 32 * 1024 // 32KB

	// DefaultGRPCServerReadBufferSize is the default read buffer size in bytes.
	DefaultGRPCServerReadBufferSize = 32 * 1024 // 32KB

	// DefaultGRPCServerInitialWindowSize is the default initial window size in
	// bytes.
	DefaultGRPCServerInitialWindowSize = 64 * 1024 // 64KB

	// DefaultGRPCServerInitialConnWindowSize is the default initial connection
	// window size in bytes.
	DefaultGRPCServerInitialConnWindowSize = 64 * 1024 // 64KB

	// DefaultGRPCServerKeepaliveMaxConnectionIdle is the default maximum connection
	// idle time before sending a keepalive ping.
	DefaultGRPCServerKeepaliveMaxConnectionIdle = 10 * time.Minute

	// DefaultGRPCServerKeepaliveMaxConnectionAge is the default maximum connection
	// age before sending a keepalive ping.
	DefaultGRPCServerKeepaliveMaxConnectionAge = 30 * time.Minute

	// DefaultGRPCServerKeepaliveMaxConnectionAgeGrace is the default maximum
	// connection age grace time before forcefully closing the connection.
	DefaultGRPCServerKeepaliveMaxConnectionAgeGrace = 30 * time.Second

	// DefaultGRPCServerKeepaliveTime is the default time after which if the
	// server doesn't see any activity it pings the client to see if the transport is still alive.
	DefaultGRPCServerKeepaliveTime = 2 * time.Minute

	// DefaultGRPCServerKeepaliveTimeout is the default time after having pinged
	// for keepalive check, the server waits for a duration of Timeout and if no
	// activity is seen even after that the connection is closed.
	DefaultGRPCServerKeepaliveTimeout = 10 * time.Second

	// DefaultGRPCServerKeepaliveEnforcementPolicyMinTime is the default minimum
	// amount of time a client should wait before sending a keepalive ping.
	DefaultGRPCServerKeepaliveEnforcementPolicyMinTime = 1 * time.Minute

	// DefaultGRPCServerKeepaliveEnforcementPolicyPermitWithoutStream is the
	// default value for whether the server allows keepalive pings even when there are no active streams(RPCs).
	DefaultGRPCServerKeepaliveEnforcementPolicyPermitWithoutStream = true

	// DefaultGRPCServerMaxRecvMsgSize is the default maximum message size
	// in bytes that the server can receive.
	DefaultGRPCServerMaxRecvMsgSize = 1 * 1024 * 1024 // 1MB

	// DefaultGRPCServerMaxSendMsgSize is the default maximum message size
	// in bytes that the server can send.
	DefaultGRPCServerMaxSendMsgSize = 2 * 1024 * 1024 // 2MB

	// DefaultGRPCServerMaxConcurrentStreams is the default maximum number
	// of concurrent streams that the server can handle.
	DefaultGRPCServerMaxConcurrentStreams = 200

	// DefaultGRPCServerConnectionTimeout is the default connection timeout
	// duration.
	DefaultGRPCServerConnectionTimeout = 10 * time.Second

	// DefaultGRPCServerMaxHeaderListSize is the default maximum size of
	// the header list in bytes.
	DefaultGRPCServerMaxHeaderListSize = 16 * 1024 // 16KB

	// DefaultGRPCServerHeaderTableSize is the default size of the header
	// table in bytes.
	DefaultGRPCServerHeaderTableSize = 4 * 1024 // 4KB

	// DefaultGRPCServerNumStreamWorkers is the default number of stream
	// workers to process incoming streams.
	DefaultGRPCServerNumStreamWorkers = 0

	// DefaultGRPCServerWaitForHandlers is the default value for whether the
	// server should wait for handlers to complete before shutting down.
	DefaultGRPCServerWaitForHandlers = true
)

type (
	// Config defines the server configuration.
	Config struct {
		Service    *ConfigService
		Controller *ControllerConfig
		Telemetry  *TelemetryConfig
		Kafka      *KafkaConfig
		Nats       *NatsConfig
		Redis      *RedisConfig
		Messaging  *MessagingConfig
		GRPCServer *GRPCServerConfig
	}

	// ConfigService contains service configuration.
	ConfigService struct {
		Name  string
		Token string
	}

	// ControllerConfig defines the controller configuration.
	ControllerConfig struct {
		Server            string
		Token             string
		InstranceAdverise *ControllerInstranceAdveriseConfig
	}

	// ControllerInstranceAdveriseConfig defines the controller instrance adverise configuration.
	ControllerInstranceAdveriseConfig struct {
		Host string
		Port uint32
	}

	// TelemetryConfig defines the telemetry configuration.
	TelemetryConfig struct {
		Enabled bool
		Server  string
	}

	// RedisConfig defines the Redis configuration.
	RedisConfig struct {
		Addr     string
		Password string
		DB       int
	}

	// MessagingConfig defines the messaging configuration.
	MessagingConfig struct {
		Transport string
	}

	// KafkaConfig defines the Kafka configuration.
	KafkaConfig struct {
		Brokers []string
	}

	// NatsConfig defines the NATS configuration.
	NatsConfig struct {
		URL string
	}

	// GRPCServerConfig defines the GRPC server configuration.
	GRPCServerConfig struct {
		Host                                          string
		Port                                          string
		Reflection                                    bool
		SharedWriteBuffer                             bool
		WriteBufferSize                               int
		ReadBufferSize                                int
		InitialWindowSize                             int32
		InitialConnWindowSize                         int32
		KeepaliveMaxConnectionIdle                    time.Duration
		KeepaliveMaxConnectionAge                     time.Duration
		KeepaliveMaxConnectionAgeGrace                time.Duration
		KeepaliveTime                                 time.Duration
		KeepaliveTimeout                              time.Duration
		KeepaliveEnforcementPolicyMinTime             time.Duration
		KeepaliveEnforcementPolicyPermitWithoutStream bool
		MaxRecvMsgSize                                int
		MaxSendMsgSize                                int
		MaxConcurrentStreams                          uint32
		ConnectionTimeout                             time.Duration
		HeaderTableSize                               uint32
		NumStreamWorkers                              uint32
	}
)

// NewConfig creates and validates a server configuration.
func NewConfig() (*Config, error) {
	var err error

	config := &Config{
		Service: &ConfigService{
			Name: env.StrDefault(
				"SERVICE_NAME",
				DefaultServiceName,
			),
			Token: "",
		},
		Controller: &ControllerConfig{
			Server: "",
			Token:  "",
			InstranceAdverise: &ControllerInstranceAdveriseConfig{
				Host: "",
				Port: env.Uint32Default(
					"CONTROLLER_INSTANCE_ADVERTISE_PORT",
					DefaultControllerInstanceAdvertisePort,
				),
			},
		},
		Telemetry: &TelemetryConfig{
			Enabled: env.BoolDefault(
				"TELEMETRY_ENABLED",
				DefaultTelemetryEnabled,
			),
			Server: env.StrDefault(
				"TELEMETRY_SERVER",
				DefaultTelemetryServer,
			),
		},
		Kafka: &KafkaConfig{
			Brokers: strings.Split(env.StrDefault(
				"KAFKA_BROKERS",
				DefaultKafkaBrokers,
			), ","),
		},
		Nats: &NatsConfig{
			URL: env.StrDefault(
				"NATS_URL",
				DefaultNatsURL,
			),
		},
		Redis: &RedisConfig{
			Addr: env.StrDefault(
				"REDIS_ADDR",
				DefaultRedisAddr,
			),
			Password: env.StrDefault(
				"REDIS_PASSWORD",
				DefaultRedisPassword,
			),
			DB: env.IntDefault(
				"REDIS_DB",
				DefaultRedisDB,
			),
		},
		Messaging: &MessagingConfig{
			Transport: env.StrDefault(
				"MESSAGING_TRANSPORT",
				DefaultMessagingTransport,
			),
		},
		GRPCServer: &GRPCServerConfig{
			Host: env.StrDefault(
				"GRPC_SERVER_HOST",
				DefaultGRPCServerHost,
			),
			Port: env.StrDefault(
				"GRPC_SERVER_PORT",
				DefaultGRPCServerPort,
			),
			Reflection: env.BoolDefault(
				"GRPC_SERVER_REFLECTION",
				DefaultGRPCServerReflection,
			),
			SharedWriteBuffer: env.BoolDefault(
				"GRPC_SERVER_SHARED_WRITE_BUFFER",
				DefaultGRPCServerSharedWriteBuffer,
			),
			WriteBufferSize: env.IntDefault(
				"GRPC_SERVER_WRITE_BUFFER_SIZE",
				DefaultGRPCServerWriteBufferSize,
			),
			ReadBufferSize: env.IntDefault(
				"GRPC_SERVER_READ_BUFFER_SIZE",
				DefaultGRPCServerReadBufferSize,
			),
			InitialWindowSize: env.Int32Default(
				"GRPC_SERVER_INITIAL_WINDOW_SIZE",
				DefaultGRPCServerInitialWindowSize,
			),
			InitialConnWindowSize: env.Int32Default(
				"GRPC_SERVER_INITIAL_CONN_WINDOW_SIZE",
				DefaultGRPCServerInitialConnWindowSize,
			),
			KeepaliveMaxConnectionIdle: env.DurDefault(
				"GRPC_SERVER_KEEPALIVE_MAX_CONNECTION_IDLE",
				DefaultGRPCServerKeepaliveMaxConnectionIdle,
			),
			KeepaliveMaxConnectionAge: env.DurDefault(
				"GRPC_SERVER_KEEPALIVE_MAX_CONNECTION_AGE",
				DefaultGRPCServerKeepaliveMaxConnectionAge,
			),
			KeepaliveMaxConnectionAgeGrace: env.DurDefault(
				"GRPC_SERVER_KEEPALIVE_MAX_CONNECTION_AGE_GRACE",
				DefaultGRPCServerKeepaliveMaxConnectionAgeGrace,
			),
			KeepaliveTime: env.DurDefault(
				"GRPC_SERVER_KEEPALIVE_TIME",
				DefaultGRPCServerKeepaliveTime,
			),
			KeepaliveTimeout: env.DurDefault(
				"GRPC_SERVER_KEEPALIVE_TIMEOUT",
				DefaultGRPCServerKeepaliveTimeout,
			),
			KeepaliveEnforcementPolicyMinTime: env.DurDefault(
				"GRPC_SERVER_KEEPALIVE_ENFORCEMENT_POLICY_MIN_TIME",
				DefaultGRPCServerKeepaliveEnforcementPolicyMinTime,
			),
			KeepaliveEnforcementPolicyPermitWithoutStream: env.BoolDefault(
				"GRPC_SERVER_KEEPALIVE_ENFORCEMENT_POLICY_PERMIT_WITHOUT_STREAM",
				DefaultGRPCServerKeepaliveEnforcementPolicyPermitWithoutStream,
			),
			MaxRecvMsgSize: env.IntDefault(
				"GRPC_SERVER_MAX_RECV_MSG_SIZE",
				DefaultGRPCServerMaxRecvMsgSize,
			),
			MaxSendMsgSize: env.IntDefault(
				"GRPC_SERVER_MAX_SEND_MSG_SIZE",
				DefaultGRPCServerMaxSendMsgSize,
			),
			MaxConcurrentStreams: env.Uint32Default(
				"GRPC_SERVER_MAX_CONCURRENT_STREAMS",
				DefaultGRPCServerMaxConcurrentStreams,
			),
			ConnectionTimeout: env.DurDefault(
				"GRPC_SERVER_CONNECTION_TIMEOUT",
				DefaultGRPCServerConnectionTimeout,
			),
			HeaderTableSize: env.Uint32Default(
				"GRPC_SERVER_HEADER_TABLE_SIZE",
				DefaultGRPCServerHeaderTableSize,
			),
			NumStreamWorkers: env.Uint32Default(
				"GRPC_SERVER_NUM_STREAM_WORKERS",
				DefaultGRPCServerNumStreamWorkers,
			),
		},
	}

	if config.Service.Token, err = env.Str("SERVICE_TOKEN"); err != nil {
		return nil, newConfigError(err)
	}

	if config.Controller.Server, err = env.Str("CONTROLLER_SERVER"); err != nil {
		return nil, newConfigError(err)
	}

	if config.Controller.Token, err = env.Str("CONTROLLER_TOKEN"); err != nil {
		return nil, newConfigError(err)
	}

	if config.Controller.InstranceAdverise.Host, err = env.Str("CONTROLLER_INSTANCE_ADVERTISE_HOST"); err != nil {
		return nil, newConfigError(err)
	}

	return config, nil
}

// newConfigError wraps a configuration error as a shutdown exit reason.
func newConfigError(err error) error {
	return shutdown.NewExitReason(
		shutdown.ExitConfigError,
		err,
	)
}
