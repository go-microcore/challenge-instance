// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package seed

import (
	"go.microcore.dev/runtime/config/env"
	"go.microcore.dev/runtime/shutdown"
)

const (
	// DefaultServiceName is the default name of the seed service.
	DefaultServiceName = "microcore.dev/service/challenge/seed"

	// DefaultServiceRoleID is the unique identifier for the system service role.
	DefaultServiceRoleID = "challenge-service"

	// DefaultServiceRoleName is the display name for the system service role.
	DefaultServiceRoleName = "Challenge service"

	// DefaultServiceRoleDesc provides a detailed description of the system service role.
	DefaultServiceRoleDesc = "A system service role required for the operation of the service.  " +
		"This role includes the minimal set of permissions necessary for the service to function correctly."

	// DefaultServiceTokenName is the unique name for the system service token.
	DefaultServiceTokenName = "challenge-service"

	// DefaultServiceTokenDesc provides a detailed description of the system service token.
	DefaultServiceTokenDesc = "A system token required for the service to operate. This token includes " +
		"the minimal set of permissions necessary for the service to function correctly. It is issued only " +
		"once, cannot be viewed again, and must be kept strictly confidential."

	// Telemetry

	// DefaultTelemetryEnabled is the default value for enabling telemetry.
	DefaultTelemetryEnabled = false

	// DefaultTelemetryServer is the default telemetry server address.
	DefaultTelemetryServer = "localhost:4317"

	// Auth

	// DefaultAuthServiceServer is the default auth service server endpoint.
	DefaultAuthServiceServer = "localhost:8080"

	// Notification

	// DefaultNotificationServiceServer is the default notification service
	// server endpoint.
	DefaultNotificationServiceServer = "localhost:8080"

	// DefaultNotificationServiceFolderName is the folder name for challenge-related
	// notification templates.
	DefaultNotificationServiceFolderName = "Challenge"

	// DefaultNotificationServiceFolderDesc is the description for the notification
	// template folder.
	DefaultNotificationServiceFolderDesc = "System catalog for managing emails of the Challenge microservice"

	// DefaultNotificationChallengeTemplateID is the internal name for the challenge
	// notification template id.
	DefaultNotificationChallengeTemplateID = "challenge-verification"

	// DefaultNotificationChallengeTemplateName is the internal name for the challenge
	// notification template name.
	DefaultNotificationChallengeTemplateName = "Challenge verification"

	// DefaultNotificationChallengeTemplateDesc is the description for the challenge
	// notification template.
	DefaultNotificationChallengeTemplateDesc = "Template for challenge verification"

	// DefaultNotificationChallengeTemplateEmailSubject is the email subject for
	// challenge template.
	DefaultNotificationChallengeTemplateEmailSubject = "Verification required"

	// DefaultNotificationChallengeTemplateEmailFrom is the sender email address for
	// system notifications.
	DefaultNotificationChallengeTemplateEmailFrom = "root@microcore.dev"

	// DefaultNotificationChallengeTemplateEmailName is the sender display name for
	// system notifications.
	DefaultNotificationChallengeTemplateEmailName = "Microcore"

	// DefaultNotificationChallengeTemplateTelegramParseMode is the telegram parse
	// mode for challenge template.
	DefaultNotificationChallengeTemplateTelegramParseMode = "HTML"
)

type (
	// Config defines the seed configuration.
	Config struct {
		Service       *ConfigService
		Telemetry     *TelemetryConfig
		Admin         *ConfigAdmin
		Auth          *ConfigAuth
		Notifications *ConfigNotifications
	}

	// ConfigService contains service configuration.
	ConfigService struct {
		Name      string
		RoleID    string
		RoleName  string
		RoleDesc  string
		TokenName string
		TokenDesc string
	}

	// TelemetryConfig defines the telemetry configuration.
	TelemetryConfig struct {
		Enabled bool
		Server  string
	}

	// ConfigAdmin contains admin configuration.
	ConfigAdmin struct {
		Token string
	}

	// ConfigAuth contains authentication configuration.
	ConfigAuth struct {
		ServiceServer string
	}

	// ConfigNotifications contains files configuration.
	ConfigNotifications struct {
		ServiceServer                      string
		ServiceFolderName                  string
		ServiceFolderDesc                  string
		ChallengeTemplateID                string
		ChallengeTemplateName              string
		ChallengeTemplateDesc              string
		ChallengeTemplateEmailSubject      string
		ChallengeTemplateEmailFrom         string
		ChallengeTemplateEmailName         string
		ChallengeTemplateTelegramParseMode string
	}
)

// NewConfig creates and validates a seed configuration.
//
//nolint:funlen // need ref
func NewConfig() (*Config, error) {
	var err error

	config := &Config{
		Service: &ConfigService{
			Name: env.StrDefault(
				"SERVICE_NAME",
				DefaultServiceName,
			),
			RoleID: env.StrDefault(
				"SERVICE_ROLE_ID",
				DefaultServiceRoleID,
			),
			RoleName: env.StrDefault(
				"SERVICE_ROLE_NAME",
				DefaultServiceRoleName,
			),
			RoleDesc: env.StrDefault(
				"SERVICE_ROLE_DESC",
				DefaultServiceRoleDesc,
			),
			TokenName: env.StrDefault(
				"SERVICE_TOKEN_NAME",
				DefaultServiceTokenName,
			),
			TokenDesc: env.StrDefault(
				"SERVICE_TOKEN_DESC",
				DefaultServiceTokenDesc,
			),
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
		Admin: &ConfigAdmin{
			Token: "",
		},
		Auth: &ConfigAuth{
			ServiceServer: env.StrDefault(
				"AUTH_SERVICE_SERVER",
				DefaultAuthServiceServer,
			),
		},
		Notifications: &ConfigNotifications{
			ServiceServer: env.StrDefault(
				"NOTIFICATION_SERVICE_SERVER",
				DefaultNotificationServiceServer,
			),
			ServiceFolderName: env.StrDefault(
				"NOTIFICATION_SERVICE_FOLDER_NAME",
				DefaultNotificationServiceFolderName,
			),
			ServiceFolderDesc: env.StrDefault(
				"NOTIFICATION_SERVICE_FOLDER_DESC",
				DefaultNotificationServiceFolderDesc,
			),
			ChallengeTemplateID: env.StrDefault(
				"NOTIFICATION_CHALLENGE_TEMPLATE_ID",
				DefaultNotificationChallengeTemplateID,
			),
			ChallengeTemplateName: env.StrDefault(
				"NOTIFICATION_CHALLENGE_TEMPLATE_NAME",
				DefaultNotificationChallengeTemplateName,
			),
			ChallengeTemplateDesc: env.StrDefault(
				"NOTIFICATION_CHALLENGE_TEMPLATE_DESC",
				DefaultNotificationChallengeTemplateDesc,
			),
			ChallengeTemplateEmailSubject: env.StrDefault(
				"NOTIFICATION_CHALLENGE_TEMPLATE_EMAIL_SUBJECT",
				DefaultNotificationChallengeTemplateEmailSubject,
			),
			ChallengeTemplateEmailFrom: env.StrDefault(
				"NOTIFICATION_CHALLENGE_TEMPLATE_EMAIL_FROM",
				DefaultNotificationChallengeTemplateEmailFrom,
			),
			ChallengeTemplateEmailName: env.StrDefault(
				"NOTIFICATION_CHALLENGE_TEMPLATE_EMAIL_NAME",
				DefaultNotificationChallengeTemplateEmailName,
			),
			ChallengeTemplateTelegramParseMode: env.StrDefault(
				"NOTIFICATION_CHALLENGE_TEMPLATE_TELEGRAM_PARSE_MODE",
				DefaultNotificationChallengeTemplateTelegramParseMode,
			),
		},
	}

	// Admin token

	if config.Admin.Token, err = env.Str("ADMIN_TOKEN"); err != nil {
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
