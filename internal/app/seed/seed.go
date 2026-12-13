// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package seed

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	authcommonv1 "go.microcore.dev/auth-contract/gen/microcore/auth/common/v1"
	authservicev1 "go.microcore.dev/auth-contract/gen/microcore/auth/service/v1"
	authsdkpolicies "go.microcore.dev/auth-sdk/policies"
	challengeservicev1 "go.microcore.dev/challenge-contract/gen/microcore/challenge/service/v1"
	notificationservicev1 "go.microcore.dev/notification-contract/gen/microcore/notification/service/v1"
	rerrors "go.microcore.dev/runtime/errors"
	"go.microcore.dev/runtime/shutdown"
	"go.microcore.dev/runtime/transport/grpc"
	"golang.org/x/term"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

const (
	outputFileDirPerm = 0o755
	outputFilePerm    = 0o600

	noServiceToken = "(no service token created)"
)

//go:embed templates/verification/email/html.gohtml
var emailVerificationHTML string

//go:embed templates/verification/email/text.tmpl
var emailVerificationText string

//go:embed templates/verification/telegram/text.tmpl
var telegramVerificationText string

// ErrInvalidServiceTokenOutput signals that the provided service token output option is invalid.
var ErrInvalidServiceTokenOutput = errors.New("invalid service token output value")

type (
	// Seed represents a seed application.
	Seed struct {
		Options             *Options
		Config              *Config
		Logger              *slog.Logger
		AuthService         *AuthService
		NotificationService *NotificationService
		AuthSDKPolicies     authsdkpolicies.Policies
		// Templates
		outputTokenTpl *template.Template
	}

	// AuthService defines auth service options.
	AuthService struct {
		Roles    authservicev1.RolesServiceClient
		Tokens   authservicev1.TokensServiceClient
		Policies authservicev1.PoliciesServiceClient
	}

	// NotificationService defines notification service options.
	NotificationService struct {
		Templates notificationservicev1.TemplatesServiceClient
	}

	// Options defines seed primary options.
	Options struct {
		Name   string
		Output *OutputOptions
	}

	// OutputOptions configures output behavior for the seed.
	OutputOptions struct {
		JSON         bool
		JSONPretty   bool
		Quiet        bool
		ServiceToken string
		Stdout       io.Writer
	}

	// OutputConfig holds writers for outputting sensitive data.
	OutputConfig struct {
		ServiceTokenWriter io.Writer
	}

	// OutputData contains generated output data.
	OutputData struct {
		ServiceToken string `json:"serviceToken"`
	}

	outputTokenData struct {
		Sep   string
		Token string
	}
)

// Run executes the seed application.
//
//nolint:funlen,dupl,cyclop // need ref
func (s *Seed) Run(ctx context.Context) error {
	// Set output token tpl
	s.SetOutputTokenTpl()

	// Output config
	outputConfig, err := s.OutputConfig(ctx)
	if err != nil {
		return fmt.Errorf("output config: %w", err)
	}

	// Create auth policies
	if err := s.CreateAuthPolicies(ctx); err != nil {
		return fmt.Errorf("create auth policies: %w", err)
	}

	// Create service role
	if err := s.CreateServiceRole(ctx); err != nil {
		return fmt.Errorf("create service role: %w", err)
	}

	// Create service role rules
	if err := s.CreateServiceRoleRules(ctx); err != nil {
		return fmt.Errorf("create service role rules: %w", err)
	}

	// Create challenge notification folder
	if err := s.CreateChallengeNotificationFolder(ctx); err != nil {
		return fmt.Errorf("create challenge notification folder: %w", err)
	}

	// Get challenge notification folder
	templateFolder, err := s.GetChallengeNotificationFolder(ctx)
	if err != nil {
		return fmt.Errorf("get challenge notification folder: %w", err)
	}

	// Create verification template
	if err := s.CreateVerificationTemplate(
		ctx,
		templateFolder.GetId(),
	); err != nil {
		return fmt.Errorf("create verification template: %w", err)
	}

	// Create verification email template
	if err := s.CreateVerificationEmailTemplate(ctx); err != nil {
		return fmt.Errorf("create verification email template: %w", err)
	}

	// Create verification telegram template
	if err := s.CreateVerificationTelegramTemplate(ctx); err != nil {
		return fmt.Errorf("create verification telegram template: %w", err)
	}

	// Create service token
	serviceToken, err := s.CreateServiceToken(ctx)
	if err != nil {
		return fmt.Errorf("create service token: %w", err)
	}

	// Output
	if err := s.Output(
		outputConfig,
		&OutputData{
			ServiceToken: serviceToken,
		},
	); err != nil {
		return fmt.Errorf("output exec: %w", err)
	}

	s.Logger.InfoContext(ctx, "seed completed")

	return nil
}

// CreateAuthPolicies creates the auth policies if it does not exist.
func (s *Seed) CreateAuthPolicies(ctx context.Context) error {
	methods, err := s.AuthSDKPolicies.ParsePolicies(
		s.Options.Name,
		[]*descriptorpb.FileDescriptorProto{
			protodesc.ToFileDescriptorProto(challengeservicev1.File_microcore_challenge_service_v1_challenges_proto),
		},
	)
	if err != nil {
		return fmt.Errorf("parse proto: %w", err)
	}

	for _, data := range methods {
		var rErr rerrors.Error
		if res, err := s.AuthService.Policies.CreatePolicy(
			s.newOutgoingContext(ctx),
			&authservicev1.CreatePolicyRequest{
				Service:    data.Service,
				Namespace:  data.Namespace,
				Resource:   data.Resource,
				Action:     data.Action,
				Access:     authcommonv1.PolicyAccess(authcommonv1.PolicyAccess_value[string(data.Access)]),
				RequireMfa: authcommonv1.PolicyRequireMfa(authcommonv1.PolicyRequireMfa_value[string(data.RequireMFA)]),
				TokenType:  authcommonv1.PolicyTokenType(authcommonv1.PolicyTokenType_value[string(data.TokenType)]),
			},
		); err == nil {
			s.Logger.InfoContext(
				ctx,
				"policy created",
				slog.String("id", res.GetPolicy().GetId()),
				slog.String("service", res.GetPolicy().GetService()),
				slog.String("namespace", res.GetPolicy().GetNamespace()),
				slog.String("resource", res.GetPolicy().GetResource()),
				slog.String("action", res.GetPolicy().GetAction()),
				slog.String("access", res.GetPolicy().GetAccess().String()),
				slog.String("require_mfa", res.GetPolicy().GetRequireMfa().String()),
				slog.String("token_type", res.GetPolicy().GetTokenType().String()),
			)
		} else if errors.As(grpc.ParseError(err), &rErr) && errors.Is(rErr, rerrors.ErrAlreadyExists) {
			s.Logger.WarnContext(
				ctx,
				"policy exist",
				slog.String("service", data.Service),
				slog.String("namespace", data.Namespace),
				slog.String("resource", data.Resource),
				slog.String("action", data.Action),
				slog.String("access", string(data.Access)),
				slog.String("require_mfa", string(data.RequireMFA)),
				slog.String("token_type", string(data.TokenType)),
			)
		} else {
			return fmt.Errorf("create: %w", err)
		}
	}

	return nil
}

// CreateServiceRole creates the service role if it does not exist.
func (s *Seed) CreateServiceRole(ctx context.Context) error {
	var rErr rerrors.Error
	if _, err := s.AuthService.Roles.CreateRole(
		s.newOutgoingContext(ctx),
		&authservicev1.CreateRoleRequest{
			Id:          s.Config.Service.RoleID,
			Name:        s.Config.Service.RoleName,
			Description: s.Config.Service.RoleDesc,
			IsSystem:    true,
			IsService:   true,
		},
	); err == nil {
		s.Logger.InfoContext(
			ctx,
			"service role created",
			slog.String("id", s.Config.Service.RoleID),
			slog.String("name", s.Config.Service.RoleName),
			slog.String("description", s.Config.Service.RoleDesc),
			slog.Bool("system_flag", true),
			slog.Bool("service_flag", true),
		)
	} else if errors.As(grpc.ParseError(err), &rErr) && errors.Is(rErr, rerrors.ErrAlreadyExists) {
		s.Logger.WarnContext(
			ctx,
			"service role exist",
			slog.String("id", s.Config.Service.RoleID),
			slog.String("name", s.Config.Service.RoleName),
			slog.String("description", s.Config.Service.RoleDesc),
			slog.Bool("system_flag", true),
			slog.Bool("service_flag", true),
		)
	} else {
		return fmt.Errorf("create: %w", err)
	}

	return nil
}

// CreateServiceRoleRules configures access rules for the internal service role.
func (s *Seed) CreateServiceRoleRules(ctx context.Context) error {
	for _, rule := range []*authservicev1.CreateRuleRequest{
		// Notification
		{
			RoleId:    s.Config.Service.RoleID,
			Service:   "Notification",
			Namespace: "Delivery",
			Resource:  "Email",
			Action:    "Send",
		},
		{
			RoleId:    s.Config.Service.RoleID,
			Service:   "Notification",
			Namespace: "Delivery",
			Resource:  "Telegram",
			Action:    "Send",
		},
		// Audit
		{
			RoleId:    s.Config.Service.RoleID,
			Service:   "Audit",
			Namespace: "Logs",
			Resource:  "Log",
			Action:    "Create",
		},
	} {
		var rErr rerrors.Error
		if _, err := s.AuthService.Roles.CreateRule(
			s.newOutgoingContext(ctx),
			rule,
		); err == nil {
			s.Logger.InfoContext(
				ctx,
				"role rule created",
				slog.String("role", rule.GetRoleId()),
				slog.String("service", rule.GetService()),
				slog.String("namespace", rule.GetNamespace()),
				slog.String("resource", rule.GetResource()),
				slog.String("action", rule.GetAction()),
			)
		} else if errors.As(grpc.ParseError(err), &rErr) && errors.Is(rErr, rerrors.ErrAlreadyExists) {
			s.Logger.WarnContext(
				ctx,
				"role rule exist",
				slog.String("role", rule.GetRoleId()),
				slog.String("service", rule.GetService()),
				slog.String("namespace", rule.GetNamespace()),
				slog.String("resource", rule.GetResource()),
				slog.String("action", rule.GetAction()),
			)
		} else {
			return fmt.Errorf("create: %w", err)
		}
	}

	return nil
}

// CreateChallengeNotificationFolder creates the system folder for notification if it does not exist.
func (s *Seed) CreateChallengeNotificationFolder(ctx context.Context) error {
	var rErr rerrors.Error
	if _, err := s.NotificationService.Templates.CreateFolder(
		s.newOutgoingContext(ctx),
		&notificationservicev1.CreateFolderRequest{
			ParentId:    nil,
			Name:        s.Config.Notifications.ServiceFolderName,
			Description: s.Config.Notifications.ServiceFolderDesc,
			IsSystem:    true,
		},
	); err == nil {
		s.Logger.InfoContext(
			ctx,
			"challenge notification folder created",
			slog.String("name", s.Config.Notifications.ServiceFolderName),
			slog.String("description", s.Config.Notifications.ServiceFolderDesc),
			slog.Bool("is_system", true),
		)
	} else if errors.As(grpc.ParseError(err), &rErr) && errors.Is(rErr, rerrors.ErrAlreadyExists) {
		s.Logger.WarnContext(
			ctx,
			"challenge notifications folder exist",
			slog.String("name", s.Config.Notifications.ServiceFolderName),
			slog.String("description", s.Config.Notifications.ServiceFolderDesc),
			slog.Bool("is_system", true),
		)
	} else {
		return fmt.Errorf("create: %w", err)
	}

	return nil
}

// GetChallengeNotificationFolder get the system folder for notification.
func (s *Seed) GetChallengeNotificationFolder(ctx context.Context) (*notificationservicev1.Folder, error) {
	folder, err := s.NotificationService.Templates.SearchFolders(
		s.newOutgoingContext(ctx),
		&notificationservicev1.SearchFoldersRequest{
			ParentId: nil,
			Name:     []string{s.Config.Notifications.ServiceFolderName},
			IsSystem: new(true),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("create: %w", err)
	}

	if len(folder.GetFolders()) != 1 {
		return nil, fmt.Errorf("len: %w", err)
	}

	return folder.GetFolders()[0], nil
}

// CreateVerificationTemplate creates the challenge verification template in the folder.
func (s *Seed) CreateVerificationTemplate(
	ctx context.Context,
	templateFolderID uint32,
) error {
	data := &notificationservicev1.CreateTemplateRequest{
		Id:          s.Config.Notifications.ChallengeTemplateID,
		Name:        s.Config.Notifications.ChallengeTemplateName,
		FolderId:    &templateFolderID,
		Description: s.Config.Notifications.ChallengeTemplateDesc,
		IsSystem:    true,
	}

	var rErr rerrors.Error
	if _, err := s.NotificationService.Templates.CreateTemplate(
		s.newOutgoingContext(ctx),
		data,
	); err == nil {
		s.Logger.InfoContext(
			ctx,
			"verification template created",
			slog.String("id", data.GetId()),
			slog.Uint64("folder_id", uint64(data.GetFolderId())),
			slog.String("name", data.GetName()),
			slog.String("description", data.GetDescription()),
			slog.Bool("is_system", data.GetIsSystem()),
		)
	} else if errors.As(grpc.ParseError(err), &rErr) && errors.Is(rErr, rerrors.ErrAlreadyExists) {
		s.Logger.WarnContext(
			ctx,
			"verification template exist",
			slog.String("id", data.GetId()),
			slog.Uint64("folder_id", uint64(data.GetFolderId())),
			slog.String("name", data.GetName()),
			slog.String("description", data.GetDescription()),
			slog.Bool("is_system", data.GetIsSystem()),
		)
	} else {
		return fmt.Errorf("create: %w", err)
	}

	return nil
}

// CreateVerificationEmailTemplate creates the challenge email template.
func (s *Seed) CreateVerificationEmailTemplate(ctx context.Context) error {
	data := &notificationservicev1.CreateEmailTemplateRequest{
		TemplateId: s.Config.Notifications.ChallengeTemplateID,
		Data: &notificationservicev1.CreateEmailTemplateRequest_Data{
			FromEmail: s.Config.Notifications.ChallengeTemplateEmailFrom,
			FromName:  s.Config.Notifications.ChallengeTemplateEmailName,
			Subject:   s.Config.Notifications.ChallengeTemplateEmailSubject,
			HtmlBody:  emailVerificationHTML,
			TextBody:  emailVerificationText,
		},
	}

	var rErr rerrors.Error
	if _, err := s.NotificationService.Templates.CreateEmailTemplate(
		s.newOutgoingContext(ctx),
		data,
	); err == nil {
		s.Logger.InfoContext(
			ctx,
			"verification email template created",
			slog.String("template_id", data.GetTemplateId()),
			slog.String("from_email", data.GetData().GetFromEmail()),
			slog.String("from_name", data.GetData().GetFromName()),
			slog.String("subject", data.GetData().GetSubject()),
		)
	} else if errors.As(grpc.ParseError(err), &rErr) && errors.Is(rErr, rerrors.ErrAlreadyExists) {
		s.Logger.WarnContext(
			ctx,
			"verification email template exist",
			slog.String("template_id", data.GetTemplateId()),
			slog.String("from_email", data.GetData().GetFromEmail()),
			slog.String("from_name", data.GetData().GetFromName()),
			slog.String("subject", data.GetData().GetSubject()),
		)
	} else {
		return fmt.Errorf("create: %w", err)
	}

	return nil
}

// CreateVerificationTelegramTemplate creates the challenge Telegram template.
func (s *Seed) CreateVerificationTelegramTemplate(ctx context.Context) error {
	data := &notificationservicev1.CreateTelegramTemplateRequest{
		TemplateId: s.Config.Notifications.ChallengeTemplateID,
		Data: &notificationservicev1.CreateTelegramTemplateRequest_Data{
			ParseMode:   s.Config.Notifications.ChallengeTemplateTelegramParseMode,
			MessageText: telegramVerificationText,
		},
	}

	var rErr rerrors.Error
	if _, err := s.NotificationService.Templates.CreateTelegramTemplate(
		s.newOutgoingContext(ctx),
		data,
	); err == nil {
		s.Logger.InfoContext(
			ctx,
			"verification telegram template created",
			slog.String("template_id", data.GetTemplateId()),
			slog.String("parse_mode", data.GetData().GetParseMode()),
		)
	} else if errors.As(grpc.ParseError(err), &rErr) && errors.Is(rErr, rerrors.ErrAlreadyExists) {
		s.Logger.WarnContext(
			ctx,
			"verification telegram template exist",
			slog.String("template_id", data.GetTemplateId()),
			slog.String("parse_mode", data.GetData().GetParseMode()),
		)
	} else {
		return fmt.Errorf("create: %w", err)
	}

	return nil
}

// CreateServiceToken creates or retrieves the service token.
func (s *Seed) CreateServiceToken(ctx context.Context) (string, error) {
	var (
		rErr  rerrors.Error
		token string
	)

	if res, err := s.AuthService.Tokens.IssueServiceToken(
		s.newOutgoingContext(ctx),
		&authservicev1.IssueServiceTokenRequest{
			Name:        s.Config.Service.TokenName,
			Roles:       []string{s.Config.Service.RoleID},
			Description: s.Config.Service.TokenDesc,
		},
	); err == nil {
		s.Logger.InfoContext(
			ctx,
			"service token created",
			slog.String("name", s.Config.Service.TokenName),
			slog.String("role", s.Config.Service.RoleID),
			slog.String("description", s.Config.Service.TokenDesc),
		)

		token = res.GetSecret()
	} else if errors.As(grpc.ParseError(err), &rErr) && errors.Is(rErr, rerrors.ErrAlreadyExists) {
		s.Logger.WarnContext(
			ctx,
			"service token exist",
			slog.String("name", s.Config.Service.TokenName),
			slog.String("role", s.Config.Service.RoleID),
			slog.String("description", s.Config.Service.TokenDesc),
		)

		token = ""
	} else {
		return "", fmt.Errorf("create: %w", err)
	}

	return token, nil
}

// OutputConfig prepares writers for outputting the service token.
func (s *Seed) OutputConfig(ctx context.Context) (*OutputConfig, error) {
	if s.Options.Output.JSON {
		return s.outputConfigJSON(ctx)
	}

	switch {
	case s.Options.Output.ServiceToken == "" || s.Options.Output.ServiceToken == "stdout":
		return s.outputConfigStdout(ctx), nil
	case strings.HasPrefix(s.Options.Output.ServiceToken, "file:"):
		path := strings.TrimPrefix(
			s.Options.Output.ServiceToken,
			"file:",
		)

		return s.outputConfigFile(ctx, path)

	default:
		return nil, fmt.Errorf(
			"%w: %v",
			ErrInvalidServiceTokenOutput,
			s.Options.Output.ServiceToken,
		)
	}
}

// Output prints or writes the generated admin token based on output options.
func (s *Seed) Output(config *OutputConfig, data *OutputData) error {
	// Output json
	if s.Options.Output.JSON {
		if err := s.outputJSON(data); err != nil {
			return fmt.Errorf("output json: %w", err)
		}

		return nil
	}

	// Output custom
	if err := s.outputCustom(config, data); err != nil {
		return fmt.Errorf("output custom: %w", err)
	}

	return nil
}

// OutputQuietWrite prints a value quietly to the given writer.
func (s *Seed) OutputQuietWrite(w io.Writer, str string) error {
	fn := fmt.Fprintln
	if w != s.Options.Output.Stdout {
		fn = fmt.Fprint
	}

	if _, err := fn(w, str); err != nil {
		return fmt.Errorf("exec: %w", err)
	}

	return nil
}

// SetOutputTokenTpl initializes the template used to render
// a one-time display of a sensitive token with a security warning.
func (s *Seed) SetOutputTokenTpl() {
	s.outputTokenTpl = template.Must(template.New("outputTokenTpl").Parse(
		`{{.Sep}}
SECURITY WARNING!

The following output contains highly sensitive information intended for the operator only.` +
			`This data is displayed ONCE and must be stored securely. Do NOT share it, commit it ` +
			`to version control, or expose it in logs, CI systems, or monitoring tools.

{{.Token}}
{{.Sep}}`,
	))
}

func (s *Seed) outputConfigJSON(
	ctx context.Context,
) (*OutputConfig, error) {
	s.Logger.InfoContext(
		ctx,
		"outputting in JSON format to stdout",
	)

	return &OutputConfig{
		ServiceTokenWriter: nil,
	}, nil
}

func (s *Seed) outputConfigStdout(ctx context.Context) *OutputConfig {
	s.Logger.InfoContext(
		ctx,
		"service token displayed in stdout",
		slog.Bool("quiet", s.Options.Output.Quiet),
	)

	return &OutputConfig{
		ServiceTokenWriter: s.Options.Output.Stdout,
	}
}

func (s *Seed) outputConfigFile(
	ctx context.Context,
	path string,
) (*OutputConfig, error) {
	dir := filepath.Dir(path)

	if err := os.MkdirAll(dir, outputFileDirPerm); err != nil {
		return nil, fmt.Errorf("create output directory: %w", err)
	}

	f, err := os.OpenFile(
		filepath.Clean(path),
		os.O_CREATE|os.O_WRONLY|os.O_TRUNC,
		outputFilePerm,
	)
	if err != nil {
		return nil, fmt.Errorf("create output file: %w", err)
	}

	if err := shutdown.AddHandler(
		func(ctx context.Context, _ int) error {
			errCh := make(chan error, 1)

			go func() {
				errCh <- f.Close()
			}()

			select {
			case <-ctx.Done():
				return ctx.Err()
			case err := <-errCh:
				return err
			}
		},
	); err != nil {
		return nil, fmt.Errorf("add shutdown handler: %w", err)
	}

	s.Logger.InfoContext(
		ctx,
		"service token written to file",
		slog.String("path", path),
		slog.Bool("quiet", s.Options.Output.Quiet),
	)

	return &OutputConfig{ServiceTokenWriter: f}, nil
}

func (s *Seed) outputJSON(data *OutputData) error {
	enc := json.NewEncoder(s.Options.Output.Stdout)
	if s.Options.Output.JSONPretty {
		enc.SetIndent("", "  ")
	}

	if err := enc.Encode(data); err != nil {
		return fmt.Errorf("marshal output data: %w", err)
	}

	return nil
}

func (s *Seed) outputCustom(
	config *OutputConfig,
	data *OutputData,
) error {
	if s.Options.Output.Quiet {
		var token string
		if data.ServiceToken != "" {
			token = data.ServiceToken
		} else {
			token = noServiceToken
		}

		if err := s.OutputQuietWrite(
			config.ServiceTokenWriter,
			token,
		); err != nil {
			return fmt.Errorf("output quiet print: service token: %w", err)
		}

		return nil
	}

	var token string

	if data.ServiceToken != "" {
		token = data.ServiceToken
	} else {
		token = noServiceToken
	}

	if err := s.outputTokenTpl.Execute(
		config.ServiceTokenWriter,
		outputTokenData{
			Sep:   strings.Repeat("-", termWidth()),
			Token: token,
		},
	); err != nil {
		return fmt.Errorf("template execute: %w", err)
	}

	return nil
}

func (s *Seed) newOutgoingContext(ctx context.Context) context.Context {
	return metadata.NewOutgoingContext(
		ctx,
		metadata.New(
			map[string]string{
				"authorization": "Bearer " + s.Config.Admin.Token,
			},
		),
	)
}

// termWidth returns the terminal width or defaults to 80 if unavailable.
func termWidth() int {
	defaultWidth := 80

	fd := os.Stderr.Fd()
	if uint64(fd) > uint64(^uint(0)>>1) {
		return defaultWidth
	}

	width, _, err := term.GetSize(int(fd))
	if err != nil || width <= 0 {
		width = defaultWidth
	}

	return width
}
