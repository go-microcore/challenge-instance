// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package cli

import (
	"github.com/spf13/cobra"
	"go.microcore.dev/challenge-instance/internal/app/server"
)

func newServerCmd() *cobra.Command {
	return newCmd(
		"server",
		"Run server",
		server.Init,
		&server.Options{
			Name:    Name,
			Version: Version,
		},
		nil,
	)
}
