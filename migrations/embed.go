package migrations

import "embed"

// FS embeds all SQL migration files for automatic execution at service startup.
//
//go:embed *.sql
var FS embed.FS
