module github.com/hglasswater-boop/weblog

// The log pipeline behind the Web UI of github_backup: a JST formatter, a rotating file handler whose
// roll rules are the pinned app's, and a queue in front of the destinations. Expected lines come from
// the Python classes themselves (evidence/gen_weblog.py extracts them from web.py by AST and runs them
// against the stdlib logging module), so this package is checked against production output rather than
// against a description of it. Names here match the Python ones where they mean the same thing.
go 1.27.4

require golang.org/x/sys v0.51.0
