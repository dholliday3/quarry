// Package all registers every built-in connector.
package all

import (
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connectors/files"
	"github.com/dholliday3/quarry/connectors/github"
	"github.com/dholliday3/quarry/connectors/google"
	"github.com/dholliday3/quarry/connectors/intercom"
	"github.com/dholliday3/quarry/connectors/slack"
)

// Register adds the built-in source kinds to r: files, slack, google_drive,
// google_groups, github and intercom. push is registered by connector.NewRegistry.
func Register(r *connector.Registry) {
	r.Register(files.Kind, files.New)
	r.Register(slack.Kind, slack.New, "token", "signing_secret")
	r.Register(google.DriveKind, google.NewDrive, "service_account", "access_token")
	r.Register(google.GroupsKind, google.NewGroups, "service_account", "access_token")
	r.Register(github.Kind, github.New, "token")
	r.Register(intercom.Kind, intercom.New, "token")
}
