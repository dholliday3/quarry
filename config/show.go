package config

import (
	"fmt"
	"io"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"text/tabwriter"
)

// Display is a setting's value as `quarry settings` shows it: secrets
// redacted, lists comma-separated.
func (c *Config) Display(s Setting) string {
	v := s.Value(c)
	switch s.Secret {
	case "true":
		if v.String() == "" {
			return ""
		}
		return "(set, hidden)"
	case "url":
		u, err := url.Parse(v.String())
		if err == nil && u.User != nil {
			if _, ok := u.User.Password(); ok {
				u.User = url.UserPassword(u.User.Username(), "hidden")
				return u.String()
			}
		}
	}
	return format(v)
}

func format(v reflect.Value) string {
	switch v.Kind() {
	case reflect.Slice:
		parts := make([]string, v.Len())
		for i := range v.Len() {
			parts[i] = v.Index(i).String()
		}
		return strings.Join(parts, ",")
	case reflect.Float64:
		return strconv.FormatFloat(v.Float(), 'g', -1, 64)
	}
	return fmt.Sprint(v.Interface())
}

// Show writes every setting's effective value and where it came from.
func (c *Config) Show(w io.Writer) error {
	if c.File != "" {
		fmt.Fprintf(w, "settings file: %s\n\n", c.File)
	} else {
		fmt.Fprintf(w, "settings file: none (set %s or pass --config)\n\n", FileEnv)
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "SETTING\tVALUE\tFROM")
	for _, s := range Settings() {
		from := c.Sources[s.Key]
		switch from {
		case SourceEnv:
			from = "env " + s.Env
		case SourceFile:
			from = "file"
		}
		val := c.Display(s)
		if val == "" {
			val = `""`
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\n", s.Key, val, from)
	}
	return tw.Flush()
}

// OptIn is a security-relevant setting loosened from its safe default.
type OptIn struct {
	Key     string
	Message string
}

// SecurityOptIns lists the security-relevant settings that have been
// loosened from their safe defaults; the server logs a warning for each at
// start, so widening access is never silent.
func (c *Config) SecurityOptIns() []OptIn {
	var out []OptIn
	add := func(key, msg string) { out = append(out, OptIn{Key: key, Message: name(key) + " " + msg}) }
	if c.Access.ListAllSources {
		add("access.list_all_sources", "is on: every token lists, and may name in search filters, every source in its scope, including sources whose documents its person cannot read")
	}
	if len(c.Connectors.Files.DefaultACL) > 0 {
		add("connectors.files.default_acl", fmt.Sprintf("is %s: files sources that set no acl share their files with these readers", strings.Join(c.Connectors.Files.DefaultACL, ",")))
	}
	if c.Connectors.Intercom.ConversationAccess == "workspace" {
		add("connectors.intercom.conversation_access", "is workspace: every Intercom teammate may read every conversation of sources that do not set their own, not just those assigned to them or their teams")
	}
	if c.Connectors.AllowCustomEndpoints {
		add("connectors.allow_custom_endpoints", "is on: source configs may send their credentials to any API base URL; meant for tests and proxies only")
	}
	return out
}
