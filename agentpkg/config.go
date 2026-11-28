package agentpkg

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/api/resource"
	"oras.land/oras-go/v2/registry"
)

type SandboxSpec struct {
	ServiceKind string            `json:"serviceKind"`
	Image       string            `json:"image"`
	Resources   map[string]string `json:"resources,omitempty"`
}

type MCPConfig struct {
	Servers map[string]MCPServer `json:"mcpServers"`
}

type MCPServer struct {
	URL           string   `json:"url,omitempty"`
	Command       string   `json:"command,omitempty"`
	Args          []string `json:"args,omitempty"`
	CredentialRef string   `json:"credentialRef,omitempty"`
	Execution     string   `json:"execution,omitempty"`
	Exposure      string   `json:"exposure,omitempty"`
}

// Limit syntax before invoking the Kubernetes quantity parser. In particular,
// unbounded exponents can force very large intermediate decimal allocations.
var quantityPattern = regexp.MustCompile(`^(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[numkMGTPE]|[KMGTPE]i|[eE][+-]?[0-9]{1,2})?$`)

func parseSandbox(data []byte) (SandboxSpec, error) {
	invalid := errors.New("invalid sandbox.yaml: expected image, optional serviceKind and resources")
	doc, err := yamlDocument(data)
	if err != nil || doc.Kind != yaml.MappingNode {
		return SandboxSpec{}, invalid
	}
	spec := SandboxSpec{ServiceKind: "pod"}
	for i := 0; i < len(doc.Content); i += 2 {
		key, val := doc.Content[i].Value, doc.Content[i+1]
		switch key {
		case "serviceKind":
			if val.Tag != "!!str" || val.Value != "pod" {
				return SandboxSpec{}, errors.New("sandbox serviceKind must be pod")
			}
		case "image":
			if val.Tag != "!!str" || !validImage(val.Value) {
				return SandboxSpec{}, errors.New("sandbox image must be a valid OCI image reference without credentials")
			}
			spec.Image = val.Value
		case "resources":
			if val.Kind != yaml.MappingNode {
				return SandboxSpec{}, invalid
			}
			if len(val.Content) != 0 {
				spec.Resources = make(map[string]string)
			}
			for j := 0; j < len(val.Content); j += 2 {
				name, quantity := val.Content[j].Value, val.Content[j+1]
				if (name != "cpu" && name != "memory" && name != "ephemeral-storage") || !isQuantity(quantity) {
					return SandboxSpec{}, errors.New("invalid sandbox resource")
				}
				q, err := resource.ParseQuantity(quantity.Value)
				if err != nil || q.Sign() <= 0 {
					return SandboxSpec{}, errors.New("sandbox resources must be positive quantities")
				}
				spec.Resources[name] = q.String()
			}
		default:
			return SandboxSpec{}, invalid
		}
	}
	if spec.Image == "" {
		return SandboxSpec{}, errors.New("sandbox image is required")
	}
	return spec, nil
}

func isQuantity(n *yaml.Node) bool {
	return n.Kind == yaml.ScalarNode && (n.Tag == "!!str" || n.Tag == "!!int" || n.Tag == "!!float") &&
		len(n.Value) <= 64 && quantityPattern.MatchString(n.Value)
}

func validImage(image string) bool {
	if image == "" || len(image) > 512 || strings.Contains(image, "://") || strings.ContainsAny(image, "?#%\\") || strings.ContainsFunc(image, unicode.IsSpace) {
		return false
	}
	// Support familiar OCI references (e.g. ubuntu:24.04) as well as fully
	// qualified ones. Do not rewrite the image the operator supplied.
	first, _, hasSlash := strings.Cut(image, "/")
	if !hasSlash || (!strings.ContainsAny(first, ".:") && first != "localhost") {
		image = "docker.io/" + image
	}
	ref, err := registry.ParseReference(image)
	if err != nil || strings.Contains(ref.Registry, "@") {
		return false
	}
	value, pinned, hasDigest := strings.Cut(image, "@")
	if hasDigest {
		return digestPattern.MatchString(pinned) && ref.Reference == pinned && validImage(value)
	}
	return !strings.HasSuffix(image, ":")
}

func skillName(data []byte, fallback string) (string, error) {
	if !isText(data) {
		return "", errors.New("SKILL.md must be UTF-8 text")
	}
	first, rest, _ := bytes.Cut(data, []byte("\n"))
	if string(bytes.TrimSuffix(first, []byte("\r"))) != "---" {
		return fallback, nil
	}
	// Only the leading YAML document is metadata; the Markdown body is opaque.
	for i := 0; i <= MaxConfigBytes && i < len(rest); {
		line, _, hasNewline := bytes.Cut(rest[i:min(len(rest), MaxConfigBytes+5)], []byte("\n"))
		if (hasNewline || i+len(line) == len(rest)) && string(bytes.TrimSuffix(line, []byte("\r"))) == "---" {
			if i == 0 {
				return fallback, nil
			}
			doc, err := yamlDocument(rest[:i])
			if err != nil || doc.Kind != yaml.MappingNode {
				return "", errors.New("invalid Skill front matter")
			}
			for j := 0; j < len(doc.Content); j += 2 {
				key, value := doc.Content[j].Value, doc.Content[j+1]
				if key == "name" {
					if value.Tag != "!!str" || !namePattern.MatchString(value.Value) {
						return "", errors.New("invalid Skill name")
					}
					return value.Value, nil
				}
			}
			return fallback, nil
		}
		i += len(line) + 1
	}
	return "", errors.New("unterminated or oversized Skill front matter")
}

// Reject YAML aliases, custom tags, duplicate keys and unbounded trees before
// decoding any config. Do not surface parser errors that can include values.
func yamlDocument(data []byte) (*yaml.Node, error) {
	invalid := errors.New("invalid YAML configuration")
	if len(data) > MaxConfigBytes || !isText(data) {
		return nil, invalid
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if dec.Decode(&doc) != nil || len(doc.Content) != 1 || dec.Decode(new(yaml.Node)) != io.EOF || !safeYAML(doc.Content[0], 0) {
		return nil, invalid
	}
	return doc.Content[0], nil
}

func safeYAML(n *yaml.Node, depth int) bool {
	if depth > 16 || n.Anchor != "" || n.Style&yaml.TaggedStyle != 0 {
		return false
	}
	switch n.Kind {
	case yaml.MappingNode:
		seen := map[string]bool{}
		for i := 0; i < len(n.Content); i += 2 {
			key := n.Content[i]
			fold := strings.ToLower(key.Value)
			if key.Tag != "!!str" || seen[fold] || secretField(key.Value) || !safeYAML(key, depth+1) || !safeYAML(n.Content[i+1], depth+1) {
				return false
			}
			seen[fold] = true
		}
		return true
	case yaml.SequenceNode:
		for _, child := range n.Content {
			if !safeYAML(child, depth+1) {
				return false
			}
		}
		return true
	case yaml.ScalarNode:
		switch n.Tag {
		case "!!str", "!!int", "!!float", "!!bool", "!!null":
			return !strings.Contains(n.Value, "PRIVATE KEY-----")
		}
	}
	return false
}

// readJSONObject uses exact keys and rejects duplicate fields. RawMessage
// lets each nested MCP object enforce its own schema without exposing values.
func readJSONObject(data []byte) (map[string]json.RawMessage, bool) {
	if !isText(data) {
		return nil, false
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return nil, false
	}
	out := map[string]json.RawMessage{}
	for d.More() {
		tok, err := d.Token()
		key, ok := tok.(string)
		if err != nil || !ok || out[key] != nil {
			return nil, false
		}
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return nil, false
		}
		out[key] = value
	}
	end, err := d.Token()
	return out, err == nil && end == json.Delim('}') && d.Decode(new(json.RawMessage)) == io.EOF
}

var commandPattern = regexp.MustCompile(`^[a-zA-Z0-9_./+\-]+$`)

func parseMCP(data []byte) (*MCPConfig, error) {
	invalid := errors.New("invalid MCP config: expected mcpServers entries using HTTP or Box stdio and credentialRef only")
	obj, ok := readJSONObject(data)
	if !ok || len(obj) != 1 {
		return nil, invalid
	}
	servers, ok := readJSONObject(obj["mcpServers"])
	if !ok || len(servers) > 64 {
		return nil, invalid
	}
	out := &MCPConfig{Servers: make(map[string]MCPServer)}
	names := map[string]bool{}
	for name, raw := range servers {
		fold := strings.ToLower(name)
		if !namePattern.MatchString(name) || names[fold] {
			return nil, invalid
		}
		names[fold] = true
		fields, ok := readJSONObject(raw)
		if !ok {
			return nil, invalid
		}
		var s MCPServer
		textFields := map[string]*string{"url": &s.URL, "command": &s.Command, "credentialRef": &s.CredentialRef, "execution": &s.Execution, "exposure": &s.Exposure}
		for key, val := range fields {
			if key == "args" {
				if json.Unmarshal(val, &s.Args) != nil || s.Args == nil || len(s.Args) > 128 {
					return nil, invalid
				}
				// encoding/json accepts null inside []string; reject it explicitly.
				var args []*string
				_ = json.Unmarshal(val, &args)
				for _, arg := range args {
					if arg == nil || len(*arg) > 4096 || strings.ContainsFunc(*arg, unicode.IsControl) || strings.Contains(*arg, "PRIVATE KEY-----") || secretArgument(*arg) {
						return nil, invalid
					}
				}
				continue
			}
			dst := textFields[key]
			if dst == nil || json.Unmarshal(val, dst) != nil || *dst == "" {
				return nil, invalid
			}
		}
		if (s.CredentialRef != "" && !namePattern.MatchString(s.CredentialRef)) || (s.Exposure != "" && s.Exposure != "deferred" && s.Exposure != "direct") {
			return nil, invalid
		}
		switch {
		case s.URL != "" && s.Command == "":
			if !validMCPURL(s.URL) || s.Execution != "" || s.Args != nil {
				return nil, invalid
			}
		case s.Command != "" && s.URL == "":
			if !commandPattern.MatchString(s.Command) || len(s.Command) > 1024 || path.Clean(s.Command) != s.Command || path.Base(s.Command) == "." || path.Base(s.Command) == "/" ||
				(!path.IsAbs(s.Command) && strings.Contains(s.Command, "/")) || s.Command == ".." || (s.Execution != "" && s.Execution != "box") {
				return nil, invalid
			}
			s.Execution = "box"
			if len(s.Args) == 0 {
				s.Args = nil
			}
		default:
			return nil, invalid
		}
		out.Servers[name] = s
	}
	return out, nil
}

func validMCPURL(raw string) bool {
	if len(raw) > 4096 || strings.ContainsAny(raw, "?#\\") || strings.ContainsFunc(raw, unicode.IsSpace) || strings.ContainsFunc(raw, unicode.IsControl) {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || strings.HasSuffix(u.Host, ":") ||
		strings.ContainsFunc(u.Path, unicode.IsControl) || strings.Contains(u.Path, "\\") {
		return false
	}
	if port := u.Port(); port != "" {
		p, err := strconv.ParseUint(port, 10, 16)
		return err == nil && p != 0
	}
	return true
}

func secretArgument(arg string) bool {
	name, value, assigned := strings.Cut(arg, "=")
	name, _, colon := strings.Cut(name, ":")
	if (assigned || colon || strings.HasPrefix(name, "-")) && secretField(name) {
		return true
	}
	// Do not permit URLs with inline credentials in either positional or
	// --flag=value arguments. Free-form script data is not a secret scanner.
	if i := strings.Index(arg, "://"); i >= 0 {
		if assigned && len(arg)-len(value) < i {
			arg = value
		}
		u, err := url.Parse(arg)
		return err != nil || u.User != nil || u.RawQuery != "" || u.Fragment != ""
	}
	return strings.Contains(strings.ToLower(arg), "bearer ")
}

func secretField(key string) bool {
	key = strings.Map(func(r rune) rune {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return -1
		}
		return unicode.ToLower(r)
	}, key)
	switch key {
	case "credentialref", "credentialrefs":
		return false
	case "key", "auth", "token", "secret", "credential", "credentials", "authorization", "passwd":
		return true
	}
	for _, marker := range []string{"password", "passwd", "secret", "apikey", "privatekey", "authtoken", "accesstoken", "refreshtoken", "bearertoken", "authorization", "credential"} {
		if strings.Contains(key, marker) {
			return true
		}
	}
	return strings.HasSuffix(key, "token")
}
