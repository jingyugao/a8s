//go:build linux

package box

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path"
	"regexp"
	"strings"

	"golang.org/x/sys/unix"
)

// globPattern applies path.Match per component. A whole ** component matches
// zero or more directories. An unqualified pattern matches any basename.
type globPattern []string

func parseGlob(raw string) (globPattern, bool) {
	if raw == "" || len(raw) > 1024 || strings.ContainsAny(raw, "\x00\\") {
		return nil, false
	}
	parts := strings.Split(raw, "/")
	if len(parts) > 32 {
		return nil, false
	}
	for _, p := range parts {
		if p == "" || p == ".." || p == "." {
			return nil, false
		}
		if _, err := path.Match(p, ""); err != nil {
			return nil, false
		}
	}
	return parts, true
}

func (g globPattern) match(name string) bool {
	if len(g) == 1 {
		ok, _ := path.Match(g[0], path.Base(name))
		return ok
	}
	parts := strings.Split(name, "/")
	// Dynamic programming also bounds the cost of repeated ** components.
	var a, b [maxWalkDepth + 2]bool
	a[0] = true
	for _, p := range g {
		b[0] = p == "**" && a[0]
		for i, part := range parts {
			if p == "**" {
				b[i+1] = a[i+1] || b[i]
			} else {
				match, _ := path.Match(p, part)
				b[i+1] = match && a[i]
			}
		}
		a, b = b, a
	}
	return a[len(parts)]
}

func skipWalkError(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) || errors.Is(err, unix.ENOTDIR) ||
		errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EXDEV) || errors.Is(err, unix.EAGAIN) || errors.Is(err, errFileType)
}

const maxWalkDepth = 32

// walkSearch returns paths relative to the search directory (or the basename
// for a single-file search). It never follows links, mounts or special files.
func (s *Server) walkSearch(ctx context.Context, loc location, ignore []globPattern, visit func(name, rel string, dir bool) bool) (bool, *apiError) {
	info, err := infoWithin(loc.root, loc.rel)
	if err != nil {
		return false, fileError(err)
	}
	if !info.IsDir() {
		return !visit(path.Base(loc.rel), loc.rel, false), nil
	}
	left := s.cfg.MaxEntries
	truncated := false
	stopped := false
	var walk func(string, string, int) error
	walk = func(rel, name string, depth int) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if depth >= maxWalkDepth || left == 0 {
			truncated = true
			return nil
		}
		dir, err := openWithin(loc.root, rel, unix.O_DIRECTORY|unix.O_RDONLY)
		if err != nil {
			if depth > 0 && skipWalkError(err) {
				return nil
			}
			return err
		}
		entries, overflow, err := readDirBounded(dir, left)
		dir.Close()
		if err != nil {
			return err
		}
		left -= len(entries)
		truncated = truncated || overflow
	entriesLoop:
		for _, entry := range entries {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if skipEntry(entry) {
				continue
			}
			child := path.Join(name, entry)
			childRel := path.Join(rel, entry)
			if len(childRel) > 4096 {
				truncated = true
				continue
			}
			for _, pattern := range ignore {
				if pattern.match(child) {
					continue entriesLoop
				}
			}
			stat, err := infoWithin(loc.root, childRel)
			if err != nil {
				if skipWalkError(err) {
					continue
				}
				return err
			}
			if !visit(child, childRel, stat.IsDir()) {
				stopped = true
				return nil
			}
			if stat.IsDir() {
				if err := walk(childRel, child, depth+1); err != nil || stopped {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(loc.rel, "", 0); err != nil {
		if ctx.Err() != nil {
			return false, failure(408, "request_cancelled", "request was cancelled")
		}
		return false, fileError(err)
	}
	return truncated || stopped, nil
}

type globRequest struct {
	Pattern string   `json:"pattern"`
	CWD     string   `json:"cwd"`
	Ignore  []string `json:"ignore"`
	Limit   int      `json:"limit"`
}

type globResult struct {
	Paths     []string `json:"paths"`
	Truncated bool     `json:"truncated"`
}

func (s *Server) glob(ctx context.Context, req globRequest) (any, *apiError) {
	pattern, ok := parseGlob(req.Pattern)
	if !ok || len(req.Ignore) > 64 {
		return nil, failure(400, "invalid_pattern", "invalid glob or too many ignore patterns")
	}
	var ignore []globPattern
	for _, raw := range req.Ignore {
		p, ok := parseGlob(raw)
		if !ok {
			return nil, failure(400, "invalid_pattern", "invalid ignore glob")
		}
		ignore = append(ignore, p)
	}
	limit, e := s.resultLimit(req.Limit)
	if e != nil {
		return nil, e
	}
	if req.CWD == "" {
		req.CWD = "."
	}
	loc, e := s.locate(req.CWD, false)
	if e != nil {
		return nil, e
	}
	info, err := infoWithin(loc.root, loc.rel)
	if err != nil {
		return nil, fileError(err)
	}
	if !info.IsDir() {
		return nil, fileError(errFileType)
	}
	result := globResult{Paths: []string{}}
	result.Truncated, e = s.walkSearch(ctx, loc, ignore, func(name, _ string, _ bool) bool {
		if pattern.match(name) {
			if len(result.Paths) == limit {
				return false
			}
			result.Paths = append(result.Paths, name)
		}
		return true
	})
	return result, e
}

type grepRequest struct {
	Pattern    string `json:"pattern"`
	Path       string `json:"path"`
	Glob       string `json:"glob,omitempty"`
	IgnoreCase bool   `json:"ignoreCase,omitempty"`
	Literal    bool   `json:"literal,omitempty"`
	Context    int    `json:"context,omitempty"`
	Limit      int    `json:"limit,omitempty"`
}

type grepMatch struct {
	Path   string   `json:"path"`
	Line   int      `json:"line"`
	Text   string   `json:"text"`
	Before []string `json:"before,omitempty"`
	After  []string `json:"after,omitempty"`
}

type grepResult struct {
	Matches   []grepMatch `json:"matches"`
	Truncated bool        `json:"truncated"`
}

func searchText(b []byte) (string, bool) {
	truncated := len(b) > 4096
	return strings.ToValidUTF8(string(bytes.TrimSuffix(b[:min(len(b), 4096)], []byte{'\r'})), "\uFFFD"), truncated
}

func (s *Server) grep(ctx context.Context, req grepRequest) (any, *apiError) {
	if req.Pattern == "" || len(req.Pattern) > 1024 || req.Context < 0 || req.Context > 10 {
		return nil, failure(400, "invalid_pattern", "invalid grep pattern or context count")
	}
	var filter globPattern
	if req.Glob != "" {
		var ok bool
		if filter, ok = parseGlob(req.Glob); !ok {
			return nil, failure(400, "invalid_pattern", "invalid grep glob")
		}
	}
	pattern := req.Pattern
	if req.Literal {
		pattern = regexp.QuoteMeta(pattern)
	}
	if req.IgnoreCase {
		pattern = "(?i)" + pattern
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, failure(400, "invalid_pattern", "invalid regular expression")
	}
	limit, e := s.resultLimit(req.Limit)
	if e != nil {
		return nil, e
	}
	if req.Path == "" {
		req.Path = "."
	}
	loc, e := s.locate(req.Path, false)
	if e != nil {
		return nil, e
	}
	result := grepResult{Matches: []grepMatch{}}
	left, outputLeft := s.cfg.MaxSearchBytes, s.cfg.MaxOutputBytes
	var visitErr error
	partial, e := s.walkSearch(ctx, loc, nil, func(name, rel string, dir bool) bool {
		if dir || (filter != nil && !filter.match(name)) {
			return true
		}
		if left <= 0 {
			return false
		}
		info, err := infoWithin(loc.root, rel)
		if err == nil && info.Size() > s.cfg.MaxFileBytes {
			result.Truncated = true
			return true
		}
		if err == nil && info.Size() > left {
			return false
		}
		data, err := readWithin(loc.root, rel, min(left, s.cfg.MaxFileBytes))
		if err != nil {
			switch {
			case errors.Is(err, errTooLarge):
				// The file changed after its stat; don't exceed the read budget.
				return false
			case skipWalkError(err):
				return true
			default:
				visitErr = err
				return false
			}
		}
		left -= int64(len(data))
		if bytes.IndexByte(data, 0) >= 0 {
			return true
		}
		var prev [][]byte
		for lineNo := 1; len(data) > 0; lineNo++ {
			if ctx.Err() != nil {
				return false
			}
			line, rest, _ := bytes.Cut(data, []byte{'\n'})
			data = rest
			if re.Match(bytes.TrimSuffix(line, []byte{'\r'})) {
				if len(result.Matches) == limit {
					return false
				}
				match := grepMatch{Path: name, Line: lineNo}
				text := func(b []byte) string {
					s, truncated := searchText(b)
					result.Truncated = result.Truncated || truncated
					outputLeft -= int64(len(s))
					return s
				}
				outputLeft -= int64(len(name))
				match.Text = text(line)
				for _, b := range prev {
					match.Before = append(match.Before, text(b))
				}
				for n := 0; n < req.Context && len(rest) > 0; n++ {
					var b []byte
					b, rest, _ = bytes.Cut(rest, []byte{'\n'})
					match.After = append(match.After, text(b))
				}
				if outputLeft < 0 {
					return false
				}
				result.Matches = append(result.Matches, match)
			}
			if req.Context > 0 {
				if len(prev) == req.Context {
					copy(prev, prev[1:])
					prev = prev[:len(prev)-1]
				}
				prev = append(prev, line)
			}
		}
		return true
	})
	if ctx.Err() != nil {
		return nil, failure(408, "request_cancelled", "request was cancelled")
	}
	if visitErr != nil {
		return nil, fileError(visitErr)
	}
	result.Truncated = result.Truncated || partial
	return result, e
}
