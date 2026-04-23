package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const version = "0.1.0"

type RepoInfo struct {
	Root   string `json:"root"`
	GitDir string `json:"git_dir"`
	Socket string `json:"socket"`
	Meta   string `json:"meta"`
	Pid    string `json:"pid"`
	Events string `json:"events"`
}

type BranchRow struct {
	Path          string     `json:"path"`
	Status        string     `json:"status"`
	OldLineSpans  []LineSpan `json:"old_line_spans,omitempty"`
	NewLineSpans  []LineSpan `json:"new_line_spans,omitempty"`
	AddedLines    []string   `json:"added_lines,omitempty"`
	RemovedLines  []string   `json:"removed_lines,omitempty"`
	DiffTruncated bool       `json:"diff_truncated,omitempty"`
}

type WorkingRow struct {
	Path          string     `json:"path"`
	XY            string     `json:"xy"`
	OldLineSpans  []LineSpan `json:"old_line_spans,omitempty"`
	NewLineSpans  []LineSpan `json:"new_line_spans,omitempty"`
	AddedLines    []string   `json:"added_lines,omitempty"`
	RemovedLines  []string   `json:"removed_lines,omitempty"`
	DiffTruncated bool       `json:"diff_truncated,omitempty"`
}

type LineSpan struct {
	Start int `json:"start"`
	Count int `json:"count"`
}

type DiffDetail struct {
	OldLineSpans  []LineSpan
	NewLineSpans  []LineSpan
	AddedLines    []string
	RemovedLines  []string
	DiffTruncated bool
}

type Snapshot struct {
	RepoRoot    string       `json:"repo_root"`
	BaseRef     string       `json:"base_ref"`
	Head        string       `json:"head"`
	Branch      string       `json:"branch"`
	BranchRows  []BranchRow  `json:"branch_rows"`
	WorkingRows []WorkingRow `json:"working_rows"`
	Paths       []string     `json:"paths"`
	Fingerprint string       `json:"fingerprint"`
}

type Event struct {
	Seq         int          `json:"seq"`
	TS          int64        `json:"ts"`
	Reason      string       `json:"reason"`
	BaseRef     string       `json:"base_ref"`
	Branch      string       `json:"branch"`
	Head        string       `json:"head"`
	Paths       []string     `json:"paths"`
	BranchRows  []BranchRow  `json:"branch_rows"`
	WorkingRows []WorkingRow `json:"working_rows"`
	Fingerprint string       `json:"fingerprint"`
}

type Meta struct {
	Version         string `json:"version"`
	PID             int    `json:"pid"`
	RepoRoot        string `json:"repo_root"`
	Socket          string `json:"socket"`
	Events          string `json:"events"`
	BaseRef         string `json:"base_ref"`
	LastSeq         int    `json:"last_seq"`
	LastFingerprint string `json:"last_fingerprint"`
	ActiveClients   int    `json:"active_clients"`
	StartedAt       int64  `json:"started_at"`
	UpdatedAt       int64  `json:"updated_at"`
}

type Agent struct {
	mu              sync.Mutex
	repo            RepoInfo
	baseRef         string
	poll            time.Duration
	lastSeq         int
	lastFingerprint string
	clients         map[string]int64
	hadClients      bool
	lastClientGone  int64
	clientTTL       time.Duration
	idleStopAfter   time.Duration
}

type daemonReq struct {
	Method string         `json:"method"`
	Params map[string]any `json:"params"`
}

func runGit(path string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = path
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if stderr.Len() > 0 {
			return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
		}
		return "", err
	}
	return strings.TrimRight(stdout.String(), "\r\n"), nil
}

func gitRepoInfo(path string) (*RepoInfo, error) {
	root, err := runGit(path, "rev-parse", "--show-toplevel")
	if err != nil || root == "" {
		return nil, errors.New("not a git repo")
	}
	gitDir, err := runGit(path, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return nil, err
	}
	gitPath := func(name string) string {
		p, e := runGit(path, "rev-parse", "--git-path", name)
		if e == nil && p != "" {
			return p
		}
		return filepath.Join(gitDir, name)
	}
	return &RepoInfo{
		Root:   root,
		GitDir: gitDir,
		Socket: filepath.Join(root, ".git-change-agent.sock"),
		Meta:   gitPath("git-change-agent.meta.json"),
		Pid:    gitPath("git-change-agent.pid"),
		Events: gitPath("git-change-agent.events.jsonl"),
	}, nil
}

func ensureRef(repoRoot, ref string) bool {
	if ref == "" {
		return false
	}
	_, err := runGit(repoRoot, "rev-parse", "--verify", "--quiet", ref)
	return err == nil
}

func pickBase(repoRoot, preferred string) string {
	candidates := []string{preferred, "main", "origin/main", "master", "origin/master"}
	for _, c := range candidates {
		if ensureRef(repoRoot, c) {
			return c
		}
	}
	return "main"
}

func parseBranchRows(out string) []BranchRow {
	rows := []BranchRow{}
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) < 2 {
			continue
		}
		rows = append(rows, BranchRow{Path: parts[len(parts)-1], Status: parts[0]})
	}
	return rows
}

func parseWorkingRows(out string) []WorkingRow {
	rows := []WorkingRow{}
	for _, line := range strings.Split(out, "\n") {
		if len(line) < 4 {
			continue
		}
		xy := line[0:2]
		path := line[3:]
		if strings.Contains(path, " -> ") {
			parts := strings.SplitN(path, " -> ", 2)
			path = parts[1]
		}
		rows = append(rows, WorkingRow{Path: path, XY: xy})
	}
	return rows
}

func parseDiffPath(line string) string {
	if strings.HasPrefix(line, "+++ b/") {
		return strings.TrimPrefix(line, "+++ b/")
	}
	if strings.HasPrefix(line, "+++ ") {
		return strings.TrimPrefix(line, "+++ ")
	}
	return ""
}

func parseHunkSpan(chunk string) (int, int, bool) {
	if chunk == "" {
		return 0, 0, false
	}
	parts := strings.SplitN(strings.TrimPrefix(chunk, "-"), ",", 2)
	if len(parts) == 1 {
		n, err := strconv.Atoi(parts[0])
		if err != nil {
			return 0, 0, false
		}
		return n, 1, true
	}
	start, err1 := strconv.Atoi(parts[0])
	count, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return start, count, true
}

func parseUnifiedDiffDetails(diffOut string) map[string]DiffDetail {
	const maxSampleLines = 120
	result := map[string]DiffDetail{}
	currentPath := ""

	for _, line := range strings.Split(diffOut, "\n") {
		if strings.HasPrefix(line, "+++ ") {
			p := parseDiffPath(line)
			if p != "" && p != "/dev/null" {
				currentPath = p
				if _, ok := result[currentPath]; !ok {
					result[currentPath] = DiffDetail{}
				}
			}
			continue
		}
		if currentPath == "" {
			continue
		}
		detail := result[currentPath]

		if strings.HasPrefix(line, "@@") {
			parts := strings.Fields(line)
			if len(parts) >= 3 {
				if start, count, ok := parseHunkSpan(parts[1]); ok {
					detail.OldLineSpans = append(detail.OldLineSpans, LineSpan{Start: start, Count: count})
				}
				if start, count, ok := parseHunkSpan(parts[2]); ok {
					detail.NewLineSpans = append(detail.NewLineSpans, LineSpan{Start: start, Count: count})
				}
			}
			result[currentPath] = detail
			continue
		}

		if strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "+++") {
			if len(detail.AddedLines) < maxSampleLines {
				detail.AddedLines = append(detail.AddedLines, strings.TrimPrefix(line, "+"))
			} else {
				detail.DiffTruncated = true
			}
			result[currentPath] = detail
			continue
		}
		if strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "---") {
			if len(detail.RemovedLines) < maxSampleLines {
				detail.RemovedLines = append(detail.RemovedLines, strings.TrimPrefix(line, "-"))
			} else {
				detail.DiffTruncated = true
			}
			result[currentPath] = detail
		}
	}

	return result
}

func applyDiffDetailsToBranchRows(rows []BranchRow, details map[string]DiffDetail) []BranchRow {
	for i := range rows {
		d, ok := details[rows[i].Path]
		if !ok {
			continue
		}
		rows[i].OldLineSpans = d.OldLineSpans
		rows[i].NewLineSpans = d.NewLineSpans
		rows[i].AddedLines = d.AddedLines
		rows[i].RemovedLines = d.RemovedLines
		rows[i].DiffTruncated = d.DiffTruncated
	}
	return rows
}

func applyDiffDetailsToWorkingRows(rows []WorkingRow, details map[string]DiffDetail) []WorkingRow {
	for i := range rows {
		d, ok := details[rows[i].Path]
		if !ok {
			continue
		}
		rows[i].OldLineSpans = d.OldLineSpans
		rows[i].NewLineSpans = d.NewLineSpans
		rows[i].AddedLines = d.AddedLines
		rows[i].RemovedLines = d.RemovedLines
		rows[i].DiffTruncated = d.DiffTruncated
	}
	return rows
}

func collectSnapshot(repoRoot, baseRef string) Snapshot {
	bOut, _ := runGit(repoRoot, "diff", "--name-status", "--diff-filter=ACMR", fmt.Sprintf("%s...HEAD", baseRef))
	wOut, _ := runGit(repoRoot, "status", "--porcelain=1", "-uall")
	bDiffOut, _ := runGit(repoRoot, "diff", "--no-color", "--unified=0", "--diff-filter=ACMR", fmt.Sprintf("%s...HEAD", baseRef))
	wDiffOut, _ := runGit(repoRoot, "diff", "--no-color", "--unified=0", "HEAD")
	head, _ := runGit(repoRoot, "rev-parse", "HEAD")
	branch, _ := runGit(repoRoot, "rev-parse", "--abbrev-ref", "HEAD")

	bRows := parseBranchRows(bOut)
	wRows := parseWorkingRows(wOut)
	bRows = applyDiffDetailsToBranchRows(bRows, parseUnifiedDiffDetails(bDiffOut))
	wRows = applyDiffDetailsToWorkingRows(wRows, parseUnifiedDiffDetails(wDiffOut))
	seen := map[string]struct{}{}
	for _, r := range bRows {
		seen[r.Path] = struct{}{}
	}
	for _, r := range wRows {
		seen[r.Path] = struct{}{}
	}

	paths := make([]string, 0, len(seen))
	for p := range seen {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	snap := Snapshot{
		RepoRoot:    repoRoot,
		BaseRef:     baseRef,
		Head:        head,
		Branch:      branch,
		BranchRows:  bRows,
		WorkingRows: wRows,
		Paths:       paths,
	}
	raw, _ := json.Marshal(snap)
	sum := sha256.Sum256(raw)
	snap.Fingerprint = fmt.Sprintf("%x", sum[:])
	return snap
}

func readMeta(path string) (*Meta, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Meta
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func writeMeta(path string, m Meta) error {
	m.UpdatedAt = time.Now().Unix()
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

func appendEvent(path string, ev Event) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	line, _ := json.Marshal(ev)
	if _, err := f.Write(append(line, '\n')); err != nil {
		return err
	}
	return nil
}

func readEventsSince(path string, since, limit int) ([]Event, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []Event{}, nil
		}
		return nil, err
	}
	defer f.Close()

	events := []Event{}
	rd := bufio.NewReader(f)
	for {
		line, readErr := rd.ReadBytes('\n')
		if len(line) > 0 {
			line = bytes.TrimSpace(line)
			if len(line) == 0 {
				if readErr == nil {
					continue
				}
			} else {
				var ev Event
				if err := json.Unmarshal(line, &ev); err == nil {
					if ev.Seq > since {
						events = append(events, ev)
						if len(events) >= limit {
							return events, nil
						}
					}
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return events, nil
			}
			return nil, readErr
		}
	}
}

func dialAndCall(socketPath, method string, params map[string]any, timeout time.Duration) (map[string]any, error) {
	conn, err := net.DialTimeout("unix", socketPath, timeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	req := daemonReq{Method: method, Params: params}
	payload, _ := json.Marshal(req)
	if _, err := conn.Write(append(payload, '\n')); err != nil {
		return nil, err
	}
	rd := bufio.NewReader(conn)
	line, err := rd.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	resp := map[string]any{}
	if err := json.Unmarshal(bytes.TrimSpace(line), &resp); err != nil {
		return nil, err
	}
	return resp, nil
}

func daemonAlive(socketPath string) bool {
	resp, err := dialAndCall(socketPath, "ping", map[string]any{}, 500*time.Millisecond)
	return err == nil && resp["ok"] == true
}

func spawnDaemon(info RepoInfo, base string, poll time.Duration) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(
		exe,
		"daemon",
		"--repo", info.Root,
		"--socket", info.Socket,
		"--meta", info.Meta,
		"--pid", info.Pid,
		"--events", info.Events,
		"--base", base,
		"--poll-ms", strconv.Itoa(int(poll.Milliseconds())),
	)
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return cmd.Start()
}

func ensureAgent(path, preferredBase string) (*RepoInfo, error) {
	info, err := gitRepoInfo(path)
	if err != nil {
		return nil, nil
	}
	if daemonAlive(info.Socket) {
		return info, nil
	}
	base := pickBase(info.Root, preferredBase)
	if err := spawnDaemon(*info, base, 1500*time.Millisecond); err != nil {
		return nil, err
	}
	for i := 0; i < 40; i++ {
		if daemonAlive(info.Socket) {
			return info, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return info, nil
}

func safeSocketCall(path, method string, params map[string]any, autoStart bool) map[string]any {
	info, err := gitRepoInfo(path)
	since := 0
	if v, ok := params["since_seq"]; ok {
		switch t := v.(type) {
		case int:
			since = t
		case float64:
			since = int(t)
		}
	}

	if err != nil || info == nil {
		return map[string]any{"ok": true, "repo_found": false, "events": []any{}, "latest_seq": since}
	}
	if autoStart {
		_, _ = ensureAgent(path, "")
	}
	resp, err := dialAndCall(info.Socket, method, params, 1500*time.Millisecond)
	if err != nil {
		return map[string]any{"ok": true, "daemon": "down", "events": []any{}, "latest_seq": since}
	}
	return resp
}

func safeSocketCallWithRecovery(path, method string, params map[string]any, preferredBase string) map[string]any {
	resp := safeSocketCall(path, method, params, false)
	if resp["daemon"] != "down" {
		return resp
	}
	_, _ = ensureAgent(path, preferredBase)
	return safeSocketCall(path, method, params, false)
}

func newAgent(repo RepoInfo, base string, poll time.Duration) (*Agent, error) {
	_ = os.MkdirAll(filepath.Dir(repo.Meta), 0o755)
	a := &Agent{
		repo:          repo,
		baseRef:       pickBase(repo.Root, base),
		poll:          poll,
		clients:       map[string]int64{},
		clientTTL:     45 * time.Second,
		idleStopAfter: 90 * time.Second,
	}
	if m, err := readMeta(repo.Meta); err == nil {
		a.baseRef = pickBase(repo.Root, m.BaseRef)
		a.lastSeq = m.LastSeq
		a.lastFingerprint = m.LastFingerprint
	}
	if err := os.WriteFile(repo.Pid, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		return nil, err
	}
	m := Meta{
		Version:         version,
		PID:             os.Getpid(),
		RepoRoot:        repo.Root,
		Socket:          repo.Socket,
		Events:          repo.Events,
		BaseRef:         a.baseRef,
		LastSeq:         a.lastSeq,
		LastFingerprint: a.lastFingerprint,
		ActiveClients:   len(a.clients),
		StartedAt:       time.Now().Unix(),
	}
	if err := writeMeta(repo.Meta, m); err != nil {
		return nil, err
	}
	return a, nil
}

func (a *Agent) persistMeta() {
	m := Meta{
		Version:         version,
		PID:             os.Getpid(),
		RepoRoot:        a.repo.Root,
		Socket:          a.repo.Socket,
		Events:          a.repo.Events,
		BaseRef:         a.baseRef,
		LastSeq:         a.lastSeq,
		LastFingerprint: a.lastFingerprint,
		ActiveClients:   len(a.clients),
		StartedAt:       time.Now().Unix(),
	}
	_ = writeMeta(a.repo.Meta, m)
}

func (a *Agent) pruneClientsLocked(now int64) {
	if len(a.clients) == 0 {
		return
	}
	before := len(a.clients)
	maxAge := int64(a.clientTTL.Seconds())
	for id, lastSeen := range a.clients {
		if now-lastSeen > maxAge {
			delete(a.clients, id)
		}
	}
	if before > 0 && len(a.clients) == 0 && a.lastClientGone == 0 {
		a.lastClientGone = now
	}
}

func (a *Agent) clientRegister(id string) map[string]any {
	if strings.TrimSpace(id) == "" {
		return map[string]any{"ok": false, "error": "client_id is required"}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now().Unix()
	a.pruneClientsLocked(now)
	a.clients[id] = now
	a.hadClients = true
	a.lastClientGone = 0
	a.persistMeta()
	return map[string]any{"ok": true, "client_id": id, "active_clients": len(a.clients)}
}

func (a *Agent) clientHeartbeat(id string) map[string]any {
	if strings.TrimSpace(id) == "" {
		return map[string]any{"ok": false, "error": "client_id is required"}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now().Unix()
	a.pruneClientsLocked(now)
	a.clients[id] = now
	a.hadClients = true
	a.lastClientGone = 0
	a.persistMeta()
	return map[string]any{"ok": true, "client_id": id, "active_clients": len(a.clients)}
}

func (a *Agent) clientUnregister(id string) map[string]any {
	if strings.TrimSpace(id) == "" {
		return map[string]any{"ok": false, "error": "client_id is required"}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now().Unix()
	a.pruneClientsLocked(now)
	delete(a.clients, id)
	if len(a.clients) == 0 {
		a.lastClientGone = now
	}
	a.persistMeta()
	return map[string]any{"ok": true, "client_id": id, "active_clients": len(a.clients)}
}

func (a *Agent) shouldAutoStop() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now().Unix()
	a.pruneClientsLocked(now)
	if !a.hadClients {
		return false
	}
	if len(a.clients) > 0 {
		return false
	}
	if a.lastClientGone == 0 {
		a.lastClientGone = now
		return false
	}
	return now-a.lastClientGone >= int64(a.idleStopAfter.Seconds())
}

func (a *Agent) scan(reason string) map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()

	snap := collectSnapshot(a.repo.Root, a.baseRef)
	if snap.Fingerprint == a.lastFingerprint {
		return map[string]any{"ok": true, "changed": false, "latest_seq": a.lastSeq, "paths": snap.Paths}
	}

	a.lastSeq++
	ev := Event{
		Seq:         a.lastSeq,
		TS:          time.Now().Unix(),
		Reason:      reason,
		BaseRef:     snap.BaseRef,
		Branch:      snap.Branch,
		Head:        snap.Head,
		Paths:       snap.Paths,
		BranchRows:  snap.BranchRows,
		WorkingRows: snap.WorkingRows,
		Fingerprint: snap.Fingerprint,
	}
	_ = appendEvent(a.repo.Events, ev)
	a.lastFingerprint = snap.Fingerprint
	a.persistMeta()
	return map[string]any{"ok": true, "changed": true, "latest_seq": a.lastSeq, "paths": snap.Paths}
}

func (a *Agent) snapshot() map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now().Unix()
	a.pruneClientsLocked(now)
	snap := collectSnapshot(a.repo.Root, a.baseRef)
	return map[string]any{
		"ok":               true,
		"repo_root":        a.repo.Root,
		"base_ref":         a.baseRef,
		"latest_seq":       a.lastSeq,
		"head":             snap.Head,
		"branch":           snap.Branch,
		"paths":            snap.Paths,
		"branch_rows":      snap.BranchRows,
		"working_rows":     snap.WorkingRows,
		"active_clients":   len(a.clients),
		"lease_ttl_sec":    int(a.clientTTL.Seconds()),
		"idle_stop_sec":    int(a.idleStopAfter.Seconds()),
		"last_client_gone": a.lastClientGone,
	}
}

func (a *Agent) changesSince(since, limit int) map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	if limit <= 0 {
		limit = 200
	}
	events, err := readEventsSince(a.repo.Events, since, limit)
	if err != nil {
		return map[string]any{"ok": false, "error": err.Error()}
	}
	return map[string]any{"ok": true, "events": events, "latest_seq": a.lastSeq}
}

func (a *Agent) setBase(ref string) map[string]any {
	a.mu.Lock()
	if !ensureRef(a.repo.Root, ref) {
		a.mu.Unlock()
		return map[string]any{"ok": false, "error": fmt.Sprintf("invalid ref: %s", ref)}
	}
	a.baseRef = ref
	a.mu.Unlock()
	res := a.scan("set_base")
	res["base_ref"] = ref
	return res
}

func daemonLoop(agent *Agent) error {
	_ = os.Remove(agent.repo.Socket)
	l, err := net.Listen("unix", agent.repo.Socket)
	if err != nil {
		return err
	}
	var stopOnce sync.Once
	requestStop := func() {
		stopOnce.Do(func() {
			_ = l.Close()
		})
	}
	defer func() {
		requestStop()
		_ = os.Remove(agent.repo.Socket)
	}()
	_ = os.Chmod(agent.repo.Socket, 0o600)

	_ = agent.scan("startup")
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(agent.poll)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = agent.scan("poll")
				if agent.shouldAutoStop() {
					requestStop()
					return
				}
			case <-done:
				return
			}
		}
	}()

	for {
		conn, err := l.Accept()
		if err != nil {
			close(done)
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		go func(c net.Conn) {
			defer c.Close()
			rd := bufio.NewReader(c)
			line, err := rd.ReadBytes('\n')
			if err != nil {
				return
			}
			var req daemonReq
			if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
				_, _ = c.Write([]byte(`{"ok":false,"error":"bad_json"}` + "\n"))
				return
			}

			var resp map[string]any
			switch req.Method {
			case "ping":
				resp = map[string]any{"ok": true, "version": version}
			case "status":
				resp = agent.snapshot()
			case "notify_save":
				reason := "save"
				if p, ok := req.Params["path"].(string); ok && p != "" {
					reason = "save:" + p
				}
				resp = agent.scan(reason)
			case "register_client":
				id, _ := req.Params["client_id"].(string)
				resp = agent.clientRegister(id)
			case "heartbeat_client":
				id, _ := req.Params["client_id"].(string)
				resp = agent.clientHeartbeat(id)
			case "unregister_client":
				id, _ := req.Params["client_id"].(string)
				resp = agent.clientUnregister(id)
			case "changes_since":
				since := 0
				if v, ok := req.Params["since_seq"]; ok {
					switch t := v.(type) {
					case float64:
						since = int(t)
					case int:
						since = t
					}
				}
				limit := 200
				if v, ok := req.Params["limit"]; ok {
					switch t := v.(type) {
					case float64:
						limit = int(t)
					case int:
						limit = t
					}
				}
				resp = agent.changesSince(since, limit)
			case "snapshot":
				resp = agent.snapshot()
			case "set_base":
				ref, _ := req.Params["base_ref"].(string)
				resp = agent.setBase(ref)
			case "stop":
				resp = map[string]any{"ok": true, "stopping": true}
				b, _ := json.Marshal(resp)
				_, _ = c.Write(append(b, '\n'))
				requestStop()
				return
			default:
				resp = map[string]any{"ok": false, "error": "unknown_method"}
			}

			b, _ := json.Marshal(resp)
			_, _ = c.Write(append(b, '\n'))
		}(conn)
	}
}

func printJSON(v any) int {
	b, _ := json.Marshal(v)
	fmt.Println(string(b))
	return 0
}

func cmdStart(args []string) int {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	path := fs.String("path", ".", "")
	base := fs.String("base", "", "")
	_ = fs.Parse(args)

	info, err := ensureAgent(*path, *base)
	if err != nil {
		return printJSON(map[string]any{"ok": false, "error": err.Error()})
	}
	if info == nil {
		return printJSON(map[string]any{"ok": true, "repo_found": false})
	}
	return printJSON(map[string]any{"ok": true, "repo_found": true, "root": info.Root, "socket": info.Socket, "meta": info.Meta})
}

func cmdStop(args []string) int {
	fs := flag.NewFlagSet("stop", flag.ExitOnError)
	path := fs.String("path", ".", "")
	_ = fs.Parse(args)
	info, err := gitRepoInfo(*path)
	if err != nil || info == nil {
		return printJSON(map[string]any{"ok": true, "repo_found": false})
	}
	resp, e := dialAndCall(info.Socket, "stop", map[string]any{}, time.Second)
	if e != nil {
		return printJSON(map[string]any{"ok": true, "daemon": "down"})
	}
	return printJSON(resp)
}

func cmdStatus(args []string) int {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	path := fs.String("path", ".", "")
	autoStart := fs.Bool("auto-start", false, "")
	_ = fs.Parse(args)
	return printJSON(safeSocketCall(*path, "status", map[string]any{}, *autoStart))
}

func cmdNotify(args []string) int {
	fs := flag.NewFlagSet("notify", flag.ExitOnError)
	path := fs.String("path", "", "")
	_ = fs.Parse(args)
	if *path == "" {
		return printJSON(map[string]any{"ok": false, "error": "--path is required"})
	}
	_, _ = ensureAgent(*path, "")
	return printJSON(safeSocketCall(*path, "notify_save", map[string]any{"path": *path}, false))
}

func cmdRegister(args []string) int {
	fs := flag.NewFlagSet("register", flag.ExitOnError)
	path := fs.String("path", ".", "")
	clientID := fs.String("client-id", "", "")
	_ = fs.Parse(args)
	if strings.TrimSpace(*clientID) == "" {
		return printJSON(map[string]any{"ok": false, "error": "--client-id is required"})
	}
	_, _ = ensureAgent(*path, "")
	return printJSON(safeSocketCall(*path, "register_client", map[string]any{"client_id": *clientID}, false))
}

func cmdHeartbeat(args []string) int {
	fs := flag.NewFlagSet("heartbeat", flag.ExitOnError)
	path := fs.String("path", ".", "")
	clientID := fs.String("client-id", "", "")
	_ = fs.Parse(args)
	if strings.TrimSpace(*clientID) == "" {
		return printJSON(map[string]any{"ok": false, "error": "--client-id is required"})
	}
	return printJSON(safeSocketCall(*path, "heartbeat_client", map[string]any{"client_id": *clientID}, false))
}

func cmdUnregister(args []string) int {
	fs := flag.NewFlagSet("unregister", flag.ExitOnError)
	path := fs.String("path", ".", "")
	clientID := fs.String("client-id", "", "")
	_ = fs.Parse(args)
	if strings.TrimSpace(*clientID) == "" {
		return printJSON(map[string]any{"ok": false, "error": "--client-id is required"})
	}
	return printJSON(safeSocketCall(*path, "unregister_client", map[string]any{"client_id": *clientID}, false))
}

func cmdChanges(args []string) int {
	fs := flag.NewFlagSet("changes", flag.ExitOnError)
	path := fs.String("path", ".", "")
	since := fs.Int("since", 0, "")
	limit := fs.Int("limit", 200, "")
	autoStart := fs.Bool("auto-start", false, "")
	_ = fs.Parse(args)
	return printJSON(safeSocketCall(*path, "changes_since", map[string]any{"since_seq": *since, "limit": *limit}, *autoStart))
}

func cmdSnapshot(args []string) int {
	fs := flag.NewFlagSet("snapshot", flag.ExitOnError)
	path := fs.String("path", ".", "")
	autoStart := fs.Bool("auto-start", false, "")
	_ = fs.Parse(args)
	return printJSON(safeSocketCall(*path, "snapshot", map[string]any{}, *autoStart))
}

func cmdSetBase(args []string) int {
	fs := flag.NewFlagSet("set-base", flag.ExitOnError)
	path := fs.String("path", ".", "")
	base := fs.String("base", "", "")
	_ = fs.Parse(args)
	if *base == "" {
		return printJSON(map[string]any{"ok": false, "error": "--base is required"})
	}
	_, _ = ensureAgent(*path, *base)
	return printJSON(safeSocketCall(*path, "set_base", map[string]any{"base_ref": *base}, false))
}

func cmdWhere(args []string) int {
	fs := flag.NewFlagSet("where", flag.ExitOnError)
	path := fs.String("path", ".", "")
	_ = fs.Parse(args)
	info, err := gitRepoInfo(*path)
	if err != nil || info == nil {
		return printJSON(map[string]any{"ok": true, "repo_found": false})
	}
	return printJSON(map[string]any{"ok": true, "repo_found": true, "root": info.Root, "socket": info.Socket, "meta": info.Meta, "events": info.Events})
}

func cmdDaemon(args []string) int {
	fs := flag.NewFlagSet("daemon", flag.ExitOnError)
	repo := fs.String("repo", "", "")
	socketPath := fs.String("socket", "", "")
	meta := fs.String("meta", "", "")
	pid := fs.String("pid", "", "")
	events := fs.String("events", "", "")
	base := fs.String("base", "main", "")
	pollMS := fs.Int("poll-ms", 1500, "")
	_ = fs.Parse(args)

	if *repo == "" || *socketPath == "" || *meta == "" || *pid == "" || *events == "" {
		return printJSON(map[string]any{"ok": false, "error": "missing daemon args"})
	}
	agent, err := newAgent(RepoInfo{Root: *repo, Socket: *socketPath, Meta: *meta, Pid: *pid, Events: *events}, *base, time.Duration(*pollMS)*time.Millisecond)
	if err != nil {
		return printJSON(map[string]any{"ok": false, "error": err.Error()})
	}
	if err := daemonLoop(agent); err != nil {
		return printJSON(map[string]any{"ok": false, "error": err.Error()})
	}
	return 0
}

type mcpTransport int

const (
	mcpTransportJSONLine mcpTransport = iota
	mcpTransportLSPHeaders
)

func readMCPMessage(r *bufio.Reader) (map[string]any, mcpTransport, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, mcpTransportJSONLine, err
	}
	first := strings.TrimRight(line, "\r\n")
	trimmed := strings.TrimSpace(first)
	if trimmed == "" {
		return nil, mcpTransportJSONLine, errors.New("empty message")
	}

	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		msg := map[string]any{}
		if err := json.Unmarshal([]byte(trimmed), &msg); err != nil {
			return nil, mcpTransportJSONLine, err
		}
		return msg, mcpTransportJSONLine, nil
	}

	headers := map[string]string{}
	if parts := strings.SplitN(first, ":", 2); len(parts) == 2 {
		headers[strings.ToLower(strings.TrimSpace(parts[0]))] = strings.TrimSpace(parts[1])
	}
	for {
		h, err := r.ReadString('\n')
		if err != nil {
			return nil, mcpTransportLSPHeaders, err
		}
		h = strings.TrimRight(h, "\r\n")
		if h == "" {
			break
		}
		parts := strings.SplitN(h, ":", 2)
		if len(parts) != 2 {
			continue
		}
		headers[strings.ToLower(strings.TrimSpace(parts[0]))] = strings.TrimSpace(parts[1])
	}

	cl := headers["content-length"]
	n, err := strconv.Atoi(cl)
	if err != nil || n <= 0 {
		return nil, mcpTransportLSPHeaders, errors.New("invalid content-length")
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, mcpTransportLSPHeaders, err
	}
	msg := map[string]any{}
	if err := json.Unmarshal(body, &msg); err != nil {
		return nil, mcpTransportLSPHeaders, err
	}
	return msg, mcpTransportLSPHeaders, nil
}

func writeMCPMessage(w io.Writer, payload map[string]any, transport mcpTransport) error {
	b, _ := json.Marshal(payload)
	if transport == mcpTransportLSPHeaders {
		if _, err := fmt.Fprintf(w, "Content-Length: %d\r\n\r\n", len(b)); err != nil {
			return err
		}
		_, err := w.Write(b)
		return err
	}
	_, err := w.Write(append(b, '\n'))
	return err
}

func mcpTools() []map[string]any {
	return []map[string]any{
		{
			"name":        "repo_open",
			"description": "Ensure per-worktree git change agent is running and return current cursor.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}, "base_ref": map[string]any{"type": "string"}, "auto_start": map[string]any{"type": "boolean", "default": true}}},
		},
		{
			"name":        "repo_changes_since",
			"description": "Return change events since a seq cursor. Empty if daemon is down.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}, "since_seq": map[string]any{"type": "integer", "default": 0}, "limit": map[string]any{"type": "integer", "default": 200}}, "required": []string{"path", "since_seq"}},
		},
		{
			"name":        "repo_snapshot",
			"description": "Return latest branch+working snapshot for a repository.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}}, "required": []string{"path"}},
		},
		{
			"name":        "repo_set_base",
			"description": "Set diff base ref (branch or commit) for this worktree.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}, "base_ref": map[string]any{"type": "string"}}, "required": []string{"path", "base_ref"}},
		},
		{
			"name":        "repo_lease_acquire",
			"description": "Acquire/refresh a client lease so daemon does not auto-stop.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}, "client_id": map[string]any{"type": "string"}}, "required": []string{"path", "client_id"}},
		},
		{
			"name":        "repo_lease_release",
			"description": "Release a previously acquired client lease.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}, "client_id": map[string]any{"type": "string"}}, "required": []string{"path", "client_id"}},
		},
	}
}

func cmdMCP(_ []string) int {
	rd := bufio.NewReader(os.Stdin)
	wr := os.Stdout

	for {
		req, transport, err := readMCPMessage(rd)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0
			}
			return 1
		}
		method, _ := req["method"].(string)
		id, hasID := req["id"]

		switch method {
		case "initialize":
			protocolVersion := "2025-03-26"
			if params, ok := req["params"].(map[string]any); ok {
				if v, ok := params["protocolVersion"].(string); ok && strings.TrimSpace(v) != "" {
					protocolVersion = v
				}
			}
			_ = writeMCPMessage(wr, map[string]any{
				"jsonrpc": "2.0",
				"id":      id,
				"result": map[string]any{
					"protocolVersion": protocolVersion,
					"capabilities":    map[string]any{"tools": map[string]any{}},
					"serverInfo":      map[string]any{"name": "git-change-agent", "version": version},
				},
			}, transport)
		case "ping":
			if hasID {
				_ = writeMCPMessage(wr, map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{}}, transport)
			}
		case "notifications/initialized":
		case "tools/list":
			_ = writeMCPMessage(wr, map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"tools": mcpTools()}}, transport)
		case "tools/call":
			params, _ := req["params"].(map[string]any)
			name, _ := params["name"].(string)
			args, _ := params["arguments"].(map[string]any)
			path := "."
			if p, ok := args["path"].(string); ok && p != "" {
				path = p
			}

			var res map[string]any
			switch name {
			case "repo_open":
				autoStart := true
				if v, ok := args["auto_start"].(bool); ok {
					autoStart = v
				}
				baseRef := ""
				if v, ok := args["base_ref"].(string); ok {
					baseRef = v
				}
				if autoStart {
					_, _ = ensureAgent(path, baseRef)
				}
				res = safeSocketCallWithRecovery(path, "status", map[string]any{}, baseRef)
			case "repo_changes_since":
				since := 0
				if v, ok := args["since_seq"].(float64); ok {
					since = int(v)
				}
				limit := 200
				if v, ok := args["limit"].(float64); ok {
					limit = int(v)
				}
				res = safeSocketCallWithRecovery(path, "changes_since", map[string]any{"since_seq": since, "limit": limit}, "")
			case "repo_snapshot":
				res = safeSocketCallWithRecovery(path, "snapshot", map[string]any{}, "")
			case "repo_set_base":
				baseRef := ""
				if v, ok := args["base_ref"].(string); ok {
					baseRef = v
				}
				_, _ = ensureAgent(path, baseRef)
				res = safeSocketCallWithRecovery(path, "set_base", map[string]any{"base_ref": baseRef}, baseRef)
			case "repo_lease_acquire":
				clientID := ""
				if v, ok := args["client_id"].(string); ok {
					clientID = v
				}
				_, _ = ensureAgent(path, "")
				res = safeSocketCallWithRecovery(path, "register_client", map[string]any{"client_id": clientID}, "")
			case "repo_lease_release":
				clientID := ""
				if v, ok := args["client_id"].(string); ok {
					clientID = v
				}
				res = safeSocketCallWithRecovery(path, "unregister_client", map[string]any{"client_id": clientID}, "")
			default:
				res = map[string]any{"ok": false, "error": "unknown tool"}
			}

			txt, _ := json.Marshal(res)
			_ = writeMCPMessage(wr, map[string]any{
				"jsonrpc": "2.0",
				"id":      id,
				"result": map[string]any{
					"content":           []map[string]any{{"type": "text", "text": string(txt)}},
					"structuredContent": res,
					"isError":           res["ok"] != true,
				},
			}, transport)
		default:
			if hasID {
				_ = writeMCPMessage(wr, map[string]any{
					"jsonrpc": "2.0",
					"id":      id,
					"error":   map[string]any{"code": -32601, "message": "Method not found"},
				}, transport)
			}
		}
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "git-change-agent <start|stop|status|notify|register|heartbeat|unregister|changes|snapshot|set-base|where|daemon|mcp>")
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]

	var code int
	switch cmd {
	case "start":
		code = cmdStart(args)
	case "stop":
		code = cmdStop(args)
	case "status":
		code = cmdStatus(args)
	case "notify":
		code = cmdNotify(args)
	case "register":
		code = cmdRegister(args)
	case "heartbeat":
		code = cmdHeartbeat(args)
	case "unregister":
		code = cmdUnregister(args)
	case "changes":
		code = cmdChanges(args)
	case "snapshot":
		code = cmdSnapshot(args)
	case "set-base":
		code = cmdSetBase(args)
	case "where":
		code = cmdWhere(args)
	case "daemon":
		code = cmdDaemon(args)
	case "mcp":
		code = cmdMCP(args)
	default:
		usage()
		code = 2
	}
	os.Exit(code)
}
