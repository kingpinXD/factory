package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/kingpinXD/factory/internal/agents"
	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/executor"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/reconcile"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

const controlLimit = toolcontract.ControlLimit

var startHelperRunner = func(ctx context.Context, brain string) error {
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	return helper.StartRunner(ctx, binary, brain)
}

func strictInput(data []byte, dst any) error { return toolcontract.DecodeStrict(data, dst) }
func readRequest(path string) ([]byte, error) {
	var r io.Reader = os.Stdin
	if path != "-" {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		r = f
	}
	data, err := io.ReadAll(io.LimitReader(r, controlLimit+1))
	if err == nil && len(data) > controlLimit {
		err = fmt.Errorf("request exceeds size limit")
	}
	return data, err
}
func helperService(brain string) helper.Service {
	return reconcile.NativeService(brain, func(ctx context.Context, j helper.Job) error {
		switch j.Route.Provider {
		case "codex":
			return codex.NewBackend(brain).Fence(ctx, j)
		}
		return fmt.Errorf("unsupported pinned helper provider")
	})
}
func jsonReply(stdout, stderr io.Writer, v any, err error) int {
	if err != nil {
		fmt.Fprintf(stderr, "factory helper: %v\n", err)
		return 1
	}
	if err = json.NewEncoder(stdout).Encode(v); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

type helperStatus struct {
	SchemaVersion int    `json:"schema_version"`
	JobID         string `json:"job_id"`
	Round         int    `json:"round"`
	Generation    int    `json:"generation"`
	Executor      string `json:"executor"`
	Model         string `json:"model"`
	State         string `json:"state"`
	Hold          string `json:"hold_reason"`
	Attach        string `json:"attach"`
}

func safeJob(j helper.Job) helperStatus {
	return helperStatus{1, j.ID, j.Round, j.Generation, j.Route.Provider, j.Route.Model, j.State, j.HoldReason, "factory helper status " + j.ID}
}

func runHelper(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: factory helper submit|continue|result|yield|cancel|status|control|run|drain")
		return 2
	}
	op := args[0]
	args = args[1:]
	fs := flag.NewFlagSet("helper", flag.ContinueOnError)
	fs.SetOutput(stderr)
	brain := fs.String("brain", blueprint.Brain(), "selected brain")
	job := fs.String("job", "", "job ID")
	generation := fs.Int("generation", 0, "bound generation")
	request := fs.String("request", "-", "JSON file or stdin")
	round := fs.Int("round", 0, "result round")
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		*job = args[0]
		args = args[1:]
	}
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return 2
	}
	if !filepath.IsAbs(*brain) {
		return jsonReply(stdout, stderr, nil, fmt.Errorf("absolute brain required"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	service := helperService(*brain)
	switch op {
	case "drain":
		deps, err := nativeRunnerDeps(*brain)
		if err != nil {
			return jsonReply(stdout, stderr, nil, err)
		}
		report, err := reconcile.DrainHelpers(ctx, deps)
		return jsonReply(stdout, stderr, report, err)
	case "run":
		return runNativeRunner(*brain, stdout, stderr)
	case "status":
		if *job != "" {
			j, err := service.Job(*job)
			return jsonReply(stdout, stderr, safeJob(j), err)
		}
		jobs, err := service.Jobs()
		out := []helperStatus{}
		for _, j := range jobs {
			out = append(out, safeJob(j))
		}
		return jsonReply(stdout, stderr, out, err)
	case "result":
		result, err := service.Result(*job, *round)
		return jsonReply(stdout, stderr, result, err)
	case "control":
		data, err := readRequest(*request)
		if err != nil {
			return jsonReply(stdout, stderr, nil, err)
		}
		v, err := managedControl(ctx, service, *job, *generation, data)
		return jsonReply(stdout, stderr, v, err)
	case "submit", "continue", "yield", "cancel":
		data, err := readRequest(*request)
		if err != nil {
			return jsonReply(stdout, stderr, nil, err)
		}
		v, err := helperMutation(ctx, service, op, *job, data)
		if err == nil && (op == "submit" || op == "continue") {
			e := startHelperRunner(ctx, *brain)
			if e != nil { // Admission is already durable; do not turn a restart hint into a lost acknowledgment.
				fmt.Fprintln(stderr, "helper accepted; runner restart required")
			}
		}
		return jsonReply(stdout, stderr, v, err)
	default:
		fmt.Fprintln(stderr, "unknown helper operation")
		return 2
	}
}
func helperMutation(ctx context.Context, s helper.Service, op, id string, data []byte) (any, error) {
	switch op {
	case "submit":
		var req helper.Request
		if err := strictInput(data, &req); err != nil {
			return nil, err
		}
		return s.Submit(ctx, req)
	case "continue":
		var req helper.ContinueRequest
		if err := strictInput(data, &req); err != nil {
			return nil, err
		}
		return s.Continue(ctx, id, req)
	case "yield":
		var req struct {
			Children []string `json:"children"`
		}
		if err := strictInput(data, &req); err != nil {
			return nil, err
		}
		err := s.Yield(ctx, id, req.Children)
		return map[string]any{"schema_version": 1, "job_id": id, "state": "yielding"}, err
	case "cancel":
		var req struct {
			Reason string `json:"reason"`
		}
		if err := strictInput(data, &req); err != nil {
			return nil, err
		}
		err := s.Cancel(ctx, id, req.Reason)
		return map[string]any{"schema_version": 1, "job_id": id, "state": "cancelled"}, err
	}
	return nil, fmt.Errorf("unsupported mutation")
}

type leaseReceipt struct {
	SchemaVersion int    `json:"schema_version"`
	Op            string `json:"op"`
	JobID         string `json:"job_id"`
	Generation    int    `json:"generation"`
	Allowed       bool   `json:"allowed"`
}
type controlRequest struct {
	Op      string          `json:"op"`
	Payload json.RawMessage `json:"payload"`
}

func managedControl(ctx context.Context, s helper.Service, id string, generation int, data []byte) (any, error) {
	var req controlRequest
	if err := strictInput(data, &req); err != nil {
		return nil, err
	}
	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage(`{}`)
	}
	j, admissionErr := s.ManagedAdmission(ctx, id, generation)
	if req.Op == "lease_check" {
		if err := codex.ValidateHelperControlInput(data); err != nil {
			return nil, err
		}
		if err := strictInput(req.Payload, &struct{}{}); err != nil {
			return nil, err
		}
		return leaseReceipt{1, "lease_check", id, generation, admissionErr == nil}, nil
	}
	if admissionErr != nil {
		return nil, admissionErr
	}
	if err := codex.ValidateHelperControlInput(data); err != nil {
		return nil, err
	}
	switch req.Op {
	case "submit":
		var payload toolcontract.NestedSubmitInput
		if err := strictInput(req.Payload, &payload); err != nil {
			return nil, err
		}
		return s.SubmitManaged(ctx, j.ID, generation, payload)
	case "continue":
		var payload struct {
			JobID   string                 `json:"job_id"`
			Request helper.ContinueRequest `json:"request"`
		}
		if err := strictInput(req.Payload, &payload); err != nil {
			return nil, err
		}
		child, err := helperControlTarget(s, j, payload.JobID, "continue")
		if err != nil {
			return nil, err
		}
		return s.Continue(ctx, child.ID, payload.Request)
	case "result":
		var payload struct {
			JobID string `json:"job_id"`
			Round int    `json:"round"`
		}
		if err := strictInput(req.Payload, &payload); err != nil {
			return nil, err
		}
		result, err := helperControlResult(s, j, payload.JobID, payload.Round)
		if err != nil {
			return nil, err
		}
		return inlineResult(result)
	case "yield":
		return helperMutation(ctx, s, "yield", j.ID, req.Payload)
	case "brain_read":
		payload, err := decodeBrainRead(req.Payload)
		if err != nil {
			return nil, err
		}
		text, err := codexBrainRead(s.Brain, payload.Path, payload.MaxBytes)
		return map[string]any{"schema_version": 1, "op": "brain_read", "text": text}, err
	case "inbox":
		if err := strictInput(req.Payload, &struct{}{}); err != nil {
			return nil, err
		}
		ix, err := store.ReadIndex(s.Brain)
		if err != nil {
			return nil, err
		}
		e, err := ix.Lookup(j.Scope.OwnerID)
		if err != nil {
			return nil, err
		}
		evs, err := events.Read(store.EventsPath(e.Dir))
		return map[string]any{"schema_version": 1, "op": "inbox", "messages": events.Inbox(evs)}, err
	case "heartbeat", "intent", "done", "error":
		var payload struct {
			Text string `json:"text"`
			Key  string `json:"key"`
		}
		if err := strictInput(req.Payload, &payload); err != nil {
			return nil, err
		}
		if strings.ContainsAny(payload.Text, "\r\n") || len(payload.Text) > 16384 || strings.ContainsAny(payload.Key, "\r\n") {
			return nil, &codex.ToolInputError{Message: "event text must be one line of at most 16384 bytes and key must be one line"}
		}
		target := j.Scope.WorkID
		if target == "" {
			target = j.Scope.OwnerID
		}
		if req.Op == "heartbeat" && j.Scope.SetID != "" {
			target = j.Scope.SetID
		}
		ev := events.Event{Kind: req.Op, Sender: j.Scope.OwnerID, Text: payload.Text, Lease: j.Scope.Lease}
		if payload.Key != "" {
			ev.Key = "helper-control:" + j.ID + ":" + strconv.Itoa(j.Generation) + ":" + req.Op + ":" + payload.Key
		}
		var logged events.Event
		_, err := s.WithManagedAdmission(ctx, id, generation, func(helper.Job) error { var err error; logged, err = store.AppendTo(s.Brain, target, ev); return err })
		return map[string]any{"schema_version": 1, "op": req.Op, "seq": logged.Seq}, err
	default:
		return nil, fmt.Errorf("unsupported managed control operation")
	}
}

func helperControlTarget(s helper.Service, parent helper.Job, targetID, op string) (helper.Job, error) {
	target, err := s.Job(targetID)
	if errors.Is(err, helper.ErrNotFound) {
		return helper.Job{}, &codex.ToolInputError{Message: "helper job does not exist; use an existing job ID returned by submit"}
	}
	if err != nil {
		return helper.Job{}, err
	}
	if target.Scope.Authorization() != parent.Scope.Authorization() || target.Request.ParentJobID != parent.ID && (op != "result" || target.ID != parent.ID) {
		return helper.Job{}, &codex.ToolInputError{Message: "foreign helper target; use this helper's own result or a direct child job with the same scope; continue requires a direct child"}
	}
	return target, nil
}

func helperControlResult(s helper.Service, parent helper.Job, targetID string, round int) (helper.RoundResult, error) {
	target, err := helperControlTarget(s, parent, targetID, "result")
	if err != nil {
		return helper.RoundResult{}, err
	}
	result, err := s.Result(target.ID, round)
	if errors.Is(err, helper.ErrNotFound) {
		return helper.RoundResult{}, &codex.ToolInputError{Message: "helper round does not exist; use a stored round returned by submit or continue"}
	}
	return result, err
}

const brainReadLimit = 64 * 1024

type brainReadRequest struct {
	Path     string `json:"path"`
	MaxBytes int    `json:"max_bytes"`
}

func decodeBrainRead(data []byte) (brainReadRequest, error) {
	var raw struct {
		Path     string          `json:"path"`
		MaxBytes json.RawMessage `json:"max_bytes"`
	}
	if err := strictInput(data, &raw); err != nil {
		return brainReadRequest{}, err
	}
	req := brainReadRequest{Path: raw.Path, MaxBytes: brainReadLimit}
	if raw.MaxBytes != nil {
		// Rust accepts only positive u64 integers through 64 KiB, never null/floats.
		var n uint64
		if err := json.Unmarshal(raw.MaxBytes, &n); err != nil || n == 0 || n > brainReadLimit {
			return req, fmt.Errorf("invalid read limit")
		}
		req.MaxBytes = int(n)
	}
	return req, nil
}
func brainRead(brain, path string, maxBytes int) (string, error) {
	return readBrainKnowledge(brain, path, maxBytes)
}

type knowledgeReadRefusal struct{ cause error }

func (e *knowledgeReadRefusal) Error() string { return e.cause.Error() }
func (e *knowledgeReadRefusal) Unwrap() error { return e.cause }

type knowledgeReadMissing struct{ cause error }

func (e *knowledgeReadMissing) Error() string { return e.cause.Error() }
func (e *knowledgeReadMissing) Unwrap() error { return e.cause }

func readBrainKnowledge(brain, path string, maxBytes int) (string, error) {
	refuse := func(message string) (string, error) {
		return "", &knowledgeReadRefusal{cause: errors.New(message)}
	}
	if maxBytes < 1 || maxBytes > brainReadLimit {
		return refuse("invalid read limit")
	}
	if filepath.IsAbs(path) || filepath.Clean(path) != path || !strings.HasSuffix(path, ".md") || strings.ContainsRune(path, '\x00') {
		return refuse("canonical markdown path required")
	}
	first, _, _ := strings.Cut(path, "/")
	if path != "AGENTS.md" && first != "repos" && first != "docs" && first != "skills" && first != "features" && path != "memory/tone_guide.md" {
		return refuse("knowledge path not allowed")
	}
	for _, part := range strings.Split(path, "/") {
		if part == ".." || strings.HasPrefix(part, ".") || strings.Contains(strings.ToLower(part), "credential") || part == "auth" {
			return refuse("knowledge path not allowed")
		}
	}
	root, err := filepath.EvalSymlinks(brain)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(root)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("knowledge root is not a directory")
	}
	full := root
	parts := strings.Split(path, "/")
	for i, part := range parts {
		full = filepath.Join(full, part)
		info, err = os.Lstat(full)
		if os.IsNotExist(err) {
			return "", &knowledgeReadMissing{cause: err}
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return refuse("knowledge symlink rejected")
		}
		if i < len(parts)-1 && !info.IsDir() || i == len(parts)-1 && !info.Mode().IsRegular() {
			return refuse("artifact exceeds limit or is not regular")
		}
	}
	real, err := filepath.EvalSymlinks(full)
	if err != nil {
		return "", err
	}
	if real != full {
		return refuse("knowledge symlink rejected")
	}
	data, err := boundedFile(real, maxBytes)
	if err != nil {
		var budget *fileReadBudgetError
		var refusal *fileReadRefusalError
		if errors.As(err, &budget) || errors.As(err, &refusal) {
			return "", &knowledgeReadRefusal{cause: err}
		}
		if os.IsNotExist(err) {
			return "", &knowledgeReadMissing{cause: err}
		}
		return "", err
	}
	return string(data), nil
}
func boundedFile(path string, limit int) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return boundedFileContents(f, limit)
}

type fileReadRefusalError struct{ message string }

func (e *fileReadRefusalError) Error() string { return e.message }

type fileReadBudgetError struct {
	Size  int64
	Limit int
}

func (*fileReadBudgetError) Error() string { return "artifact exceeds limit or is not regular" }

type boundedFileReader interface {
	io.Reader
	Stat() (os.FileInfo, error)
}

func boundedFileContents(f boundedFileReader, limit int) ([]byte, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, &fileReadRefusalError{message: "artifact exceeds limit or is not regular"}
	}
	if st.Size() > int64(limit) {
		return nil, &fileReadBudgetError{Size: st.Size(), Limit: limit}
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if len(data) > limit {
		return nil, &fileReadRefusalError{message: "artifact exceeds limit"}
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

type transportedResult struct {
	helper.RoundResult
	Reply  string `json:"reply"`
	Report string `json:"report"`
}

func inlineResult(r helper.RoundResult) (transportedResult, error) {
	out := transportedResult{RoundResult: r}
	for _, v := range []struct {
		path, hash string
		dst        *string
	}{{r.ReplyFile, r.ReplySHA256, &out.Reply}, {r.OutputFile, r.OutputSHA256, &out.Report}} {
		if v.path == "" {
			if v.hash != "" {
				return out, fmt.Errorf("artifact checksum without file")
			}
			continue
		}
		data, err := boundedFile(v.path, 384*1024)
		if err != nil {
			var budget *fileReadBudgetError
			if errors.As(err, &budget) {
				return out, &codex.ToolInputError{Message: "helper result artifact exceeds the inline read limit; read its declared artifact separately"}
			}
			return out, err
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != v.hash {
			return out, fmt.Errorf("artifact checksum mismatch")
		}
		if !utf8.Valid(data) {
			return out, fmt.Errorf("artifact is not UTF-8")
		}
		*v.dst = string(data)
	}
	// Native clients cannot open private host paths. Checksums name inline bytes.
	out.ReplyFile = ""
	out.OutputFile = ""
	encoded, err := json.Marshal(out)
	if err != nil {
		return out, err
	}
	if len(encoded) > controlLimit {
		return out, &codex.ToolInputError{Message: "helper inline result exceeds transport limit; read its declared artifacts separately"}
	}
	return out, nil
}

type promptedBackend struct {
	helper.Backend
	brain string
}

func (b promptedBackend) Run(ctx context.Context, spec helper.RunSpec, sink helper.Sink) (helper.RunResult, error) {
	path := agents.PromptPathFor(filepath.Join(store.Factory(b.brain), "executors", spec.Job.Scope.EpicID), spec.Job.Request.Component)
	data, err := boundedFile(path, controlLimit)
	if err != nil {
		return helper.RunResult{}, err
	}
	spec.Prompt = string(data) + "\n\n" + spec.Prompt
	return b.Backend.Run(ctx, spec, sink)
}
func nativeRunnerDeps(brain string) (helper.RunnerDeps, error) {
	binary, err := os.Executable()
	if err != nil {
		return helper.RunnerDeps{}, err
	}
	service := helperService(brain)
	jobs, err := service.Jobs()
	if err != nil {
		return helper.RunnerDeps{}, err
	}
	selections := map[string]executor.Selection{}
	for _, j := range jobs {
		if j.State == "completed" || j.State == "failed" || j.State == "interrupted" || j.State == "cancelled" {
			continue
		}
		s, e := executor.ReadSelection(brain, j.Scope.EpicID)
		if e != nil {
			return helper.RunnerDeps{}, e
		}
		provider := j.Route.Provider
		if old, ok := selections[provider]; ok && (old.Binaries["usage"] != s.Binaries["usage"] || old.Binaries["codex"] != s.Binaries["codex"] || old.Profile.IdentityBinding != s.Profile.IdentityBinding || old.Profile.CredentialNamespace != s.Profile.CredentialNamespace) {
			return helper.RunnerDeps{}, fmt.Errorf("incompatible %s job selections", provider)
		}
		selections[provider] = s
	}
	deps := helper.RunnerDeps{Service: service, FactoryBin: binary, Backends: map[string]helper.Backend{}, Quotas: map[string]helper.UsageReader{}, Notify: func(context.Context, helper.Job, helper.RoundResult) error { return nil }}
	for provider, s := range selections {
		switch provider {
		case "codex":
			deps.Backends[provider] = promptedBackend{codex.NewBackend(brain), brain}
			deps.Quotas[provider] = codex.UsageForSelection(s)
		default:
			return helper.RunnerDeps{}, fmt.Errorf("unsupported pinned helper provider")
		}
	}
	return deps, nil
}
func runNativeRunner(brain string, stdout, stderr io.Writer) int {
	deps, err := nativeRunnerDeps(brain)
	if err != nil {
		if unlock, lockErr := store.Lock(brain, "helper-runner"); lockErr == nil {
			err = errors.Join(err, helper.RecordRunnerError(brain, "", "startup", "runner_startup_failed"))
			_ = unlock()
		}
		return jsonReply(stdout, stderr, nil, err)
	}
	err = helper.Run(context.Background(), deps)
	var locked *store.LockedError
	if errors.As(err, &locked) {
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "factory helper run: %v\n", err)
		return 1
	}
	return 0
}
