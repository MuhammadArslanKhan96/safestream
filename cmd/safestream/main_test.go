package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
)

// MockUploader implements the Uploader interface
type MockUploader struct {
	mu       sync.Mutex
	Uploads  map[string][]byte
	FailKeys map[string]bool
}

func (m *MockUploader) Upload(ctx context.Context, key string, body io.Reader) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.FailKeys != nil && m.FailKeys[key] {
		return fmt.Errorf("mock upload failure for key: %s", key)
	}

	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}

	if m.Uploads == nil {
		m.Uploads = make(map[string][]byte)
	}
	m.Uploads[key] = data
	return nil
}

// MockDbExecutor implements the DbExecutor interface
type MockDbExecutor struct {
	mu           sync.Mutex
	History      []string
	FailQueries  map[string]bool
	QueryHistory map[string][]string // dsn -> queries
}

func (m *MockDbExecutor) Exec(ctx context.Context, driver, dsn, query string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.History = append(m.History, query)
	if m.QueryHistory == nil {
		m.QueryHistory = make(map[string][]string)
	}
	m.QueryHistory[dsn] = append(m.QueryHistory[dsn], query)

	if m.FailQueries != nil && m.FailQueries[query] {
		return fmt.Errorf("mock database error for query: %s", query)
	}
	return nil
}

// MockCommandRunner implements the CommandRunner interface
type MockCommandRunner struct {
	mu         sync.Mutex
	Streams    map[string][]byte
	FailCmds   map[string]bool
	PanicCmds  map[string]bool
	RunHistory []string
}

func (m *MockCommandRunner) RunStream(ctx context.Context, name string, args []string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cmdKey := name + " " + strings.Join(args, " ")
	m.RunHistory = append(m.RunHistory, cmdKey)

	if m.PanicCmds != nil && m.PanicCmds[name] {
		panic("mock command runner panic")
	}

	if m.FailCmds != nil && m.FailCmds[name] {
		return nil, fmt.Errorf("mock command failed to start: %s", name)
	}

	data := m.Streams[name]
	if data == nil {
		data = []byte("mock output data")
	}

	return io.NopCloser(bytes.NewReader(data)), nil
}

// ErrorReader returns an error on Read
type ErrorReader struct {
	err error
}

func (e ErrorReader) Read(p []byte) (int, error) {
	return 0, e.err
}

func (e ErrorReader) Close() error {
	return nil
}

func TestRunBackup_Success(t *testing.T) {
	target := TargetConfig{
		ID:   "t1",
		Type: "db",
		Database: DbConfig{
			Driver:      "postgres",
			DSN:         "postgres://user:pass@host:5432/db",
			PreHookSQL:  "SELECT pg_backup_start('vps_snapshot');",
			PostHookSQL: "SELECT pg_backup_stop();",
		},
		Command: "tar",
		Args:    []string{"-cf", "-", "/data"},
		S3Key:   "backups/data.tar.gz",
	}

	dbExec := &MockDbExecutor{}
	cmdRunner := &MockCommandRunner{
		Streams: map[string][]byte{
			"tar": []byte("compressed backup bytes"),
		},
	}
	uploader := &MockUploader{}

	ctx := context.Background()
	err := RunBackup(ctx, target, dbExec, cmdRunner, uploader)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verify SQL Hook Execution Order
	if len(dbExec.History) != 2 {
		t.Fatalf("expected 2 hooks to be executed, got: %d", len(dbExec.History))
	}
	if dbExec.History[0] != target.Database.PreHookSQL {
		t.Errorf("expected pre-hook first, got: %s", dbExec.History[0])
	}
	if dbExec.History[1] != target.Database.PostHookSQL {
		t.Errorf("expected post-hook second, got: %s", dbExec.History[1])
	}

	// Verify command run history
	if len(cmdRunner.RunHistory) != 1 || cmdRunner.RunHistory[0] != "tar -cf - /data" {
		t.Errorf("expected command run history to match, got: %v", cmdRunner.RunHistory)
	}

	// Verify S3 Upload key and data
	uploadedData, ok := uploader.Uploads[target.S3Key]
	if !ok {
		t.Fatalf("expected key %s to exist in uploads", target.S3Key)
	}
	if string(uploadedData) != "compressed backup bytes" {
		t.Errorf("expected uploaded data 'compressed backup bytes', got: %s", string(uploadedData))
	}
}

func TestRunBackup_PreHookFail(t *testing.T) {
	target := TargetConfig{
		ID:   "t2",
		Type: "db",
		Database: DbConfig{
			Driver:      "postgres",
			DSN:         "postgres://user:pass@host:5432/db",
			PreHookSQL:  "SELECT pg_backup_start('vps_snapshot');",
			PostHookSQL: "SELECT pg_backup_stop();",
		},
		Command: "tar",
		S3Key:   "backups/data.tar.gz",
	}

	dbExec := &MockDbExecutor{
		FailQueries: map[string]bool{
			"SELECT pg_backup_start('vps_snapshot');": true,
		},
	}
	cmdRunner := &MockCommandRunner{}
	uploader := &MockUploader{}

	ctx := context.Background()
	err := RunBackup(ctx, target, dbExec, cmdRunner, uploader)
	if err == nil {
		t.Fatal("expected pre-hook execution error, got nil")
	}

	// Pre-hook fails, so command must not start, upload must not run, and post-hook must NOT run
	if len(dbExec.History) != 1 {
		t.Errorf("expected only pre-hook in history, got: %v", dbExec.History)
	}
	if len(cmdRunner.RunHistory) != 0 {
		t.Errorf("expected no command execution, got: %v", cmdRunner.RunHistory)
	}
	if len(uploader.Uploads) != 0 {
		t.Errorf("expected no upload, got: %v", uploader.Uploads)
	}
}

func TestRunBackup_CommandStartFail(t *testing.T) {
	target := TargetConfig{
		ID:   "t3",
		Type: "db",
		Database: DbConfig{
			Driver:      "postgres",
			DSN:         "postgres://user:pass@host:5432/db",
			PreHookSQL:  "SELECT pg_backup_start('vps_snapshot');",
			PostHookSQL: "SELECT pg_backup_stop();",
		},
		Command: "tar",
		S3Key:   "backups/data.tar.gz",
	}

	dbExec := &MockDbExecutor{}
	cmdRunner := &MockCommandRunner{
		FailCmds: map[string]bool{
			"tar": true,
		},
	}
	uploader := &MockUploader{}

	ctx := context.Background()
	err := RunBackup(ctx, target, dbExec, cmdRunner, uploader)
	if err == nil {
		t.Fatal("expected command start error, got nil")
	}

	// Pre-hook runs, command fails to start, S3 upload does not run, Post-hook MUST still run
	if len(dbExec.History) != 2 {
		t.Fatalf("expected pre-hook and post-hook to run, got: %v", dbExec.History)
	}
	if dbExec.History[0] != target.Database.PreHookSQL || dbExec.History[1] != target.Database.PostHookSQL {
		t.Errorf("expected hook sequence, got: %v", dbExec.History)
	}
	if len(uploader.Uploads) != 0 {
		t.Errorf("expected no upload, got: %v", uploader.Uploads)
	}
}

func TestRunBackup_UploadFail(t *testing.T) {
	target := TargetConfig{
		ID:   "t4",
		Type: "db",
		Database: DbConfig{
			Driver:      "postgres",
			DSN:         "postgres://user:pass@host:5432/db",
			PreHookSQL:  "SELECT pg_backup_start('vps_snapshot');",
			PostHookSQL: "SELECT pg_backup_stop();",
		},
		Command: "tar",
		S3Key:   "backups/data.tar.gz",
	}

	dbExec := &MockDbExecutor{}
	cmdRunner := &MockCommandRunner{
		Streams: map[string][]byte{
			"tar": []byte("tar bytes"),
		},
	}
	uploader := &MockUploader{
		FailKeys: map[string]bool{
			"backups/data.tar.gz": true,
		},
	}

	ctx := context.Background()
	err := RunBackup(ctx, target, dbExec, cmdRunner, uploader)
	if err == nil {
		t.Fatal("expected S3 upload error, got nil")
	}

	// Pre-hook runs, command runs, S3 upload fails, Post-hook MUST still run
	if len(dbExec.History) != 2 {
		t.Fatalf("expected pre-hook and post-hook to run, got: %v", dbExec.History)
	}
	if dbExec.History[0] != target.Database.PreHookSQL || dbExec.History[1] != target.Database.PostHookSQL {
		t.Errorf("expected hook sequence, got: %v", dbExec.History)
	}
}

func TestRunWorkerPool_ConcurrencyAndOrder(t *testing.T) {
	targets := []TargetConfig{
		{
			ID:      "task-1",
			Command: "cmd-1",
			S3Key:   "key-1",
		},
		{
			ID:      "task-2",
			Command: "cmd-2",
			S3Key:   "key-2",
		},
		{
			ID:      "task-3",
			Command: "cmd-3",
			S3Key:   "key-3",
		},
	}

	dbExec := &MockDbExecutor{}
	cmdRunner := &MockCommandRunner{
		Streams: map[string][]byte{
			"cmd-1": []byte("data-1"),
			"cmd-2": []byte("data-2"),
			"cmd-3": []byte("data-3"),
		},
	}
	uploader := &MockUploader{}

	ctx := context.Background()
	uploaders := map[string]Uploader{"s3": uploader}
	errs := RunWorkerPool(ctx, targets, dbExec, cmdRunner, uploaders, 2)

	for i, err := range errs {
		if err != nil {
			t.Errorf("expected task %d to succeed, got error: %v", i+1, err)
		}
	}

	// Verify all uploads succeeded
	if len(uploader.Uploads) != 3 {
		t.Errorf("expected 3 uploads, got: %d", len(uploader.Uploads))
	}
	if string(uploader.Uploads["key-1"]) != "data-1" {
		t.Errorf("expected key-1 to have data-1")
	}
}

func TestRunWorkerPool_PanicRecovery(t *testing.T) {
	targets := []TargetConfig{
		{
			ID:      "task-1",
			Command: "cmd-normal",
			S3Key:   "key-normal",
		},
		{
			ID:      "task-panic",
			Command: "cmd-panic",
			S3Key:   "key-panic",
		},
	}

	dbExec := &MockDbExecutor{}
	cmdRunner := &MockCommandRunner{
		Streams: map[string][]byte{
			"cmd-normal": []byte("normal"),
		},
		PanicCmds: map[string]bool{
			"cmd-panic": true,
		},
	}
	uploader := &MockUploader{}

	ctx := context.Background()
	uploaders := map[string]Uploader{"s3": uploader}
	errs := RunWorkerPool(ctx, targets, dbExec, cmdRunner, uploaders, 1)

	// Worker 1 (normal) succeeds
	if errs[0] != nil {
		t.Errorf("expected task-1 to succeed, got: %v", errs[0])
	}

	// Worker 2 (panic) fails with recovered error
	if errs[1] == nil {
		t.Error("expected task-panic to return error, got nil")
	} else if !strings.Contains(errs[1].Error(), "panic") {
		t.Errorf("expected error message to contain 'panic', got: %v", errs[1])
	}
}

func BenchmarkWorkerPool(b *testing.B) {
	targets := []TargetConfig{
		{ID: "t1", Command: "cmd1", S3Key: "k1"},
		{ID: "t2", Command: "cmd2", S3Key: "k2"},
		{ID: "t3", Command: "cmd3", S3Key: "k3"},
		{ID: "t4", Command: "cmd4", S3Key: "k4"},
		{ID: "t5", Command: "cmd5", S3Key: "k5"},
	}

	uploader := &MockUploader{}
	dbExec := &MockDbExecutor{}
	cmdRunner := &MockCommandRunner{
		Streams: map[string][]byte{
			"cmd1": []byte("payload"),
			"cmd2": []byte("payload"),
			"cmd3": []byte("payload"),
			"cmd4": []byte("payload"),
			"cmd5": []byte("payload"),
		},
	}

	ctx := context.Background()
	uploaders := map[string]Uploader{"s3": uploader}

	b.ResetTimer()
	for b.Loop() {
		_ = RunWorkerPool(ctx, targets, dbExec, cmdRunner, uploaders, 4)
	}
}

func TestRunWorkerPool_StorageRouting(t *testing.T) {
	targets := []TargetConfig{
		{
			ID:          "s3-task",
			Command:     "cmd-1",
			S3Key:       "key-s3",
			StorageType: "s3",
		},
		{
			ID:          "gdrive-task",
			Command:     "cmd-2",
			S3Key:       "key-gdrive",
			StorageType: "gdrive",
		},
	}

	dbExec := &MockDbExecutor{}
	cmdRunner := &MockCommandRunner{
		Streams: map[string][]byte{
			"cmd-1": []byte("data-s3"),
			"cmd-2": []byte("data-gdrive"),
		},
	}
	s3Uploader := &MockUploader{}
	gdriveUploader := &MockUploader{}

	uploaders := map[string]Uploader{
		"s3":     s3Uploader,
		"gdrive": gdriveUploader,
	}

	ctx := context.Background()
	errs := RunWorkerPool(ctx, targets, dbExec, cmdRunner, uploaders, 2)

	for i, err := range errs {
		if err != nil {
			t.Errorf("task %d failed: %v", i, err)
		}
	}

	if data, ok := s3Uploader.Uploads["key-s3"]; !ok || string(data) != "data-s3" {
		t.Errorf("expected S3 upload to contain 'data-s3'")
	}
	if data, ok := gdriveUploader.Uploads["key-gdrive"]; !ok || string(data) != "data-gdrive" {
		t.Errorf("expected GDrive upload to contain 'data-gdrive'")
	}
}
