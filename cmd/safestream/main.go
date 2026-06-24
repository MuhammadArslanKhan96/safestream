package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	_ "github.com/lib/pq"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

// S3Config holds S3/R2 connection credentials
type S3Config struct {
	Endpoint        string `json:"endpoint"`
	Region          string `json:"region"`
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	Bucket          string `json:"bucket"`
	ForcePathStyle  bool   `json:"force_path_style"`
}

// GDriveConfig holds Google Drive service account credentials
type GDriveConfig struct {
	CredentialsFile string `json:"credentials_file"`
	CredentialsJSON string `json:"credentials_json"`
	FolderID        string `json:"folder_id"`
}

// DbConfig holds database hooks parameters
type DbConfig struct {
	Driver      string `json:"driver"` // e.g. "postgres"
	DSN         string `json:"dsn"`
	PreHookSQL  string `json:"pre_hook_sql"`
	PostHookSQL string `json:"post_hook_sql"`
}

// TargetConfig represents one backup job definition
type TargetConfig struct {
	ID          string   `json:"id"`
	Type        string   `json:"type"` // "db" or "fs"
	StorageType string   `json:"storage_type"` // "s3" or "gdrive"
	Database    DbConfig `json:"database"`
	Command     string   `json:"command"`
	Args        []string `json:"args"`
	S3Key       string   `json:"s3_key"` // acts as the destination path/filename key
}

// Config is the main application configuration struct
type Config struct {
	S3          S3Config       `json:"s3"`
	GDrive      GDriveConfig   `json:"gdrive"`
	Targets     []TargetConfig `json:"targets"`
	Concurrency int            `json:"concurrency"`
}

// Interface abstractions for upload, DB execution, and Subprocess streaming.

type Uploader interface {
	Upload(ctx context.Context, key string, body io.Reader) error
}

type DbExecutor interface {
	Exec(ctx context.Context, driver, dsn, query string) error
}

type CommandRunner interface {
	RunStream(ctx context.Context, name string, args []string) (io.ReadCloser, error)
}

// Concrete Implementations

type RealS3Uploader struct {
	S3Client *s3.Client
	Bucket   string
	PartSize int64
}

func (u *RealS3Uploader) Upload(ctx context.Context, key string, body io.Reader) error {
	uploader := manager.NewUploader(u.S3Client, func(up *manager.Uploader) {
		up.PartSize = u.PartSize
		up.Concurrency = 1
	})

	_, err := uploader.Upload(ctx, &s3.PutObjectInput{
		Bucket: aws.String(u.Bucket),
		Key:    aws.String(key),
		Body:   body,
	})
	return err
}

type RealGDriveUploader struct {
	Service  *drive.Service
	FolderID string
}

func (g *RealGDriveUploader) Upload(ctx context.Context, key string, body io.Reader) error {
	filename := key
	if idx := strings.LastIndex(key, "/"); idx != -1 {
		filename = key[idx+1:]
	}

	f := &drive.File{
		Name: filename,
	}
	if g.FolderID != "" {
		f.Parents = []string{g.FolderID}
	}

	// Use Media with googleapi.ChunkSize to perform a memory-efficient resumable upload
	call := g.Service.Files.Create(f).Media(body, googleapi.ChunkSize(1024 * 1024))
	_, err := call.Context(ctx).Do()
	if err != nil {
		return fmt.Errorf("gdrive create file: %w", err)
	}
	return nil
}

type RealDbExecutor struct{}

func (r RealDbExecutor) Exec(ctx context.Context, driver, dsn, query string) error {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return fmt.Errorf("sql open: %w", err)
	}
	defer db.Close()

	_, err = db.ExecContext(ctx, query)
	if err != nil {
		return fmt.Errorf("sql exec: %w", err)
	}
	return nil
}

type RealCommandRunner struct{}

func (r RealCommandRunner) RunStream(ctx context.Context, name string, args []string) (io.ReadCloser, error) {
	return ExecStream(ctx, name, args)
}

// ExecStream starts the specified command, pipes stdout to a gzip.Writer in a separate
// goroutine, and returns an io.ReadCloser from which the caller reads the compressed bytes.
func ExecStream(ctx context.Context, name string, args []string) (io.ReadCloser, error) {
	cmd := exec.CommandContext(ctx, name, args...)

	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("command start: %w", err)
	}

	pr, pw := io.Pipe()

	go func() {
		gw := gzip.NewWriter(pw)

		// Pipe raw process output to gzip compressor
		_, copyErr := io.Copy(gw, stdout)
		closeErr := gw.Close()

		// Wait for command exit status
		waitErr := cmd.Wait()

		var finalErr error
		if copyErr != nil {
			finalErr = fmt.Errorf("stream copy: %w", copyErr)
		} else if closeErr != nil {
			finalErr = fmt.Errorf("gzip close: %w", closeErr)
		} else if waitErr != nil {
			stderrStr := strings.TrimSpace(stderrBuf.String())
			if stderrStr != "" {
				finalErr = fmt.Errorf("command failed: %w (stderr: %s)", waitErr, stderrStr)
			} else {
				finalErr = fmt.Errorf("command failed: %w", waitErr)
			}
		}

		_ = pw.CloseWithError(finalErr)
	}()

	return pr, nil
}

// RunBackup coordinates database pre-hooks, subprocess streaming, upload, and deferred post-hooks.
func RunBackup(ctx context.Context, target TargetConfig, dbExec DbExecutor, cmdRunner CommandRunner, uploader Uploader) (err error) {
	isDbHookActive := target.Database.DSN != "" && target.Database.PreHookSQL != "" && target.Database.PostHookSQL != ""

	if isDbHookActive {
		log.Printf("[%s] Executing Pre-Hook SQL: %s", target.ID, target.Database.PreHookSQL)
		err = dbExec.Exec(ctx, target.Database.Driver, target.Database.DSN, target.Database.PreHookSQL)
		if err != nil {
			return fmt.Errorf("pre-hook failed: %w", err)
		}

		defer func() {
			log.Printf("[%s] Executing Post-Hook SQL: %s", target.ID, target.Database.PostHookSQL)
			postCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			postErr := dbExec.Exec(postCtx, target.Database.Driver, target.Database.DSN, target.Database.PostHookSQL)
			if postErr != nil {
				log.Printf("[%s] ERROR executing Post-Hook: %v", target.ID, postErr)
				if err == nil {
					err = fmt.Errorf("post-hook failed: %w", postErr)
				}
			} else {
				log.Printf("[%s] Post-Hook executed successfully", target.ID)
			}
		}()
	}

	log.Printf("[%s] Initializing backup stream: %s %v", target.ID, target.Command, target.Args)
	stream, err := cmdRunner.RunStream(ctx, target.Command, target.Args)
	if err != nil {
		return fmt.Errorf("failed to start stream: %w", err)
	}
	defer stream.Close()

	log.Printf("[%s] Streaming backup to storage destination key: %s", target.ID, target.S3Key)
	err = uploader.Upload(ctx, target.S3Key, stream)
	if err != nil {
		return fmt.Errorf("upload failed: %w", err)
	}

	log.Printf("[%s] Backup finished successfully", target.ID)
	return nil
}

// RunWorkerPool executes backup targets concurrently with a worker pool and returns errors per target
func RunWorkerPool(ctx context.Context, targets []TargetConfig, dbExec DbExecutor, cmdRunner CommandRunner, uploaders map[string]Uploader, numWorkers int) []error {
	if numWorkers <= 0 {
		numWorkers = 1
	}
	if numWorkers > len(targets) {
		numWorkers = len(targets)
	}

	errs := make([]error, len(targets))

	type task struct {
		index  int
		target TargetConfig
	}

	taskChan := make(chan task, len(targets))
	for i, target := range targets {
		taskChan <- task{index: i, target: target}
	}
	close(taskChan)

	var wg sync.WaitGroup

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range taskChan {
				if ctx.Err() != nil {
					errs[t.index] = ctx.Err()
					continue
				}

				errs[t.index] = func() (err error) {
					defer func() {
						if r := recover(); r != nil {
							log.Printf("[%s] Worker recovered from panic: %v", t.target.ID, r)
							err = fmt.Errorf("panic: %v", r)
						}
					}()

					storageType := strings.ToLower(t.target.StorageType)
					if storageType == "" {
						storageType = "s3"
					}

					uploader, ok := uploaders[storageType]
					if !ok {
						return fmt.Errorf("unsupported storage type: %s (uploader not configured)", storageType)
					}

					return RunBackup(ctx, t.target, dbExec, cmdRunner, uploader)
				}()
			}
		}()
	}

	wg.Wait()
	return errs
}

// LoadConfig loads the configuration file and overrides fields from env variables if present
func LoadConfig(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config file: %w", err)
	}
	defer file.Close()

	var cfg Config
	if err := json.NewDecoder(file).Decode(&cfg); err != nil {
		return nil, fmt.Errorf("decode config file: %w", err)
	}

	// Environment variable overrides
	if val := os.Getenv("SAFESTREAM_S3_ENDPOINT"); val != "" {
		cfg.S3.Endpoint = val
	}
	if val := os.Getenv("SAFESTREAM_S3_REGION"); val != "" {
		cfg.S3.Region = val
	}
	if val := os.Getenv("SAFESTREAM_S3_ACCESS_KEY_ID"); val != "" {
		cfg.S3.AccessKeyID = val
	}
	if val := os.Getenv("SAFESTREAM_S3_SECRET_ACCESS_KEY"); val != "" {
		cfg.S3.SecretAccessKey = val
	}
	if val := os.Getenv("SAFESTREAM_S3_BUCKET"); val != "" {
		cfg.S3.Bucket = val
	}
	if val := os.Getenv("SAFESTREAM_GDRIVE_CREDENTIALS_FILE"); val != "" {
		cfg.GDrive.CredentialsFile = val
	}
	if val := os.Getenv("SAFESTREAM_GDRIVE_CREDENTIALS_JSON"); val != "" {
		cfg.GDrive.CredentialsJSON = val
	}
	if val := os.Getenv("SAFESTREAM_GDRIVE_FOLDER_ID"); val != "" {
		cfg.GDrive.FolderID = val
	}

	return &cfg, nil
}

func NewGDriveClient(ctx context.Context, cfg GDriveConfig) (*drive.Service, error) {
	var opt option.ClientOption

	if cfg.CredentialsJSON != "" {
		opt = option.WithCredentialsJSON([]byte(cfg.CredentialsJSON))
	} else if cfg.CredentialsFile != "" {
		opt = option.WithCredentialsFile(cfg.CredentialsFile)
	} else {
		return nil, fmt.Errorf("no Google Drive credentials configured")
	}

	srv, err := drive.NewService(ctx, opt)
	if err != nil {
		return nil, fmt.Errorf("drive service creation failed: %w", err)
	}
	return srv, nil
}

func main() {
	configPath := flag.String("config", "config.json", "Path to SafeStream configuration JSON file")
	flag.Parse()

	log.Println("Starting SafeStream daemon...")

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("Fatal: failed to load configuration: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	uploaders := make(map[string]Uploader)

	needsS3 := false
	needsGDrive := false
	for _, t := range cfg.Targets {
		st := strings.ToLower(t.StorageType)
		if st == "gdrive" {
			needsGDrive = true
		} else {
			needsS3 = true
		}
	}

	if needsS3 {
		if cfg.S3.Bucket == "" {
			log.Fatal("Fatal: S3/R2 Bucket name is required for S3 targets")
		}

		var s3Opts []func(*config.LoadOptions) error
		if cfg.S3.AccessKeyID != "" && cfg.S3.SecretAccessKey != "" {
			s3Opts = append(s3Opts, config.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(cfg.S3.AccessKeyID, cfg.S3.SecretAccessKey, ""),
			))
		}
		if cfg.S3.Region != "" {
			s3Opts = append(s3Opts, config.WithRegion(cfg.S3.Region))
		} else {
			s3Opts = append(s3Opts, config.WithRegion("us-east-1"))
		}

		awsCfg, err := config.LoadDefaultConfig(ctx, s3Opts...)
		if err != nil {
			log.Fatalf("Fatal: failed to load AWS configuration: %v", err)
		}

		s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
			if cfg.S3.Endpoint != "" {
				o.BaseEndpoint = aws.String(cfg.S3.Endpoint)
			}
			o.UsePathStyle = cfg.S3.ForcePathStyle
		})

		uploaders["s3"] = &RealS3Uploader{
			S3Client: s3Client,
			Bucket:   cfg.S3.Bucket,
			PartSize: 5 * 1024 * 1024,
		}
	}

	if needsGDrive {
		srv, err := NewGDriveClient(ctx, cfg.GDrive)
		if err != nil {
			log.Fatalf("Fatal: failed to load Google Drive client: %v", err)
		}
		uploaders["gdrive"] = &RealGDriveUploader{
			Service:  srv,
			FolderID: cfg.GDrive.FolderID,
		}
	}

	dbExec := &RealDbExecutor{}
	cmdRunner := &RealCommandRunner{}

	log.Printf("Starting backup execution for %d targets with concurrency %d...", len(cfg.Targets), cfg.Concurrency)
	errs := RunWorkerPool(ctx, cfg.Targets, dbExec, cmdRunner, uploaders, cfg.Concurrency)

	hasErrors := false
	for i, targetErr := range errs {
		target := cfg.Targets[i]
		if targetErr != nil {
			log.Printf("Backup FAILED for target [%s]: %v", target.ID, targetErr)
			hasErrors = true
		} else {
			log.Printf("Backup SUCCESS for target [%s]", target.ID)
		}
	}

	if hasErrors {
		log.Println("SafeStream run completed with errors")
		os.Exit(1)
	}

	log.Println("SafeStream run completed successfully")
}
