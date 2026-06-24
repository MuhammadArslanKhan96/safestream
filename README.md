# 🚀 SafeStream

SafeStream is a high-performance, lightweight systems orchestration utility written in Go. It replaces bloated backup agents and fragile bash/cron pipelines by introducing **zero-disk-footprint streaming architecture**.

Instead of dumping heavy, uncompressed database files or full-server system images onto local host disks (which triggers storage spikes and risks corruption), SafeStream intercepts native OS sub-process outputs, compresses them in memory on the fly, and multiplexes the streams directly to your cloud object storage.

---

## ⚡ Core Engineering Features

- **Zero-Disk Buffering:** Couples Go’s `io.Reader` and `io.Writer` abstractions to stream data blocks directly over network sockets. A 50GB backup can be processed using less than 20MB of server RAM baseline.
- **Transactional Integrity (Pre/Post Hooks):** Protects active stateful databases from data corruption during full filesystem snapshots by executing atomic freeze/unfreeze state operations natively.
- **Fail-Safe Architecture:** Uses defensive Go `defer` blocks to guarantee that database engines are _always_ gracefully unfrozen, even if the target cloud network drops mid-stream.
- **Multi-Core Parallelism:** Manages concurrent multi-database routines simultaneously via a structured Goroutine worker pool and `sync.WaitGroup`.
- **Multi-Provider Cloud Factory:** Out-of-the-box support for **Cloudflare R2** (Zero egress fees), **AWS S3** (Enterprise standard), and **Google Drive** (Via secure Google Cloud Service Account JSON configurations).

---

## 🏗️ Architecture Design

Unlike traditional file-syncing utilities that require intermediary scratch files on the host machine, SafeStream binds system processes directly to the network payload pipe:

[Database Engine Process (stdout)]
│
▼
[io.Reader Interface]
│
▼
[gzip.NewWriter (In-Memory Compression)]
│
▼
[S3 Multi-Part Upload Manager / HTTP Client Stream]
│
▼
[Cloud Target: Cloudflare R2 / AWS S3 / Google Drive]

---

## ⚙️ Configuration Schema

SafeStream uses a single, human-readable YAML configuration file located at `/etc/safestream/config.yaml`:

```yaml
storage_targets:
  - name: production_r2
    provider: r2
    bucket: server-snapshots-bucket
    region: auto
    credentials:
      account_id: "cloudflare_account_id_hex_string"
      access_key_id: "R2_ACCESS_KEY_XYZ"
      secret_access_key: "R2_SECRET_KEY_ABC"

  - name: company_gdrive
    provider: gdrive
    folder_id: "gdrive_target_folder_id_string"
    credentials_file: "/etc/safestream/gdrive-service-account.json"

backup_routines:
  - name: client_crm
    type: postgres
    connection_string: "postgres://user:pass@localhost:5432/crm_db"
  - name: core_vps_filesystem
    type: vps_snapshot
    exclude_paths:
      - /proc
      - /sys
      - /dev
      - /run
      - /tmp
```
