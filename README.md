# GoSubRecon

A high-performance, concurrent subdomain discovery tool written in Go.

GoSubRecon takes a list of target domains, scrapes their homepages concurrently, extracts exposed subdomains using regex pattern matching, and safely persists the relational data into a local SQLite database.

It is designed to be memory-efficient, utilizing a streaming pipeline with bounded channels and backpressure to ensure RAM usage remains flat regardless of the input size.

## Features

* **Concurrent Worker Pool:** Processes multiple targets simultaneously (default: 10 concurrent workers) for rapid discovery.
* **Streaming Pipeline:** Reads, processes, and writes data in a continuous stream, preventing memory exhaustion on massive lists.
* **SQLite Persistence:** Uses optimized database transactions and `UPSERT` logic to store relational data (Domains -> Subdomains).
* **Automated Failure Reporting:** Catches HTTP errors, timeouts, and read failures, exporting them to a structured JSON-lines report file for later review.
* **Context-Aware Cancellation:** Built-in context propagation prevents goroutine leaks.

## Prerequisites

Because this project relies on `github.com/mattn/go-sqlite3`, which is a CGO wrapper around the SQLite C library, you must have `gcc` (or a compatible C compiler) installed on your system.

* [Go 1.25+](https://go.dev/dl/)
* GCC / MinGW (for Windows users)

## Installation

1. Clone the repository:
```bash
git clone https://github.com/medunes/gosubrecon.git
cd gosubrecon

```


2. Download dependencies:
```bash
go mod tidy

```


3. Build the binary:
```bash
go build -o gosubrecon main.go

```



## Usage

Create a plain text file (e.g., `sites.txt`) containing the domains you want to scan, one per line:

```text
example.com
https://test.com
another-site.org

```

*(Note: The tool will automatically prepend `https://` if no protocol is specified).*

### Basic Run

Run the tool against your target list. By default, it will save failures to `report.txt`.

```bash
./gosubrecon sites.txt

```

### Advanced Run

You can customize the failure report output file using the `-r` flag. If you want to disable the failure report entirely, pass an empty string.

```bash
# Save report to a custom file
./gosubrecon sites.txt -r failures.jsonl

# Disable failure reporting
./gosubrecon sites.txt -r ""

```

## Output & Data Structure

### 1. SQLite Database (`domains.sqlite`)

The tool automatically generates a SQLite database in the current directory with two relational tables:

* `domain`: Stores the base domain name and timestamps.
* `subdomain`: Stores the discovered subdomains linked to their parent domain ID.

### 2. Failure Report (`report.txt`)

If a site times out or refuses the connection, the failure is logged as a JSON object on a new line:

```json
{"Url":"https://example.com","Message":"Get \"https://example.com\": context deadline exceeded","Code":0,"Duration":5000000000}

```

## TO-DO (Upcoming Production Features)

* [ ] Implement `io.LimitReader` to protect against tarpit servers and infinite-read memory exhaustion.
* [ ] Spoof standard browser `User-Agent` headers to bypass basic WAF blocking.
* [ ] Add `os/signal` listeners to gracefully commit database transactions and drain HTTP requests on `Ctrl+C`.
* [ ] Enable SQLite WAL mode (`PRAGMA journal_mode=WAL;`) for safer concurrent database writes.
* [ ] Add tests, refactor eventually..
