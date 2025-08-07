# Log Parser

A web-based tool for monitoring, searching, and analyzing log files in real time. 

*mainly built to analyze custom laravel logs*

## Features

- **Real-time log monitoring:** Watches specified directories for `.log` files and updates automatically as logs change.
- **Powerful search:** Search log entries with plain text or regular expressions, filter by file, and paginate results.
- **Distinct message analysis:** View unique log messages, their counts, and which files they appear in.
- **Statistics dashboard:** See total entries, distinct messages, and files monitored.
- **Modern web UI:** User-friendly interface for searching and browsing logs.

## Installation

1. **Clone the repository:**
    ```sh
    git clone https://github.com/shkabo/parsoye.git
    cd parsoye
    ```

2. **Install dependencies:**
    ```sh
    go mod tidy
    ```

3. **Build the project (optional):**
    ```sh
    go build -o parsoye
    ```

## Usage

### Run the Server

```sh
go run main.go /path/to/logs [/path/to/more/logs...]
```

Example:

```sh
go run main.go ./logs
```

- You can specify one or more directories to monitor for `.log` files.

### Access the Web UI

Open your browser and go to: [http://localhost:8080](http://localhost:8080)


## Development

- Requires Go 1.24+
- All logic is in [main.go](main.go)
- Logs are read incrementally for efficiency

## License

MIT License

---

*Made with ❤️ & vibe coded with Claude.ai*