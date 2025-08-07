package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/gorilla/mux"
)

type LogEntry struct {
	ID        int       `json:"id"`
	File      string    `json:"file"`
	Message   string    `json:"message"`
	JSON      string    `json:"json,omitempty"`
	Timestamp time.Time `json:"timestamp"`
	Line      int       `json:"line"`
}

type DistinctMessage struct {
	Message string    `json:"message"`
	Count   int       `json:"count"`
	Files   []string  `json:"files"`
	LastSeen time.Time `json:"last_seen"`
}

type LogParser struct {
	entries         []LogEntry
	distinctMessages map[string]*DistinctMessage
	mu              sync.RWMutex
	watcher         *fsnotify.Watcher
	logDirs         []string
	fileOffsets     map[string]int64
}

func NewLogParser(logDirs []string) *LogParser {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Fatal(err)
	}

	return &LogParser{
		entries:          make([]LogEntry, 0),
		distinctMessages: make(map[string]*DistinctMessage),
		watcher:          watcher,
		logDirs:          logDirs,
		fileOffsets:      make(map[string]int64),
	}
}

func (lp *LogParser) Start() {
	// Initial scan of log directories
	lp.scanLogDirectories()

	// Start file watcher
	go lp.watchFiles()

	// Monitor for new files
	go lp.monitorDirectories()
}

func (lp *LogParser) scanLogDirectories() {
	for _, dir := range lp.logDirs {
		filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			
			if !d.IsDir() && strings.HasSuffix(path, ".log") {
				lp.processLogFile(path)
				lp.watcher.Add(path)
			}
			return nil
		})
	}
}

func (lp *LogParser) monitorDirectories() {
	for _, dir := range lp.logDirs {
		lp.watcher.Add(dir)
	}
}

func (lp *LogParser) watchFiles() {
	for {
		select {
		case event, ok := <-lp.watcher.Events:
			if !ok {
				return
			}

			if event.Op&fsnotify.Write == fsnotify.Write {
				lp.processLogFileIncremental(event.Name)
			} else if event.Op&fsnotify.Create == fsnotify.Create {
				if strings.HasSuffix(event.Name, ".log") {
					lp.watcher.Add(event.Name)
					lp.processLogFile(event.Name)
				}
			}

		case err, ok := <-lp.watcher.Errors:
			if !ok {
				return
			}
			log.Println("Watcher error:", err)
		}
	}
}

func (lp *LogParser) processLogFile(filename string) {
	file, err := os.Open(filename)
	if err != nil {
		log.Printf("Error opening file %s: %v", filename, err)
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	buf := make([]byte, 0, 1024*1024) // 1MB buffer for large lines
	scanner.Buffer(buf, 10*1024*1024) // 10MB max token size

	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := scanner.Text()
		if strings.TrimSpace(line) != "" {
			lp.parseLine(filename, line, lineNum)
		}
	}

	// Store file size as offset for incremental processing
	if stat, err := file.Stat(); err == nil {
		lp.fileOffsets[filename] = stat.Size()
	}

	if err := scanner.Err(); err != nil {
		log.Printf("Error scanning file %s: %v", filename, err)
	}
}

func (lp *LogParser) processLogFileIncremental(filename string) {
	file, err := os.Open(filename)
	if err != nil {
		log.Printf("Error opening file %s: %v", filename, err)
		return
	}
	defer file.Close()

	// Seek to last known position
	offset := lp.fileOffsets[filename]
	if _, err := file.Seek(offset, 0); err != nil {
		log.Printf("Error seeking file %s: %v", filename, err)
		return
	}

	scanner := bufio.NewScanner(file)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 10*1024*1024)

	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := scanner.Text()
		if strings.TrimSpace(line) != "" {
			lp.parseLine(filename, line, lineNum)
		}
	}

	// Update file offset
	if stat, err := file.Stat(); err == nil {
		lp.fileOffsets[filename] = stat.Size()
	}
}

func (lp *LogParser) parseLine(filename, line string, lineNum int) {
	lp.mu.Lock()
	defer lp.mu.Unlock()

	message, jsonPart := lp.extractMessageAndJSON(line)
	
	entry := LogEntry{
		ID:        len(lp.entries) + 1,
		File:      filepath.Base(filename),
		Message:   message,
		JSON:      jsonPart,
		Timestamp: time.Now(), // In real implementation, extract from log
		Line:      lineNum,
	}

	lp.entries = append(lp.entries, entry)

	// Update distinct messages
	if existing, exists := lp.distinctMessages[message]; exists {
		existing.Count++
		existing.LastSeen = entry.Timestamp
		// Add file if not already present
		found := false
		for _, f := range existing.Files {
			if f == entry.File {
				found = true
				break
			}
		}
		if !found {
			existing.Files = append(existing.Files, entry.File)
		}
	} else {
		lp.distinctMessages[message] = &DistinctMessage{
			Message:  message,
			Count:    1,
			Files:    []string{entry.File},
			LastSeen: entry.Timestamp,
		}
	}
}

func (lp *LogParser) extractMessageAndJSON(line string) (string, string) {
	line = strings.TrimSpace(line)
	
	// Laravel log format: [YYYY-MM-DD HH:MM:SS] environment.LEVEL: message {json}
	// We need to extract just the "message" part for distinct grouping
	
	// First, find and skip the timestamp part
	timestampEnd := -1
	if strings.HasPrefix(line, "[") {
		closeBracket := strings.Index(line, "]")
		if closeBracket > 0 {
			timestampEnd = closeBracket + 1
		}
	}
	
	if timestampEnd == -1 {
		// No timestamp found, process entire line
		return lp.extractJSONFromEnd(line)
	}
	
	// Skip timestamp, now find the log level part (e.g., "local.ERROR:")
	remaining := strings.TrimSpace(line[timestampEnd:])
	
	// Look for the pattern "environment.LEVEL:" 
	colonIndex := strings.Index(remaining, ":")
	if colonIndex == -1 {
		// No colon found, process remaining line
		return lp.extractJSONFromEnd(remaining)
	}
	
	// Extract message part (everything after "environment.LEVEL: ")
	messageWithJSON := strings.TrimSpace(remaining[colonIndex+1:])
	
	return lp.extractJSONFromEnd(messageWithJSON)
}

func (lp *LogParser) extractJSONFromEnd(line string) (string, string) {
	// Look for JSON-like patterns at the end of the line
	jsonStart := -1
	braceCount := 0
	inString := false
	escaped := false
	
	for i := len(line) - 1; i >= 0; i-- {
		char := line[i]
		
		if escaped {
			escaped = false
			continue
		}
		
		if char == '\\' {
			escaped = true
			continue
		}
		
		if char == '"' {
			inString = !inString
			continue
		}
		
		if inString {
			continue
		}
		
		if char == '}' {
			braceCount++
		} else if char == '{' {
			braceCount--
			if braceCount == 0 {
				jsonStart = i
				break
			}
		}
	}
	
	if jsonStart > 0 {
		message := strings.TrimSpace(line[:jsonStart])
		jsonPart := line[jsonStart:]
		
		// Validate JSON
		var temp interface{}
		if json.Unmarshal([]byte(jsonPart), &temp) == nil {
			return message, jsonPart
		}
	}
	
	return line, ""
}

func (lp *LogParser) searchEntries(query string, useRegex bool, fileFilter string, page, pageSize int) ([]LogEntry, int) {
	lp.mu.RLock()
	defer lp.mu.RUnlock()

	var results []LogEntry
	var pattern *regexp.Regexp
	var err error

	if useRegex {
		pattern, err = regexp.Compile(query)
		if err != nil {
			return results, 0
		}
	}

	// For non-regex searches, split query into terms for partial matching
	var searchTerms []string
	if !useRegex {
		// Split by spaces and filter out empty strings
		terms := strings.Fields(strings.ToLower(query))
		for _, term := range terms {
			if len(term) > 0 {
				searchTerms = append(searchTerms, term)
			}
		}
	}

	// Search through entries in reverse order (newest first)
	for i := len(lp.entries) - 1; i >= 0; i-- {
		entry := lp.entries[i]
		
		if fileFilter != "" && entry.File != fileFilter {
			continue
		}

		searchText := entry.Message
		if entry.JSON != "" {
			searchText += " " + entry.JSON
		}

		match := false
		if useRegex && pattern != nil {
			match = pattern.MatchString(searchText)
		} else if len(searchTerms) > 0 {
			// Check if ALL search terms are present (AND logic)
			searchTextLower := strings.ToLower(searchText)
			match = true
			for _, term := range searchTerms {
				if !strings.Contains(searchTextLower, term) {
					match = false
					break
				}
			}
		} else {
			// Fallback to original behavior if no terms
			match = strings.Contains(strings.ToLower(searchText), strings.ToLower(query))
		}

		if match {
			results = append(results, entry)
		}
	}

	totalResults := len(results)
	
	// Apply pagination
	start := (page - 1) * pageSize
	if start >= len(results) {
		return []LogEntry{}, totalResults
	}
	
	end := start + pageSize
	if end > len(results) {
		end = len(results)
	}
	
	return results[start:end], totalResults
}

func (lp *LogParser) getDistinctMessages() []DistinctMessage {
	lp.mu.RLock()
	defer lp.mu.RUnlock()

	var messages []DistinctMessage
	for _, msg := range lp.distinctMessages {
		messages = append(messages, *msg)
	}

	// Sort by count (descending)
	sort.Slice(messages, func(i, j int) bool {
		return messages[i].Count > messages[j].Count
	})

	return messages
}

func (lp *LogParser) getStats() map[string]interface{} {
	lp.mu.RLock()
	defer lp.mu.RUnlock()

	fileStats := make(map[string]int)
	for _, entry := range lp.entries {
		fileStats[entry.File]++
	}

	return map[string]interface{}{
		"total_entries":      len(lp.entries),
		"distinct_messages":  len(lp.distinctMessages),
		"files_monitored":    len(lp.fileOffsets),
		"entries_by_file":   fileStats,
	}
}

// HTTP Handlers
func (lp *LogParser) handleSearch(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query().Get("q")
	useRegex := r.URL.Query().Get("regex") == "true"
	fileFilter := r.URL.Query().Get("file")
	pageStr := r.URL.Query().Get("page")
	pageSizeStr := r.URL.Query().Get("page_size")
	
	page := 1
	if pageStr != "" {
		if p, err := strconv.Atoi(pageStr); err == nil && p > 0 {
			page = p
		}
	}
	
	pageSize := 50
	if pageSizeStr != "" {
		if ps, err := strconv.Atoi(pageSizeStr); err == nil && ps > 0 && ps <= 500 {
			pageSize = ps
		}
	}

	if query == "" {
		http.Error(w, "Query parameter 'q' is required", http.StatusBadRequest)
		return
	}

	results, totalResults := lp.searchEntries(query, useRegex, fileFilter, page, pageSize)
	
	totalPages := (totalResults + pageSize - 1) / pageSize
	
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"results":       results,
		"total":         totalResults,
		"page":          page,
		"page_size":     pageSize,
		"total_pages":   totalPages,
		"has_next":      page < totalPages,
		"has_previous":  page > 1,
	})
}

func (lp *LogParser) handleDistinct(w http.ResponseWriter, r *http.Request) {
	messages := lp.getDistinctMessages()
	
	limitStr := r.URL.Query().Get("limit")
	limit := 50
	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}
	
	if len(messages) > limit {
		messages = messages[:limit]
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(messages)
}

func (lp *LogParser) handleStats(w http.ResponseWriter, r *http.Request) {
	stats := lp.getStats()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func (lp *LogParser) handleIndex(w http.ResponseWriter, r *http.Request) {
	html := `
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Laravel Log Parser</title>
    <style>
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            margin: 0;
            padding: 20px;
            background-color: #f5f5f5;
        }
        .container {
            max-width: 1200px;
            margin: 0 auto;
            background: white;
            border-radius: 8px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.1);
            overflow: hidden;
        }
        .header {
            background: #2563eb;
            color: white;
            padding: 20px;
        }
        .header h1 {
            margin: 0;
            font-size: 24px;
        }
        .stats {
            display: flex;
            gap: 20px;
            margin-top: 10px;
        }
        .stat {
            background: rgba(255,255,255,0.2);
            padding: 10px 15px;
            border-radius: 4px;
            font-size: 14px;
        }
        .content {
            padding: 20px;
        }
        .search-form {
            display: flex;
            gap: 10px;
            margin-bottom: 20px;
            flex-wrap: wrap;
        }
        .search-input {
            flex: 1;
            min-width: 300px;
            padding: 10px;
            border: 1px solid #ddd;
            border-radius: 4px;
            font-size: 14px;
        }
        .search-btn, .clear-btn {
            padding: 10px 20px;
            background: #2563eb;
            color: white;
            border: none;
            border-radius: 4px;
            cursor: pointer;
            font-size: 14px;
        }
        .clear-btn {
            background: #6b7280;
        }
        .search-btn:hover {
            background: #1d4ed8;
        }
        .clear-btn:hover {
            background: #4b5563;
        }
        .filters {
            display: flex;
            gap: 15px;
            align-items: center;
            margin-bottom: 20px;
            flex-wrap: wrap;
        }
        .filter-group {
            display: flex;
            align-items: center;
            gap: 5px;
        }
        .filter-group label {
            font-size: 14px;
            color: #374151;
        }
        .filter-group input[type="checkbox"] {
            margin: 0;
        }
        .filter-group select, .filter-group input[type="number"] {
            padding: 5px 8px;
            border: 1px solid #ddd;
            border-radius: 4px;
            font-size: 14px;
        }
        .pagination {
            display: flex;
            justify-content: center;
            align-items: center;
            gap: 10px;
            margin: 20px 0;
            padding: 20px;
            border-top: 1px solid #e9ecef;
        }
        .pagination button {
            padding: 8px 16px;
            background: #f8f9fa;
            border: 1px solid #dee2e6;
            border-radius: 4px;
            cursor: pointer;
            font-size: 14px;
        }
        .pagination button:hover:not(:disabled) {
            background: #e9ecef;
        }
        .pagination button:disabled {
            opacity: 0.5;
            cursor: not-allowed;
        }
        .pagination .current-page {
            padding: 8px 16px;
            background: #2563eb;
            color: white;
            border-radius: 4px;
            font-weight: bold;
        }
        .pagination-info {
            font-size: 14px;
            color: #6b7280;
            margin: 0 15px;
        }
        .results-info {
            background: #f0f9ff;
            border: 1px solid #bae6fd;
            padding: 12px;
            border-radius: 4px;
            margin-bottom: 20px;
            font-size: 14px;
            color: #0369a1;
        }
        .tabs {
            display: flex;
            border-bottom: 1px solid #ddd;
            margin-bottom: 20px;
        }
        .tab {
            padding: 10px 20px;
            background: #f9f9f9;
            border: none;
            cursor: pointer;
            font-size: 14px;
            border-bottom: 2px solid transparent;
        }
        .tab.active {
            background: white;
            border-bottom-color: #2563eb;
        }
        .tab-content {
            display: none;
        }
        .tab-content.active {
            display: block;
        }
        .log-entry {
            background: #f8f9fa;
            border: 1px solid #e9ecef;
            border-radius: 4px;
            margin-bottom: 10px;
            overflow: hidden;
        }
        .log-header {
            background: #e9ecef;
            padding: 8px 12px;
            font-size: 12px;
            color: #495057;
            display: flex;
            justify-content: space-between;
        }
        .log-message {
            padding: 12px;
            font-family: 'Monaco', 'Menlo', 'Ubuntu Mono', monospace;
            font-size: 13px;
            line-height: 1.4;
            word-break: break-word;
        }
        .log-json {
            background: #f1f3f4;
            padding: 12px;
            border-top: 1px solid #e9ecef;
            font-family: 'Monaco', 'Menlo', 'Ubuntu Mono', monospace;
            font-size: 12px;
            color: #d73a49;
            white-space: pre-wrap;
            max-height: 200px;
            overflow-y: auto;
        }
        .distinct-message {
            background: #f8f9fa;
            border: 1px solid #e9ecef;
            border-radius: 4px;
            margin-bottom: 8px;
            padding: 12px;
        }
        .distinct-header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 8px;
        }
        .distinct-count {
            background: #2563eb;
            color: white;
            padding: 2px 8px;
            border-radius: 12px;
            font-size: 12px;
            font-weight: bold;
        }
        .distinct-files {
            font-size: 11px;
            color: #6b7280;
            margin-top: 4px;
        }
        .distinct-message-text {
            font-family: 'Monaco', 'Menlo', 'Ubuntu Mono', monospace;
            font-size: 13px;
            word-break: break-word;
        }
        .loading {
            text-align: center;
            padding: 40px;
            color: #6b7280;
        }
        .no-results {
            text-align: center;
            padding: 40px;
            color: #6b7280;
            font-style: italic;
        }
        .error {
            background: #fef2f2;
            border: 1px solid #fecaca;
            color: #dc2626;
            padding: 12px;
            border-radius: 4px;
            margin-bottom: 20px;
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🔍 Laravel Log Parser</h1>
            <div class="stats" id="stats">
                <div class="stat">Loading stats...</div>
            </div>
        </div>
        
        <div class="content">
            <div class="search-form">
                <input type="text" id="searchQuery" class="search-input" placeholder="Enter search query or regex pattern..." />
                <button class="search-btn" onclick="performSearch()">Search</button>
                <button class="clear-btn" onclick="clearSearch()">Clear</button>
            </div>
            
            <div class="filters">
                <div class="filter-group">
                    <input type="checkbox" id="useRegex" />
                    <label for="useRegex">Use Regex</label>
                </div>
                <div class="filter-group">
                    <label for="fileFilter">File:</label>
                    <select id="fileFilter">
                        <option value="">All Files</option>
                    </select>
                </div>
                <div class="filter-group">
                    <label for="pageSize">Per Page:</label>
                    <select id="pageSize">
                        <option value="25">25</option>
                        <option value="50" selected>50</option>
                        <option value="100">100</option>
                        <option value="200">200</option>
                    </select>
                </div>
            </div>
            
            <div id="error" class="error" style="display: none;"></div>
            
            <div class="tabs">
                <button class="tab active" onclick="showTab('search')">Search Results</button>
                <button class="tab" onclick="showTab('distinct')">Distinct Messages</button>
            </div>
            
            <div id="search-tab" class="tab-content active">
                <div id="searchResults">
                    <div class="no-results">Enter a search query to see results</div>
                </div>
            </div>
            
            <div id="distinct-tab" class="tab-content">
                <div id="distinctResults">
                    <div class="loading">Loading distinct messages...</div>
                </div>
            </div>
        </div>
    </div>

    <script>
        let currentTab = 'search';
        let currentPage = 1;
        let currentSearchData = null;
        
        // Load initial data
        loadStats();
        loadDistinctMessages();
        
        // Search functionality
        function performSearch(page = 1) {
            const query = document.getElementById('searchQuery').value.trim();
            if (!query) {
                showError('Please enter a search query');
                return;
            }
            
            currentPage = page;
            clearError();
            showLoading('searchResults');
            
            const useRegex = document.getElementById('useRegex').checked;
            const fileFilter = document.getElementById('fileFilter').value;
            const pageSize = document.getElementById('pageSize').value;
            
            const params = new URLSearchParams({
                q: query,
                regex: useRegex,
                page: page,
                page_size: pageSize
            });
            
            if (fileFilter) {
                params.append('file', fileFilter);
            }
            
            fetch('/api/search?' + params)
                .then(response => response.json())
                .then(data => {
                    currentSearchData = data;
                    displaySearchResults(data);
                })
                .catch(error => {
                    showError('Search failed: ' + error.message);
                });
        }
        
        function clearSearch() {
            document.getElementById('searchQuery').value = '';
            document.getElementById('searchResults').innerHTML = '<div class="no-results">Enter a search query to see results</div>';
            currentSearchData = null;
            currentPage = 1;
            clearError();
        }
        
        function displaySearchResults(data) {
            const container = document.getElementById('searchResults');
            
            if (!data.results || data.results.length === 0) {
                container.innerHTML = '<div class="no-results">No results found</div>';
                return;
            }
            
            let html = '';
            
            // Results info
            const start = (data.page - 1) * data.page_size + 1;
            const end = Math.min(start + data.results.length - 1, data.total);
            html += '<div class="results-info">';
            html += '🔍 Showing ' + start + '-' + end + ' of ' + data.total.toLocaleString() + ' results';
            html += ' (Page ' + data.page + ' of ' + data.total_pages + ')';
            html += '</div>';
            
            // Results
            data.results.forEach(entry => {
                html += '<div class="log-entry">';
                html += '<div class="log-header">';
                html += '<span>' + entry.file + ':' + entry.line + '</span>';
                html += '<span>#' + entry.id + '</span>';
                html += '</div>';
                html += '<div class="log-message">' + escapeHtml(entry.message) + '</div>';
                if (entry.json) {
                    html += '<div class="log-json">' + escapeHtml(entry.json) + '</div>';
                }
                html += '</div>';
            });
            
            // Pagination
            if (data.total_pages > 1) {
                html += '<div class="pagination">';
                
                // Previous button
                if (data.has_previous) {
                    html += '<button onclick="performSearch(' + (data.page - 1) + ')">← Previous</button>';
                } else {
                    html += '<button disabled>← Previous</button>';
                }
                
                // Page info
                html += '<div class="pagination-info">';
                html += '<span class="current-page">' + data.page + '</span>';
                html += ' of ' + data.total_pages;
                html += '</div>';
                
                // Quick page jumps
                if (data.page > 2) {
                    html += '<button onclick="performSearch(1)">1</button>';
                    if (data.page > 3) {
                        html += '<span>...</span>';
                    }
                }
                
                if (data.page > 1) {
                    html += '<button onclick="performSearch(' + (data.page - 1) + ')">' + (data.page - 1) + '</button>';
                }
                
                if (data.page < data.total_pages) {
                    html += '<button onclick="performSearch(' + (data.page + 1) + ')">' + (data.page + 1) + '</button>';
                }
                
                if (data.page < data.total_pages - 1) {
                    if (data.page < data.total_pages - 2) {
                        html += '<span>...</span>';
                    }
                    html += '<button onclick="performSearch(' + data.total_pages + ')">' + data.total_pages + '</button>';
                }
                
                // Next button
                if (data.has_next) {
                    html += '<button onclick="performSearch(' + (data.page + 1) + ')">Next →</button>';
                } else {
                    html += '<button disabled>Next →</button>';
                }
                
                html += '</div>';
            }
            
            container.innerHTML = html;
        }
        
        function loadDistinctMessages() {
            fetch('/api/distinct?limit=50')
                .then(response => response.json())
                .then(data => {
                    displayDistinctMessages(data);
                })
                .catch(error => {
                    document.getElementById('distinctResults').innerHTML = '<div class="error">Failed to load distinct messages</div>';
                });
        }
        
        function displayDistinctMessages(messages) {
            const container = document.getElementById('distinctResults');
            
            if (!messages || messages.length === 0) {
                container.innerHTML = '<div class="no-results">No messages found</div>';
                return;
            }
            
            let html = '';
            messages.forEach(msg => {
                html += '<div class="distinct-message">';
                html += '<div class="distinct-header">';
                html += '<span class="distinct-count">' + msg.count + '</span>';
                html += '</div>';
                html += '<div class="distinct-message-text">' + escapeHtml(msg.message) + '</div>';
                html += '<div class="distinct-files">Files: ' + msg.files.join(', ') + '</div>';
                html += '</div>';
            });
            
            container.innerHTML = html;
        }
        
        function loadStats() {
            fetch('/api/stats')
                .then(response => response.json())
                .then(data => {
                    displayStats(data);
                })
                .catch(error => {
                    document.getElementById('stats').innerHTML = '<div class="stat">Failed to load stats</div>';
                });
        }
        
        function displayStats(data) {
            const container = document.getElementById('stats');
            container.innerHTML = 
                '<div class="stat">📝 ' + data.total_entries.toLocaleString() + ' entries</div>' +
                '<div class="stat">🔖 ' + data.distinct_messages.toLocaleString() + ' distinct</div>' +
                '<div class="stat">📁 ' + data.files_monitored + ' files</div>';
        }
        
        function showTab(tabName) {
            // Update active tab
            document.querySelectorAll('.tab').forEach(tab => tab.classList.remove('active'));
            document.querySelectorAll('.tab-content').forEach(content => content.classList.remove('active'));
            
            event.target.classList.add('active');
            document.getElementById(tabName + '-tab').classList.add('active');
            
            currentTab = tabName;
            
            // Reload data if needed
            if (tabName === 'distinct') {
                loadDistinctMessages();
            }
        }
        
        function showLoading(elementId) {
            document.getElementById(elementId).innerHTML = '<div class="loading">Searching...</div>';
        }
        
        function showError(message) {
            const errorDiv = document.getElementById('error');
            errorDiv.textContent = message;
            errorDiv.style.display = 'block';
        }
        
        function clearError() {
            document.getElementById('error').style.display = 'none';
        }
        
        function escapeHtml(text) {
            const div = document.createElement('div');
            div.textContent = text;
            return div.innerHTML;
        }
        
        // Handle Enter key in search input
        document.getElementById('searchQuery').addEventListener('keypress', function(e) {
            if (e.key === 'Enter') {
                performSearch();
            }
        });
        
        // Reset to page 1 when search parameters change
        document.getElementById('pageSize').addEventListener('change', function() {
            if (currentSearchData) {
                performSearch(1);
            }
        });
        
        // Auto-refresh stats every 30 seconds
        setInterval(loadStats, 30000);
    </script>
</body>
</html>`

	w.Header().Set("Content-Type", "text/html")
	w.Write([]byte(html))
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: go run main.go /path/to/logs [/path/to/more/logs...]")
		fmt.Println("Example: go run main.go /var/www/laravel/storage/logs")
		os.Exit(1)
	}

	logDirs := os.Args[1:]
	fmt.Printf("Starting Laravel Log Parser...\n")
	fmt.Printf("Monitoring directories: %v\n", logDirs)

	parser := NewLogParser(logDirs)
	parser.Start()

	router := mux.NewRouter()
	router.HandleFunc("/", parser.handleIndex).Methods("GET")
	router.HandleFunc("/api/search", parser.handleSearch).Methods("GET")
	router.HandleFunc("/api/distinct", parser.handleDistinct).Methods("GET")
	router.HandleFunc("/api/stats", parser.handleStats).Methods("GET")

	port := ":8080"
	fmt.Printf("Server starting on http://localhost%s\n", port)
	fmt.Println("Press Ctrl+C to stop")
	
	log.Fatal(http.ListenAndServe(port, router))
}