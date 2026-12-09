package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed index.html
var indexHTML string

const (
	jsonContentType = "application/json; charset=utf-8"
	htmlContentType = "text/html; charset=utf-8"
	maxBodyBytes    = 64 * 1024
	maxAmount       = int64(1_000_000_000_000)
)

// ── Expense types ──

type Kind string

const (
	KindIncome  Kind = "income"
	KindExpense Kind = "expense"
)

type Transaction struct {
	ID       uint32 `json:"id"`
	Date     string `json:"date"`
	Kind     Kind   `json:"kind"`
	Category string `json:"category"`
	Amount   int64  `json:"amount"`
	Note     string `json:"note"`
}

type Input struct {
	Date     string `json:"date"`
	Kind     Kind   `json:"kind"`
	Category string `json:"category"`
	Amount   int64  `json:"amount"`
	Note     string `json:"note"`
}

type Store struct {
	mu    sync.RWMutex
	Items []Transaction `json:"items"`
	path  string
}

// ── Todo types ──

type Priority string

const (
	PriorityLow    Priority = "low"
	PriorityNormal Priority = "normal"
	PriorityHigh   Priority = "high"
)

type Todo struct {
	ID       uint32   `json:"id"`
	Title    string   `json:"title"`
	Done     bool     `json:"done"`
	Priority Priority `json:"priority"`
	DueDate  string   `json:"due_date"`
}

type TodoInput struct {
	Title    string   `json:"title"`
	Done     bool     `json:"done"`
	Priority Priority `json:"priority"`
	DueDate  string   `json:"due_date"`
}

type TodoStore struct {
	mu    sync.RWMutex
	Items []Todo `json:"items"`
	path  string
}

// ── Atomic JSON persistence ──

func writeAtomicJSON(path string, v any) error {
	payload, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')

	dir := filepath.Dir(path)
	if dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, payload, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func LoadStore(path string) (*Store, error) {
	s := &Store{
		Items: make([]Transaction, 0),
		path:  path,
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil
		}
		return nil, fmt.Errorf("không đọc được file %s: %w", path, err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return s, nil
	}
	if err := json.Unmarshal(data, s); err != nil {
		return nil, fmt.Errorf("file %s bị lỗi định dạng: %w", path, err)
	}
	if s.Items == nil {
		s.Items = make([]Transaction, 0)
	}
	return s, nil
}

func (s *Store) saveLocked() error {
	return writeAtomicJSON(s.path, s)
}

func (s *Store) nextIDLocked() uint32 {
	var maxID uint32
	for _, item := range s.Items {
		if item.ID > maxID {
			maxID = item.ID
		}
	}
	return maxID + 1
}

func (s *Store) List() []Transaction {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Transaction, len(s.Items))
	copy(out, s.Items)
	return out
}

func parseAndValidateInput(raw []byte) (Input, error) {
	var in Input
	if err := json.Unmarshal(raw, &in); err != nil {
		return Input{}, fmt.Errorf("dữ liệu không hợp lệ: %w", err)
	}

	in.Category = strings.TrimSpace(in.Category)
	in.Note = strings.TrimSpace(in.Note)

	if _, err := time.Parse("2006-01-02", in.Date); err != nil {
		return Input{}, errors.New("ngày không hợp lệ (cần định dạng YYYY-MM-DD)")
	}
	if in.Kind != KindIncome && in.Kind != KindExpense {
		return Input{}, errors.New("loại giao dịch phải là 'income' hoặc 'expense'")
	}
	if in.Category == "" {
		return Input{}, errors.New("danh mục không được để trống")
	}
	if len([]rune(in.Category)) > 50 {
		return Input{}, errors.New("danh mục tối đa 50 ký tự")
	}
	if len([]rune(in.Note)) > 200 {
		return Input{}, errors.New("ghi chú tối đa 200 ký tự")
	}
	if in.Amount <= 0 || in.Amount > maxAmount {
		return Input{}, errors.New("số tiền phải lớn hơn 0 và không quá 1.000 tỷ")
	}
	return in, nil
}

func (s *Store) Create(raw []byte) (int, any) {
	in, err := parseAndValidateInput(raw)
	if err != nil {
		return http.StatusBadRequest, map[string]string{"error": err.Error()}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx := Transaction{
		ID:       s.nextIDLocked(),
		Date:     in.Date,
		Kind:     in.Kind,
		Category: in.Category,
		Amount:   in.Amount,
		Note:     in.Note,
	}
	s.Items = append(s.Items, tx)
	if err := s.saveLocked(); err != nil {
		s.Items = s.Items[:len(s.Items)-1]
		return http.StatusInternalServerError, map[string]string{"error": "Không lưu được dữ liệu: " + err.Error()}
	}
	return http.StatusCreated, tx
}

func (s *Store) Update(id uint32, raw []byte) (int, any) {
	in, err := parseAndValidateInput(raw)
	if err != nil {
		return http.StatusBadRequest, map[string]string{"error": err.Error()}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	idx := -1
	for i, item := range s.Items {
		if item.ID == id {
			idx = i
			break
		}
	}
	if idx == -1 {
		return http.StatusNotFound, map[string]string{"error": "Không tìm thấy giao dịch"}
	}

	old := s.Items[idx]
	updated := Transaction{
		ID:       id,
		Date:     in.Date,
		Kind:     in.Kind,
		Category: in.Category,
		Amount:   in.Amount,
		Note:     in.Note,
	}
	s.Items[idx] = updated
	if err := s.saveLocked(); err != nil {
		s.Items[idx] = old
		return http.StatusInternalServerError, map[string]string{"error": "Không lưu được dữ liệu: " + err.Error()}
	}
	return http.StatusOK, updated
}

func (s *Store) Delete(id uint32) (int, any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	idx := -1
	for i, item := range s.Items {
		if item.ID == id {
			idx = i
			break
		}
	}
	if idx == -1 {
		return http.StatusNotFound, map[string]string{"error": "Không tìm thấy giao dịch"}
	}

	removed := s.Items[idx]
	s.Items = append(s.Items[:idx], s.Items[idx+1:]...)
	if err := s.saveLocked(); err != nil {
		s.Items = append(s.Items, Transaction{})
		copy(s.Items[idx+1:], s.Items[idx:])
		s.Items[idx] = removed
		return http.StatusInternalServerError, map[string]string{"error": "Không lưu được dữ liệu: " + err.Error()}
	}
	return http.StatusOK, map[string]uint32{"deleted": id}
}

func LoadTodoStore(path string) (*TodoStore, error) {
	s := &TodoStore{
		Items: make([]Todo, 0),
		path:  path,
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil
		}
		return nil, fmt.Errorf("không đọc được file %s: %w", path, err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return s, nil
	}
	if err := json.Unmarshal(data, s); err != nil {
		return nil, fmt.Errorf("file %s bị lỗi định dạng: %w", path, err)
	}
	if s.Items == nil {
		s.Items = make([]Todo, 0)
	}
	return s, nil
}

func (s *TodoStore) saveLocked() error {
	return writeAtomicJSON(s.path, s)
}

func (s *TodoStore) nextIDLocked() uint32 {
	var maxID uint32
	for _, it := range s.Items {
		if it.ID > maxID {
			maxID = it.ID
		}
	}
	return maxID + 1
}

func (s *TodoStore) List() []Todo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Todo, len(s.Items))
	copy(out, s.Items)
	return out
}

func parseTodoInput(raw []byte) (TodoInput, error) {
	var in TodoInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return TodoInput{}, fmt.Errorf("dữ liệu không hợp lệ: %w", err)
	}

	in.Title = strings.TrimSpace(in.Title)
	in.DueDate = strings.TrimSpace(in.DueDate)
	if in.Priority == "" {
		in.Priority = PriorityNormal
	}

	if in.Title == "" {
		return TodoInput{}, errors.New("tiêu đề công việc không được để trống")
	}
	if len([]rune(in.Title)) > 200 {
		return TodoInput{}, errors.New("tiêu đề tối đa 200 ký tự")
	}
	if in.Priority != PriorityLow && in.Priority != PriorityNormal && in.Priority != PriorityHigh {
		return TodoInput{}, errors.New("mức ưu tiên phải là low, normal hoặc high")
	}
	if in.DueDate != "" {
		if _, err := time.Parse("2006-01-02", in.DueDate); err != nil {
			return TodoInput{}, errors.New("hạn chót phải có định dạng YYYY-MM-DD")
		}
	}
	return in, nil
}

func (s *TodoStore) Create(raw []byte) (int, any) {
	in, err := parseTodoInput(raw)
	if err != nil {
		return http.StatusBadRequest, map[string]string{"error": err.Error()}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	item := Todo{
		ID:       s.nextIDLocked(),
		Title:    in.Title,
		Done:     in.Done,
		Priority: in.Priority,
		DueDate:  in.DueDate,
	}
	s.Items = append(s.Items, item)
	if err := s.saveLocked(); err != nil {
		s.Items = s.Items[:len(s.Items)-1]
		return http.StatusInternalServerError, map[string]string{"error": "Không lưu được dữ liệu: " + err.Error()}
	}
	return http.StatusCreated, item
}

func (s *TodoStore) Update(id uint32, raw []byte) (int, any) {
	in, err := parseTodoInput(raw)
	if err != nil {
		return http.StatusBadRequest, map[string]string{"error": err.Error()}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	idx := -1
	for i, it := range s.Items {
		if it.ID == id {
			idx = i
			break
		}
	}
	if idx == -1 {
		return http.StatusNotFound, map[string]string{"error": "Không tìm thấy công việc"}
	}

	old := s.Items[idx]
	updated := Todo{
		ID:       id,
		Title:    in.Title,
		Done:     in.Done,
		Priority: in.Priority,
		DueDate:  in.DueDate,
	}
	s.Items[idx] = updated
	if err := s.saveLocked(); err != nil {
		s.Items[idx] = old
		return http.StatusInternalServerError, map[string]string{"error": "Không lưu được dữ liệu: " + err.Error()}
	}
	return http.StatusOK, updated
}

func (s *TodoStore) Delete(id uint32) (int, any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	idx := -1
	for i, it := range s.Items {
		if it.ID == id {
			idx = i
			break
		}
	}
	if idx == -1 {
		return http.StatusNotFound, map[string]string{"error": "Không tìm thấy công việc"}
	}

	removed := s.Items[idx]
	s.Items = append(s.Items[:idx], s.Items[idx+1:]...)
	if err := s.saveLocked(); err != nil {
		s.Items = append(s.Items, Todo{})
		copy(s.Items[idx+1:], s.Items[idx:])
		s.Items[idx] = removed
		return http.StatusInternalServerError, map[string]string{"error": "Không lưu được dữ liệu: " + err.Error()}
	}
	return http.StatusOK, map[string]uint32{"deleted": id}
}

// ── HTTP helpers ──

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", jsonContentType)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func isLocalHost(hostHeader string) bool {
	if hostHeader == "" {
		return false
	}
	name := hostHeader
	if idx := strings.LastIndex(hostHeader, ":"); idx != -1 {
		name = hostHeader[:idx]
	}
	name = strings.Trim(name, "[]")
	return name == "localhost" || name == "127.0.0.1"
}

func securityAndGuardMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set(
			"Content-Security-Policy",
			"default-src 'none'; connect-src 'self'; script-src 'unsafe-inline'; "+
				"style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'",
		)

		if !isLocalHost(r.Host) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "Host không hợp lệ"})
			return
		}

		if r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodDelete {
			ct := strings.ToLower(r.Header.Get("Content-Type"))
			if !strings.HasPrefix(ct, "application/json") {
				writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Cần Content-Type: application/json"})
				return
			}
		}

		next.ServeHTTP(w, r)
	})
}

func readJSONBody(r *http.Request) ([]byte, error) {
	defer r.Body.Close()
	return io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
}

func parseID(raw string) (uint32, bool) {
	v, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || v == 0 {
		return 0, false
	}
	return uint32(v), true
}

func main() {
	filePath := os.Getenv("CHITIEU_FILE")
	if filePath == "" {
		filePath = "chi_tieu.json"
	}
	todoFilePath := os.Getenv("TODO_FILE")
	if todoFilePath == "" {
		todoFilePath = "todos.json"
	}

	port := 8080
	if rawPort := os.Getenv("CHITIEU_PORT"); rawPort != "" {
		p, err := strconv.Atoi(rawPort)
		if err != nil || p < 1 || p > 65535 {
			log.Fatalf("CHITIEU_PORT không hợp lệ: %s", rawPort)
		}
		port = p
	}

	store, err := LoadStore(filePath)
	if err != nil {
		log.Fatalf("%v\nHãy sửa hoặc đổi tên file rồi chạy lại.", err)
	}
	todoStore, err := LoadTodoStore(todoFilePath)
	if err != nil {
		log.Fatalf("%v\nHãy sửa hoặc đổi tên file rồi chạy lại.", err)
	}

	mux := http.NewServeMux()

	serveIndex := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", htmlContentType)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(indexHTML))
	}

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Không tìm thấy"})
			return
		}
		serveIndex(w, r)
	})
	mux.HandleFunc("GET /index.html", serveIndex)

	// Expense routes
	mux.HandleFunc("GET /api/transactions", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, store.List())
	})
	mux.HandleFunc("POST /api/transactions", func(w http.ResponseWriter, r *http.Request) {
		body, err := readJSONBody(r)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Không đọc được nội dung gửi lên"})
			return
		}
		status, resp := store.Create(body)
		writeJSON(w, status, resp)
	})
	mux.HandleFunc("PUT /api/transactions/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, ok := parseID(r.PathValue("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Không tìm thấy"})
			return
		}
		body, err := readJSONBody(r)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Không đọc được nội dung gửi lên"})
			return
		}
		status, resp := store.Update(id, body)
		writeJSON(w, status, resp)
	})
	mux.HandleFunc("DELETE /api/transactions/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, ok := parseID(r.PathValue("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Không tìm thấy"})
			return
		}
		status, resp := store.Delete(id)
		writeJSON(w, status, resp)
	})

	// Todo routes
	mux.HandleFunc("GET /api/todos", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, todoStore.List())
	})
	mux.HandleFunc("POST /api/todos", func(w http.ResponseWriter, r *http.Request) {
		body, err := readJSONBody(r)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Không đọc được nội dung gửi lên"})
			return
		}
		status, resp := todoStore.Create(body)
		writeJSON(w, status, resp)
	})
	mux.HandleFunc("PUT /api/todos/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, ok := parseID(r.PathValue("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Không tìm thấy"})
			return
		}
		body, err := readJSONBody(r)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Không đọc được nội dung gửi lên"})
			return
		}
		status, resp := todoStore.Update(id, body)
		writeJSON(w, status, resp)
	})
	mux.HandleFunc("DELETE /api/todos/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, ok := parseID(r.PathValue("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Không tìm thấy"})
			return
		}
		status, resp := todoStore.Delete(id)
		writeJSON(w, status, resp)
	})

	listenAddr := fmt.Sprintf("127.0.0.1:%d", port)
	srv := &http.Server{
		Addr:         listenAddr,
		Handler:      securityAndGuardMiddleware(mux),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		fmt.Println("Quản lý chi tiêu & Todo đang chạy!")
		fmt.Printf("  Mở trình duyệt: http://127.0.0.1:%d\n", port)
		fmt.Printf("  Chi tiêu: %s (%d giao dịch)\n", filePath, len(store.List()))
		fmt.Printf("  Todo:     %s (%d việc)\n", todoFilePath, len(todoStore.List()))
		fmt.Println("  Nhấn Ctrl+C để dừng.")

		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Không mở được cổng %d: %v\nThử cổng khác: CHITIEU_PORT=8090 go run .", port, err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
