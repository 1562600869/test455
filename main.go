package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type Item struct {
	Value    string `json:"value"`
	ExpireAt int64  `json:"expire_at"`
}

type Store struct {
	mu   sync.RWMutex
	data map[string]*Item
}

type Request struct {
	Command string   `json:"command"`
	Args    []string `json:"args"`
}

type Response struct {
	Result interface{} `json:"result,omitempty"`
	Error  string      `json:"error,omitempty"`
}

var store *Store
var savePath string

func NewStore() *Store {
	return &Store{
		data: make(map[string]*Item),
	}
}

func (s *Store) isExpired(item *Item) bool {
	return item.ExpireAt > 0 && item.ExpireAt < time.Now().Unix()
}

func (s *Store) lazyDelete(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.data[key]
	if ok && s.isExpired(item) {
		delete(s.data, key)
		return true
	}
	return false
}

func (s *Store) periodicCleanup() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	const batchSize = 1000
	for range ticker.C {
		totalRemoved := 0
		for {
			s.mu.Lock()
			now := time.Now().Unix()
			batchCount := 0
			for k, v := range s.data {
				if v.ExpireAt > 0 && v.ExpireAt < now {
					delete(s.data, k)
					batchCount++
					if batchCount >= batchSize {
						break
					}
				}
			}
			s.mu.Unlock()
			totalRemoved += batchCount
			if batchCount < batchSize {
				break
			}
			time.Sleep(1 * time.Millisecond)
		}
		if totalRemoved > 0 {
			log.Printf("cleanup: removed %d expired keys", totalRemoved)
		}
	}
}

func (s *Store) Set(key, value string, expireSeconds int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item := &Item{Value: value}
	if expireSeconds > 0 {
		item.ExpireAt = time.Now().Unix() + int64(expireSeconds)
	}
	s.data[key] = item
}

func (s *Store) Get(key string) (string, bool) {
	s.lazyDelete(key)
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.data[key]
	if !ok {
		return "", false
	}
	return item.Value, true
}

func (s *Store) Del(keys []string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, k := range keys {
		if _, ok := s.data[k]; ok {
			delete(s.data, k)
			count++
		}
	}
	return count
}

func (s *Store) Exists(key string) bool {
	s.lazyDelete(key)
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.data[key]
	return ok
}

func (s *Store) Expire(key string, seconds int) bool {
	s.lazyDelete(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.data[key]
	if !ok {
		return false
	}
	item.ExpireAt = time.Now().Unix() + int64(seconds)
	return true
}

func (s *Store) TTL(key string) int {
	s.lazyDelete(key)
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.data[key]
	if !ok {
		return -2
	}
	if item.ExpireAt == 0 {
		return -1
	}
	ttl := item.ExpireAt - time.Now().Unix()
	if ttl < 0 {
		return -2
	}
	return int(ttl)
}

func (s *Store) Keys(pattern string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var keys []string
	now := time.Now().Unix()
	for k, v := range s.data {
		if v.ExpireAt > 0 && v.ExpireAt < now {
			continue
		}
		if matchPattern(pattern, k) {
			keys = append(keys, k)
		}
	}
	return keys
}

func matchPattern(pattern, key string) bool {
	matched, err := path.Match(pattern, key)
	if err != nil {
		return false
	}
	return matched
}

func (s *Store) Incr(key string) (int64, error) {
	s.lazyDelete(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.data[key]
	var n int64 = 0
	if ok {
		var err error
		n, err = strconv.ParseInt(item.Value, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("value is not an integer")
		}
	}
	if n == math.MaxInt64 {
		return 0, fmt.Errorf("increment or decrement would overflow")
	}
	n++
	if ok {
		item.Value = strconv.FormatInt(n, 10)
	} else {
		s.data[key] = &Item{Value: strconv.FormatInt(n, 10)}
	}
	return n, nil
}

func (s *Store) Decr(key string) (int64, error) {
	s.lazyDelete(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.data[key]
	var n int64 = 0
	if ok {
		var err error
		n, err = strconv.ParseInt(item.Value, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("value is not an integer")
		}
	}
	if n == math.MinInt64 {
		return 0, fmt.Errorf("increment or decrement would overflow")
	}
	n--
	if ok {
		item.Value = strconv.FormatInt(n, 10)
	} else {
		s.data[key] = &Item{Value: strconv.FormatInt(n, 10)}
	}
	return n, nil
}

func (s *Store) Save(filePath string) error {
	s.mu.RLock()
	snapshot := make(map[string]Item, len(s.data))
	for k, v := range s.data {
		snapshot[k] = *v
	}
	s.mu.RUnlock()

	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(filePath)
	if dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}
	return os.WriteFile(filePath, data, 0644)
}

func (s *Store) Load(filePath string) error {
	data, err := os.ReadFile(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.Unmarshal(data, &s.data)
}

func handler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	var req Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(Response{Error: "invalid JSON"})
		return
	}
	cmd := strings.ToUpper(req.Command)
	args := req.Args

	var resp Response
	switch cmd {
	case "SET":
		if len(args) < 2 {
			resp.Error = "SET requires at least 2 arguments"
			break
		}
		expire := 0
		if len(args) >= 4 && strings.ToUpper(args[2]) == "EX" {
			var err error
			expire, err = strconv.Atoi(args[3])
			if err != nil || expire <= 0 {
				resp.Error = "invalid expire time"
				break
			}
		}
		store.Set(args[0], args[1], expire)
		resp.Result = "OK"
	case "GET":
		if len(args) < 1 {
			resp.Error = "GET requires a key"
			break
		}
		val, ok := store.Get(args[0])
		if !ok {
			resp.Result = nil
		} else {
			resp.Result = val
		}
	case "DEL":
		if len(args) < 1 {
			resp.Error = "DEL requires at least one key"
			break
		}
		resp.Result = store.Del(args)
	case "EXISTS":
		if len(args) < 1 {
			resp.Error = "EXISTS requires a key"
			break
		}
		if store.Exists(args[0]) {
			resp.Result = 1
		} else {
			resp.Result = 0
		}
	case "EXPIRE":
		if len(args) < 2 {
			resp.Error = "EXPIRE requires key and seconds"
			break
		}
		sec, err := strconv.Atoi(args[1])
		if err != nil {
			resp.Error = "invalid seconds"
			break
		}
		if store.Expire(args[0], sec) {
			resp.Result = 1
		} else {
			resp.Result = 0
		}
	case "TTL":
		if len(args) < 1 {
			resp.Error = "TTL requires a key"
			break
		}
		resp.Result = store.TTL(args[0])
	case "KEYS":
		if len(args) < 1 {
			resp.Error = "KEYS requires a pattern"
			break
		}
		resp.Result = store.Keys(args[0])
	case "INCR":
		if len(args) < 1 {
			resp.Error = "INCR requires a key"
			break
		}
		n, err := store.Incr(args[0])
		if err != nil {
			resp.Error = err.Error()
		} else {
			resp.Result = n
		}
	case "DECR":
		if len(args) < 1 {
			resp.Error = "DECR requires a key"
			break
		}
		n, err := store.Decr(args[0])
		if err != nil {
			resp.Error = err.Error()
		} else {
			resp.Result = n
		}
	default:
		resp.Error = "unknown command: " + cmd
	}

	json.NewEncoder(w).Encode(resp)
}

func main() {
	flag.StringVar(&savePath, "save", "", "path to save data (e.g. --save ./data.json)")
	port := flag.Int("port", 8080, "server port")
	flag.Parse()

	store = NewStore()

	if savePath != "" {
		if err := store.Load(savePath); err != nil {
			log.Printf("warn: failed to load data: %v", err)
		} else {
			log.Printf("loaded data from %s", savePath)
		}
	}

	go store.periodicCleanup()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigChan
		log.Printf("received %v, shutting down...", sig)
		if savePath != "" {
			if err := store.Save(savePath); err != nil {
				log.Printf("error saving data: %v", err)
			} else {
				log.Printf("data saved to %s", savePath)
			}
		}
		os.Exit(0)
	}()

	http.HandleFunc("/", handler)
	addr := fmt.Sprintf(":%d", *port)
	log.Printf("server listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}
