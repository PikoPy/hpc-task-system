// Модуль асинхронной обработки вычислительных задач (диспетчер).
//
//   - TCP-сервер для клиентов (порт 8080), бинарный протокол 52 байта на задачу;
//   - приоритетная очередь на двоичной куче, O(log n);
//   - балансировщик: ECT (по умолчанию) или Least-Loaded score = l_j / w_j;
//   - пул постоянных TCP-соединений с узлами с автопереподключением;
//   - heartbeat 5 с, таймаут 30 с, до 3 попыток на разных узлах,
//     изоляция узла на 60 с после 5 ошибок подряд или зависания.
//
// Ответы не кешируются: клиент получает только ответ, вычисленный узлом
// для его задачи; повторная отправка задачи вычисляется заново.
//
//	go run ./module -config config.json [-v]
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
)

type WorkerConfig struct {
	Addr     string  `json:"addr"`
	Weight   float64 `json:"weight"`   // w_j — относительная мощность узла (начальная оценка)
	Capacity int     `json:"capacity"` // c_j — макс. число задач, переданных узлу одновременно
}

type Config struct {
	Listen            string         `json:"listen"`
	Balancer          string         `json:"balancer"` // "ect" | "least-loaded"
	Order             string         `json:"order"`    // ECT: "lpt" (сначала тяжёлые) | "fifo"
	TaskTimeoutSec    int            `json:"task_timeout_sec"`
	HeartbeatSec      int            `json:"heartbeat_interval_sec"`
	MaxAttempts       int            `json:"max_attempts"`
	FailureThreshold  int            `json:"failure_threshold"`
	IsolationSec      int            `json:"isolation_sec"`
	NodeOverloadQueue int            `json:"node_overload_queue"`
	Workers           []WorkerConfig `json:"workers"`
}

func defaultConfig() Config {
	c := Config{
		Listen:            "0.0.0.0:8080",
		Balancer:          "ect",
		Order:             "lpt",
		TaskTimeoutSec:    30,
		HeartbeatSec:      5,
		MaxAttempts:       3,
		FailureThreshold:  5,
		IsolationSec:      60,
		NodeOverloadQueue: 100,
	}
	for _, p := range []string{"9001", "9002", "9003", "9004"} {
		c.Workers = append(c.Workers, WorkerConfig{Addr: "127.0.0.1:" + p, Weight: 1, Capacity: 2})
	}
	return c
}

func loadConfig(path string) (Config, error) {
	cfg := defaultConfig()
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		log.Printf("Файл %s не найден — используется конфигурация по умолчанию", path)
	} else if err != nil {
		return cfg, err
	} else {
		data = trimBOM(data)
		cfg.Workers = nil
		if err := json.Unmarshal(data, &cfg); err != nil {
			return cfg, fmt.Errorf("разбор %s: %w", path, err)
		}
	}
	// Переопределения из окружения — удобно для Docker.
	if v := os.Getenv("HPC_LISTEN"); v != "" {
		cfg.Listen = v
	}
	if v := os.Getenv("HPC_BALANCER"); v != "" {
		cfg.Balancer = v
	}
	if v := os.Getenv("HPC_ORDER"); v != "" {
		cfg.Order = v
	}
	if v := os.Getenv("HPC_WORKERS"); v != "" {
		// Формат: host:port[@вес[@ёмкость]],...
		cfg.Workers = nil
		for _, item := range strings.Split(v, ",") {
			parts := strings.Split(strings.TrimSpace(item), "@")
			wc := WorkerConfig{Addr: parts[0]}
			if len(parts) > 1 {
				fmt.Sscan(parts[1], &wc.Weight)
			}
			if len(parts) > 2 {
				fmt.Sscan(parts[2], &wc.Capacity)
			}
			cfg.Workers = append(cfg.Workers, wc)
		}
	}
	for i := range cfg.Workers {
		if cfg.Workers[i].Weight <= 0 {
			cfg.Workers[i].Weight = 1
		}
		if cfg.Workers[i].Capacity <= 0 {
			cfg.Workers[i].Capacity = 2
		}
	}
	if len(cfg.Workers) == 0 {
		return cfg, errors.New("в конфигурации нет ни одного узла")
	}
	switch cfg.Order {
	case "", "lpt":
		cfg.Order = "lpt"
	case "fifo":
	default:
		return cfg, fmt.Errorf("неизвестный порядок %q (lpt | fifo)", cfg.Order)
	}
	switch cfg.Balancer {
	case "", "ect":
		cfg.Balancer = "ect"
	case "least-loaded":
	default:
		return cfg, fmt.Errorf("неизвестный балансировщик %q (ect | least-loaded)", cfg.Balancer)
	}
	return cfg, nil
}

func trimBOM(b []byte) []byte {
	if len(b) >= 3 && b[0] == 0xEF && b[1] == 0xBB && b[2] == 0xBF {
		return b[3:]
	}
	return b
}

func main() {
	cfgPath := flag.String("config", "config.json", "путь к конфигурации диспетчера")
	verbose := flag.Bool("v", false, "подробный лог по каждой задаче и состоянию узлов")
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		log.Fatal("Ошибка конфигурации: ", err)
	}
	if err := NewServer(cfg, *verbose).Start(); err != nil {
		log.Fatal("Ошибка запуска: ", err)
	}
}
