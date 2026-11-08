package main

import (
	"bufio"
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"hpc-task-system/proto"
)

type Client struct {
	conn net.Conn
	wmu  sync.Mutex
}

func (c *Client) reply(resp *proto.Response) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.conn.Write(proto.SerializeResponse(resp)); err != nil {
		log.Printf("Не удалось отправить ответ клиенту %s: %v", c.conn.RemoteAddr(), err)
	}
}

type Server struct {
	cfg     Config
	verbose bool
	ect     bool

	timeout   time.Duration
	isolation time.Duration

	mu         sync.Mutex
	cond       *sync.Cond
	queue      PriorityQueue
	nodes      []*Node
	inflight   map[[16]byte]bool // ID задач, которые сейчас в системе
	seq        uint64
	normUnitMs map[uint16]float64 // общая оценка мс на единицу задачи для узла скорости 1
	candBuf    []*Node
	reserved   map[*Node]float64 // ECT: мс, зарезервированные ждущими задачами в текущем проходе
	topBuf     []*TaskItem

	statDone, statFailed, statRetries atomic.Int64
}

func NewServer(cfg Config, verbose bool) *Server {
	s := &Server{
		cfg:        cfg,
		verbose:    verbose,
		ect:        cfg.Balancer == "ect",
		timeout:    time.Duration(cfg.TaskTimeoutSec) * time.Second,
		isolation:  time.Duration(cfg.IsolationSec) * time.Second,
		inflight:   make(map[[16]byte]bool),
		normUnitMs: make(map[uint16]float64),
		reserved:   make(map[*Node]float64),
	}
	s.cond = sync.NewCond(&s.mu)
	heap.Init(&s.queue)
	var sumW float64
	for _, wc := range cfg.Workers {
		sumW += wc.Weight
	}
	meanW := sumW / float64(len(cfg.Workers))
	for _, wc := range cfg.Workers {
		s.nodes = append(s.nodes, newNode(wc, wc.Weight/meanW))
		log.Printf("Узел %s: w=%.2f, c=%d", wc.Addr, wc.Weight, wc.Capacity)
	}
	return s
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		return fmt.Errorf("не удалось запустить на %s: %w", s.cfg.Listen, err)
	}
	// Пул постоянных соединений: устанавливаются сразу при старте.
	for _, n := range s.nodes {
		go s.superviseNode(n)
		go s.heartbeatLoop(n)
	}
	go s.dispatcher()
	go s.housekeeping()

	log.Printf("Модуль запущен на %s (балансировщик %s, таймаут %s, heartbeat %d с, попыток %d)",
		s.cfg.Listen, s.cfg.Balancer, s.timeout, s.cfg.HeartbeatSec, s.cfg.MaxAttempts)

	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			tc.SetNoDelay(true)
		}
		go s.handleClient(conn)
	}
}

// ------------------------------------------------------------- приём от клиента

// Клиент может отправлять несколько задач по одному соединению; ответы
// приходят по мере готовности и сопоставляются по TaskID.
func (s *Server) handleClient(conn net.Conn) {
	defer conn.Close()
	cl := &Client{conn: conn}
	r := bufio.NewReaderSize(conn, 64*1024)
	for {
		task, err := proto.DeserializeTask(r)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				log.Printf("Клиент %s: %v", conn.RemoteAddr(), err)
			}
			return
		}
		if task.Priority < proto.MinPriority || task.Priority > proto.MaxPriority {
			cl.reply(errorResponse(task.ID, proto.StatusBadRequest,
				fmt.Sprintf("приоритет %d вне диапазона 0..10", task.Priority), 0))
			continue
		}
		if task.Type() == proto.TypeHeartbeat {
			cl.reply(errorResponse(task.ID, proto.StatusBadRequest, "тип 0x0000 зарезервирован для heartbeat", 0))
			continue
		}

		s.mu.Lock()
		if s.inflight[task.ID] {
			s.mu.Unlock()
			cl.reply(errorResponse(task.ID, proto.StatusBadRequest, "задача с таким ID уже выполняется", 0))
			continue
		}
		s.inflight[task.ID] = true
		s.seq++
		heap.Push(&s.queue, &TaskItem{
			Task:     task,
			Client:   cl,
			seq:      s.seq,
			tried:    make(map[*Node]bool),
			queuedAt: time.Now(),
		})
		s.cond.Broadcast()
		s.mu.Unlock()

		if s.verbose {
			log.Printf("Принята задача %x тип=0x%04x param=%d приоритет=%d",
				task.ID[:4], task.Type(), task.Param(), task.Priority)
		}
	}
}

func errorResponse(id [16]byte, status int32, msg string, attempts int) *proto.Response {
	body, _ := json.Marshal(map[string]any{"status": "error", "error": msg, "attempts": attempts})
	return &proto.Response{TaskID: id, Status: status, Message: body}
}

// finish: ответ уходит клиенту и больше нигде не хранится.
func (s *Server) finish(item *TaskItem, resp *proto.Response) {
	s.mu.Lock()
	delete(s.inflight, item.Task.ID)
	s.mu.Unlock()
	if resp.Status == proto.StatusOK {
		s.statDone.Add(1)
	} else {
		s.statFailed.Add(1)
	}
	item.Client.reply(resp)
}

// ---------------------------------------------------------------- диспетчер

func (s *Server) dispatcher() {
	s.mu.Lock()
	for {
		item, node := s.nextLocked(time.Now())
		if item == nil {
			s.cond.Wait()
			continue
		}
		heap.Remove(&s.queue, item.index)
		s.assignLocked(node, item)
		s.mu.Unlock()

		s.sendToNode(node, item)

		s.mu.Lock()
	}
}

// nextLocked выбирает пару «задача — узел» или (nil, nil), если ждать.
func (s *Server) nextLocked(now time.Time) (*TaskItem, *Node) {
	if s.queue.Len() == 0 {
		return nil, nil
	}
	if !s.ect {
		head := s.queue[0]
		if n := s.pickLeastLoadedLocked(head, now); n != nil {
			return head, n
		}
		return nil, nil
	}
	// ECT: задачи в порядке приоритета (внутри одного приоритета — сначала
	// самые тяжёлые, правило LPT); если задаче выгоднее подождать занятый
	// узел, свободные узлы получают следующие задачи (backfilling).
	s.topBuf = s.queue.TopK(lookaheadTasks, s.topBuf)
	clear(s.reserved)
	if s.cfg.Order == "lpt" {
		s.sortLPTLocked(s.topBuf)
	}
	for _, it := range s.topBuf {
		if n := s.pickECTLocked(it, now); n != nil {
			return it, n
		}
	}
	return nil, nil
}

func (s *Server) assignLocked(n *Node, item *TaskItem) {
	n.active++
	n.running = append(n.running, item)
	item.attempts++
	item.tried[n] = true
	item.node = n
	item.dispatchedAt = time.Now()
}

// releaseLocked: задача больше не на узле. failed засчитывает ошибку узлу.
func (s *Server) releaseLocked(n *Node, item *TaskItem, failed bool) {
	n.active--
	for i, it := range n.running {
		if it == item {
			n.running = append(n.running[:i], n.running[i+1:]...)
			break
		}
	}
	item.node = nil
	if failed {
		n.failStreak++
		if n.failStreak >= s.cfg.FailureThreshold {
			n.isolatedUntil = time.Now().Add(s.isolation)
			n.failStreak = 0
			log.Printf("Узел %s: %d ошибок подряд — изолирован на %s",
				n.cfg.Addr, s.cfg.FailureThreshold, s.isolation)
		}
	}
	s.cond.Broadcast()
}

func (s *Server) release(n *Node, item *TaskItem, failed bool) {
	s.mu.Lock()
	s.releaseLocked(n, item, failed)
	s.mu.Unlock()
}

// retry возвращает задачу в очередь (сохраняя её место по приоритету) или
// завершает её с ошибкой, если попытки исчерпаны.
func (s *Server) retry(item *TaskItem, reason string) {
	item.lastErr = reason
	if item.attempts >= s.cfg.MaxAttempts {
		log.Printf("Задача %x не выполнена после %d попыток: %s", item.Task.ID[:4], item.attempts, reason)
		s.finish(item, errorResponse(item.Task.ID, proto.StatusFailed, reason, item.attempts))
		return
	}
	s.statRetries.Add(1)
	log.Printf("Задача %x: %s — повторная отправка (попытка %d из %d)",
		item.Task.ID[:4], reason, item.attempts+1, s.cfg.MaxAttempts)
	s.mu.Lock()
	item.queuedAt = time.Now()
	heap.Push(&s.queue, item)
	s.cond.Broadcast()
	s.mu.Unlock()
}

// housekeeping будит диспетчер (окончание изоляции, обновление оценок ECT) и
// не даёт задачам вечно висеть в очереди, когда ни один узел не подключён.
func (s *Server) housekeeping() {
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	lastStatus := time.Now()
	for now := range t.C {
		var expired []*TaskItem
		s.mu.Lock()
		anyConnected := false
		for _, n := range s.nodes {
			anyConnected = anyConnected || n.connected
		}
		if !anyConnected {
			for i := 0; i < s.queue.Len(); {
				if now.Sub(s.queue[i].queuedAt) > s.timeout {
					expired = append(expired, heap.Remove(&s.queue, i).(*TaskItem))
					continue
				}
				i++
			}
		}
		s.cond.Broadcast()
		if s.verbose && now.Sub(lastStatus) >= 10*time.Second {
			lastStatus = now
			for _, n := range s.nodes {
				log.Printf("  узел %-22s подключён=%-5v задач=%d/%d потоков=%d скорость=%.2f оценки=%v",
					n.cfg.Addr, n.connected, n.active, n.cfg.Capacity, n.threads, n.speed, n.unitMs)
			}
			log.Printf("  очередь=%d выполнено=%d ошибок=%d повторов=%d",
				s.queue.Len(), s.statDone.Load(), s.statFailed.Load(), s.statRetries.Load())
		}
		s.mu.Unlock()
		for _, it := range expired {
			s.finish(it, errorResponse(it.Task.ID, proto.StatusFailed, "нет доступных вычислительных узлов", it.attempts))
		}
	}
}
