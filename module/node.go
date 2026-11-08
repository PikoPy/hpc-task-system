package main

import (
	"bufio"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"hpc-task-system/proto"
)

// Node — вычислительный узел и постоянное соединение с ним (элемент пула).
type Node struct {
	cfg WorkerConfig

	// Под Server.mu.
	connected     bool
	active        int                // l_j — задачи, переданные узлу и ещё не завершённые
	running       []*TaskItem        // те же задачи в порядке передачи
	threads       int                // параллелизм узла (сообщается в heartbeat)
	speed         float64            // выученная относительная скорость
	unitMs        map[uint16]float64 // мс на единицу задачи по типам (калибровка, затем факт)
	observed      map[uint16]bool    // тип уже выполнялся на узле
	reportedQueue int                // длина очереди, которую узел сообщил в heartbeat
	failStreak    int
	isolatedUntil time.Time

	lastSeen atomic.Int64 // UnixNano последнего сообщения от узла

	// Под connMu.
	connMu     sync.Mutex
	conn       net.Conn
	pending    map[[16]byte]*TaskItem
	heartbeats map[[16]byte]struct{}

	writeMu sync.Mutex
}

func newNode(wc WorkerConfig, speed float64) *Node {
	return &Node{
		cfg:        wc,
		threads:    1,
		speed:      speed,
		unitMs:     make(map[uint16]float64),
		observed:   make(map[uint16]bool),
		pending:    make(map[[16]byte]*TaskItem),
		heartbeats: make(map[[16]byte]struct{}),
	}
}

func (n *Node) takePending(id [16]byte, want *TaskItem) *TaskItem {
	n.connMu.Lock()
	defer n.connMu.Unlock()
	item, ok := n.pending[id]
	if !ok || (want != nil && item != want) {
		return nil
	}
	delete(n.pending, id)
	return item
}

func (s *Server) sendToNode(n *Node, item *TaskItem) {
	n.connMu.Lock()
	conn := n.conn
	if conn == nil {
		n.connMu.Unlock()
		s.release(n, item, false)
		s.retry(item, "узел "+n.cfg.Addr+" не подключён")
		return
	}
	n.pending[item.Task.ID] = item
	item.timer = time.AfterFunc(s.timeout, func() { s.onTimeout(n, item) })
	n.connMu.Unlock()

	if s.verbose {
		log.Printf("Задача %x → %s (попытка %d)", item.Task.ID[:4], n.cfg.Addr, item.attempts)
	}
	var frame [proto.FrameSize]byte
	proto.PutTask(&frame, item.Task)
	if err := s.writeToNode(n, conn, frame[:]); err != nil {
		// Закрытие соединения заставит readLoop перераспределить все задачи узла.
		log.Printf("Ошибка записи в %s: %v", n.cfg.Addr, err)
		conn.Close()
	}
}

func (s *Server) writeToNode(n *Node, conn net.Conn, b []byte) error {
	n.writeMu.Lock()
	defer n.writeMu.Unlock()
	conn.SetWriteDeadline(time.Now().Add(s.timeout))
	_, err := conn.Write(b)
	return err
}

// Зависание узла: нет ответа за таймаут → задача на другой узел, узел изолируется.
func (s *Server) onTimeout(n *Node, item *TaskItem) {
	if n.takePending(item.Task.ID, item) == nil {
		return // ответ уже пришёл или соединение уже разорвано
	}
	s.mu.Lock()
	s.releaseLocked(n, item, false)
	n.isolatedUntil = time.Now().Add(s.isolation)
	s.mu.Unlock()
	log.Printf("Узел %s не ответил за %s — изолирован на %s", n.cfg.Addr, s.timeout, s.isolation)
	s.retry(item, "таймаут узла "+n.cfg.Addr)
}

func (s *Server) superviseNode(n *Node) {
	wasDown := false
	for {
		conn, err := net.DialTimeout("tcp", n.cfg.Addr, 3*time.Second)
		if err != nil {
			if !wasDown {
				log.Printf("Узел %s недоступен: %v (повторное подключение каждые 2 с)", n.cfg.Addr, err)
				wasDown = true
			}
			time.Sleep(2 * time.Second)
			continue
		}
		wasDown = false
		if tc, ok := conn.(*net.TCPConn); ok {
			tc.SetNoDelay(true)
			tc.SetKeepAlive(true)
			tc.SetKeepAlivePeriod(s.timeout)
		}

		n.connMu.Lock()
		n.conn = conn
		n.connMu.Unlock()
		n.lastSeen.Store(time.Now().UnixNano())

		s.mu.Lock()
		n.connected = true
		n.reportedQueue = 0
		s.cond.Broadcast()
		s.mu.Unlock()
		log.Printf("Узел %s подключён", n.cfg.Addr)
		s.sendHeartbeat(n, conn) // сразу узнать число потоков узла

		err = s.readLoop(n, conn)
		s.onConnLost(n, conn, err)
		time.Sleep(500 * time.Millisecond)
	}
}

func (s *Server) readLoop(n *Node, conn net.Conn) error {
	r := bufio.NewReaderSize(conn, 64*1024)
	for {
		resp, err := proto.DeserializeResponse(r)
		if err != nil {
			return err
		}
		n.lastSeen.Store(time.Now().UnixNano())

		if item := n.takePending(resp.TaskID, nil); item != nil {
			item.timer.Stop()
			s.onResult(n, item, resp)
			continue
		}
		n.connMu.Lock()
		_, isHB := n.heartbeats[resp.TaskID]
		delete(n.heartbeats, resp.TaskID)
		n.connMu.Unlock()
		if isHB {
			s.onHeartbeat(n, resp)
			continue
		}
		// Ответ на задачу, уже перераспределённую после таймаута, отбрасывается:
		// клиент получит ответ от другого узла.
		log.Printf("Узел %s: запоздалый ответ на задачу %x отброшен", n.cfg.Addr, resp.TaskID[:4])
	}
}

func (s *Server) onResult(n *Node, item *TaskItem, resp *proto.Response) {
	switch resp.Status {
	case proto.StatusOK:
		ms := computeMsFromResponse(resp.Message)
		s.mu.Lock()
		if ms <= 0 { // узел не сообщил время — берём время обслуживания
			ms = float64(time.Since(item.dispatchedAt).Microseconds()) / 1000
		}
		s.observeLocked(n, item.Task, ms)
		n.failStreak = 0
		s.releaseLocked(n, item, false)
		s.mu.Unlock()
		if s.verbose {
			log.Printf("Задача %x выполнена на %s за %.1f мс", item.Task.ID[:4], n.cfg.Addr, ms)
		}
		s.finish(item, resp)
	case proto.StatusBadRequest:
		// Ошибка в самой задаче — повтор на другом узле не поможет.
		s.release(n, item, false)
		s.finish(item, resp)
	default:
		// Исключение при вычислении: повтор на другом узле, узел работает дальше.
		s.release(n, item, true)
		s.retry(item, fmt.Sprintf("ошибка вычисления на %s: %s", n.cfg.Addr, resp.Message))
	}
}

func (s *Server) onHeartbeat(n *Node, resp *proto.Response) {
	var hb struct {
		Queued      int                `json:"queued"`
		Threads     int                `json:"threads"`
		Calibration map[string]float64 `json:"calibration"`
	}
	_ = json.Unmarshal(resp.Message, &hb)
	s.mu.Lock()
	prev := n.reportedQueue
	n.reportedQueue = hb.Queued
	if hb.Threads > 0 {
		n.threads = hb.Threads
	}
	s.calibrateLocked(n, hb.Calibration)
	s.cond.Broadcast()
	s.mu.Unlock()
	if prev <= s.cfg.NodeOverloadQueue && hb.Queued > s.cfg.NodeOverloadQueue {
		log.Printf("Узел %s перегружен (очередь %d) — новые задачи не отправляются", n.cfg.Addr, hb.Queued)
	} else if prev > s.cfg.NodeOverloadQueue && hb.Queued <= s.cfg.NodeOverloadQueue {
		log.Printf("Узел %s: нагрузка снизилась (очередь %d)", n.cfg.Addr, hb.Queued)
	}
}

// Разрыв соединения: все задачи узла переотправляются на другие узлы.
func (s *Server) onConnLost(n *Node, conn net.Conn, cause error) {
	conn.Close()
	n.connMu.Lock()
	if n.conn == conn {
		n.conn = nil
	}
	lost := make([]*TaskItem, 0, len(n.pending))
	for _, it := range n.pending {
		lost = append(lost, it)
	}
	n.pending = make(map[[16]byte]*TaskItem)
	n.heartbeats = make(map[[16]byte]struct{})
	n.connMu.Unlock()

	s.mu.Lock()
	n.connected = false
	for _, it := range lost {
		s.releaseLocked(n, it, false)
	}
	s.mu.Unlock()

	log.Printf("Соединение с узлом %s потеряно (%v), перераспределяется задач: %d", n.cfg.Addr, cause, len(lost))
	for _, it := range lost {
		it.timer.Stop()
		s.retry(it, "разрыв соединения с "+n.cfg.Addr)
	}
}

func (s *Server) sendHeartbeat(n *Node, conn net.Conn) {
	hb := &proto.Task{Timestamp: time.Now().UnixMicro()}
	rand.Read(hb.ID[:])
	hb.SetPayload(proto.TypeHeartbeat, 0)
	n.connMu.Lock()
	n.heartbeats[hb.ID] = struct{}{}
	n.connMu.Unlock()
	if err := s.writeToNode(n, conn, proto.SerializeTask(hb)); err != nil {
		log.Printf("Heartbeat на %s не отправлен: %v", n.cfg.Addr, err)
		conn.Close()
	}
}

func (s *Server) heartbeatLoop(n *Node) {
	t := time.NewTicker(time.Duration(s.cfg.HeartbeatSec) * time.Second)
	defer t.Stop()
	for range t.C {
		n.connMu.Lock()
		conn := n.conn
		n.connMu.Unlock()
		if conn == nil {
			continue
		}
		// Нет данных от узла дольше таймаута — узел считается отказавшим.
		if silent := time.Since(time.Unix(0, n.lastSeen.Load())); silent > s.timeout {
			log.Printf("Узел %s молчит %s — соединение сбрасывается", n.cfg.Addr, silent.Round(time.Second))
			conn.Close()
			continue
		}
		s.sendHeartbeat(n, conn)
	}
}
