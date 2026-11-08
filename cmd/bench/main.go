// Сравнительный бенчмарк: разработанный модуль, RabbitMQ и Apache Kafka.
//
// Во всех трёх системах используются одни и те же вычислительные узлы
// (worker/worker.py), одно и то же 48-байтовое тело задачи и один и тот же
// набор задач. Измеряются:
//   - send_s  — время только отправки всех задач (как в статье);
//   - total_s — полный цикл «отправка → вычисление → ответ» по всем задачам;
//   - по каждой задаче: узел, время вычисления, задержка.
//
// Примеры:
//
//	go run ./cmd/bench -system module   -addr 127.0.0.1:8080
//	go run ./cmd/bench -system rabbitmq -addr amqp://guest:guest@127.0.0.1:5672/
//	go run ./cmd/bench -system kafka    -addr 127.0.0.1:9092 -partitions 4
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/segmentio/kafka-go"

	"hpc-task-system/proto"
)

const (
	rabbitQueue  = "hpc.tasks"
	kafkaResults = "hpc.results"
)

// Топик задач Kafka; run_bench.py использует отдельный топик на каждый прогон,
// чтобы новая группа потребителей не перечитывала задачи прошлых прогонов.
var kafkaTasks = "hpc.tasks"

type spec struct {
	Type  uint16
	Param uint16
}

// Набор из статьи: 8 линейных регрессий, 3 ETL, 3 градиентных бустинга.
var articleMix = []spec{
	{1, 0}, {1, 0}, {1, 0}, {1, 0}, {1, 0},
	{2, 10000}, {2, 20000}, {2, 30000},
	{3, 20}, {3, 30}, {3, 40},
	{1, 0}, {1, 0}, {1, 0},
}

type TaskResult struct {
	Type      string  `json:"type"`
	Param     uint16  `json:"param"`
	Priority  int32   `json:"priority"`
	SentNs    int64   `json:"sent_ns"`
	DoneNs    int64   `json:"done_ns"`
	Status    int32   `json:"status"`
	Node      string  `json:"node"`
	ComputeMs float64 `json:"compute_ms"`
	Error     string  `json:"error,omitempty"`
}

type Report struct {
	System    string `json:"system"`
	Label     string `json:"label"`
	Scenario  string `json:"scenario"`
	Tasks     int    `json:"tasks"`
	Succeeded int    `json:"succeeded"`
	// Повторные ответы на уже выполненную задачу (повторная доставка брокером).
	Duplicates int           `json:"duplicates"`
	SendS      float64       `json:"send_s"`
	TotalS     float64       `json:"total_s"`
	StartNs    int64         `json:"start_ns"`
	Results    []*TaskResult `json:"results"`
}

type job struct {
	task  *proto.Task
	frame [proto.FrameSize]byte
	res   *TaskResult
}

// collector сопоставляет ответы задачам по TaskID.
type collector struct {
	mu   sync.Mutex
	byID map[[16]byte]*job
	left int
	dups int
	done chan struct{}
}

func newCollector(jobs []*job) *collector {
	c := &collector{byID: make(map[[16]byte]*job, len(jobs)), left: len(jobs), done: make(chan struct{})}
	for _, j := range jobs {
		c.byID[j.task.ID] = j
	}
	return c
}

// accept разбирает тело ответа (без префикса длины).
func (c *collector) accept(body []byte) {
	now := time.Now().UnixNano()
	if len(body) < 24 {
		return
	}
	var id [16]byte
	copy(id[:], body[:16])
	status := int32(binary.BigEndian.Uint32(body[16:20]))
	msg := body[24:]

	c.mu.Lock()
	defer c.mu.Unlock()
	j, ok := c.byID[id]
	if !ok {
		return
	}
	if j.res.DoneNs != 0 {
		c.dups++
		return
	}
	j.res.DoneNs, j.res.Status = now, status
	var m struct {
		Node      string  `json:"node"`
		ComputeMs float64 `json:"compute_ms"`
		Error     string  `json:"error"`
	}
	_ = json.Unmarshal(msg, &m)
	j.res.Node, j.res.ComputeMs, j.res.Error = m.Node, m.ComputeMs, m.Error
	c.left--
	if c.left == 0 {
		close(c.done)
	}
}

func main() {
	system := flag.String("system", "module", "module | rabbitmq | kafka")
	addr := flag.String("addr", "127.0.0.1:8080", "адрес модуля / AMQP URL / Kafka bootstrap")
	scenario := flag.String("scenario", "mixed", "mixed — набор из статьи; light — только линейная регрессия")
	repeat := flag.Int("repeat", 1, "mixed: сколько раз повторить набор из 14 задач")
	n := flag.Int("n", 200, "light: число задач")
	partitions := flag.Int("partitions", 4, "kafka: число партиций топика задач (= числу узлов)")
	label := flag.String("label", "", "метка прогона")
	out := flag.String("out", "", "файл для JSON-отчёта")
	timeout := flag.Duration("timeout", 30*time.Minute, "таймаут ожидания ответов")
	sendOnly := flag.Bool("send-only", false, "только отправка, без ожидания ответов")
	settle := flag.Duration("settle", 0, "подождать после последнего ответа, чтобы учесть повторные доставки")
	kafkaSetup := flag.Bool("kafka-setup", false, "создать топики Kafka (-partitions партиций) и выйти")
	flag.StringVar(&kafkaTasks, "kafka-topic", kafkaTasks, "топик задач Kafka")
	flag.Parse()

	if *kafkaSetup {
		if err := setupTopics(*addr, *partitions); err != nil {
			log.Fatal("kafka-setup: ", err)
		}
		return
	}

	var specs []spec
	switch *scenario {
	case "mixed":
		for i := 0; i < *repeat; i++ {
			specs = append(specs, articleMix...)
		}
	case "light":
		for i := 0; i < *n; i++ {
			specs = append(specs, spec{1, 0})
		}
	default:
		log.Fatalf("неизвестный сценарий %q", *scenario)
	}

	jobs := make([]*job, len(specs))
	for i, sp := range specs {
		t := &proto.Task{UserID: [16]byte{1}, Priority: 5, Timestamp: time.Now().UnixMicro()}
		rand.Read(t.ID[:])
		t.SetPayload(sp.Type, sp.Param)
		j := &job{task: t, res: &TaskResult{Type: typeName(sp.Type), Param: sp.Param, Priority: t.Priority}}
		proto.PutTask(&j.frame, t)
		jobs[i] = j
	}
	col := newCollector(jobs)

	var start time.Time
	var sendDur time.Duration
	var err error
	switch *system {
	case "module":
		start, sendDur, err = runModule(*addr, jobs, col)
	case "rabbitmq":
		start, sendDur, err = runRabbit(*addr, jobs, col)
	case "kafka":
		start, sendDur, err = runKafka(*addr, *partitions, jobs, col)
	default:
		log.Fatalf("неизвестная система %q", *system)
	}
	if err != nil {
		log.Fatalf("%s: %v", *system, err)
	}

	rep := &Report{System: *system, Label: *label, Scenario: *scenario, Tasks: len(jobs),
		SendS: sendDur.Seconds(), StartNs: start.UnixNano()}
	if !*sendOnly {
		select {
		case <-col.done:
		case <-time.After(*timeout):
			log.Printf("таймаут: получено %d из %d ответов", len(jobs)-col.left, len(jobs))
		}
		time.Sleep(*settle) // ловим запоздалые повторные доставки
		col.mu.Lock()
		rep.Duplicates = col.dups
		last := start.UnixNano()
		for _, j := range jobs {
			rep.Results = append(rep.Results, j.res)
			if j.res.DoneNs > last {
				last = j.res.DoneNs
			}
			if j.res.DoneNs != 0 && j.res.Status == proto.StatusOK {
				rep.Succeeded++
			}
		}
		col.mu.Unlock()
		rep.TotalS = float64(last-start.UnixNano()) / 1e9
	}

	fmt.Printf("%-9s %-14s задач %4d  успешно %4d  дублей %d  отправка %.6f с  полный цикл %.3f с\n",
		rep.System, rep.Label, rep.Tasks, rep.Succeeded, rep.Duplicates, rep.SendS, rep.TotalS)
	if *out != "" {
		data, _ := json.MarshalIndent(rep, "", " ")
		if err := os.WriteFile(*out, data, 0o644); err != nil {
			log.Fatal(err)
		}
	}
}

func typeName(t uint16) string {
	switch t {
	case 1:
		return "linear_regression"
	case 2:
		return "etl"
	case 3:
		return "gradient_boosting"
	}
	return strconv.Itoa(int(t))
}

// ------------------------------------------------------------------ модуль

func runModule(addr string, jobs []*job, col *collector) (time.Time, time.Duration, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return time.Time{}, 0, err
	}
	conn.(*net.TCPConn).SetNoDelay(true)
	go func() {
		r := bufio.NewReader(conn)
		for {
			resp, err := proto.DeserializeResponse(r)
			if err != nil {
				return
			}
			col.accept(proto.SerializeResponse(resp)[4:])
		}
	}()
	w := bufio.NewWriterSize(conn, 64*1024)
	start := time.Now()
	for _, j := range jobs {
		j.res.SentNs = time.Now().UnixNano()
		w.Write(j.frame[:])
	}
	err = w.Flush()
	return start, time.Since(start), err
}

// ------------------------------------------------------------------ RabbitMQ

func runRabbit(url string, jobs []*job, col *collector) (time.Time, time.Duration, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return time.Time{}, 0, err
	}
	ch, err := conn.Channel()
	if err != nil {
		return time.Time{}, 0, err
	}
	if _, err := ch.QueueDeclare(rabbitQueue, false, false, false, false,
		amqp.Table{"x-max-priority": int32(10)}); err != nil {
		return time.Time{}, 0, err
	}
	ch.QueuePurge(rabbitQueue, false)
	replyQ, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		return time.Time{}, 0, err
	}
	deliveries, err := ch.Consume(replyQ.Name, "", true, true, false, false, nil)
	if err != nil {
		return time.Time{}, 0, err
	}
	go func() {
		for d := range deliveries {
			col.accept(d.Body)
		}
	}()

	ctx := context.Background()
	start := time.Now()
	for _, j := range jobs {
		j.res.SentNs = time.Now().UnixNano()
		err := ch.PublishWithContext(ctx, "", rabbitQueue, false, false, amqp.Publishing{
			ReplyTo:       replyQ.Name,
			CorrelationId: hex.EncodeToString(j.task.ID[:]),
			Priority:      uint8(j.task.Priority),
			Body:          j.frame[proto.PrefixSize:],
		})
		if err != nil {
			return start, time.Since(start), err
		}
	}
	return start, time.Since(start), nil
}

// ------------------------------------------------------------------ Kafka

func runKafka(bootstrap string, partitions int, jobs []*job, col *collector) (time.Time, time.Duration, error) {
	ctx := context.Background()
	if err := ensureTopics(bootstrap, partitions); err != nil {
		return time.Time{}, 0, err
	}

	// Читатель результатов стартует с текущего конца топика.
	rc, err := kafka.DialLeader(ctx, "tcp", bootstrap, kafkaResults, 0)
	if err != nil {
		return time.Time{}, 0, err
	}
	last, err := rc.ReadLastOffset()
	rc.Close()
	if err != nil {
		return time.Time{}, 0, err
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{bootstrap}, Topic: kafkaResults, Partition: 0,
		MinBytes: 1, MaxBytes: 10 << 20, MaxWait: 10 * time.Millisecond,
	})
	reader.SetOffset(last)
	go func() {
		for {
			m, err := reader.ReadMessage(ctx)
			if err != nil {
				return
			}
			col.accept(m.Value)
		}
	}()

	writer := &kafka.Writer{
		Addr:         kafka.TCP(bootstrap),
		Topic:        kafkaTasks,
		Balancer:     &kafka.RoundRobin{}, // равномерно по партициям (узлам)
		BatchTimeout: time.Millisecond,
		BatchSize:    len(jobs),
		RequiredAcks: kafka.RequireOne,
	}
	// Прогрев: соединение с брокером и метаданные топика устанавливаются до
	// начала замера, как у модуля (TCP-соединение) и RabbitMQ (канал, очередь).
	// Служебное сообщение типа 0x0000 узлы пропускают.
	warm := &proto.Task{}
	rand.Read(warm.ID[:])
	warm.SetPayload(proto.TypeHeartbeat, 0)
	if err := writer.WriteMessages(ctx, kafka.Message{Value: proto.SerializeTask(warm)[proto.PrefixSize:]}); err != nil {
		return time.Time{}, 0, err
	}

	msgs := make([]kafka.Message, len(jobs))
	for i, j := range jobs {
		msgs[i] = kafka.Message{Key: j.task.ID[:], Value: j.frame[proto.PrefixSize:]}
	}
	start := time.Now()
	for _, j := range jobs {
		j.res.SentNs = start.UnixNano()
	}
	err = writer.WriteMessages(ctx, msgs...)
	return start, time.Since(start), err
}

func controllerConn(bootstrap string) (*kafka.Conn, error) {
	conn, err := kafka.Dial("tcp", bootstrap)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	ctrl, err := conn.Controller()
	if err != nil {
		return nil, err
	}
	return kafka.Dial("tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
}

// setupTopics создаёт топик задач с нужным числом партиций и ждёт, пока он
// станет доступен.
func setupTopics(bootstrap string, partitions int) error {
	var err error
	for i := 0; i < 100; i++ {
		if err = ensureTopics(bootstrap, partitions); err == nil {
			var parts int
			if parts, err = readPartitions(bootstrap); err == nil && parts == partitions {
				return nil
			}
			if err == nil {
				err = fmt.Errorf("у топика %s %d партиций вместо %d", kafkaTasks, parts, partitions)
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	return err
}

func readPartitions(bootstrap string) (int, error) {
	conn, err := kafka.Dial("tcp", bootstrap)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	ps, err := conn.ReadPartitions(kafkaTasks)
	return len(ps), err
}

// ensureTopics создаёт топики, если их нет, и доводит число партиций задач до нужного.
func ensureTopics(bootstrap string, partitions int) error {
	cc, err := controllerConn(bootstrap)
	if err != nil {
		return err
	}
	defer cc.Close()
	err = cc.CreateTopics(
		kafka.TopicConfig{Topic: kafkaTasks, NumPartitions: partitions, ReplicationFactor: 1},
		kafka.TopicConfig{Topic: kafkaResults, NumPartitions: 1, ReplicationFactor: 1},
	)
	if errors.Is(err, kafka.TopicAlreadyExists) {
		return nil
	}
	return err
}
