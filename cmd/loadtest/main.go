// Нагрузочный тест модуля.
//
//	go run ./cmd/loadtest [-addr 127.0.0.1:8080] [-repeat 1]
//
// Все задачи отправляются по одному постоянному соединению, ответы
// сопоставляются по TaskID. Измеряются:
//   - время только отправки (как в сравнении с RabbitMQ/Kafka в статье);
//   - полный цикл «отправка → вычисление → ответ».
//
// Дополнительно проверяется, что ответы не закешированы: каждый ответ
// относится к своей задаче, все ответы различны, а у задач одного типа
// различаются сами результаты вычислений.
package main

import (
	"bufio"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"hpc-task-system/proto"
)

type spec struct {
	name     string
	taskType uint16
	param    uint16
}

var baseTasks = []spec{
	{"linear_regression", proto.TypeLinearRegression, 0},
	{"linear_regression", proto.TypeLinearRegression, 0},
	{"linear_regression", proto.TypeLinearRegression, 0},
	{"linear_regression", proto.TypeLinearRegression, 0},
	{"linear_regression", proto.TypeLinearRegression, 0},
	{"etl", proto.TypeETL, 10000},
	{"etl", proto.TypeETL, 20000},
	{"etl", proto.TypeETL, 30000},
	{"gradient_boosting", proto.TypeGradientBoosting, 20},
	{"gradient_boosting", proto.TypeGradientBoosting, 30},
	{"gradient_boosting", proto.TypeGradientBoosting, 40},
	{"linear_regression", proto.TypeLinearRegression, 0},
	{"linear_regression", proto.TypeLinearRegression, 0},
	{"linear_regression", proto.TypeLinearRegression, 0},
}

type result struct {
	spec     spec
	id       [16]byte
	sentAt   time.Time
	doneAt   time.Time
	resp     *proto.Response
	parsed   map[string]any
	received bool
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "адрес модуля")
	repeat := flag.Int("repeat", 1, "сколько раз повторить набор из 14 задач")
	timeout := flag.Duration("timeout", 120*time.Second, "общий таймаут ожидания ответов")
	flag.Parse()

	var specs []spec
	for i := 0; i < *repeat; i++ {
		specs = append(specs, baseTasks...)
	}

	fmt.Println(strings.Repeat("=", 64))
	fmt.Printf("  НАГРУЗОЧНОЕ ТЕСТИРОВАНИЕ  %s, задач: %d\n", *addr, len(specs))
	fmt.Println(strings.Repeat("=", 64))

	conn, err := net.DialTimeout("tcp", *addr, 5*time.Second)
	if err != nil {
		fmt.Println("❌ Ошибка подключения:", err)
		os.Exit(1)
	}
	defer conn.Close()
	conn.(*net.TCPConn).SetNoDelay(true)

	results := make([]*result, len(specs))
	byID := make(map[[16]byte]*result, len(specs))
	frames := make([][proto.FrameSize]byte, len(specs))
	for i, sp := range specs {
		r := &result{spec: sp}
		rand.Read(r.id[:])
		t := &proto.Task{ID: r.id, UserID: [16]byte{1}, Priority: 5}
		t.SetPayload(sp.taskType, sp.param)
		t.Timestamp = time.Now().UnixMicro()
		proto.PutTask(&frames[i], t)
		results[i] = r
		byID[r.id] = r
	}

	// Читатель ответов запускается до отправки.
	var mu sync.Mutex
	done := make(chan struct{})
	var readErr error
	var foreign int
	go func() {
		defer close(done)
		rd := bufio.NewReader(conn)
		got := 0
		for got < len(specs) {
			resp, err := proto.DeserializeResponse(rd)
			if err != nil {
				readErr = err
				return
			}
			now := time.Now()
			mu.Lock()
			r, ok := byID[resp.TaskID]
			if !ok || r.received {
				foreign++ // ответ не на нашу задачу или повторный
				mu.Unlock()
				continue
			}
			r.received, r.doneAt, r.resp = true, now, resp
			_ = json.Unmarshal(resp.Message, &r.parsed)
			got++
			mu.Unlock()
		}
	}()

	w := bufio.NewWriter(conn)
	startAll := time.Now()
	for i := range frames {
		mu.Lock()
		results[i].sentAt = time.Now()
		mu.Unlock()
		w.Write(frames[i][:])
	}
	w.Flush()
	sendTime := time.Since(startAll)

	conn.SetReadDeadline(time.Now().Add(*timeout))
	<-done
	totalTime := time.Since(startAll)

	// ---------------------------------------------------------------- вывод
	fmt.Printf("\n%-4s %-22s %-14s %-12s %-6s %s\n", "№", "Задача", "Узел", "Время, мс", "Статус", "Результат")
	fmt.Println(strings.Repeat("-", 90))
	success := 0
	perType := map[string][]float64{}
	for i, r := range results {
		label := r.spec.name
		switch r.spec.taskType {
		case proto.TypeETL:
			label = fmt.Sprintf("etl (%d строк)", r.spec.param)
		case proto.TypeGradientBoosting:
			label = fmt.Sprintf("gb (%d деревьев)", r.spec.param)
		}
		if !r.received {
			fmt.Printf("%-4d %-22s %-10s %-12s %-6s\n", i+1, label, "-", "-", "❌")
			continue
		}
		ms := float64(r.doneAt.Sub(r.sentAt).Microseconds()) / 1000
		status := "✅"
		if r.resp.Status != proto.StatusOK {
			status = "❌"
		} else {
			success++
			perType[r.spec.name] = append(perType[r.spec.name], ms)
		}
		fmt.Printf("%-4d %-22s %-14v %-12.2f %-6s %s\n", i+1, label, r.parsed["node"], ms, status, shortResult(r))
	}

	fmt.Println(strings.Repeat("-", 90))
	fmt.Println("\nСРЕДНЕЕ ВРЕМЯ ПОЛНОГО ЦИКЛА:")
	for _, name := range []string{"linear_regression", "etl", "gradient_boosting"} {
		if d := perType[name]; len(d) > 0 {
			fmt.Printf("   %-20s %2d задач, среднее = %.3f мс\n", name, len(d), avg(d))
		}
	}

	fmt.Println("\nПРОВЕРКА ОТСУТСТВИЯ КЕШИРОВАНИЯ:")
	checkNoCache(results, foreign)

	fmt.Println("\nИТОГО:")
	fmt.Printf("   Успешно:                        %d/%d\n", success, len(specs))
	fmt.Printf("   Только отправка:                %.6f с (%.1f задач/с)\n",
		sendTime.Seconds(), float64(len(specs))/sendTime.Seconds())
	fmt.Printf("   Полный цикл (отправка→ответ):   %.3f с (%.1f задач/с)\n",
		totalTime.Seconds(), float64(success)/totalTime.Seconds())
	if readErr != nil {
		fmt.Println("   Ошибка чтения:", readErr)
	}
}

func shortResult(r *result) string {
	p := r.parsed
	if r.resp.Status != proto.StatusOK {
		return fmt.Sprint(p["error"])
	}
	switch r.spec.taskType {
	case proto.TypeETL:
		return fmt.Sprintf("обработано=%v, удалено ERROR=%v", p["rows_processed"], p["rows_error_removed"])
	default:
		return fmt.Sprintf("R²=%v, MSE=%v", p["r2"], p["mse"])
	}
}

func checkNoCache(results []*result, foreign int) {
	ok := true
	mismatch, dupBodies := 0, 0
	seenBody := map[string]bool{}
	valuesByType := map[string]map[string]bool{}
	countByType := map[string]int{}
	for _, r := range results {
		if !r.received {
			continue
		}
		// task_id в теле ставит узел; у ошибок самого диспетчера его нет.
		if tid, has := r.parsed["task_id"]; has && fmt.Sprint(tid) != fmt.Sprintf("%x", r.id) {
			mismatch++
		}
		body := string(r.resp.Message)
		if seenBody[body] {
			dupBodies++
		}
		seenBody[body] = true
		if r.resp.Status == proto.StatusOK {
			// Сам результат вычисления без служебных полей.
			key := fmt.Sprint(r.parsed["r2"], r.parsed["mse"], r.parsed["max_mean_temp_z"], r.parsed["rows_error_removed"])
			k := fmt.Sprintf("%s/%d", r.spec.name, r.spec.param)
			if valuesByType[k] == nil {
				valuesByType[k] = map[string]bool{}
			}
			valuesByType[k][key] = true
			countByType[k]++
		}
	}
	report := func(cond bool, text string) {
		mark := "✅"
		if !cond {
			mark, ok = "❌", false
		}
		fmt.Printf("   %s %s\n", mark, text)
	}
	report(mismatch == 0, fmt.Sprintf("ответы соответствуют своим задачам (несовпадений: %d)", mismatch))
	report(foreign == 0, fmt.Sprintf("нет лишних/повторных ответов (%d)", foreign))
	report(dupBodies == 0, fmt.Sprintf("все ответы различны (повторов: %d)", dupBodies))
	keys := make([]string, 0, len(countByType))
	for k := range countByType {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if countByType[k] < 2 {
			continue
		}
		report(len(valuesByType[k]) == countByType[k],
			fmt.Sprintf("%s: различных результатов %d из %d", k, len(valuesByType[k]), countByType[k]))
	}
	if ok {
		fmt.Println("   Каждая задача вычислена заново, кешированных ответов нет.")
	}
}

func avg(v []float64) float64 {
	s := 0.0
	for _, x := range v {
		s += x
	}
	return s / float64(len(v))
}
