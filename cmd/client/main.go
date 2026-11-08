// Простой клиент: одна задача, ожидание ответа.
//
//	go run ./cmd/client [-addr 127.0.0.1:8080] [-type 1|2|3] [-param N] [-priority 0..10]
package main

import (
	"crypto/rand"
	"flag"
	"fmt"
	"net"
	"time"

	"hpc-task-system/proto"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "адрес модуля")
	taskType := flag.Uint("type", 1, "1 — линейная регрессия, 2 — ETL, 3 — градиентный бустинг")
	param := flag.Uint("param", 0, "строк для ETL / деревьев для бустинга")
	priority := flag.Int("priority", 5, "приоритет 0..10")
	flag.Parse()

	conn, err := net.DialTimeout("tcp", *addr, 5*time.Second)
	if err != nil {
		fmt.Println("Ошибка подключения:", err)
		return
	}
	defer conn.Close()

	task := &proto.Task{UserID: [16]byte{1}, Priority: int32(*priority), Timestamp: time.Now().UnixMicro()}
	rand.Read(task.ID[:])
	task.SetPayload(uint16(*taskType), uint16(*param))

	start := time.Now()
	if err := proto.WriteTask(conn, task); err != nil {
		fmt.Println("Ошибка отправки:", err)
		return
	}
	fmt.Printf("Отправлена задача ID=%x (%d байт)\n", task.ID[:4], proto.FrameSize)

	conn.SetReadDeadline(time.Now().Add(120 * time.Second))
	resp, err := proto.DeserializeResponse(conn)
	if err != nil {
		fmt.Println("Ошибка чтения ответа:", err)
		return
	}
	fmt.Printf("Статус %d за %s\n%s\n", resp.Status, time.Since(start), resp.Message)
}
