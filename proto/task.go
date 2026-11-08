// Package proto — бинарный протокол модуля.
//
// Формат задачи (по статье): 4-байтовый префикс длины (uint32, big-endian)
// + тело фиксированного размера 48 байт:
//
//	[0:16]  ID        — уникальный идентификатор задачи
//	[16:32] UserID    — идентификатор пользователя
//	[32:36] Priority  — int32, 0..10
//	[36:44] Timestamp — int64, время создания (мкс Unix)
//	[44:48] Payload   — 2 байта код типа задачи + 2 байта параметр,
//	                    неиспользуемые байты заполняются нулями
//
// Итого 52 байта на сообщение.
//
// Формат ответа: 4-байтовый префикс длины + TaskID(16) + Status(4) +
// MsgLen(4) + Message(MsgLen).
package proto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	PrefixSize  = 4
	BodySize    = 48
	FrameSize   = PrefixSize + BodySize // 52
	PayloadSize = 4

	MinPriority = 0
	MaxPriority = 10

	maxResponseSize = 10 * 1024 * 1024
)

// Коды типов задач (первые 2 байта полезной нагрузки).
const (
	TypeHeartbeat        uint16 = 0x0000 // служебный: проверка узла
	TypeLinearRegression uint16 = 0x0001
	TypeETL              uint16 = 0x0002
	TypeGradientBoosting uint16 = 0x0003
)

// Статусы ответа.
const (
	StatusOK         int32 = 0 // задача вычислена
	StatusComputeErr int32 = 1 // исключение при вычислении (повторяется на другом узле)
	StatusBadRequest int32 = 2 // некорректная задача (не повторяется)
	StatusFailed     int32 = 3 // исчерпаны попытки / нет доступных узлов
)

var ErrBadFrame = errors.New("proto: некорректный размер сообщения")

type Task struct {
	ID        [16]byte
	UserID    [16]byte
	Priority  int32
	Timestamp int64
	Payload   [PayloadSize]byte
}

// SetPayload кодирует тип задачи и параметр (строки ETL / число деревьев).
func (t *Task) SetPayload(taskType, param uint16) {
	binary.BigEndian.PutUint16(t.Payload[0:2], taskType)
	binary.BigEndian.PutUint16(t.Payload[2:4], param)
}

func (t *Task) Type() uint16  { return binary.BigEndian.Uint16(t.Payload[0:2]) }
func (t *Task) Param() uint16 { return binary.BigEndian.Uint16(t.Payload[2:4]) }

type Response struct {
	TaskID  [16]byte
	Status  int32
	Message []byte
}

// PutTask упаковывает задачу в буфер из ровно 52 байт без выделения памяти.
func PutTask(dst *[FrameSize]byte, t *Task) {
	binary.BigEndian.PutUint32(dst[0:4], BodySize)
	b := dst[PrefixSize:]
	copy(b[0:16], t.ID[:])
	copy(b[16:32], t.UserID[:])
	binary.BigEndian.PutUint32(b[32:36], uint32(t.Priority))
	binary.BigEndian.PutUint64(b[36:44], uint64(t.Timestamp))
	copy(b[44:48], t.Payload[:])
}

func SerializeTask(t *Task) []byte {
	var buf [FrameSize]byte
	PutTask(&buf, t)
	return buf[:]
}

func WriteTask(w io.Writer, t *Task) error {
	var buf [FrameSize]byte
	PutTask(&buf, t)
	_, err := w.Write(buf[:])
	return err
}

// DeserializeTask читает ровно одно сообщение задачи (52 байта).
func DeserializeTask(r io.Reader) (*Task, error) {
	var buf [FrameSize]byte
	if _, err := io.ReadFull(r, buf[:PrefixSize]); err != nil {
		return nil, err
	}
	if n := binary.BigEndian.Uint32(buf[:PrefixSize]); n != BodySize {
		return nil, fmt.Errorf("%w: ожидалось %d байт, получено %d", ErrBadFrame, BodySize, n)
	}
	if _, err := io.ReadFull(r, buf[PrefixSize:]); err != nil {
		return nil, err
	}
	b := buf[PrefixSize:]
	t := &Task{
		Priority:  int32(binary.BigEndian.Uint32(b[32:36])),
		Timestamp: int64(binary.BigEndian.Uint64(b[36:44])),
	}
	copy(t.ID[:], b[0:16])
	copy(t.UserID[:], b[16:32])
	copy(t.Payload[:], b[44:48])
	return t, nil
}

func SerializeResponse(resp *Response) []byte {
	bodyLen := 24 + len(resp.Message)
	buf := make([]byte, PrefixSize+bodyLen)
	binary.BigEndian.PutUint32(buf[0:4], uint32(bodyLen))
	copy(buf[4:20], resp.TaskID[:])
	binary.BigEndian.PutUint32(buf[20:24], uint32(resp.Status))
	binary.BigEndian.PutUint32(buf[24:28], uint32(len(resp.Message)))
	copy(buf[28:], resp.Message)
	return buf
}

func DeserializeResponse(r io.Reader) (*Response, error) {
	var lenBuf [PrefixSize]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	if n < 24 || n > maxResponseSize {
		return nil, fmt.Errorf("%w: длина ответа %d", ErrBadFrame, n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	resp := &Response{Status: int32(binary.BigEndian.Uint32(buf[16:20]))}
	copy(resp.TaskID[:], buf[0:16])
	msgLen := binary.BigEndian.Uint32(buf[20:24])
	if uint64(24)+uint64(msgLen) > uint64(len(buf)) {
		return nil, fmt.Errorf("%w: длина сообщения %d", ErrBadFrame, msgLen)
	}
	resp.Message = buf[24 : 24+msgLen]
	return resp, nil
}
