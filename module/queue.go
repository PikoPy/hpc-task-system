package main

import (
	"container/heap"
	"time"

	"hpc-task-system/proto"
)

type TaskItem struct {
	Task     *proto.Task
	Client   *Client
	seq      uint64 // порядок поступления: FIFO при равном приоритете
	index    int
	attempts int
	tried    map[*Node]bool
	timer    *time.Timer
	queuedAt time.Time
	lastErr  string

	// Под Server.mu: где и когда задача выполняется.
	node         *Node
	dispatchedAt time.Time
}

// PriorityQueue — двоичная куча: выше приоритет, затем раньше поступление.
type PriorityQueue []*TaskItem

func (pq PriorityQueue) Len() int { return len(pq) }
func (pq PriorityQueue) Less(i, j int) bool {
	if pq[i].Task.Priority != pq[j].Task.Priority {
		return pq[i].Task.Priority > pq[j].Task.Priority
	}
	return pq[i].seq < pq[j].seq
}
func (pq PriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}
func (pq *PriorityQueue) Push(x any) {
	it := x.(*TaskItem)
	it.index = len(*pq)
	*pq = append(*pq, it)
}
func (pq *PriorityQueue) Pop() any {
	old := *pq
	n := len(old)
	it := old[n-1]
	old[n-1] = nil
	it.index = -1
	*pq = old[:n-1]
	return it
}

// TopK возвращает до k первых задач в порядке приоритета, не изменяя кучу.
// Обход кучи вспомогательной кучей индексов: O(k log k).
func (pq PriorityQueue) TopK(k int, out []*TaskItem) []*TaskItem {
	out = out[:0]
	if len(pq) == 0 || k <= 0 {
		return out
	}
	aux := &indexHeap{pq: pq, idx: []int{0}}
	for aux.Len() > 0 && len(out) < k {
		i := heap.Pop(aux).(int)
		out = append(out, pq[i])
		if c := 2*i + 1; c < len(pq) {
			heap.Push(aux, c)
		}
		if c := 2*i + 2; c < len(pq) {
			heap.Push(aux, c)
		}
	}
	return out
}

type indexHeap struct {
	pq  PriorityQueue
	idx []int
}

func (h indexHeap) Len() int           { return len(h.idx) }
func (h indexHeap) Less(i, j int) bool { return h.pq.Less(h.idx[i], h.idx[j]) }
func (h indexHeap) Swap(i, j int)      { h.idx[i], h.idx[j] = h.idx[j], h.idx[i] }
func (h *indexHeap) Push(x any)        { h.idx = append(h.idx, x.(int)) }
func (h *indexHeap) Pop() any {
	n := len(h.idx)
	v := h.idx[n-1]
	h.idx = h.idx[:n-1]
	return v
}
