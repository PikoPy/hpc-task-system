package main

import (
	"bytes"
	"sort"
	"strconv"
	"time"

	"hpc-task-system/proto"
)

// Балансировка нагрузки.
//
// least-loaded — алгоритм из статьи: свободный узел с минимальным
// score = l_j / w_j, где l_j — число задач на узле, w_j — вес из конфигурации.
//
// ect (Earliest Completion Time, по умолчанию) — развитие least-loaded для
// задач разной тяжести и узлов разной мощности:
//   - модуль учится по ответам узлов (поле compute_ms): для каждого узла и
//     типа задачи хранится скользящее среднее времени на единицу параметра
//     (строку ETL, дерево бустинга); для ещё не встречавшихся на узле типов
//     используется общая оценка, делённая на выученную скорость узла.
//     Вес w_j нужен только как начальное приближение скорости;
//   - для задачи оценивается момент завершения на каждом узле:
//     ECT_j = (остаток работы, уже переданной узлу) / потоки_j + оценка задачи;
//   - задача уходит на свободный узел с минимальным ECT. Если узел, где она
//     закончится заметно раньше, сейчас занят, задача ждёт его, а свободные
//     узлы тем временем получают следующие по приоритету задачи (backfilling).

const (
	ewmaAlpha      = 0.3
	defaultTaskMs  = 100.0 // оценка задачи неизвестного типа
	waitTolerance  = 1.15  // ждать занятый узел, только если он быстрее на 15 %+
	lookaheadTasks = 64    // сколько задач из головы очереди рассматривать
	pipelineMs     = 25.0  // задача уходит на узел, только если он начнёт её не позже
	quickShare     = 0.02  // «короткая» задача: оценка ≤ 2 % самой тяжёлой в очереди
	quickMinMs     = 20.0  // ... или ≤ 20 мс
)

func ewma(old, v float64, ok bool) float64 {
	if !ok {
		return v
	}
	return old + ewmaAlpha*(v-old)
}

// taskUnits — «объём» задачи: параметр (строки, деревья) или 1.
func taskUnits(t *proto.Task) float64 {
	if p := t.Param(); p > 0 {
		return float64(p)
	}
	return 1
}

// estimateLocked — ожидаемое время вычисления задачи на узле, мс.
func (s *Server) estimateLocked(n *Node, t *proto.Task) float64 {
	u := taskUnits(t)
	if v, ok := n.unitMs[t.Type()]; ok {
		return v * u
	}
	if v, ok := s.normUnitMs[t.Type()]; ok {
		return v * u / n.speed
	}
	return defaultTaskMs / n.speed
}

// backlogLocked — через сколько мс у узла освободится поток (0, если есть свободный).
func (s *Server) backlogLocked(n *Node, now time.Time) float64 {
	if len(n.running) < n.threads {
		return 0
	}
	var rest float64
	for i, it := range n.running {
		e := s.estimateLocked(n, it.Task)
		if i < n.threads { // уже выполняется — вычитаем прошедшее время
			done := float64(now.Sub(it.dispatchedAt).Microseconds()) / 1000
			if done > e*0.95 {
				done = e * 0.95
			}
			e -= done
		}
		rest += e
	}
	return rest / float64(n.threads)
}

// ectLocked — ожидаемый момент завершения задачи на узле (мс от текущего момента).
// Учитывает задачи, которые в этом проходе уже решили ждать этот узел.
func (s *Server) ectLocked(n *Node, t *proto.Task, now time.Time) float64 {
	return s.backlogLocked(n, now) + s.reserved[n] + s.estimateLocked(n, t)
}

// aliveLocked — узел может получать задачи (без учёта свободных мест).
func (s *Server) aliveLocked(n *Node, now time.Time) bool {
	return n.connected &&
		!now.Before(n.isolatedUntil) &&
		n.reportedQueue <= s.cfg.NodeOverloadQueue &&
		now.Sub(time.Unix(0, n.lastSeen.Load())) <= s.timeout
}

func (s *Server) availableLocked(n *Node, now time.Time) bool {
	return s.aliveLocked(n, now) && n.active < n.cfg.Capacity
}

// candidatesLocked: повторная попытка идёт на другой узел — пока есть живой
// узел, где задача не выполнялась, рассматриваются только такие узлы.
func (s *Server) candidatesLocked(item *TaskItem, now time.Time, buf []*Node) []*Node {
	buf = buf[:0]
	for _, n := range s.nodes {
		if !item.tried[n] && s.aliveLocked(n, now) {
			buf = append(buf, n)
		}
	}
	if len(buf) > 0 {
		return buf
	}
	for _, n := range s.nodes {
		if s.aliveLocked(n, now) {
			buf = append(buf, n)
		}
	}
	return buf
}

// pickLeastLoadedLocked — score = l_j / w_j среди свободных узлов.
func (s *Server) pickLeastLoadedLocked(item *TaskItem, now time.Time) *Node {
	var best *Node
	bestScore := 0.0
	for _, n := range s.candidatesLocked(item, now, s.candBuf) {
		if n.active >= n.cfg.Capacity {
			continue
		}
		if score := float64(n.active) / n.cfg.Weight; best == nil || score < bestScore {
			best, bestScore = n, score
		}
	}
	return best
}

// pickECTLocked возвращает свободный узел или nil, если задаче выгоднее
// подождать занятый узел (или живых узлов нет).
func (s *Server) pickECTLocked(item *TaskItem, now time.Time) *Node {
	var best, bestFree *Node
	bestECT, bestFreeECT := 0.0, 0.0
	for _, n := range s.candidatesLocked(item, now, s.candBuf) {
		ect := s.ectLocked(n, item.Task, now)
		if best == nil || ect < bestECT {
			best, bestECT = n, ect
		}
		// Позднее связывание: узел «свободен», если начнёт задачу почти сразу.
		// Длинная локальная очередь на узле лишает диспетчер возможности
		// отдать задачу узлу, который освободится раньше.
		free := n.active < n.cfg.Capacity && s.backlogLocked(n, now) <= pipelineMs
		if free && (bestFree == nil || ect < bestFreeECT) {
			bestFree, bestFreeECT = n, ect
		}
	}
	if bestFree != nil && (bestFree == best || bestFreeECT <= bestECT*waitTolerance+1) {
		return bestFree
	}
	// Задача ждёт узел best: следующие задачи этого прохода учтут, что он занят ею.
	if best != nil {
		s.reserved[best] += s.estimateLocked(best, item.Task) / float64(best.threads)
	}
	return nil
}

// typicalCostLocked — оценка тяжести задачи независимо от узла (для LPT).
func (s *Server) typicalCostLocked(t *proto.Task) float64 {
	if v, ok := s.normUnitMs[t.Type()]; ok {
		return v * taskUnits(t)
	}
	return defaultTaskMs
}

// sortLPTLocked упорядочивает кандидатов: приоритет по убыванию (всегда
// главнее), затем короткие задачи в порядке поступления (почти не задерживают
// остальные, зато сразу дают ответ), затем тяжёлые по убыванию оценки (LPT —
// минимизирует общее время), при равенстве — порядок поступления.
func (s *Server) sortLPTLocked(items []*TaskItem) {
	maxCost := 0.0
	for _, it := range items {
		if c := s.typicalCostLocked(it.Task); c > maxCost {
			maxCost = c
		}
	}
	quickMs := maxCost * quickShare
	if quickMs < quickMinMs {
		quickMs = quickMinMs
	}
	sort.SliceStable(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a.Task.Priority != b.Task.Priority {
			return a.Task.Priority > b.Task.Priority
		}
		ca, cb := s.typicalCostLocked(a.Task), s.typicalCostLocked(b.Task)
		qa, qb := ca <= quickMs, cb <= quickMs
		if qa != qb {
			return qa
		}
		if !qa && ca != cb {
			return ca > cb
		}
		return a.seq < b.seq
	})
}

// observeLocked обновляет модель стоимости по выполненной задаче.
func (s *Server) observeLocked(n *Node, t *proto.Task, computeMs float64) {
	if computeMs <= 0 {
		return
	}
	typ := t.Type()
	unit := computeMs / taskUnits(t)
	if norm, ok := s.normUnitMs[typ]; ok {
		// Скорость узла относительно «среднего»: во сколько раз он быстрее.
		n.speed = ewma(n.speed, norm/unit, true)
		if n.speed < 0.01 {
			n.speed = 0.01
		}
	}
	old, ok := n.unitMs[typ]
	if !n.observed[typ] {
		ok = false // первая фактическая задача заменяет калибровку
		n.observed[typ] = true
	}
	n.unitMs[typ] = ewma(old, unit, ok)
	norm, ok := s.normUnitMs[typ]
	s.normUnitMs[typ] = ewma(norm, unit*n.speed, ok)
}

// calibrateLocked принимает калибровку узла (мс на единицу по типам задач),
// которую узел измеряет при старте на своей реальной мощности. Пока тип не
// выполнялся на узле, оценка берётся из калибровки.
func (s *Server) calibrateLocked(n *Node, cal map[string]float64) {
	for k, v := range cal {
		t, err := strconv.ParseUint(k, 10, 16)
		if err != nil || v <= 0 || n.observed[uint16(t)] {
			continue
		}
		n.unitMs[uint16(t)] = v
		if _, ok := s.normUnitMs[uint16(t)]; !ok {
			s.normUnitMs[uint16(t)] = v * n.speed
		}
	}
}

// computeMsFromResponse достаёт compute_ms из JSON-ответа узла без полного разбора.
func computeMsFromResponse(msg []byte) float64 {
	key := []byte(`"compute_ms":`)
	i := bytes.Index(msg, key)
	if i < 0 {
		return 0
	}
	j := i + len(key)
	for j < len(msg) && msg[j] == ' ' {
		j++
	}
	k := j
	for k < len(msg) && (msg[k] == '.' || msg[k] == '-' || msg[k] == 'e' || (msg[k] >= '0' && msg[k] <= '9')) {
		k++
	}
	v, err := strconv.ParseFloat(string(msg[j:k]), 64)
	if err != nil {
		return 0
	}
	return v
}
