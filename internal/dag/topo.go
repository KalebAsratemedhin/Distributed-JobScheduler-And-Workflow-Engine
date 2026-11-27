package dag

// TopologicalOrder returns task names ordered so that every task comes after
// all of its dependencies. It validates first and returns the validation error
// if the workflow is not a DAG.
//
// The order is deterministic: among tasks that are ready at the same time,
// the one declared first comes first.
func (w *Workflow) TopologicalOrder() ([]string, error) {
	if err := w.Validate(); err != nil {
		return nil, err
	}
	order, _ := w.kahn()
	return order, nil
}

// kahn runs Kahn's algorithm. It returns the topological order and, if the
// graph has a cycle, one concrete cycle written in edge direction
// (each task is a dependency of the next) and closed, e.g. [a b c a].
//
// Preconditions (checked by Validate): unique names, all deps exist.
// Runs in O(V + E).
func (w *Workflow) kahn() (order []string, cycle []string) {
	n := len(w.Tasks)
	index := make(map[string]int, n)
	for i, t := range w.Tasks {
		index[t.Name] = i
	}

	// inDegree[i] = number of unfinished parents of task i.
	// children[p] = tasks that depend on p, in declaration order.
	inDegree := make([]int, n)
	children := make([][]int, n)
	for i, t := range w.Tasks {
		for _, dep := range t.DependsOn {
			p := index[dep]
			children[p] = append(children[p], i)
			inDegree[i]++
		}
	}

	// A slice with a moving head is a FIFO queue without extra allocations.
	queue := make([]int, 0, n)
	for i := range n {
		if inDegree[i] == 0 {
			queue = append(queue, i)
		}
	}
	order = make([]string, 0, n)
	for head := 0; head < len(queue); head++ {
		i := queue[head]
		order = append(order, w.Tasks[i].Name)
		for _, c := range children[i] {
			inDegree[c]--
			if inDegree[c] == 0 {
				queue = append(queue, c)
			}
		}
	}

	if len(order) == n {
		return order, nil
	}
	return order, w.findCycle(index, inDegree)
}

// findCycle extracts one cycle from the nodes Kahn's algorithm could not
// order (inDegree > 0).
//
// Every such node has at least one parent that is also unordered (otherwise
// its in-degree would have reached 0). So starting anywhere among them and
// repeatedly stepping to an unordered parent must eventually revisit a node;
// the path from that node's first visit onward is a cycle.
func (w *Workflow) findCycle(index map[string]int, inDegree []int) []string {
	start := -1
	for i, d := range inDegree {
		if d > 0 {
			start = i
			break
		}
	}

	posInPath := map[int]int{}
	var path []int
	cur := start
	for {
		if pos, ok := posInPath[cur]; ok {
			path = path[pos:]
			break
		}
		posInPath[cur] = len(path)
		path = append(path, cur)
		for _, dep := range w.Tasks[cur].DependsOn {
			if p := index[dep]; inDegree[p] > 0 {
				cur = p
				break
			}
		}
	}

	// path walks child -> parent; reverse it to follow edge direction, then
	// close the loop so the output reads "a -> b -> c -> a".
	cycle := make([]string, 0, len(path)+1)
	for i := len(path) - 1; i >= 0; i-- {
		cycle = append(cycle, w.Tasks[path[i]].Name)
	}
	return append(cycle, cycle[0])
}
