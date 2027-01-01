// Appended only to the disposable hybrid.go overlay. This is the live
// queue counter. The workload adds counter calls, never artificial SQL rows.
func (h *hybridCounter) GetPass(key string, base, inc int64) int64 {
	p := h.regularPass(key, base, inc)
	if inc > 0 && (key == "promoted" || key == "cyan") {
		h.exerciseSketch(key, base)
	}
	return p
}

func (h *hybridCounter) exerciseSketch(phase string, base int64) {
	customers := make([]string, 4096)
	for i := range customers {
		customers[i] = fmt.Sprintf("customer-%04d", i)
	}
	anchors := []string{"amber", "blue", "cyan"}
	var passes [3]int64
	width, shadow, grows, rotations := 100, 0, 0, 0
	for round := range 32768 {
		for j := range 32 {
			i := (round*32 + j) % len(customers)
			h.regularPass(customers[i], base, 1000 >> (i % 3))
		}
		for i, key := range anchors {
			passes[i] = h.regularPass(key, base, 1000 >> i)
		}
		s := h.cmSketch
		if s.params.W > width {
			grows++
		} else if s.shadowRow != shadow {
			rotations++
		}
		width, shadow = s.params.W, s.shadowRow
		if (round+1)%4096 == 0 {
			fmt.Printf("sketch-load %s %d %d %d %d %d %d %d\n", phase, round+1, width, grows, rotations, passes[0], passes[1], passes[2])
		}
	}
}
