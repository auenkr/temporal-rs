// Included in the disposable Actions build only. Keep this trace identical to
// evals/scripts/matching-sketch.go.inc, including the order of counter calls.
impl HybridCounter {
    fn exercise_sketch(&mut self, phase: &str, base: i64) {
        let customers: Vec<_> = (0..4096).map(|i| format!("customer-{i:04}")).collect();
        let mut passes = [0_i64; 3];
        let (mut width, mut shadow, mut grows, mut rotations) = (100, 0, 0, 0);
        for round in 0..32768 {
            for j in 0..32 {
                let i = (round * 32 + j) % customers.len();
                self.regular_pass(&customers[i], base, 1000 >> (i % 3));
            }
            for (i, key) in ["amber", "blue", "cyan"].iter().enumerate() {
                passes[i] = self.regular_pass(key, base, 1000 >> i);
            }
            let (w, row) = self.sketch.as_ref().unwrap().eval_state();
            if w > width {
                grows += 1;
            } else if row != shadow {
                rotations += 1;
            }
            (width, shadow) = (w, row);
            if (round + 1) % 4096 == 0 {
                eprintln!(
                    "sketch-load {phase} {} {width} {grows} {rotations} {} {} {}",
                    round + 1,
                    passes[0],
                    passes[1],
                    passes[2]
                );
            }
        }
    }
}
