Simulation code for "Resilient, high-throughput event-driven microservices".

Needs gcc, Python 3, NumPy and SciPy. All runs use fixed seeds.

    gcc -O3 -march=native -o des des.c -lm
    python3 outbox.py   # E1 delivery correctness and relay ordering
    python3 part.py     # E2 partition assignment and key skew
    python3 run.py      # E3 retry policies, E4 overload (about 2 minutes on 2 cores)
    python3 extra.py    # E3 bounded-queue controls (run after run.py)

Result tuples are (mean, half-width of the 95% confidence interval) unless a header says otherwise.

Output was regenerated on 22 December 2026 and matched the first run exactly.

Recorded output: outbox.txt, part.txt, des.txt, extra.txt
