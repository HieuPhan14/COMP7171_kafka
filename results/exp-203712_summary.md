# Consumer scaling experiment `exp-203712`

- processing delay per message: 100 ms (max ~10 msg/s per consumer)
- phase length: 45 s (first 10 s of each phase excluded from rates)

| Consumers | Produce rate (msg/s) | Consume rate (msg/s) | Lag at phase end | Lag growth (msg/s) | Lag at end per partition |
|---|---|---|---|---|---|
| 1 | 30.2 | 9.9 | 877 | +20.2 | p0=431, p1=311, p2=135 |
| 2 | 25.8 | 17.7 | 1295 | +8.1 | p0=372, p1=920, p2=3 |
| 3 | 27.3 | 24.9 | 1430 | +2.4 | p0=315, p1=1112, p2=3 |

Lag growth > 0: the group is falling behind. < 0: it is catching up.