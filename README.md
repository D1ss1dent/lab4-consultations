# Лабораторна робота 4. Синхронізація пула воркерів, варіант 14

Сервіс консультативних висновків `/consultations` з ЛР3, доповнений чергою задач обробки в PostgreSQL і пулом воркерів у k3d. Варіант 14: R = 5, S = 256, q_lo / q_hi = 0.05 / 0.95, T_poll = 10 мс, L = 5 с, сценарій відмови Ф1, додаткова вимога Д4.

Звіт лежить у файлі [REPORT.md](REPORT.md).

## Що потрібно

Docker Desktop, k3d, kubectl, Python 3.11 або новіший.

## Розгортання і видалення

```bash
cp .env.example .env
python scripts/cluster.py up
python scripts/cluster.py down
```

Після розгортання сервіс доступний на http://localhost:8080, Prometheus на http://localhost:9090.

## Що де лежить

- `app/` - сервіс web: CRUD, задачі `/consultations/{id}/tasks`, `/tasks`, повернення задач зі спливлим lease
- `worker/` - воркер і його Dockerfile, `worker/slice_proc.py` - обробка зрізу
- `db/init.sql` - схема: `consultations`, `tasks`, `task_results`, `task_events`
- `k8s/` - маніфести кластера, бази, web, worker і моніторингу
- `loadgen/loadgen.py` - генератор, режим створення задач `--method POST --capture`
- `scripts/cluster.py` - розгортання, `scripts/lab4.py` - прогони, `scripts/analyze_lab4.py` - обробка
- `results/lab4/` - результати, `docs/lab4/` - діаграми

## Прогони

```bash
pip install -r requirements-tools.txt
python scripts/lab4.py info
python scripts/lab4.py check
python scripts/lab4.py t20
python scripts/lab4.py naive --poll 10
python scripts/lab4.py naive --poll 1
python scripts/lab4.py lock --mode skip
python scripts/lab4.py lock --mode forupdate
python scripts/lab4.py default
python scripts/lab4.py lease
python scripts/lab4.py scale --w 1
python scripts/lab4.py scale --w 2
python scripts/lab4.py scale --w 5
python scripts/lab4.py scale --w 5 --batch 10
python scripts/lab4.py little --factor 0.7 --duration 180
python scripts/lab4.py little --factor 1.3 --duration 120
python scripts/lab4.py sigterm --batch 1
python scripts/lab4.py sigterm --batch 10
python scripts/lab4.py sigterm --batch 1 --factor 1.3 --duration 60
python scripts/lab4.py sigterm --batch 10 --factor 1.3 --duration 60
python scripts/lab4.py fail
python scripts/analyze_lab4.py
```
