import math


def lcg_slice(seed, size):
    n = size * size
    x = seed & 0x7FFFFFFF
    out = [0] * n
    for i in range(n):
        x = (1103515245 * x + 12345) & 0x7FFFFFFF
        out[i] = x >> 19
    return out


def process_slice(seed, size=256, q_lo=0.05, q_hi=0.95):
    pixels = lcg_slice(seed, size)
    n = len(pixels)
    hist = [0] * 4096
    for p in pixels:
        hist[p] += 1

    def level(q):
        target = q * n
        acc = 0
        for v in range(4096):
            acc += hist[v]
            if acc >= target:
                return v
        return 4095

    p_lo, p_hi = level(q_lo), level(q_hi)
    span = p_hi - p_lo
    out = [0] * n
    removed = 0
    total = 0
    total_sq = 0
    kept = 0
    for i in range(n):
        p = pixels[i]
        if p < p_lo or p > p_hi:
            removed += 1
            continue
        v = int(4095 * (p - p_lo) / span + 0.5) if span else 0
        out[i] = v
        total += v
        total_sq += v * v
        kept += 1
    mean = total / kept if kept else 0.0
    std = math.sqrt(max(0.0, total_sq / kept - mean * mean)) if kept else 0.0
    return {"p_lo": p_lo, "p_hi": p_hi, "removed": removed, "kept": kept,
            "mean": round(mean, 4), "std": round(std, 4)}
