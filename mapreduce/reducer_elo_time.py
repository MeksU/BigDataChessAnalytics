#!/usr/bin/env python3
import sys

current_key = None
total_games = 0
t_normal = 0
t_time = 0
t_other = 0
w_wins = 0
b_wins = 0
draws = 0
sum_moves = 0


def emit(key, n, tn, tt, to, w, b, d, sm):
    if not key or n == 0:
        return
    parts = key.split("|", 1)
    if len(parts) != 2:
        return
    elo_bucket, time_cat = parts
    print("{}\t{}\t{}\t{:.2f}\t{:.2f}\t{:.2f}\t{:.2f}\t{:.2f}\t{:.2f}\t{:.2f}".format(
        elo_bucket,
        time_cat,
        n,
        tn * 100.0 / n,
        tt * 100.0 / n,
        to * 100.0 / n,
        w * 100.0 / n,
        b * 100.0 / n,
        d * 100.0 / n,
        float(sm) / n
    ))


for line in sys.stdin:
    parts = line.rstrip("\r\n").split("\t")
    if len(parts) != 2:
        continue
    key, vals = parts
    try:
        c, tn, tt, to, w, b, d, m = [int(x) for x in vals.split(",")]
    except ValueError:
        continue

    if current_key == key:
        total_games += c
        t_normal += tn
        t_time += tt
        t_other += to
        w_wins += w
        b_wins += b
        draws += d
        sum_moves += m
    else:
        emit(current_key, total_games, t_normal, t_time, t_other, w_wins, b_wins, draws, sum_moves)
        current_key = key
        total_games = c
        t_normal = tn
        t_time = tt
        t_other = to
        w_wins = w
        b_wins = b
        draws = d
        sum_moves = m

emit(current_key, total_games, t_normal, t_time, t_other, w_wins, b_wins, draws, sum_moves)
