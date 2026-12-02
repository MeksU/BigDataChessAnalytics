#!/usr/bin/env python3
import sys

current_key = None
total_games = 0
w_wins = 0
b_wins = 0
draws = 0
sum_diff = 0
sum_moves = 0


def emit(key, n, w, b, d, s_diff, s_m):
    if not key or n == 0:
        return
    bucket = int(key)
    avg_diff = float(s_diff) / n
    empirical_score = (w + 0.5 * d) / n
    expected_elo_score = 1.0 / (1.0 + (10.0 ** (-avg_diff / 400.0)))
    score_delta = empirical_score - expected_elo_score

    print("{}\t{}\t{:.2f}\t{:.2f}\t{:.2f}\t{:.2f}\t{:.4f}\t{:.4f}\t{:+.4f}\t{:.2f}".format(
        bucket,
        n,
        avg_diff,
        w * 100.0 / n,
        b * 100.0 / n,
        d * 100.0 / n,
        empirical_score,
        expected_elo_score,
        score_delta,
        float(s_m) / n
    ))


for line in sys.stdin:
    parts = line.rstrip("\r\n").split("\t")
    if len(parts) != 2:
        continue
    key, vals = parts
    try:
        c, w, b, d, diff, m = [int(x) for x in vals.split(",")]
    except ValueError:
        continue

    if current_key == key:
        total_games += c
        w_wins += w
        b_wins += b
        draws += d
        sum_diff += diff
        sum_moves += m
    else:
        emit(current_key, total_games, w_wins, b_wins, draws, sum_diff, sum_moves)
        current_key = key
        total_games = c
        w_wins = w
        b_wins = b
        draws = d
        sum_diff = diff
        sum_moves = m

emit(current_key, total_games, w_wins, b_wins, draws, sum_diff, sum_moves)
