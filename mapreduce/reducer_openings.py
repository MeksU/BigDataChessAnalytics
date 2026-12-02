#!/usr/bin/env python3
import math
import os
import sys

MIN_GAMES = int(os.environ.get("MIN_GAMES", "100"))

current_key = None
total_games = 0
w_wins = 0
b_wins = 0
draws = 0
sum_elo = 0.0
sum_elo_sq = 0.0
sum_moves = 0
sum_moves_sq = 0


def emit(key, n, w, b, d, s_elo, s_elo_sq, s_m, s_m_sq):
    if not key or n <= 0 or n < MIN_GAMES:
        return
    parts = key.split("|", 1)
    if len(parts) != 2:
        return
    eco, opening = parts
    mean_elo = s_elo / n
    var_elo = max(0.0, (s_elo_sq / n) - (mean_elo * mean_elo))
    std_elo = math.sqrt(var_elo)

    mean_moves = float(s_m) / n
    var_moves = max(0.0, (float(s_m_sq) / n) - (mean_moves * mean_moves))
    std_moves = math.sqrt(var_moves)

    print("{}\t{}\t{}\t{:.2f}\t{:.2f}\t{:.2f}\t{:.1f}\t{:.1f}\t{:.2f}\t{:.2f}".format(
        eco,
        opening,
        n,
        w * 100.0 / n,
        b * 100.0 / n,
        d * 100.0 / n,
        mean_elo,
        std_elo,
        mean_moves,
        std_moves
    ))


for line in sys.stdin:
    parts = line.rstrip("\r\n").split("\t")
    if len(parts) != 2:
        continue
    key, vals = parts
    try:
        c, w, b, d, elo, elo_sq, m, m_sq = vals.split(",")
        c = int(c)
        w = int(w)
        b = int(b)
        d = int(d)
        elo = float(elo)
        elo_sq = float(elo_sq)
        m = int(m)
        m_sq = int(m_sq)
    except ValueError:
        continue

    if current_key == key:
        total_games += c
        w_wins += w
        b_wins += b
        draws += d
        sum_elo += elo
        sum_elo_sq += elo_sq
        sum_moves += m
        sum_moves_sq += m_sq
    else:
        emit(current_key, total_games, w_wins, b_wins, draws, sum_elo, sum_elo_sq, sum_moves, sum_moves_sq)
        current_key = key
        total_games = c
        w_wins = w
        b_wins = b
        draws = d
        sum_elo = elo
        sum_elo_sq = elo_sq
        sum_moves = m
        sum_moves_sq = m_sq

emit(current_key, total_games, w_wins, b_wins, draws, sum_elo, sum_elo_sq, sum_moves, sum_moves_sq)
