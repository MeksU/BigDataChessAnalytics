#!/usr/bin/env python3
import sys
import re

NUMER_RUCHU = re.compile(r"^\d+\.$")
VALID_RESULTS = ("1-0", "0-1", "1/2-1/2")


def classify_time_control(tc):
    tc = tc.strip()
    if "+" not in tc:
        return None
    parts = tc.split("+", 1)
    try:
        base = int(parts[0])
        inc = int(parts[1])
    except ValueError:
        return None
    if base < 0 or inc < 0 or (base == 0 and inc == 0):
        return None
    estimated = base + 40 * inc
    if estimated < 180:
        return "Bullet"
    if estimated < 480:
        return "Blitz"
    if estimated < 1500:
        return "Rapid"
    return "Classical"


def classify_elo(avg_elo):
    if avg_elo < 1200:
        return "<1200"
    if avg_elo < 1400:
        return "1200-1399"
    if avg_elo < 1600:
        return "1400-1599"
    if avg_elo < 1800:
        return "1600-1799"
    if avg_elo < 2000:
        return "1800-1999"
    if avg_elo < 2200:
        return "2000-2199"
    return "2200+"


c_total = 0
c_valid = 0
c_bad_cols = 0
c_bad_elo = 0
c_bad_result = 0
c_bad_tc = 0
c_zero_moves = 0

for line in sys.stdin:
    c_total += 1
    fields = line.rstrip("\r\n").split("\t")
    if len(fields) < 9:
        c_bad_cols += 1
        continue

    event, white_elo, black_elo, result, eco, opening, time_ctrl, term, moves = fields[:9]

    try:
        w_elo = int(float(white_elo))
        b_elo = int(float(black_elo))
        if w_elo < 400 or w_elo > 3500 or b_elo < 400 or b_elo > 3500:
            c_bad_elo += 1
            continue
        avg_elo = (w_elo + b_elo) / 2.0
    except (ValueError, OverflowError):
        c_bad_elo += 1
        continue

    if result not in VALID_RESULTS:
        c_bad_result += 1
        continue

    time_cat = classify_time_control(time_ctrl)
    if time_cat is None:
        c_bad_tc += 1
        continue

    num_moves = sum(1 for t in moves.split() if NUMER_RUCHU.match(t))
    if num_moves < 1:
        c_zero_moves += 1
        continue

    c_valid += 1
    elo_bucket = classify_elo(avg_elo)

    term_clean = term.strip().lower()
    t_normal = 1 if term_clean == "normal" else 0
    t_time = 1 if "time" in term_clean else 0
    t_other = 1 if (t_normal == 0 and t_time == 0) else 0

    w_win = 1 if result == "1-0" else 0
    b_win = 1 if result == "0-1" else 0
    draw = 1 if result == "1/2-1/2" else 0

    key = "{}|{}".format(elo_bucket, time_cat)
    print("{}\t1,{},{},{},{},{},{},{}".format(
        key, t_normal, t_time, t_other, w_win, b_win, draw, num_moves
    ))

counters = (
    ("TotalInput", c_total),
    ("ValidRecords", c_valid),
    ("RejectedBadColumns", c_bad_cols),
    ("RejectedInvalidElo", c_bad_elo),
    ("RejectedInvalidResult", c_bad_result),
    ("RejectedInvalidTimeControl", c_bad_tc),
    ("RejectedZeroMoves", c_zero_moves),
)
for name, val in counters:
    if val > 0:
        sys.stderr.write("reporter:counter:DataQuality,{},{}\n".format(name, val))
