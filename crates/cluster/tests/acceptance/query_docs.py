"""the design notes's DuckDB, Polars, pyarrow and DataFusion examples, run as printed
against the tables a cluster exported from otlp_agent_runs.py's spans
(features/export-cluster.feature), each answer checked against what those runs make.

The page's code is taken from its fenced blocks, under its `## DuckDB`, `## Polars`, `## pyarrow`
and `## DataFusion` headings. Only the bucket is changed: `s3://my-bucket/traces` is the
directory the cluster exported to (the credentials stay unused placeholders). Not S3: the
acceptance suite's S3 stand-in (s3s-fs) names a file by its object key in base64, past a file
name's 255 bytes for a trace stream's keys. A DuckDB query is run by the `duckdb` CLI after the
setup; a Polars example's last expression is its answer; the pyarrow and DataFusion blocks'
named results are theirs.

Arguments: the page, the export's directory, how many seconds to retry for while the export
catches up. Exits 1 with the differences if an answer is still wrong by then.
"""
import ast
import json
import re
import subprocess
import sys
import time

page, root, secs = sys.argv[1:4]


def sections(text):
    """Each `## ` heading's first word and its fenced blocks' bodies."""
    out, name, block = {}, None, None
    for line in text.split("\n"):
        if block is not None:
            if line.startswith("```"):
                out.setdefault(name, []).append(block)
                block = None
            else:
                block += line + "\n"
        elif line.startswith("## "):
            name = line[3:].split()[0]
        elif line.startswith("```"):
            block = ""
    return out


def fill(code):
    """The page's bucket, as the cluster's export directory."""
    return code.replace("s3://my-bucket/traces", root)


def question(block):
    """The question a block answers: its first comment's number (`-- 2.`, `# 2.`), or `log`."""
    first = block.split("\n")[0]
    m = re.match(r"(?:--|#) (\d)\.", first)
    return m[1] if m else "log" if "log record" in first else None


def duckdb(blocks):
    setup, queries = fill(blocks[0]), blocks[1:]
    out = {}
    for q in queries:
        script = f".output /dev/null\n{setup}\n.output\n.mode json\n{q}"
        r = subprocess.run(["duckdb"], input=script, capture_output=True, text=True)
        if r.returncode != 0 or r.stderr.strip():
            raise RuntimeError(f"duckdb: {r.stderr}\n{q}")
        out[question(q)] = json.loads(r.stdout or "[]")
    return out


def polars(blocks):
    ns = {}
    exec(fill(blocks[0]), ns)
    out = {}
    for b in blocks[1:]:
        tree = ast.parse(b)
        *body, last = tree.body
        exec(compile(ast.Module(body, []), "polars", "exec"), ns)
        out[question(b)] = eval(compile(ast.Expression(last.value), "polars", "eval"), ns).to_dicts()
    return out


def named(block, names):
    """The tables `names` a block leaves, as rows."""
    ns = {}
    exec(fill(block), ns)
    return {n: (ns[n].to_pylist() if hasattr(ns[n], "to_pylist") else __import__("pyarrow").table(ns[n]).to_pylist()) for n in names}


def text(content):
    return json.loads(content)["parts"][0]["content"]


SYS42 = "You are a support agent for the checkout service."
ASK42 = "The checkout test is failing on main. Can you fix it?"
PLAN = "I will run the tests first."
RAN = "1 failed: test_checkout_total (expected 42.00, got 41.99)"
FIX = "Fixed the rounding in checkout_total; the tests pass."
CALLS = [
    [("input", 1, "system", SYS42), ("input", 2, "user", ASK42), ("output", 1, "assistant", PLAN)],
    [
        ("input", 1, "system", SYS42),
        ("input", 2, "user", ASK42),
        ("input", 3, "assistant", PLAN),
        ("input", 4, "tool", RAN),
        ("output", 1, "assistant", FIX),
    ],
]
# What each question's answer must be, from otlp_agent_runs.py's spans, and how a row reads.
WANT = {
    "1": (
        lambda r: (r["name"], round(r["ms"]), r["status_code"] in (0, 1, None)),
        [
            ("invoke_agent support-agent", 9000, True),
            ("chat gpt-5", 1200, True),
            ("execute_tool run_tests", 3000, True),
            ("chat gpt-5", 2400, True),
        ],
    ),
    "2": (lambda r: (r["side"], r["i"], r["role"], text(r["content"])), CALLS[0] + CALLS[1]),
    "3": (
        lambda r: (r["request_model"], r["calls"], r["input_tokens"], r["output_tokens"], r["usd"]),
        [("claude-sonnet-4-5", 2, 900, 60, 0.0036), ("gpt-5", 2, 2600, 200, 0.00525)],
    ),
    "4": (
        lambda r: (r["operation_name"], r["spans"], round(r["p50_ms"]), round(r["p95_ms"])),
        [("chat", 4, 1400, 2280), ("execute_tool", 2, 1600, 2860), ("invoke_agent", 2, 7500, 8850)],
    ),
    "5": (
        lambda r: (r["conversation_id"], r["name"], r["status_message"], r["error_type"]),
        [("support-43", "chat claude-sonnet-4-5", "429 Too Many Requests", "rate_limited")],
    ),
    "6": (
        lambda r: (r["tool"], r["calls"], r["failed"], round(r["avg_ms"])),
        [("read_file", 1, 0, 200), ("run_tests", 1, 0, 3000)],
    ),
    # (the conversation's copies alone: not the reply its log record sent again, in its trace's
    # stream; both first seen in the last call, at its start, so by role: a tie the page's
    # order left to the engine once, assistant first on a CI run)
    "7": (
        lambda r: (r["conversation_id"], r["role"], r["text"]),
        [("support-42", "assistant", FIX), ("support-42", "tool", RAN)],
    ),
    "8": (
        lambda r: (r["user_id"], r["conversations"], r["calls"], r["tokens"]),
        [("user-7", 1, 2, 2800), ("user-9", 1, 2, 960)],
    ),
    "log": (
        lambda r: (r["name"], r["request_model"], r["event_name"]),
        [("chat gpt-5", "gpt-5", "gen_ai.choice")],
    ),
}


def check(engine, answers, wrong):
    if sorted(answers) != sorted(WANT):
        wrong.append(f"{engine}: the page's questions {sorted(answers)}, not {sorted(WANT)}")
    for q, rows in answers.items():
        read, want = WANT.get(q, (None, None))
        if read is None:
            continue
        try:
            got = [read(r) for r in rows]
        except Exception as e:  # (a column the page's query does not give)
            got = f"{e!r} in {rows}"
        if got != want:
            wrong.append(f"{engine} question {q}: {got}, not {want}")


def run():
    s = sections(open(page).read())
    wrong = []
    check("DuckDB", duckdb(s["DuckDB"]), wrong)
    check("Polars", polars(s["Polars"]), wrong)
    (pa,) = s["pyarrow"]
    a = named(pa, ["trace", "tokens"])
    if [r["name"] for r in a["trace"]] != [w[0] for w in WANT["1"][1]]:
        wrong.append(f"pyarrow question 1: {a['trace']}")
    got = [(r["request_model"], r["input_tokens_sum"], r["output_tokens_sum"]) for r in a["tokens"]]
    if got != [(m, i, o) for m, _, i, o, _ in WANT["3"][1]]:
        wrong.append(f"pyarrow question 3: {got}")
    (df,) = s["DataFusion"]
    d = named(df, ["rebuilt", "latency"])
    got = [(r["i"], r["role"], text(r["content"])) for r in d["rebuilt"]]
    if got != [(i, role, t) for side, i, role, t in CALLS[0] + CALLS[1] if side == "input"]:
        wrong.append(f"DataFusion question 2: {got}")
    got = [(r["operation_name"], r["spans"], round(r["p50_ms"]), round(r["p95_ms"])) for r in d["latency"]]
    if got != WANT["4"][1]:
        wrong.append(f"DataFusion question 4: {got}")
    return wrong


deadline = time.monotonic() + float(secs)
while True:
    try:
        wrong = run()
    except Exception as e:  # (a table not there yet reads as an error)
        wrong = [repr(e)]
    if not wrong:
        print("query_docs: every example's answer is right")
        sys.exit(0)
    if time.monotonic() > deadline:
        print(*wrong, sep="\n", file=sys.stderr)
        sys.exit(1)
    time.sleep(2)
