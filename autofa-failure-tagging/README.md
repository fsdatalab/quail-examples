# Label why AI evaluation runs fail, with one SQL query

You evaluated an AI model, many runs failed, and you want the cause of each
failure without reading each failed run yourself. Quail labels the cause of
every failed run with one SQL query on one GPU: in the demo, 581 failed runs
in 4.5 minutes on one H100, for $0.29, each with a supporting quote.

An AI model, such as GLM, writes a program for each problem in LiveCodeBench,
a benchmark of programming contest problems, and each attempt is a run. An
automatic grader runs tests that compare the program's output to an expected
output, and each run produces a trace: a log of the model's reasoning, its
program, and the grader's test results. Failed runs need a cause, and the
cause is not always the model's fault.

[Quail](https://github.com/fsdatalab/quail) is a SQL engine whose AI
functions, such as `AI.CLASSIFY`, ask a language model about each row of a
table. The demo stores one trace per row, and one query asks Quail's
language model (Qwen4 by default) for the cause of each failure. Quail
schedules the questions for all rows together on the GPU, so you write one
query instead of a loop of model calls per run.

## What AutoFA is, and why we compare against it

[NVIDIA AutoFA](https://github.com/NVIDIA/AutoFA)
([blog](https://huggingface.co/blog/nvidia/autofa)) is a tool that sorts
failed runs into a fixed list of 53 causes. AutoFA names each cause with a
short code, such as `GRD-EQV` for a grader that rejected a valid answer.
AutoFA also ships 4,086 LiveCodeBench runs from three AI models, 581 of them
failed, with a cause for each failed run from a large coding agent (Codex,
`gpt-6.1-sol`). The demo uses AutoFA's list of causes, and AutoFA's causes
serve as an answer key: the results below count how often Quail picks the
same cause as AutoFA.

## One failed run

The inkling-small model wrote a program for a problem that asks for pairs of
vertices to remove from a tree. The problem says "If there are multiple
solutions, you may print any of them." The program printed the pair `1 4`,
the expected output holds the same pair in the other order, `4 1`, and the
grader failed the run because the text differed.

Quail reads the trace, which ends with the grader's test results:

```text
Unit tests passed: 0 / 1
Error message: Wrong answer at output_line_idx=0: 1 4 != 4 1
Model stdout: 1 4
2 3
Expected stdout: 4 1
2 3
```

Quail returns the cause and the evidence, the passage of the trace that
shows the cause:

```text
cause:    the grader rejected a valid answer (GRD-EQV)
evidence: "Wrong answer at output_line_idx=0: 1 4 != 4 1"
```

The grader accepted only one of several valid answers, so the failure is the
grader's fault, not the model's. AutoFA gives the run the same cause.

## Quick start

```bash
uv pip install modal
modal setup                   # log in to Modal, which runs the GPU

cd autofa-failure-tagging
modal run run.py --limit 15   # 15 failed runs, 5 per AI model
modal run run.py              # all 581 failed runs
```

`modal run run.py` downloads AutoFA's runs and causes, runs
[`queries/tag_failures.sql`](./queries/tag_failures.sql) on one H100, and
writes three main files into `outputs/`:

- `labels.csv` has one row per failed run, with its cause and evidence.
- `breakdown_by_model.csv` counts the causes for each AI model.
- `comparison_vs_autofa.json` measures agreement with AutoFA's causes.

To read a trace on your own machine without a GPU, run
`python download_data.py`, then `python run.py --inspect inkling:76:0`. A run
ID such as `inkling:76:0` names the AI model, the problem, and the attempt
number.

## Results

| Failed runs labeled | Time | Cost | Same cause as AutoFA | Same fault category as AutoFA |
| ---: | ---: | ---: | ---: | ---: |
| 581 | 267.4 s | $0.29 | 49.4% | 72.8% |

- **Failed runs labeled** counts the failed runs that the query labeled.
- **Time** is the query time on one H100 GPU, without the 63 s that Quail
  takes to load its language model.
- **Cost** is the time in hours times the H100 price of $3.9492 per hour.
- **Same cause as AutoFA** is the share of failed runs where Quail picks the
  same one of 54 causes as AutoFA: the 53 causes, plus
  `no_supported_failure` when no cause has evidence in the trace.
- **Same fault category as AutoFA** is the share of failed runs where Quail
  and AutoFA blame the same party: the AI model, the problem or grader, the
  test harness (the code that runs the program), or nobody.

Quail's prompts, the questions in the query, were tuned on 100 of the 581
failed runs. Quail picks the same cause as AutoFA on 47.6% of the other 481
failed runs, and the same fault category on 71.9%.

The causes show a different weak point for each AI model. GLM fails mostly
by stalling: in 144 of its 264 failed runs, it ran out of output tokens while
repeating checks and code drafts it had already written. The other two
models, inkling-small and Nemotron Super, fail mostly from reasoning bugs
that reach the program, in 93 of 160 and 108 of 157 failed runs.

## Choosing Quail's language model

Quail uses Qwen4 (`qwen4-35b-a3b-fp8`) by default. The option
`--model qwen3.8-27b-fp8` switches to Qwen3.8, which takes twice as long and
picks the same cause as AutoFA more often:

| Language model | Time | Cost | Same cause as AutoFA | Same fault category as AutoFA |
| --- | ---: | ---: | ---: | ---: |
| `qwen4-35b-a3b-fp8` (default) | 267.4 s | $0.29 | 49.4% | 72.8% |
| `qwen3.8-27b-fp8` | 524.9 s | $0.58 | 56.8% | 77.1% |

Both rows use the prompts in `queries/tag_failures.sql`, which were tuned for
Qwen4. Qwen3.8 reached 60.2% same cause and 80.2% same fault category with
earlier prompts. [`DETAILS.md`](./DETAILS.md#language-model-comparison-qwen4-and-qwen38)
gives the full comparison.

## How the query works

The query asks Quail's language model several questions about each failed
run. A first `AI.CLASSIFY` picks a group of causes, such as reasoning bugs,
stalling, or grader faults, and a second `AI.CLASSIFY` picks one cause within
the group. `AI.IF` yes/no questions decide when no cause has enough evidence,
and `AI.EXTRACT` copies the evidence out of the trace. Quail holds the KV of
each trace, the language model's cached attention state, on the GPU across
all the questions, so the GPU reads each trace once instead of once per
question.

## Label your own failed runs

Quail needs one table row per failed run and two SQL files:

1. [`queries/failed_traces_view.sql`](./queries/failed_traces_view.sql)
   builds each trace from the problem, the model's reasoning, its final
   answer, and the grader's results. Point the view at your own columns.
2. [`queries/tag_failures.sql`](./queries/tag_failures.sql) lists the causes
   and asks the questions. Edit the causes and prompts to fit your benchmark.

Quail runs the same SQL on any supported local GPU after
`uv pip install quail-engine`; `run_pipeline` in [`run.py`](./run.py) shows
the Python calls.

## More

- [`DETAILS.md`](./DETAILS.md) explains every cause code, gives agreement per
  AI model, maps each AutoFA stage to Quail SQL, and covers detectors that
  find new failure patterns across all 4,086 runs.
- [`SKILL.md`](./SKILL.md) tells a coding agent, such as Claude Code, Codex,
  or Cursor, how to run the analysis with Quail SQL.
- [`results/`](./results) holds the outputs of the full query.

## Licensing and attribution

- The code in the folder is MIT-licensed (see the root [`LICENSE`](../LICENSE)).
- The cause codes and shortened (at most 25-word) descriptions in
  `queries/*.sql` are adapted from NVIDIA AutoFA's `taxonomy_v1.json`
  (CC-BY-4.0 AND Apache-2.0) and Scale AI's *Model or Harness? An
  Interaction-Centric Taxonomy for Localizing Agent Failures*
  (arXiv:2607.28802, CC-BY-4.0).
- The repository holds no copy of the LiveCodeBench runs or AutoFA's
  reports; `download_data.py` downloads them from `NVIDIA/AutoFA` at runtime.
  See the root [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) for full
  notices.
