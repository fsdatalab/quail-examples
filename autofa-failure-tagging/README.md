# Label why AI evaluation runs fail, with one SQL query

When you evaluate an AI model on a benchmark, many runs fail, and the score
alone does not say why. You want to know the cause of each failure: a bug in
the model's code, a model that ran out of output tokens while repeating
itself, or a grader that rejected a correct answer.

The example uses [Quail](https://github.com/fsdatalab/quail) to read each
failed run and label its cause of failure. One SQL query labels 581 failed
runs from three models in 8.3 minutes on one H100 GPU, for $0.55.

## What AutoFA is, and why we compare against it

[NVIDIA AutoFA](https://github.com/NVIDIA/AutoFA)
([blog](https://huggingface.co/blog/nvidia/autofa)) is a tool that sorts
failed AI evaluation runs into a fixed list of 53 failure causes. AutoFA ships
example runs together with its own labels for them, produced by a large
coding agent (Codex, `gpt-6.1-sol`). The labels give an answer key, so we
measure how often Quail picks the same cause as AutoFA.

The example runs come from LiveCodeBench v6, a benchmark of programming
contest problems. Three models attempted each problem several times, for
4,086 runs in total, and 581 of the runs failed.

## One failed run

Run `glm:18:0` asks for a number on each vertex of a graph, such that the
numbers on each vertex's neighbors XOR to 0. The problem says "If multiple
solutions exist, any of them will be accepted." Its sample answer for a
triangle is `4 4 4` and names `2 2 2` and `3 3 3` as also correct.

The model printed `7 7 7`, which also satisfies the condition, but the grader
compared the text exactly and failed the run:

```text
Unit tests passed: 0 / 1
Wrong answer at output_line_idx=1: 7 7 7 != 4 4 4
```

Quail labels the run `GRD-EQV`: the grader rejected a valid alternative
answer. Quail also copies the passage that shows the cause, `7 7 7 != 4 4 4`,
out of the trace as evidence. AutoFA gives the run the same label.

## Quick start

```bash
uv pip install modal
modal setup                   # log in to Modal, which runs the GPU

cd autofa-failure-tagging
modal run run.py --limit 15   # 15 failed runs, 5 per model
modal run run.py              # all 581 failed runs
```

`modal run run.py` downloads AutoFA's runs and labels, runs
[`queries/tag_failures.sql`](./queries/tag_failures.sql) on one H100 with
`qwen3.8-27b-fp8`, and writes three main files into `outputs/`:

- `labels.csv` has one row per failed run, with its label and evidence.
- `breakdown_by_model.csv` counts the labels for each evaluated model.
- `comparison_vs_autofa.json` measures agreement with AutoFA's labels.

To inspect runs on your own machine without a GPU, run
`python download_data.py`, then `python run.py --inspect glm:18:0`.

## Results

| Runs labeled | Time | Cost | Same label as AutoFA | Same fault category as AutoFA |
| ---: | ---: | ---: | ---: | ---: |
| 581 | 497.7 s | $0.55 | 60.2% | 80.2% |

- **Runs labeled** counts the failed runs that the query labeled.
- **Time** is the query time on one H100 GPU, without the 54 s model startup.
- **Cost** is the time in hours times the H100 price of $3.9492 per hour.
- **Same label as AutoFA** is the share of runs where Quail picks the same
  one of 54 labels as AutoFA: 53 causes, plus `no_supported_failure` when no
  cause has evidence.
- **Same fault category as AutoFA** is the share of runs where Quail and
  AutoFA blame the same party: the model, the task or grader, the test
  harness, or nobody.

The prompts in the query were tuned on 100 of the 581 runs. On the other 481
runs, Quail picks the same label as AutoFA 58.2% of the time and the same
fault category 79.8% of the time.

The labels show different weak points for each model. `glm-5.3-flash` fails
mostly by stalling: in 144 of its 264 failures it ran out of output tokens
while repeating checks and code drafts it had already written. The other two
models fail mostly through reasoning bugs that reach the submitted code, in
72 of 160 `inkling` failures and 74 of 157 `super` failures.

## Choosing a model

`run.py` uses `qwen3.8-27b-fp8` by default. `--model qwen4-35b-a3b-fp8` runs
Qwen4, which is faster but agrees with AutoFA less often:

| Model | Time | Cost | Same label as AutoFA | Same fault category as AutoFA |
| --- | ---: | ---: | ---: | ---: |
| `qwen3.8-27b-fp8` (default) | 497.7 s | $0.55 | 60.2% | 80.2% |
| `qwen4-35b-a3b-fp8` | 325.9 s | $0.36 | 42.9% | 58.4% |

Qwen4 labels many more runs as having no supported cause, 274 against
AutoFA's 163. [`DETAILS.md`](./DETAILS.md#model-comparison-qwen38-and-qwen4)
covers the comparison and a round of prompt fixes for Qwen4.

## How the query works

The query asks the model several questions about each failed run. A first
`AI.CLASSIFY` picks a broad group, such as a reasoning bug, stalling, or a
grader fault. A second `AI.CLASSIFY` picks the exact label within the group,
and `AI.IF` yes/no checks decide when no cause has enough evidence.
`AI.EXTRACT` then copies the evidence passage out of the trace. Quail keeps
each trace's KV on the GPU across all the questions, so the GPU reads each
trace once instead of once per question.

## More

- [`DETAILS.md`](./DETAILS.md) explains every label code, gives agreement per
  model, maps each AutoFA stage to Quail SQL, and covers the bottom-up
  discovery of new failure patterns over all 4,086 runs.
- [`SKILL.md`](./SKILL.md) tells a coding agent such as Claude Code, Codex, or
  Cursor how to run the analysis with Quail SQL.
- [`results/`](./results) holds the outputs of the full run.

## Licensing and attribution

- The code in the folder is MIT-licensed (see the root [`LICENSE`](../LICENSE)).
- The label codes and shortened (at most 25-word) descriptions in
  `queries/*.sql` are adapted from NVIDIA AutoFA's `taxonomy_v1.json`
  (CC-BY-4.0 AND Apache-2.0) and Scale AI's *Model or Harness? An
  Interaction-Centric Taxonomy for Localizing Agent Failures*
  (arXiv:2607.28802, CC-BY-4.0).
- The repository vendors no LiveCodeBench runs or AutoFA reports;
  `download_data.py` downloads them from `NVIDIA/AutoFA` at runtime. See the
  root [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) for full notices.
