import argparse
import json
from pathlib import Path

import numpy as np
import onnx
import onnxruntime as ort
import torch
from torch import nn

STEP = 10
FEATURES = [
    "visible", "in_flight", "queue_change_per_second", "arrival_rate_10s",
    "arrival_rate_60s", "completion_rate_10s", "service_seconds", "wait_seconds",
    "desired", "ready", "starting", "is_sync",
]
SCALES = [20, 5, 2, 5, 5, 5, 1, 10, 5, 5, 5, 1]


class Policy(nn.Module):
    def __init__(self, signed=False):
        super().__init__()
        self.register_buffer("scales", torch.tensor(SCALES, dtype=torch.float32))
        self.layers = nn.Sequential(
            nn.Linear(len(FEATURES), 32), nn.Tanh(),
            nn.Linear(32, 32), nn.Tanh(), nn.Linear(32, 1),
        )
        self.signed = signed

    def forward(self, state):
        scaled = state / self.scales
        inputs = torch.sign(scaled) * torch.log(1 + torch.abs(scaled))
        score = self.layers(inputs)
        return 5 * torch.tanh(score) if self.signed else 5 * torch.sigmoid(score)


def workloads(batch, steps, rng, traces=None):
    if traces:
        rows = [traces[i] for i in rng.integers(len(traces), size=batch)]
        starts = [rng.integers(len(row["arrivals"]) - steps + 1) for row in rows]
        arrivals = np.array([row["arrivals"][i:i+steps] for row, i in zip(rows, starts)])
        service = np.array([row["service_seconds"][i:i+steps] for row, i in zip(rows, starts)])
        sync = np.array([row["queue"] == "SQS_SYNC" for row in rows])
    else:
        sync = np.arange(batch) % 2 == 1
        base = np.where(sync, rng.uniform(0.2, 5, batch), rng.uniform(1, 70, batch))
        rate = np.repeat(base[:, None], steps, axis=1)
        for row in rate:
            for _ in range(3):
                start = rng.integers(steps - 3)
                row[start:start+rng.integers(1, 5)] *= rng.uniform(2, 5)
            row[rng.random(steps) < 0.25] = 0
        arrivals = rng.poisson(rate)
        service = np.where(sync, rng.uniform(1, 6, batch), rng.uniform(0.025, 0.4, batch))
        service = np.repeat(service[:, None], steps, axis=1)
    delay = rng.integers(1, 4, size=batch)
    return arrivals, service, sync, delay


def episode(policies, workload, training=False, rules=False):
    arrivals, duration, sync, delay = workload
    batch, steps = arrivals.shape
    desired = np.full(batch, 2)
    ready = desired.copy()
    pending = np.zeros((batch, 3), dtype=int)
    backlog = np.zeros(batch)
    previous = backlog.copy()
    completed = backlog.copy()
    waits = []
    log_probs, losses = [], []
    replica_seconds = np.zeros(batch)
    changes = np.zeros(batch)
    for t in range(steps):
        ready += pending[:, 0]
        pending[:, :-1] = pending[:, 1:]
        pending[:, -1] = 0
        queued = backlog + arrivals[:, t]
        busy = np.minimum(queued, ready)
        visible = queued - busy
        recent = arrivals[:, max(t-5, 0):t+1].sum(axis=1) / (STEP * min(t+1, 6))
        state = np.column_stack([
            visible, busy, (visible - previous) / STEP, arrivals[:, t] / STEP,
            recent, completed / STEP, duration[:, t], visible * duration[:, t] / ready,
            desired, ready, desired - ready, sync,
        ])
        previous = visible
        if rules:
            target = np.where(visible > 50, 20, np.where(visible > 10, 10, 2))
            if t == 0:
                streak = np.zeros(batch, dtype=int)
            streak = np.where(visible > 10, streak + 1, 0)
            next_size = np.where(streak >= 4, target, np.where(streak == 0, 2, desired))
        else:
            x = torch.tensor(state, dtype=torch.float32)
            actions, scores = [], []
            for policy in policies:
                mean = policy(x).squeeze(1)
                if training:
                    distribution = torch.distributions.Normal(mean, 0.8)
                    sample = distribution.sample()
                    scores.append(distribution.log_prob(sample))
                    action = sample.clamp(-5 if policy.signed else 0, 5)
                else:
                    action = mean
                actions.append(action.detach().numpy())
            delta = actions[0] - actions[1] if len(actions) == 2 else actions[0]
            next_size = np.clip(desired + np.trunc(delta).astype(int), 2, 5)
            if training:
                log_probs.append(torch.stack(scores))
        changes += next_size != desired
        excess = np.maximum(desired - next_size, 0)
        for slot in reversed(range(pending.shape[1])):
            cancelled = np.minimum(excess, pending[:, slot])
            pending[:, slot] -= cancelled
            excess -= cancelled
        ready -= excess
        pending[np.arange(batch), delay - 1] += np.maximum(next_size - desired, 0)
        desired = next_size
        completed = np.minimum(queued, ready * STEP / duration[:, t])
        backlog = queued - completed
        wait = backlog * duration[:, t] / ready
        waits.append(wait)
        replica_seconds += desired * STEP
        if training:
            performance = wait / STEP + backlog / 20
            savings = desired / 5 + 2 * np.maximum(wait / STEP - 1, 0)
            if len(actions) == 2:
                losses.append([performance + 0.05 * actions[0]**2, savings + 0.05 * actions[1]**2])
            else:
                losses.append([performance + savings + 0.01 * actions[0]**2])
    if not training:
        return {"p95_backlog_delay_seconds": round(float(np.percentile(waits, 95)), 3),
                "mean_replica_seconds": round(float(replica_seconds.mean()), 2),
                "mean_changes": round(float(changes.mean()), 2)}
    costs = torch.tensor(np.array(losses), dtype=torch.float32)
    returns = torch.zeros_like(costs)
    future = torch.zeros_like(costs[0])
    for t in reversed(range(steps)):
        future = costs[t] + 0.9 * future
        returns[t] = future
    advantage = (returns - returns.mean(dim=2, keepdim=True)) / (returns.std(dim=2, keepdim=True) + 1e-6)
    return (torch.stack(log_probs) * advantage).mean()


def fit(policies, rng, args, traces):
    optimizer = torch.optim.Adam([p for model in policies for p in model.parameters()], lr=0.003)
    for _ in range(args.epochs):
        optimizer.zero_grad()
        loss = episode(policies, workloads(64, args.steps, rng, traces), training=True)
        loss.backward()
        optimizer.step()
    for model in policies:
        model.eval()


def export(policies, output):
    output.mkdir(parents=True, exist_ok=True)
    examples = torch.tensor([[0, 0, 0, 0, 0, 0, 0, 0, 2, 2, 0, 0],
                             [15, 2, 1, 3, 2, 1, 2, 3, 3, 2, 1, 1]], dtype=torch.float32)
    predictions = {}
    for name, model in zip(("performance", "savings"), policies):
        path = output / (name + ".onnx")
        torch.onnx.export(model, examples[:1], str(path), input_names=["state"],
                          output_names=["action"], opset_version=17, dynamo=False)
        onnx.checker.check_model(str(path))
        session = ort.InferenceSession(str(path), providers=["CPUExecutionProvider"])
        values = np.array([session.run(None, {"state": x[None, :]})[0].item() for x in examples.numpy()])
        expected = model(examples).detach().numpy().ravel()
        np.testing.assert_allclose(values, expected, atol=1e-5, rtol=0)
        predictions[name] = expected.tolist()
    manifest = {"schema": 1, "features": FEATURES, "step_seconds": STEP,
                "examples": examples.tolist(), "expected": predictions}
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")


def load_traces(path, steps):
    rows = json.loads(path.read_text(encoding="utf-8"))
    if {row["queue"] for row in rows} != {"SQS_GO", "SQS_SYNC"}:
        raise ValueError("training requires traces of both queues")
    for row in rows:
        a, d = np.asarray(row["arrivals"]), np.asarray(row["service_seconds"])
        if len(a) < steps or a.shape != d.shape or not np.isfinite(a).all() or not np.isfinite(d).all() or (a < 0).any() or (d <= 0).any():
            raise ValueError("invalid arrivals or service durations")
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--epochs", type=int, default=100)
    parser.add_argument("--steps", type=int, default=30)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--traces", type=Path)
    parser.add_argument("--output", type=Path, default=Path("build/models"))
    args = parser.parse_args()
    if args.epochs < 1 or args.steps < 6:
        parser.error("epochs must be positive and steps must be at least 6")
    torch.set_num_threads(1)
    torch.manual_seed(args.seed)
    traces = load_traces(args.traces, args.steps) if args.traces else None
    pair = [Policy(), Policy()]
    fit(pair, np.random.default_rng(args.seed), args, traces)
    single = [Policy(signed=True)]
    fit(single, np.random.default_rng(args.seed), args, traces)
    validation = workloads(128, args.steps, np.random.default_rng(args.seed + 1))
    with torch.no_grad():
        print(json.dumps({"training": "traces" if traces else "synthetic",
                          "validation": "synthetic", "pair": episode(pair, validation),
                          "single": episode(single, validation), "rules": episode([], validation, rules=True)}))
        export(pair, args.output)


if __name__ == "__main__":
    main()
