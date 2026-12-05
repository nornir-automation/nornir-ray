---
slug: /
title: Introduction
sidebar_label: Introduction
---

# nornir-ray

nornir-ray is a runner plugin for [Nornir](https://github.com/nornir-automation/nornir). It
runs each host's task on a [Ray](https://www.ray.io/) cluster instead of a thread pool on one
machine.

You keep your Nornir scripts, inventory and tasks. You change one setting, the runner, and
Nornir sends the work for each host to a pool of worker processes. The worker processes can
run on your own machine or on several machines.

:::note Early development

nornir-ray is in early development. It targets Nornir `3.7.0b1`, a pre-release that adds the
runner features this plugin depends on.

:::

## What you use it for

- **Run tasks on more hosts at the same time.** Nornir's built-in threaded runner uses the
  threads of one Python process on one machine. With nornir-ray, each machine of the cluster
  runs several worker processes, and each worker process runs many hosts at the same time.
- **Keep device sessions open between runs.** A host always goes to the same worker while the
  pool of workers does not change. The session that a task opens to a device stays open on that
  worker, and the next run uses it again.
- **Run tasks from machines that can reach the devices.** The machine that runs your script
  does not need to connect to the devices. The workers connect to them.

## What stays the same

- You call `nr.run`, `nr.arun`, `nr.submit`, `nr.stream` and `nr.run_operation` as before.
- You read the results in the same way. A task that fails on one host does not change the
  result of the other hosts.
- Deadlines and cancellation follow the same rules as Nornir's built-in runners.

## The idea in one diagram

```mermaid
flowchart LR
    subgraph driver["Driver: the machine that runs your script"]
        script["Nornir script"] --> runner["ray runner"]
    end
    subgraph nodeA["Cluster node A"]
        w1["Worker 1"]
        w2["Worker 2"]
    end
    subgraph nodeB["Cluster node B"]
        w3["Worker 3"]
        w4["Worker 4"]
    end
    runner --> w1
    runner --> w2
    runner --> w3
    runner --> w4
    w1 --> d1["Devices r1, r5"]
    w2 --> d2["Devices r2, r6"]
    w3 --> d3["Devices r3, r7"]
    w4 --> d4["Devices r4, r8"]
```

The runner gives each host to one worker. The worker runs the task, connects to the device and
sends the result back. Your script receives the same result objects as with any other runner.

## Where to go next

| You want to | Read |
|-------------|------|
| Run your first task with the runner | [Quickstart](getting-started/quickstart.md) |
| Understand the parts and their names | [How it works](how-it-works/overview.md) |
| Decide between one machine and a cluster | [Choose a deployment](deployment/choose-a-deployment.md) |
| Look up an option or an error | [Runner options](reference/runner-options.md), [Errors](reference/errors.md) |
| Understand the code of the plugin | [Internal components](internals/components.md) |
