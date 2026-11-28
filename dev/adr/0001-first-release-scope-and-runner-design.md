---
status: accepted
date: 2026-11-28
decision-makers: Damien Garros
---

# First release scope and runner design

## Context and problem statement

A Ray runner prototype was built in `nornir-sandbox` against Nornir 3.7.0a1 (see
`dev/knowledge/prototype.md`). This repository restarts the work as a standalone library
on Nornir 3.7.0b1. These decisions came from a design interview on 2026-11-28 and set the
scope of the first release and the shape of the runner.

## Decision outcome

### Product

- Public library on PyPI: package `nornir-ray`, import `nornir_ray`, class `RayRunner`,
  registered as runner `ray` through the `nornir.plugins.runners` entry point.
- Alpha while it depends on a Nornir pre-release. Version 1.0 only after Nornir 3.7.0 final.
- Nornir pinned exactly to each 3.7 pre-release; `>=3.7,<4` from 3.7.0 final. Ray `>=2.60.1,<3`.
- First release: runs sync and async tasks, including Operations, unchanged on Ray; keeps
  each host's connection open between runs; places hosts by site. Balanced placement
  across nodes is a later feature.
- Target scale: thousands of hosts.
- The prototype is reference material. Specs come first; prototype modules move over only
  where they meet the spec, after review.

### Settings and roles

- Settings for the whole run come from Nornir's `runner.options`. Settings for each host
  come from the inventory key `ray` (`site` in the first release), with Nornir's normal
  inheritance. `site_key` lets an inventory use another data key.
- Precedence: options passed in code, then the Nornir configuration, then `RAY_ADDRESS`,
  then built-in defaults.
- Option `role`:
  - `both` (default when no address is set): the runner starts and stops its own Ray on
    this machine, and that single node declares every site found in the inventory.
  - `server`: this process only coordinates; it joins the cluster with 0 CPUs.
  - `worker`: this process joins the cluster and also runs tasks.
- `server` and `worker` require an address. An unreachable cluster raises
  `RayClusterUnreachableError`; the runner never falls back to local Ray.
- If the process has already started Ray, the runner uses it and leaves it running. Ray
  started by the runner stops at process exit or on `runner.close()`.
- The driver connects with `ray.init(address=...)` as a Ray node. Ray Client is out of scope.

### Actors and placement

- Each node runs a pool of actors (default 4). Each actor serves many hosts of one site:
  sync tasks in a thread pool, async tasks in an event loop.
- Within a site, a host goes to an actor by rendezvous hashing and stays there between runs.
- Actors live as long as the driver process. Reuse across driver processes is a later feature.
- A host whose site has no live node fails after a placement timeout, with an error that
  names the site.

### Failures, cancellation and deadlines

- No task retries and no actor restarts. When an actor dies, its hosts fail with an error
  that names the node.
- Cancellation keeps actors and connections. Sync tasks stop at their next checkpoint;
  async tasks stop at the call they await.
- A sync host that passes its deadline fails. Its thread is left to finish, its result is
  discarded and its connection is reopened on the next run. An actor with too many such
  threads is replaced between runs.

### Other

- Credentials travel inside the Ray cluster, which is treated as trusted. The
  documentation states this. Looking up credentials on the worker is a later feature.
- Workers have the same packages installed as the driver; tasks are sent by reference.
- Each final result has a `ray` attribute naming the node, site and actor that ran it.
- Private Nornir code is isolated in one adapter module and listed in
  `dev/knowledge/nornir-private-api.md`. Upstream issues wait for a later analysis.
- Tests run on a real local Ray with simulated tasks. Tests with lab devices stay in
  `nornir-sandbox`.
- CI on GitHub Actions: ruff, ty and pytest on Python 3.10 and 3.14, against the lowest and
  latest supported Ray. Changelog with towncrier. Releases to PyPI from a tag with trusted
  publishing.
- Documentation for the alpha: README and Markdown pages in `docs/`.

### Order of work

1. `001-runner-core`: `RayRunner` (sync, async, Operations), roles and settings, actor
   pool, connection reuse, cancellation and deadline rules, errors, the `ray` result
   attribute, the adapter module, CI.
2. `002-site-placement`: site key, Ray resources per site, placement timeout.
3. `003-benchmark-and-docs`: benchmark against `ThreadedRunner` and `AsyncioRunner` with
   saved results, `docs/` pages, list of known limits.

### Consequences

- Good: one actor serves many hosts, so thousands of hosts need tens of processes, not
  thousands.
- Bad: a sync task blocked past its deadline keeps a thread busy until it returns.
- Bad: depending on private Nornir code means a Nornir pre-release can break the runner;
  pinning exact pre-releases limits this.
