# dokan (土管)

[![PyPI - Version](https://img.shields.io/pypi/v/dokan.svg)](https://pypi.org/project/dokan)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/dokan.svg)](https://pypi.org/project/dokan)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)

> <img src="https://raw.githubusercontent.com/aykhuss/dokan/main/doc/img/dokan.png" height="23px">&emsp;A pipeline for automating the NNLOJET workflow

-----

## Table of Contents

- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Usage](#usage)
  - [Initialization](#1-initialization)
  - [Configuration](#2-configuration)
  - [Submission](#3-submission)
  - [Monitoring & Recovery](#4-monitoring--recovery)
- [Shell Completion](#shell-completion)
- [License](#license)

**dokan** implements an automated workflow for [NNLOJET](https://nnlojet.hepforge.org/) computations based on the [luigi](https://github.com/spotify/luigi) framework. It handles job submission, monitoring, result merging, and error recovery.

## Prerequisites

*   **Python:** >= 3.10
*   **NNLOJET:** A working installation of the NNLOJET executable is required to run calculations.

## Installation

### Release version

Install easily using `pip` or `uv`:

```shell
# using pip
pip install dokan

# using uv (recommended)
uv tool install dokan
```

### Development version

To install for development, clone the repository:

```shell
git clone https://github.com/aykhuss/dokan.git
cd dokan
```

You can set up your environment using `uv` (recommended) or `pip`:

#### Using `uv`
Sync the environment and install the tool in editable mode:
```shell
uv sync
uv tool install -e .
```

#### Using `pip`
```shell
pip install -e .
```

## Usage

The main command is `nnlojet-run`. You can always use `--help` to see available options.

### 1. Initialization
Initialize a new run directory from a runcard.

```shell
# Create a new folder named after the `RUN` name in the runcard
nnlojet-run init example.run

# Or specify a custom output directory
nnlojet-run init example.run -o my_run_dir
```

### 2. Configuration
(Optional) Re-configure default settings for the calculation.

```shell
nnlojet-run config my_run_dir
```

### 3. Submission
Submit the run to your execution backend (Local, Slurm, HTCondor, HyperQueue).

```shell
# Submit with defaults
nnlojet-run submit my_run_dir

# Override defaults (e.g., runtime, number of jobs, accuracy)
nnlojet-run submit my_run_dir \
    --job-max-runtime 1h30m \
    --jobs-max-total 10 \
    --target-rel-acc 1e-2
```

#### HyperQueue on Slurm clusters billed per node (e.g. CSCS)
With the `hyperqueue` policy, dokan sends its runs to a
[HyperQueue](https://it4innovations.github.io/hyperqueue/) server, which fills whole
nodes with single-core runs. Requires `hq` in your `PATH`.

```shell
nnlojet-run config my_run_dir   # policy "hyperqueue"; asks the maximum number of nodes and the threads per warmup run
nnlojet-run submit my_run_dir   # on a login node; keep the window open (or use tmux/screen)
```
- Warmup runs use the threads per warmup run (`warmup.ncores`), production runs
  `production.ncores` (default 1). A run asking for more CPUs than a node has never starts.
  Threads help most in the warmup, where few runs would otherwise leave the node idle.
- With more than 1 thread, `config` also asks for an NNLOJET executable for warmup runs
  (`exe.warmup_path`), built with `-DOPENMP=ON` from the same source. All other runs keep
  the normal executable: an OpenMP build is slower on a single thread.
- The threads per warmup run can be changed with `config` between submits, also in an
  existing run folder: earlier warmup runs keep counting with the threads they used.
- Nodes are 1-node Slurm jobs that HyperQueue requests with the `#SBATCH` lines of
  `hyperqueue.template` in the run folder (account, partition, `--time` of a node, uenv).
  Edit these lines to your needs.
- A run starts only on a node with at least `job_max_runtime` left and is stopped after
  `job_max_runtime`, as with Slurm. So `job_max_runtime` must be at least 5 minutes
  shorter than the `--time` of a node.
- A node is requested while runs are waiting and all nodes are busy, up to the maximum.
  Idle nodes are released after 5 minutes. To keep the nodes full, set the maximum number
  of concurrent jobs to the number of nodes times the CPUs per node.
- The HyperQueue server runs in `my_run_dir/hq` and keeps running when dokan stops,
  so started runs continue and the next `submit` picks them up. dokan stops it when the
  calculation is done. To stop it by hand and release all nodes:
  `HQ_SERVER_DIR=my_run_dir/hq hq server stop`.

### 4. Monitoring & Recovery
Check the health of your run and recover from failures.

```shell
# Check status
nnlojet-run doctor my_run_dir

# Recover jobs that may have crashed but produced output
nnlojet-run doctor my_run_dir --recover
```

### 5. Finalization
Merge all results into final grids and tables.

```shell
nnlojet-run finalize my_run_dir
```

## Shell Completion

Dokan generates shell completion scripts for `bash`, `zsh`, and `tcsh` via the `--print-completion` flag. Add the appropriate lines to your shell startup file:

**bash** (`~/.bashrc`):
```shell
source <(nnlojet-run --print-completion bash)
source <(nnlojet-merge --print-completion bash)
```

**zsh** (`~/.zshrc`):
```shell
eval "$(nnlojet-run --print-completion zsh)"
eval "$(nnlojet-merge --print-completion zsh)"
```

**tcsh** (`~/.tcshrc`):
```shell
eval "`nnlojet-run --print-completion tcsh`"
eval "`nnlojet-merge --print-completion tcsh`"
```

For faster shell startup, you can write the completions to a static file and source that instead (e.g., `nnlojet-run --print-completion bash > ~/.local/share/bash-completion/completions/nnlojet-run`), updating it only when upgrading dokan.

## License

`dokan` is distributed under the terms of the [GPL-3.0](https://spdx.org/licenses/GPL-3.0-or-later.html) license.

