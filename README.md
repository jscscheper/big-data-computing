# Big Data Computing (BDC)

![Python](https://img.shields.io/badge/Python-3.x-blue?logo=python)
![PySpark](https://img.shields.io/badge/PySpark-3.x-E25A1C?logo=apachespark)
![MPI](https://img.shields.io/badge/MPI-mpi4py-blue)
![License](https://img.shields.io/badge/License-GPL--3-blue)

By Jamie Scheper (373689)

---

## Table of Contents

- [Overview](#overview)
- [Assignments](#assignments)
- [Technology Stack](#technology-stack)
- [Author](#author)

---

## Overview

This repository contains the coursework and assignments for the Big Data Computing module. The assignments demonstrate various techniques for high-performance and distributed computing, ranging from local multiprocessing to cluster computing with MPI and Spark.

## Assignments

### Assignment 1: Local Multiprocessing
*   **Goal**: Calculate the average Phred quality score per base position for FASTQ files.
*   **Implementation**: 
    *   Utilizes Python's `multiprocessing` library.
    *   Implements a map-reduce style approach on a single node using `Pool.map()` to parallelize file chunk processing across multiple CPU cores.

### Assignment 2: Distributed Client-Server System
*   **Goal**: Distribute Phred score calculations across a network of computers.
*   **Implementation**:
    *   **Server**: Uses `multiprocessing.managers.BaseManager` to host a shared job and result queue.
    *   **Client**: Connects to the server, retrieves chunks of data (jobs), processes them locally (calculating scores), and returns results to the server.
    *   Demonstrates custom distributed task management without heavy frameworks.

### Assignment 3: GNU Parallel Pipeline
*   **Goal**: Scale the Phred score calculation to multiple nodes using standard Linux tools.
*   **Implementation**:
    *   Uses **GNU Parallel** to distribute processing jobs.
    *   A wrapper Bash script orchestrates the execution, splitting FASTQ input and distributing blocks of data to Python scripts running on remote hosts (e.g., `nuc100`, `nuc101`) via SSH.
    *   Results are pipelined back for aggregation.

### Assignment 4: MPI and Numerical Stability
*   **Goal**: High-performance parallel computing using Message Passing Interface (MPI) and analysis of numerical stability.
*   **Implementation**:
    *   **MPI**: Uses `mpi4py` to scatter data chunks to worker nodes spawned by **SLURM**, process them, and gather results at the root rank.
    *   **Deliverable 2**: A specific study on numerical instability in parallel floating-point calculations. Includes an RMarkdown report (`.Rmd`) analyzing the standard deviation of Phred scores across repeated runs with varying worker counts.

### Assignment 5: PySpark GenBank Analysis
*   **Goal**: Analyze large-scale genomic data (GenBank format) using a cluster computing framework.
*   **Implementation**:
    *   **PySpark**: Uses Spark DataFrames and RDDs to process GBFF files.
    *   **Feature Extraction**: Custom generator to parse complex GenBank records (CDS, genes, ncRNA) using `Biopython`.
    *   **Analytics**: Calculates statistics such as average feature length, coding vs. non-coding ratios, and protein abundance per organism.
    *   Optimized with `local[*]` execution, DataFrame caching, and efficient string processing.
