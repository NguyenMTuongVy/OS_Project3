# OS Project 3
## Lock-Free Multi-Core Telemetry Queue and Memory-Ordering Correctness Lab

This project implements and evaluates a bounded multi-producer, multi-consumer (MPMC) telemetry queue using two synchronization approaches:

- Mutex-based reference queue.
- CAS-based lock-free queue using C11 atomic operations.

The project focuses on concurrency correctness, memory ordering, queue behavior under contention, and performance evaluation.

## 1. Features

- Bounded MPMC telemetry queue.
- Mutex-based reference implementation.
- CAS-based lock-free implementation.
- C11 atomic operations and memory ordering.
- Multi-threaded correctness tests.
- Randomized stress tests with reproducible seeds.
- Queue slot reuse tests.
- Controlled stalled-producer experiment.
- Benchmark comparison between mutex and lock-free queues.
- Throughput, latency, fairness, and CPU usage measurements.

## 2. Project Structure

```text
OS_Project3/
├── include/       # Queue interfaces and data structures
├── src/           # Queue implementations and main program
├── tests/         # Correctness, stress, and benchmark tests
├── scripts/       # Helper scripts
├── docs/          # Project documentation
├── experiments/   # Experiment materials
├── results/       # Logs and benchmark results
├── platform/
│   ├── macos/
│   ├── linux/
│   └── windows/
├── CMakeLists.txt
└── README.md
```

## 3. Requirements
The project uses standard C11 and CMake.
### macOS
- macOS
- Apple Clang or another C11-compatible compiler
- CMake 3.20 or newer
- Xcode Command Line Tools
Install the required tools:
xcode-select --install
brew install cmake


### Windows
The recommended and tested team workflow for Windows users is:
- Windows 10 or Windows 11.
- VMware Workstation.
- An Ubuntu Linux virtual machine.
- GCC, CMake, Git, and pthread support inside Ubuntu.
The source code is built and executed inside Ubuntu running in VMware.

This allows Windows and macOS team members to use the same C source code and CMake build configuration.

## 4. Build and Run on macOS
Open Terminal and navigate to the project directory:
cd OS_Project3


Configure the project:
cmake -S . -B build


Build:
cmake --build build --parallel


Run all tests:
ctest --test-dir build --output-on-failure


Run the benchmark:
./build/benchmark


## 5. Build and Run on Windows Using VMware

Step 1: Install VMware Workstation

Install VMware Workstation on the Windows computer and create an Ubuntu virtual machine.

Step 2: Install development tools inside Ubuntu
Open the Ubuntu Terminal and run:

sudo apt update
sudo apt install -y build-essential cmake git


Step 3: Download the project
Clone the GitHub repository:

git clone https://github.com/NguyenMTuongVy/OS_Project3.git


Enter the project directory:
cd OS_Project3


Step 4: Configure and build
cmake -S . -B build
cmake --build build --parallel


Step 5: Run all tests
ctest --test-dir build --output-on-failure


Step 6: Run the benchmark
./build/benchmark


Note: Replace https://github.com/NguyenMTuongVy/OS_Project3.git with the actual repository URL after the project is uploaded to GitHub.

## 6. Test Suite
The project includes tests covering:
- Mutex queue correctness.
- Lock-free queue correctness.
- Multi-threaded producer and consumer behavior.
- Per-producer event ordering.
- Randomized concurrency testing.
- Queue slot reuse.
- High-contention stress testing.
- Atomic capability checks.
- Controlled stalled-producer behavior.
Run the complete test suite with:
ctest --test-dir build --output-on-failure


## 7. Results and Experiment Logs
Experiment logs and benchmark outputs are stored in:
results/

The results include:
- Test execution logs.
- Benchmark measurements.
- Randomized test outputs.
- Environment information.
- Stalled-producer experiment trace.
Benchmark results depend on hardware, compiler, operating system, and thread scheduling. Results from different machines should therefore be compared with their environments documented.

## 8. Important Implementation Notes
- The queue has a fixed capacity.
- Enqueue operations can fail when the queue is full.
- Queue destruction must only happen after all worker threads have stopped.
- The stalled-producer experiment demonstrates how an unpublished earlier queue position can prevent a consumer from progressing, even when a later event has been published.
- An atomic operation reporting as lock-free does not by itself prove that the entire queue algorithm is lock-free.
- Memory ordering and queue progress properties should be evaluated separately.

## 9. Reproducibility
For consistent evaluation:
1. Use the same source code and test configuration.
2. Build from a clean project checkout.
3. Run the complete CTest suite.
4. Record the operating system, processor, compiler, and CMake version.
5. Save benchmark outputs and experiment logs.
The project is designed to support reproducible builds on macOS and Ubuntu Linux, including Ubuntu virtual machines running on Windows through VMware.
