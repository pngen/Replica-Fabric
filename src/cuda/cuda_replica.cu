#include <replicafabric/cuda/cuda_replica.hpp>

#include <cuda_runtime.h>

#include <algorithm>
#include <climits>
#include <cmath>
#include <cstdio>
#include <vector>

namespace replicafabric {

namespace {
float* g_d_in = nullptr;
float* g_d_out = nullptr;
std::uint64_t g_allocated = 0;
int g_device = 0;  // the device the buffers are on

__global__ void rf_scale_add(const float* in, float* out, int n) {
  const int i = blockIdx.x * blockDim.x + threadIdx.x;
  if (i < n) out[i] = in[i] * 2.0f + 1.0f;
}

const char* err_str(cudaError_t e) { return cudaGetErrorString(e); }

std::uint64_t free_mem() {
  std::size_t free_b = 0, total_b = 0;
  if (cudaMemGetInfo(&free_b, &total_b) != cudaSuccess) return 0;
  return static_cast<std::uint64_t>(free_b);
}

// Launch the kernel and wait for it. A rejected launch is reported by
// cudaGetLastError, not by the synchronization.
cudaError_t run_kernel(const float* in, float* out, int n) {
  rf_scale_add<<<n / 256 + (n % 256 != 0 ? 1 : 0), 256>>>(in, out, n);
  const cudaError_t launched = cudaGetLastError();
  const cudaError_t finished = cudaDeviceSynchronize();
  return launched != cudaSuccess ? launched : finished;
}
}  // namespace

CudaDeviceInfo cuda_device_info() {
  CudaDeviceInfo info;
  if (cudaGetDeviceCount(&info.count) != cudaSuccess) return info;
  if (info.count < 1) return info;
  cudaDeviceProp prop{};
  cudaGetDeviceProperties(&prop, 0);
  info.compute_major = prop.major;
  info.compute_minor = prop.minor;
  std::size_t free_b = 0, total_b = 0;
  if (cudaMemGetInfo(&free_b, &total_b) == cudaSuccess) {
    info.free_memory = static_cast<std::uint64_t>(free_b);
    info.total_memory = static_cast<std::uint64_t>(total_b);
  }
  return info;
}

CudaPathResult cuda_replica_start(std::uint64_t max_bytes, int device) {
  CudaPathResult r;
  if (g_d_in != nullptr) { r.error = "replica already started"; return r; }
  const cudaError_t de = cudaSetDevice(device);
  if (de != cudaSuccess) { r.error = std::string("cudaSetDevice failed: ") + err_str(de); return r; }
  std::size_t free_b = 0, total_b = 0;
  if (cudaMemGetInfo(&free_b, &total_b) != cudaSuccess) { r.error = "cudaMemGetInfo failed"; return r; }
  std::uint64_t bytes = std::min<std::uint64_t>(max_bytes, static_cast<std::uint64_t>(free_b) / 2u);
  if (cudaMalloc(&g_d_in, bytes) != cudaSuccess) { r.error = "cudaMalloc d_in failed"; return r; }
  if (cudaMalloc(&g_d_out, bytes) != cudaSuccess) {
    cudaFree(g_d_in); g_d_in = nullptr; r.error = "cudaMalloc d_out failed"; return r;
  }
  if (cudaDeviceSynchronize() != cudaSuccess) {
    cudaFree(g_d_in); cudaFree(g_d_out); g_d_in = nullptr; g_d_out = nullptr;
    r.error = "device sync failed"; return r;
  }
  g_allocated = bytes;
  g_device = device;
  r.ok = true; r.bytes_allocated = bytes; r.error = "cold start ok";
  return r;
}

CudaPathResult cuda_replica_warm(std::uint64_t bytes) {
  CudaPathResult r;
  if (cudaSetDevice(g_device) != cudaSuccess) { r.error = "device reset needed"; return r; }
  // Bounded warmup: run the kernel on a small buffer to initialize any
  // lazy kernel/graph state.
  const std::uint64_t count = std::max<std::uint64_t>(bytes / sizeof(float), 1);
  if (count > static_cast<std::uint64_t>(INT_MAX)) { r.error = "warmup size too large"; return r; }
  std::vector<float> h(static_cast<std::size_t>(count));
  for (std::size_t i = 0; i < h.size(); ++i) h[i] = static_cast<float>(i % 7);
  const std::size_t size = h.size() * sizeof(float);
  float* d = nullptr;
  if (cudaMalloc(&d, size) != cudaSuccess) { r.error = "warm alloc failed"; return r; }
  if (cudaMemcpy(d, h.data(), size, cudaMemcpyHostToDevice) != cudaSuccess) { cudaFree(d); r.error = "warm memcpy failed"; return r; }
  float* d2 = nullptr;
  if (cudaMalloc(&d2, size) != cudaSuccess) { cudaFree(d); r.error = "warm out alloc failed"; return r; }
  const cudaError_t k = run_kernel(d, d2, static_cast<int>(count));
  cudaFree(d); cudaFree(d2);
  if (k != cudaSuccess) { r.error = std::string("warmup kernel failed: ") + err_str(k); return r; }
  r.ok = true; r.bytes_allocated = g_allocated; r.error = "warm ok";
  return r;
}

CudaPathResult cuda_replica_execute(const float* host_in, float* host_out, std::size_t n) {
  CudaPathResult r;
  if (g_d_in == nullptr || g_d_out == nullptr) { r.error = "replica not started"; return r; }
  if (n > g_allocated / sizeof(float) || n > static_cast<std::size_t>(INT_MAX)) { r.error = "buffer too small"; return r; }
  if (cudaSetDevice(g_device) != cudaSuccess) { r.error = "device selection failed"; return r; }
  const std::uint64_t need = static_cast<std::uint64_t>(n) * sizeof(float);
  if (n > 0) {
    if (cudaMemcpy(g_d_in, host_in, need, cudaMemcpyHostToDevice) != cudaSuccess) { r.error = "H2D failed"; return r; }
    const cudaError_t k = run_kernel(g_d_in, g_d_out, static_cast<int>(n));
    if (k != cudaSuccess) { r.error = std::string("kernel failed: ") + err_str(k); return r; }
    if (cudaMemcpy(host_out, g_d_out, need, cudaMemcpyDeviceToHost) != cudaSuccess) { r.error = "D2H failed"; return r; }
  }
  // Every element is compared: x * 2 + 1 rounds once on both sides, so the
  // results are identical. Sums would hide swapped, offsetting and NaN values.
  double kern = 0.0, cpu = 0.0;
  for (std::size_t i = 0; i < n; ++i) {
    const float expected = host_in[i] * 2.0f + 1.0f;
    if (host_out[i] != expected && !(std::isnan(host_out[i]) && std::isnan(expected))) {
      r.error = "CPU reference verification failed at element " + std::to_string(i);
      return r;
    }
    kern += host_out[i];
    cpu += expected;
  }
  r.ok = true; r.kernel_checksum = kern; r.cpu_checksum = cpu; r.bytes_allocated = g_allocated; r.error = "execute ok";
  return r;
}

CudaPathResult cuda_replica_teardown() {
  CudaPathResult r;
  if (cudaSetDevice(g_device) != cudaSuccess) { r.error = "device selection failed"; return r; }
  // Free memory is shared with every other program on the GPU, so it is compared
  // across the frees alone, not across the whole life of the replica.
  const std::uint64_t before = free_mem();
  bool freed = true;
  if (g_d_in) { freed = (cudaFree(g_d_in) == cudaSuccess) && freed; g_d_in = nullptr; }
  if (g_d_out) { freed = (cudaFree(g_d_out) == cudaSuccess) && freed; g_d_out = nullptr; }
  const std::uint64_t after = free_mem();
  g_allocated = 0;
  if (cudaDeviceSynchronize() != cudaSuccess) { r.error = "teardown sync failed"; return r; }
  if (cudaDeviceReset() != cudaSuccess) { r.error = "device reset failed"; return r; }
  g_device = 0;
  const bool recovered = freed && after >= before;
  r.ok = recovered;
  r.error = recovered ? "teardown ok; memory recovered" : "teardown: memory not fully recovered";
  return r;
}

}  // namespace replicafabric
