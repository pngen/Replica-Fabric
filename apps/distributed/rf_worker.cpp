// rf_worker - Replica Fabric worker process.
#include <replicafabric/core/identity_kinds.hpp>
#include <replicafabric/core/enums.hpp>
#include <replicafabric/distributed/transport.hpp>
#include <replicafabric/distributed/protocol.hpp>

#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>

using namespace replicafabric;

int main(int argc, char** argv) {
  std::string host = "127.0.0.1";
  std::uint16_t port = 0;
  WorkerId wid; WorkerBootId bid; NodeId nid;
  try {
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "--port" && i + 1 < argc) {
      const unsigned long p = std::stoul(argv[++i]);
      if (p == 0 || p > 65535) { std::cerr << "rf_worker: --port must be 1 to 65535\n"; return 2; }
      port = static_cast<std::uint16_t>(p);
    }
    else if (a == "--host" && i + 1 < argc) host = argv[++i];
    else if (a == "--worker" && i + 1 < argc) wid = WorkerId::from_string(argv[++i]);
    else if (a == "--boot" && i + 1 < argc) bid = WorkerBootId::from_string(argv[++i]);
    else if (a == "--node" && i + 1 < argc) nid = NodeId::from_string(argv[++i]);
  }
  } catch (const std::exception& e) {
    std::cerr << "rf_worker: invalid argument: " << e.what() << "\n";
    return 2;
  }
  if (port == 0 || wid.is_null()) { std::cerr << "rf_worker: --port/--worker required\n"; return 2; }
  // Every process start is a new incarnation: without an explicit boot identity
  // a fresh random one is minted.
  if (bid.is_null()) {
    std::random_device rd;
    std::seed_seq seed{rd(), rd(), rd(), rd(), rd(), rd(), rd(), rd()};
    std::mt19937_64 rng(seed);
    bid = WorkerBootId::random(rng);
  }

  TcpConnection conn;
  if (!conn.connect_to(host, port)) { std::cerr << "rf_worker: connect failed\n"; return 3; }

  Message reg; reg.kind = MessageKind::REGISTER; reg.worker = wid; reg.boot = bid;
  reg.payload = "node_hex=" + nid.str() + "\nbackend=" + std::to_string(static_cast<int>(BackendKind::TRITON)) +
                "\nmem=0x800000000\ndevice=cuda:0\nccmaj=c\ndevmem=0x800000000";
  conn.write_frame(encode_message(reg));

  std::vector<std::uint8_t> ack;
  if (!conn.read_frame(ack)) return 4;
  Message am; decode_message(ack, am);
  if (am.kind != MessageKind::REGISTER_ACK || am.payload.rfind("ok", 0) != 0) {
    std::cerr << "rf_worker: register rejected: " << am.payload << "\n";
    return 5;
  }
  std::cerr << "rf_worker: registered id=" << wid.str() << " boot=" << bid.str() << "\n";

  while (true) {
    std::vector<std::uint8_t> f;
    if (!conn.read_frame(f)) break;
    Message m;
    if (!decode_message(f, m)) continue;
    switch (m.kind) {
      case MessageKind::WARM: {
        // bounded warmup (synthetic; the CUDA-backed example does real work).
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        Message done; done.kind = MessageKind::WARM_DONE; done.epoch = m.epoch;
        done.worker = wid; done.boot = bid; done.replica = m.replica; done.set = m.set;
        const std::string generations = echo_generations(m.payload);
        done.payload = generations + "steps=4";
        conn.write_frame(encode_message(done));
        Message h; h.kind = MessageKind::HEALTH; h.epoch = m.epoch; h.worker = wid; h.boot = bid;
        h.replica = m.replica; h.set = m.set;
        h.payload = generations + "state=2\nsource=worker";
        conn.write_frame(encode_message(h));
        Message rrmsg; rrmsg.kind = MessageKind::READINESS; rrmsg.epoch = m.epoch;
        rrmsg.worker = wid; rrmsg.boot = bid; rrmsg.replica = m.replica; rrmsg.set = m.set;
        rrmsg.payload = generations + "mask=0x7ff";
        conn.write_frame(encode_message(rrmsg));
        break;
      }
      case MessageKind::HEALTH: {
        // A promotion starts a new health generation; report under it.
        Message h; h.kind = MessageKind::HEALTH; h.epoch = m.epoch; h.worker = wid; h.boot = bid;
        h.replica = m.replica; h.set = m.set;
        h.payload = echo_generations(m.payload) + "state=2\nsource=worker";
        conn.write_frame(encode_message(h));
        break;
      }
      case MessageKind::EXECUTE: {
        std::uint64_t acc = 0;
        for (int i = 0; i < 100000; ++i) acc += static_cast<std::uint64_t>(i * 3);
        Message r; r.kind = MessageKind::EXECUTE_RESULT; r.epoch = m.epoch; r.worker = wid;
        r.boot = bid; r.replica = m.replica; r.set = m.set; r.attempt = m.attempt;
        r.payload = "req=" + get_payload(m.payload, "req", "?") + "\noutcome=1\nresult=" + std::to_string(acc);
        conn.write_frame(encode_message(r));
        break;
      }
      case MessageKind::PING: { Message p; p.kind = MessageKind::PONG; conn.write_frame(encode_message(p)); break; }
      default: break;
    }
  }
  return 0;
}
