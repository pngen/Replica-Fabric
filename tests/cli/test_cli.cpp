// Runs the real CLI the way its documentation describes: every command is a new
// process and state is carried between them in a file.

#include <cctype>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>

namespace fs = std::filesystem;

namespace {
int g_failures = 0;
void check(bool ok, const std::string& what) {
  std::cout << (ok ? "ok   " : "FAIL ") << what << "\n";
  if (!ok) ++g_failures;
}

std::string g_cli;
struct Run {
  int code = -1;
  std::string out;
};
Run cli(const std::string& args) {
  Run r;
  FILE* p = _popen(("\"\"" + g_cli + "\" " + args + " 2>&1\"").c_str(), "r");
  if (p == nullptr) return r;
  char buf[512];
  while (std::fgets(buf, sizeof(buf), p) != nullptr) r.out += buf;
  r.code = _pclose(p);
  return r;
}

// The text after `key` up to the next character that is not a hex digit.
std::string id_after(const std::string& s, const std::string& key, std::size_t from = 0) {
  std::size_t a = s.find(key, from);
  if (a == std::string::npos) return "";
  a += key.size();
  std::size_t b = a;
  while (b < s.size() && (std::isxdigit(static_cast<unsigned char>(s[b])) != 0 || s[b] == '-')) ++b;
  return s.substr(a, b - a);
}

// A minimal JSON reader: accepts exactly the grammar, returns false otherwise.
struct Json {
  const std::string& s;
  std::size_t i = 0;
  void space() { while (i < s.size() && std::isspace(static_cast<unsigned char>(s[i])) != 0) ++i; }
  bool take(char c) { space(); if (i < s.size() && s[i] == c) { ++i; return true; } return false; }
  bool text() {
    if (!take('"')) return false;
    for (; i < s.size(); ++i) {
      if (s[i] == '\\') ++i;
      else if (s[i] == '"') { ++i; return true; }
    }
    return false;
  }
  bool items(char end, bool members) {
    if (take(end)) return true;
    do {
      if (members && !(text() && take(':'))) return false;
      if (!value()) return false;
    } while (take(','));
    return take(end);
  }
  bool value() {
    space();
    if (i >= s.size()) return false;
    if (take('{')) return items('}', true);
    if (take('[')) return items(']', false);
    if (s[i] == '"') return text();
    const std::size_t from = i;
    while (i < s.size() && (std::isalnum(static_cast<unsigned char>(s[i])) != 0 || s[i] == '.' || s[i] == '-' || s[i] == '+')) ++i;
    return i > from;
  }
};
bool is_json(const std::string& s) {
  Json j{s};
  if (!j.value()) return false;
  j.space();
  return j.i == s.size();
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) return 1;
  g_cli = argv[1];
  const fs::path dir = fs::temp_directory_path() / ("rf_cli_test_" + std::to_string(std::hash<std::string>{}(g_cli)));
  fs::remove_all(dir);
  fs::create_directories(dir);
  const std::string state = (dir / "state.bin").string();
  const std::string keep = "--state \"" + state + "\" --save \"" + state + "\" ";

  const Run first = cli("--save \"" + state + "\" setup 2");
  const std::string set1 = id_after(first.out, "set: ");
  const std::string r0 = id_after(first.out, "replica0: ");
  const std::string w0 = id_after(first.out, "(worker ");
  const std::string b0 = id_after(first.out, " boot ");
  check(first.code == 0 && !set1.empty() && !r0.empty() && !w0.empty() && !b0.empty(), "setup creates a replica set");

  // Identities of a later invocation are new, and its set leaves the replicas
  // that are already there current.
  const Run second = cli(keep + "setup 2");
  check(second.code == 0 && id_after(second.out, "set: ") != set1, "a second setup creates another set");
  const std::string who = r0 + " " + w0 + " " + b0;
  const Run warm = cli(keep + "warm " + who);
  check(warm.code == 0 && warm.out.find("lifecycle=READY") != std::string::npos, "the first set's replica is still current");
  check(cli(keep + "promote " + who + " 5").out.rfind("ok", 0) == 0, "promote");
  check(cli(keep + "promote " + who + " 5").out.rfind("ok", 0) == 0, "promote again from saved state");
  check(cli(keep + "drain " + who).out.rfind("ok", 0) == 0, "drain");

  // JSON output is JSON.
  for (const std::string& command : {std::string("setup 2"), "inspect " + r0, "explain-servable " + r0, "explain-placement " + set1, "list-replicas " + set1}) {
    check(is_json(cli("--json --state \"" + state + "\" " + command).out), "JSON output of " + command.substr(0, command.find(' ')));
  }

  // Errors are reported, never success.
  check(cli("--state \"" + state + "\" --save \"" + (dir / "missing" / "s.bin").string() + "\" setup 2").code != 0, "a state that cannot be written is an error");
  check(cli(keep + "promote " + who + " 99").code == 2, "unknown promotion target");
  for (const char* command : {"create-set", "inspect", "warm", "promote", "drain", "failover", "snapshot-save", "setup -1", "inspect not-an-id"}) {
    check(cli(keep + command).code == 2, std::string("invalid arguments: ") + command);
  }
  check(cli("--state \"" + state + "\" inspect " + r0).out.find("lifecycle: DRAINING") != std::string::npos, "failed commands leave the state alone");

  fs::remove_all(dir);
  std::cout << (g_failures == 0 ? "CLI: ALL CHECKS PASSED\n" : "CLI: FAILED\n");
  return g_failures == 0 ? 0 : 1;
}
