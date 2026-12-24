"""Regression coverage for the P2P Store naming gate."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from scripts.ci.check_p2p_naming import check


SCRIPT = Path(__file__).resolve().parents[1] / "check_p2p_naming.py"


class P2PNamingTest(unittest.TestCase):
    def names(self, source, previous="", filename="sample_store.h"):
        return [
            name
            for _, _, name, _ in check(
                Path(filename), source.encode(), previous.encode()
            )
        ]

    def test_names_depend_on_access_and_owner(self):
        source = """
        class Cache {
            int capacity;
            void Refresh();
         public:
            int retries;
            void Publish(int badCount);
         protected:
            void reset();
        };
        struct Options {
            int capacity;
            void Reset();
         private:
            int limit;
            void Clear();
        };
        """
        self.assertEqual(
            self.names(source),
            ["capacity", "Refresh", "retries", "badCount", "reset", "limit", "Clear"],
        )

    def test_valid_cpp_and_framework_hooks(self):
        source = """
        namespace mooncake::p2p {
        class SCOPED_CAPABILITY Cache {
            int live_keys_ GUARDED_BY(mutex_);
            void release_();
         public:
            explicit Cache(int block_count);
            void SetUp() override {}
            bool empty() const;
        };
        void Cache::release_() {
            std::unique_lock lock(mutex_);
            auto [client_id, result] = Lookup();
        }
        struct Report { int live_keys; };
        }
        """
        self.assertEqual(self.names(source), [])

    def test_only_declarations_count(self):
        source = """
        // int BadName;
        void ReportResult() {
            const char* name = "void bad_call();";
            auto reply = external_lib::get_reply();
            reporter.put_value(reply);
            int ok, badValue;
            auto [first_key, secondKey] = Lookup();
        }
        """
        self.assertEqual(self.names(source), ["badValue", "secondKey"])

    def test_types_functions_and_constants(self):
        source = """
        #define lower_macro(x) (x)
        namespace BadNamespace {
        enum class state_type {
            GoodValue, BAD_STATE
        };
        struct request_type {};
        class cache_impl {};
        constexpr int max_size = 10;
        void bad_function();
        }
        """
        self.assertEqual(
            self.names(source),
            [
                "lower_macro",
                "BadNamespace",
                "state_type",
                "GoodValue",
                "request_type",
                "cache_impl",
                "max_size",
                "bad_function",
            ],
        )

    def test_baseline_follows_identifiers_not_line_numbers(self):
        before = "struct Item { int badName; };"
        self.assertEqual(self.names("\n\n" + before, before), [])
        self.assertEqual(
            self.names("struct Item { int worseName; };", before), ["worseName"]
        )
        self.assertEqual(
            self.names(before + "\nstruct Other { int badName; };", before), ["badName"]
        )
        self.assertEqual(self.names("struct Item { int good_name; };", before), [])

    def test_bad_filename(self):
        self.assertEqual(self.names("", "", "RouteCache.cpp"), ["RouteCache.cpp"])

    def test_ci_exit_status_and_scope(self):
        with tempfile.TemporaryDirectory() as workdir:
            repo = Path(workdir)
            p2p = repo / "mooncake-store-p2p"
            p2p.mkdir()
            header = p2p / "client.h"
            header.write_text("struct Client { int oldName; };\n")

            def git(*args):
                subprocess.run(
                    ["git", *args], cwd=repo, check=True, capture_output=True
                )

            def run_gate():
                return subprocess.run(
                    [sys.executable, str(SCRIPT), "--base", "HEAD"],
                    cwd=repo,
                    text=True,
                    capture_output=True,
                )

            git("init", "-q")
            git("add", ".")
            git(
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.org",
                "commit",
                "-qm",
                "Add fixture",
            )
            header.write_text("// Moved\nstruct Client { int oldName; };\n")
            (repo / "outside.cpp").write_text("int BadLocal;")
            (p2p / "ignored.py").write_text("def bad_helper(): pass\n")
            source = p2p / "client.cpp"
            source.write_text("class ClientImpl { void BuildRequest(); };\n")
            git("add", ".")
            result = run_gate()
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("client.cpp:1:", result.stdout)
            self.assertIn("BuildRequest", result.stdout)
            self.assertIn("snake_case_", result.stdout)
            self.assertNotIn("oldName", result.stdout)
            self.assertNotIn("BadLocal", result.stdout)
            source.write_text("class ClientImpl { void build_request_(); };\n")
            result = run_gate()
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            self.assertIn("Checked 2 ", result.stdout)


if __name__ == "__main__":
    unittest.main()
