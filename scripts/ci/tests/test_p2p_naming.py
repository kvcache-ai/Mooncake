"""Regression coverage for the P2P Store naming gate."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import yaml

from scripts.ci.check_p2p_naming import EXTENSIONS, check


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
            void publish(int badCount);
         protected:
            void reset();
        };
        struct Options {
            int capacity;
            void reset();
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

    def test_public_methods_and_library_names(self):
        source = """
        struct Service {
            void query_route();
            static bool is_ready();
            void QueryRoute();
            void SetUp() override {}
            static void SetUpTestSuite() {}
            static void TearDownTestSuite() {}
         private:
            int size();
            void lock();
            void OnResult() override {}
        };
        void QueryRoute();
        void query_route();
        """
        self.assertEqual(
            self.names(source), ["QueryRoute", "size", "lock", "query_route"]
        )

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

    def test_check_types_at_definition_and_keep_declarators(self):
        source = """
        struct external_context;
        void Read(struct external_context* ctx, const struct stat& badParam) {
            struct stat info{};
            struct stat badLocal{};
        }
        """
        self.assertEqual(self.names(source), ["badParam", "badLocal"])
        self.assertEqual(
            self.names("struct bad_type {};", "struct bad_type;"), ["bad_type"]
        )

    def test_member_pointer_checks_the_field_not_the_owner(self):
        source = """
        struct Option {
            bool Config::* field;
            bool api::Config::* badField;
            unsigned badBits : 2;
        };
        class Reader {
            bool Config::* field_;
            bool Config::* missing_suffix;
        };
        """
        self.assertEqual(self.names(source), ["badField", "badBits", "missing_suffix"])

    def test_macro_calls_and_direct_initialization(self):
        source = """
        USE_ENGINE_FLAGS;
        DEFINE_string(address, "localhost", "Server address");
        Config DEFINE_option(address, "localhost", "Server address");
        """
        self.assertEqual(self.names(source), ["DEFINE_option"])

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

    def test_ci_gate_and_exit_status(self):
        workflow = SCRIPT.parents[2] / ".github/workflows/ci.yml"
        steps = yaml.safe_load(workflow.read_text())["jobs"]["fast-checks"]["steps"]
        gate = next(step for step in steps if step.get("id") == "p2p_sources")
        naming = next(step for step in steps if step.get("id") == "p2p_naming")
        self.assertEqual(naming["if"], "steps.p2p_sources.outputs.changed == 'true'")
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
                # Compare with the same commit as the workflow, plus staged edits.
                return subprocess.run(
                    [sys.executable, str(SCRIPT), "--base", "HEAD^"],
                    cwd=repo,
                    text=True,
                    capture_output=True,
                )

            output = repo / "output"

            def changed():
                output.write_text("")
                subprocess.run(
                    ["bash", "-eo", "pipefail", "-c", gate["run"]],
                    cwd=repo,
                    check=True,
                    env=dict(os.environ, BASE_REF="HEAD^", GITHUB_OUTPUT=str(output)),
                )
                return output.read_text().strip()

            def commit():
                git("add", ".")
                git(
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.org",
                    "commit",
                    "-qm",
                    "Update fixture",
                )

            git("init", "-q")
            commit()
            (repo / "outside.cpp").write_text("int BadLocal;")
            (p2p / "ignored.py").write_text("def bad_helper(): pass\n")
            (p2p / "README.md").write_text("Documentation")
            commit()
            self.assertEqual(changed(), "changed=false")

            client = p2p / "src/client"
            client.mkdir(parents=True)
            source = client / "client.cpp"
            for suffix in sorted(EXTENSIONS):
                path = source.with_suffix(suffix)
                path.write_text("void Read();\n")
                commit()
                self.assertEqual(changed(), "changed=true", suffix)
            source.unlink()
            commit()
            self.assertEqual(changed(), "changed=false")
            header.write_text("// Moved\nstruct Client { int oldName; };\n")
            commit()
            self.assertEqual(changed(), "changed=true")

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
