"""add.py <checkout>: puts the tests into a hudi-rs checkout."""
import pathlib, sys
R, H = pathlib.Path(sys.argv[1]) / "crates/core", pathlib.Path(__file__).parent
def append(path, name): p = R / path; p.write_text(p.read_text() + (H / name).read_text())
append("tests/table_write_tests.rs", "writes.rs"); append("src/write/rewrite/lifecycle_tests.rs", "lifecycle.rs")
(R / "tests/start_zero.rs").write_text((H / "start_zero.rs").read_text())
p = R / "src/metadata/table/mod.rs"; t = p.read_text(); name = "async fn completed_clean_survives_metadata_delta_archival()"
a = t.index(name); start = t.rindex("        #[tokio::test]", 0, a); end = t.index("\n        }\n", a) + len("\n        }\n")
test = t[start:end].replace(name, "async fn cleaned_file_after_archival_and_a_build()")
step = "archive_metadata_instants_before(dir.path(), &compaction.requested_time);\n"; assert test.count(step) == 1
test = test.replace(step, step + (H / "build.rs.txt").read_text()); p.write_text(t[:end] + "\n" + test + t[end:])
