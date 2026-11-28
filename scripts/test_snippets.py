from pathlib import Path
import tempfile
import unittest

from snippets import render, validate_links


class SnippetGeneratorTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.doc = self.root / "docs" / "example.md"
        self.doc.parent.mkdir()
        self.source = self.root / "Example.java"
        self.block = "<!-- snippet: Example.java#example -->\n<!-- /snippet -->\n"

    def test_updates_code_and_line_range_after_move(self):
        self.source.write_text("// region example\n    int n = 1;\n    use(n);\n// endregion\n")
        first = render(self.doc, self.block, self.root, {})
        self.assertIn("../Example.java#L2-L3", first)
        self.assertIn("\nint n = 1;\nuse(n);\n", first)
        self.source.write_text("\n// region example\n    int n = 2;\n// endregion\n")
        moved = render(self.doc, first, self.root, {})
        self.assertIn("../Example.java#L3", moved)
        self.assertIn("\nint n = 2;\n", moved)
        self.assertEqual(moved, render(self.doc, moved, self.root, {}))
        validate_links(self.doc, moved, self.root)

    def test_missing_file_or_marker_fails(self):
        with self.assertRaisesRegex(ValueError, "missing or invalid snippet file"):
            render(self.doc, self.block, self.root, {})
        self.source.write_text("int n = 1;\n")
        with self.assertRaisesRegex(ValueError, "no region"):
            render(self.doc, self.block, self.root, {})

    def test_duplicate_markers_fail(self):
        self.source.write_text("// region example\nint n;\n// endregion\n" * 2)
        with self.assertRaisesRegex(ValueError, "nested or duplicate region"):
            render(self.doc, self.block, self.root, {})

    def test_broken_local_link_fails(self):
        with self.assertRaisesRegex(ValueError, "broken relative link"):
            validate_links(self.doc, "[missing](missing.md)", self.root)


if __name__ == "__main__":
    unittest.main()
