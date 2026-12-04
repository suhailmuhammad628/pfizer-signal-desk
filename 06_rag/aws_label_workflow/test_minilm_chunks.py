import unittest
from pathlib import Path
from minilm_chunks import ModelTokenizer, make_windows


class MiniLMChunkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model = ModelTokenizer(Path(__file__).resolve().parent / "model_tokenizer")

    def check_coverage(self, text, windows, budget):
        cursor = 0
        for start, end in windows:
            self.assertLessEqual(start, cursor)
            self.assertLessEqual(self.model.input_count("TESTDRUG", "warnings", text[start:end]), budget)
            self.assertNotIn("\ufffd", text[start:end])
            cursor = max(cursor, end)
        self.assertEqual(cursor, len(text))

    def test_unicode_and_full_input_budget(self):
        text = ("Heading.\nPreserve the source text, including café, 患者, and ≥ 2%. "
                "Repeated contextual sentences must remain complete.\n\n") * 35
        for budget in [128, 224]:
            windows, stats = make_windows(text, "TESTDRUG", "warnings", self.model, budget)
            self.check_coverage(text, windows, budget)

    def test_legitimate_short_section_is_retained(self):
        text = "Keep this short warning."
        windows, stats = make_windows(text, "TESTDRUG", "warnings", self.model, 128)
        self.assertEqual(windows, [(0, len(text))])
        self.assertEqual(stats["short_whole_sections_retained"], 1)

    def test_fragments_are_merged_and_counted(self):
        text = "Heading\nRow one\nRow two\n" + ("A longer evidence sentence with enough context for retrieval. " * 12)
        windows, stats = make_windows(text, "TESTDRUG", "warnings", self.model, 128)
        self.check_coverage(text, windows, 128)
        self.assertGreater(stats["short_fragments_observed"], 0)
        self.assertGreater(stats["short_fragments_merged"], 0)

    def test_disabled_truncation_is_used_for_audit(self):
        text = "This input is deliberately long. " * 300
        self.assertGreater(self.model.input_count("TESTDRUG", "warnings", text), self.model.limit)


if __name__ == "__main__":
    unittest.main()
