"""Check command dispatch and data boundaries across subsystems."""

import contextlib
import io
import os
import tempfile
import unittest
import unittest.mock
from pathlib import Path

from gleaner.cli import main


class CommandNameTests(unittest.TestCase):
    def test_root_only_lists_command_groups(self):
        with contextlib.redirect_stdout(io.StringIO()) as output, self.assertRaises(SystemExit):
            main(["--help"])
        self.assertIn("fetcher", output.getvalue())
        self.assertIn("lab", output.getvalue())
        for option in ("--data-dir", "import-candidates", "dataset-manifest", "eval-run"):
            self.assertNotIn(option, output.getvalue())

    def test_lab_and_fetcher_keep_their_own_data_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            (repo / ".git").mkdir(parents=True)
            data = Path(tmp) / "data"
            with unittest.mock.patch.dict(os.environ, {"GLEANER_DATA_DIR": str(data)}), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(["lab", "init"]), 0)
                self.assertEqual(main(["fetcher", "--root", str(repo), "status"]), 2)
            self.assertTrue((data / "gleaner.sqlite").is_file())
            self.assertFalse((repo / "schedule-history.sqlite").exists())
            self.assertFalse((data / "schedule-history.sqlite").exists())

    def test_help_uses_the_invoked_command(self):
        for name in ("tdd-gl", "gleaner", "tdd-gleaner"):
            for args in ([], ["fetcher"], ["fetcher", "run"], ["lab"], ["lab", "eval-run"]):
                with self.subTest(name=name, args=args), unittest.mock.patch("sys.argv", [name]):
                    with contextlib.redirect_stdout(io.StringIO()) as out, self.assertRaises(SystemExit) as exit_:
                        main([*args, "--help"])
                    self.assertEqual(exit_.exception.code, 0)
                    self.assertEqual(out.getvalue().splitlines()[0].split()[1:2 + len(args)], [name, *args])
