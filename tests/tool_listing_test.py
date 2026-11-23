"""DDA list_project_files 的离线回归：相对路径、行数、路径安全。"""
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from Tools.data_develop_agent_tools import list_project_files


class ToolListingTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.app = (self.root / "tmp_code" / "flink" / "2030-01-01" / "p")
        (self.app / "src/main/java/com/fm").mkdir(parents=True)
        (self.app / "src/test/java").mkdir(parents=True)
        (self.app / "pom.xml").write_text("<project/>\n", encoding="utf-8")
        (self.app / "src/main/java/com/fm/Main.java").write_text(
            "class Main {}\n\n", encoding="utf-8")
        (self.app / "src/test/java/Test.java").write_text(
            "class Test {}\n", encoding="utf-8")
        self.runtime = SimpleNamespace(
            state={"project_name": "p"},
            context=SimpleNamespace(app_type="flink", date="2030-01-01"),
        )

    def tearDown(self):
        self._tmp.cleanup()

    def _call(self, sub_dir: str = "", runtime=None) -> str:
        with patch("Tools.data_develop_agent_tools.ROOT_BASE_DIR_PATH",
                   self.root):
            return list_project_files.func(runtime or self.runtime, sub_dir)

    def test_lists_sorted_relative_paths_with_lines(self):
        out = self._call()
        self.assertIn("pom.xml（1 行）", out)
        self.assertIn("src/main/java/com/fm/Main.java（2 行）", out)
        self.assertIn("src/test/java/Test.java（1 行）", out)
        self.assertLess(out.index("pom.xml"), out.index("src/main/java"))
        self.assertIn("禁止新建并行架构或第二个 main 类", out)

    def test_sub_dir(self):
        out = self._call("src/main/java/com/fm")
        self.assertIn("Main.java", out)
        self.assertNotIn("Test.java", out)

    def test_path_traversal_and_absolute_rejected(self):
        self.assertIn("..", self._call("../outside"))
        self.assertIn("相对路径", self._call(str(self.app)))
        self.assertIn("不存在", self._call("src/nope"))
        self.assertIn("不是目录", self._call("pom.xml"))

    def test_missing_project(self):
        runtime = SimpleNamespace(
            state={"project_name": "missing"},
            context=SimpleNamespace(app_type="flink", date="2030-01-01"),
        )
        self.assertIn("项目未初始化", self._call(runtime=runtime))


if __name__ == "__main__":
    unittest.main()
