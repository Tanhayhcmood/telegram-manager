import ast
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class DiscoveredLinkPersistenceTests(unittest.TestCase):
    def test_link_transaction_commits_before_best_effort_logging(self) -> None:
        source = (ROOT / "app/services/discovery_service.py").read_text()
        method = next(
            node
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.AsyncFunctionDef) and node.name == "_register_link"
        )
        body = ast.get_source_segment(source, method)
        self.assertIsNotNone(body)
        self.assertLess(body.index("await session.commit()"), body.index('action="link_discovered"'))
        self.assertIn("target=link[:512]", body)
        self.assertIn("if should_validate:", body)

    def test_pending_link_recovery_job_is_registered(self) -> None:
        source = (ROOT / "app/services/scheduler_service.py").read_text()
        self.assertIn('id="retry_pending_links"', source)
        self.assertIn("self._discovery_service.retry_pending_links", source)


if __name__ == "__main__":
    unittest.main()
