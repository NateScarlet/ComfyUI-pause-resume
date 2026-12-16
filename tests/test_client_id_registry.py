import unittest

from gateway.presentation.client_id_registry import ClientIdRegistry


class TestClientIdRegistry(unittest.TestCase):
    """同一 clientId 的占用登记：无冲突原样返回，冲突改写为唯一 id（#31）。"""

    def test_unused_id_is_returned_unchanged(self):
        """未被占用的 id 原样返回。"""
        registry = ClientIdRegistry()

        self.assertEqual(registry.acquire("alpha"), "alpha")

    def test_conflicting_id_is_rewritten_to_unique_id(self):
        """重复 acquire 同一 id 时，后到的连接得到互不相同的新 id。"""
        registry = ClientIdRegistry()

        first = registry.acquire("alpha")
        second = registry.acquire("alpha")
        third = registry.acquire("alpha")

        self.assertEqual(first, "alpha")
        self.assertEqual(len({first, second, third}), 3)

    def test_release_allows_original_id_reuse(self):
        """释放后原 id 可再次被使用。"""
        registry = ClientIdRegistry()
        registry.acquire("alpha")

        registry.release("alpha")

        self.assertEqual(registry.acquire("alpha"), "alpha")

    def test_released_rewritten_id_can_be_reused(self):
        """被改写出的有效 id 释放后同样可再次被使用。"""
        registry = ClientIdRegistry()
        registry.acquire("alpha")
        rewritten = registry.acquire("alpha")

        registry.release(rewritten)

        self.assertEqual(registry.acquire(rewritten), rewritten)

    def test_release_is_idempotent(self):
        """重复释放同一个 id 不报错，也不影响后续 acquire。"""
        registry = ClientIdRegistry()
        registry.acquire("alpha")

        registry.release("alpha")
        registry.release("alpha")

        self.assertEqual(registry.acquire("alpha"), "alpha")


if __name__ == "__main__":
    unittest.main()
